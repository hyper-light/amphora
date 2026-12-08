use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use amphora_api::Refusal;
use amphora_engine::storage::versioned::switch::DurableFence;
use serde::Serialize;
use serde::de::{self, Deserialize, DeserializeSeed, Deserializer, SeqAccess, Visitor};

use crate::memory::{Budget, Use};
use crate::serve::SqlAnswer;

/// The `Q` wire's frame: a little-endian `u32` length, then that many postcard bytes.
const LENGTH_BYTES: usize = std::mem::size_of::<u32>();

/// A connection's received bytes, cut into frames (sans-IO: the shell reads into [`Self::room`]).
/// The room offered grows to the frame being read, and doubles each time a read fills it (the
/// client sent more than it held: a pipeline), so a burst arrives in as few reads as its size
/// allows; no frame, and no room, passes `max`. Every byte of the buffer is charged to the
/// process's `Use::Sessions` budget before it is allocated, and between bursts the buffer keeps
/// only what the last two needed ([`Peaks`]).
pub(crate) struct FrameReader {
    buf: Vec<u8>,
    taken: usize,
    wanted: usize,
    /// The room the last read filled whole, doubled: what the next read offers.
    burst: usize,
    /// Cumulative bytes read in the current uninterrupted chain of full reads.
    chain: usize,
    /// Whether the most recent `filled` call filled the burst room whole (more bytes still queued).
    last_full: bool,
    peaks: Peaks,
    held: Held,
    max: usize,
}

/// The most bytes a buffer held in its current burst (since it last held none) and in the burst
/// before. Between bursts the buffer keeps room for the smaller of the two: a steady load reuses
/// its room, and a spike's is given back once one burst passes without it.
#[derive(Default)]
struct Peaks {
    this: usize,
    last: usize,
}

impl Peaks {
    fn saw(&mut self, bytes: usize) {
        self.this = self.this.max(bytes);
    }

    /// A burst ended: the room to keep for the next.
    fn settle(&mut self) -> usize {
        let keep = self.this.min(self.last);
        self.last = std::mem::take(&mut self.this);
        keep
    }
}

/// What the buffered bytes hold.
pub(crate) enum Next {
    /// A whole frame's payload, at this range of [`FrameReader::payload`]'s buffer.
    Frame(Range<usize>),
    /// Part of a frame at most: read more into [`FrameReader::room`].
    More,
}

impl FrameReader {
    pub(crate) fn new(max: usize, budget: Arc<Budget>) -> Self {
        Self {
            buf: Vec::new(),
            taken: 0,
            wanted: LENGTH_BYTES,
            burst: LENGTH_BYTES,
            chain: 0,
            last_full: false,
            peaks: Peaks::default(),
            held: Held { budget, bytes: 0 },
            max,
        }
    }

    /// The next whole frame buffered, taken from the buffer.
    pub(crate) fn next(&mut self) -> Result<Next, Refusal> {
        let held = self.buf.get(self.taken..).unwrap_or_default();
        let Some(head) = held.get(..LENGTH_BYTES) else {
            self.wanted = LENGTH_BYTES;
            return Ok(Next::More);
        };
        let mut length = [0u8; LENGTH_BYTES];
        length.copy_from_slice(head);
        let length = usize::try_from(u32::from_le_bytes(length))
            .map_err(|_| amphora_api::invalid("native frame", "length overflows usize"))?;
        amphora_api::bound("native frame", length, self.max)?;
        let whole = length
            .checked_add(LENGTH_BYTES)
            .ok_or_else(|| amphora_api::invalid("native frame", "length overflows usize"))?;
        if held.len() < whole {
            self.wanted = whole;
            return Ok(Next::More);
        }
        let start = self
            .taken
            .checked_add(LENGTH_BYTES)
            .ok_or_else(|| amphora_api::invalid("native frame", "offset overflows usize"))?;
        let end = start
            .checked_add(length)
            .ok_or_else(|| amphora_api::invalid("native frame", "offset overflows usize"))?;
        self.taken = end;
        Ok(Next::Frame(start..end))
    }

    /// The bytes of a frame [`Self::next`] returned, valid until the next [`Self::room`].
    pub(crate) fn payload(&self, range: Range<usize>) -> &[u8] {
        self.buf.get(range).unwrap_or_default()
    }

    /// Current read cursor within the buffered bytes, for rewinding a read burst on SSI retry.
    pub(crate) fn position(&self) -> usize {
        self.taken
    }

    /// Restores the read cursor to `pos` returned earlier by [`Self::position`] before any
    /// [`Self::room`] call has drained the buffer.
    pub(crate) fn rewind(&mut self, pos: usize) {
        self.taken = pos.min(self.buf.len());
    }

    /// Whether bytes of an unfinished frame are buffered.
    pub(crate) fn holds_partial(&self) -> bool {
        self.buf.len() > self.taken
    }

    /// Room to read into: the frame being read whole, or the burst's room, whichever is larger.
    /// Frames already taken are dropped first. Growth is charged to `Use::Sessions` before it is
    /// allocated; a burst's room the budget can't cover is given up for what the frame needs, and
    /// past the budget's room for that, refused typed, nothing allocated. Call [`Self::filled`]
    /// with what was read.
    pub(crate) fn room(&mut self) -> Result<&mut [u8], Refusal> {
        self.buf.drain(..self.taken.min(self.buf.len()));
        self.taken = 0;
        let held = self.buf.len();
        if held == 0 && !self.last_full {
            let settled = self.peaks.settle();
            // Keep one byte past the settled burst size so a steady-size burst produces a short
            // read (`read < room`) without oscillating between `B` and `2*B`.
            let keep = if settled > 0 {
                settled.saturating_add(1).min(self.max.max(LENGTH_BYTES))
            } else {
                0
            };
            self.burst = keep.max(LENGTH_BYTES).min(self.max.max(LENGTH_BYTES));
            self.buf.shrink_to(keep);
            if self.held.cover(self.buf.capacity()).is_err() {
                self.buf = Vec::new();
                self.held.cover(0)?;
            }
        }
        let needed = self.wanted.max(held.saturating_add(1));
        let target = match self.grow(needed.max(self.burst)) {
            Ok(()) => needed.max(self.burst),
            Err(_) if self.burst > needed => {
                self.burst = needed;
                self.grow(needed)?;
                needed
            }
            Err(refusal) => return Err(refusal),
        };
        self.buf.resize(target, 0);
        Ok(self.buf.get_mut(held..).unwrap_or_default())
    }

    /// The buffer's capacity grown to `target`, charged before it is allocated. An allocation
    /// past what the budget then covers is given back whole while the buffer holds nothing.
    fn grow(&mut self, target: usize) -> Result<(), Refusal> {
        if target > self.buf.capacity() {
            self.held.cover(target)?;
            self.buf
                .reserve_exact(target.saturating_sub(self.buf.len()));
            if let Err(refusal) = self.held.cover(self.buf.capacity()) {
                if self.buf.is_empty() {
                    self.buf = Vec::new();
                    self.held.cover(0)?;
                }
                return Err(refusal);
            }
        }
        Ok(())
    }

    /// `read` bytes of [`Self::room`] were filled.
    pub(crate) fn filled(&mut self, room: usize, read: usize) {
        let held = self.buf.len().saturating_sub(room);
        self.buf.truncate(held.saturating_add(read));
        let cap = self.max.max(LENGTH_BYTES);
        self.chain = self.chain.saturating_add(read).min(cap);
        self.peaks.saw(self.buf.len().max(self.chain));
        let filled_burst = read == room && self.buf.len() <= self.burst.saturating_mul(2);
        self.last_full = filled_burst;
        if filled_burst {
            self.burst = self
                .burst
                .max(self.buf.len().saturating_mul(2))
                .max(room.saturating_mul(2))
                .min(cap);
        } else {
            self.chain = 0;
        }
    }
}

/// A connection's answers, encoded in the order asked into one reused buffer, so every answer
/// that may go leaves in one write. An answer that waits on a commit's durability (a write's, or
/// a read's that may show an undurable commit) is fenced: it and every answer after it stay
/// unsent until the commit is durable, so no answer is sent before one asked earlier. Every byte
/// is charged to the process's `Use::Sessions` budget before it is allocated, but for a refusal
/// the budget can't cover ([`Self::push_refusal`]): an answer past the budget's room is refused,
/// nothing of it kept, and once the budget can't cover the buffer's next doubling the writer is
/// [`Self::full`] and its connection runs no more requests until its answers leave. Once every answer has left, the buffer keeps only what the last two bursts of
/// answers needed ([`Peaks`]) and its budget still covers, and is not full.
pub(crate) struct FrameWriter {
    buf: Vec<u8>,
    /// Start of unsent bytes inside `buf`, avoiding `drain` memmoves on partial writes.
    cursor: usize,
    /// The fenced answers in `buf`, in wire order. At most one a request held (each answer is at
    /// least a frame's length prefix), so bounded as `buf` is.
    fences: VecDeque<Fence>,
    peaks: Peaks,
    held: Held,
    full: bool,
}

/// An answer at byte `at` that waits on commit `ts`'s durability, and `answers`: it and the
/// unfenced answers after it, up to the next fence.
struct Fence {
    at: usize,
    fence: DurableFence,
    answers: usize,
}

/// A buffer's bytes charged to its budget's `Use::Sessions`, given back when it drops.
struct Held {
    budget: Arc<Budget>,
    bytes: u64,
}

impl Held {
    /// Charges exactly `bytes`: more taken, or the rest given back. Past the budget's room, its
    /// refusal, the charge left where it was.
    fn cover(&mut self, bytes: usize) -> Result<(), Refusal> {
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        match bytes.checked_sub(self.bytes) {
            Some(0) => return Ok(()),
            Some(more) => self.budget.hold(Use::Sessions, more)?,
            None => self
                .budget
                .give(Use::Sessions, self.bytes.saturating_sub(bytes)),
        }
        self.bytes = bytes;
        Ok(())
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.budget.give(Use::Sessions, self.bytes);
    }
}

/// `SqlRequest::ExecRead` and `SqlRequest::ExecWrite` variant indices in postcard wire order
/// (`crate::serve::SqlRequest` variants are append-only).
const EXEC_READ_TAG: u8 = 4;
const EXEC_WRITE_TAG: u8 = 5;

/// A prepared-statement request decoded directly into a caller-reused parameter buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PreparedExec {
    Read(u32),
    Write(u32),
}

struct BoundedParamsInto<'a>(&'a mut Vec<amphora_api::Value>);

impl<'de> DeserializeSeed<'de> for BoundedParamsInto<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        struct BoundedVisitor<'a>(&'a mut Vec<amphora_api::Value>);

        impl<'de> Visitor<'de> for BoundedVisitor<'_> {
            type Value = ();

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "at most {} parameters", amphora_api::TX_MAX)
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                if seq.size_hint().is_some_and(|n| n > amphora_api::TX_MAX) {
                    return Err(de::Error::custom("transport sequence exceeds bound"));
                }
                for _ in 0..amphora_api::TX_MAX {
                    match seq.next_element()? {
                        Some(value) => self.0.push(value),
                        None => return Ok(()),
                    }
                }
                if seq.next_element::<de::IgnoredAny>()?.is_some() {
                    return Err(de::Error::custom("transport sequence exceeds bound"));
                }
                Ok(())
            }
        }

        deserializer.deserialize_seq(BoundedVisitor(self.0))
    }
}

/// Decodes a `SqlRequest::ExecRead` or `SqlRequest::ExecWrite` frame straight into `params`,
/// reusing its backing allocation across frames in a burst while enforcing `amphora_api::TX_MAX`.
/// Returns `None` for any other `SqlRequest` variant so the caller falls through to
/// `postcard::from_bytes::<SqlRequest>`.
pub(crate) fn decode_prepared_exec(
    payload: &[u8],
    params: &mut Vec<amphora_api::Value>,
) -> Option<Result<PreparedExec, postcard::Error>> {
    let (&tag, rest) = payload.split_first()?;
    let is_read = match tag {
        EXEC_READ_TAG => true,
        EXEC_WRITE_TAG => false,
        _ => return None,
    };
    params.clear();
    let mut de = postcard::Deserializer::from_bytes(rest);
    let parsed = (|| -> Result<u32, postcard::Error> {
        let id = u32::deserialize(&mut de)?;
        BoundedParamsInto(params).deserialize(&mut de)?;
        Ok(id)
    })();
    match parsed {
        Ok(id) => Some(Ok(if is_read {
            PreparedExec::Read(id)
        } else {
            PreparedExec::Write(id)
        })),
        Err(err) => {
            *params = Vec::new();
            Some(Err(err))
        }
    }
}

/// `SqlAnswer::Tables`' index: postcard encodes an enum's variant as its index's varint, and
/// [`crate::serve::SqlAnswer`]'s variants are only appended (a format value).
const TABLES: u64 = 1;
/// `amphora_api::Value`'s variants' indexes, in its declared order (a format value).
const NULL: u64 = 0;
const INTEGER: u64 = 1;
const REAL: u64 = 2;
const TEXT: u64 = 3;
const BLOB: u64 = 4;

/// The most rows one table of an answer holds: what a client's decoder takes
/// (`transport::bounded::rows`, `RESULT_MAX / 32`).
pub(crate) const ROWS_MAX: usize = amphora_api::RESULT_MAX / 32;

/// A table being encoded straight into a [`FrameWriter`] as the one table of a `Tables` answer:
/// where its frame starts, where its rows start, how many have been encoded, and the bytes they
/// take once decoded (`crate::sql::row_bytes`, as `transport::bounded::rows` counts them). Unless
/// it is ended whole ([`Self::end`]), every byte of it is dropped from the writer when it drops,
/// so a table stopped part way (refused, failed, or its future dropped mid-statement) leaves
/// nothing in the frames after it.
pub(crate) struct TableFrame<'w> {
    writer: &'w mut FrameWriter,
    at: usize,
    rows_at: usize,
    rows: u64,
    decoded: usize,
    ended: bool,
}

impl Drop for TableFrame<'_> {
    fn drop(&mut self) {
        if !self.ended {
            self.writer.buf.truncate(self.at);
        }
    }
}

/// A single-row (or zero-row) point-lookup `Tables` answer streamed directly from borrowed
/// `ValueRef`s behind pre-encoded column names (zero `Value` boxing, zero `rotate_right`). Drops
/// every byte it wrote unless [`Self::finish`] ends it within `RESULT_MAX`.
pub(crate) struct PointFrame<'w> {
    writer: &'w mut FrameWriter,
    at: usize,
    row_count_at: usize,
    col_count_wire: u64,
    decoded: usize,
    has_row: bool,
    ended: bool,
}

impl Drop for PointFrame<'_> {
    fn drop(&mut self) {
        if !self.ended {
            self.writer.buf.truncate(self.at);
        }
    }
}

/// Pre-encodes `columns` in postcard's `Vec<String>` wire format once per schema cookie.
pub(crate) fn encode_columns<S: AsRef<str>>(columns: &[S]) -> Vec<u8> {
    let count = u64::try_from(columns.len()).unwrap_or(u64::MAX);
    let size = columns.iter().fold(varint_len(count), |sum, name| {
        let len = name.as_ref().len();
        sum.saturating_add(varint_len(u64::try_from(len).unwrap_or(u64::MAX)))
            .saturating_add(len)
    });
    let mut out = Vec::with_capacity(size);
    varint(&mut out, count);
    for name in columns {
        let bytes = name.as_ref().as_bytes();
        varint(&mut out, u64::try_from(bytes.len()).unwrap_or(u64::MAX));
        out.extend_from_slice(bytes);
    }
    out
}

/// Postcard's encoding appended to a buffer it borrows, room for it reserved first, so a failed
/// encoding leaves what the buffer held.
struct Append<'b>(&'b mut Vec<u8>);

impl postcard::ser_flavors::Flavor for Append<'_> {
    type Output = ();

    fn try_push(&mut self, data: u8) -> postcard::Result<()> {
        self.0.push(data);
        Ok(())
    }

    fn try_extend(&mut self, data: &[u8]) -> postcard::Result<()> {
        self.0.extend_from_slice(data);
        Ok(())
    }

    fn finalize(self) -> postcard::Result<()> {
        Ok(())
    }
}

/// An encoding's length overflowing `usize`.
fn overflow() -> Refusal {
    amphora_api::invalid("SQL answer", "length overflows usize")
}

/// The bytes `value` takes as one frame: its length prefix and postcard's encoding.
fn framed_size<T: Serialize>(value: &T) -> Result<usize, Refusal> {
    postcard::serialize_with_flavor::<T, postcard::ser_flavors::Size, usize>(
        value,
        postcard::ser_flavors::Size::default(),
    )
    .map_err(|e| amphora_api::invalid("SQL answer", &e.to_string()))?
    .checked_add(LENGTH_BYTES)
    .ok_or_else(overflow)
}

impl FrameWriter {
    pub(crate) fn new(budget: Arc<Budget>) -> Self {
        Self {
            buf: Vec::new(),
            cursor: 0,
            fences: VecDeque::new(),
            peaks: Peaks::default(),
            held: Held { budget, bytes: 0 },
            full: false,
        }
    }

    fn compact(&mut self) {
        if self.cursor == 0 {
            return;
        }
        let drop_len = self.cursor.min(self.buf.len());
        self.buf.drain(..drop_len);
        for fence in &mut self.fences {
            fence.at = fence.at.saturating_sub(drop_len);
        }
        self.cursor = 0;
    }

    /// Room for `more` bytes, charged before it is allocated: the buffer doubled, as `Vec` grows,
    /// while the budget covers that, else grown to exactly what is asked and the writer
    /// [`Self::full`]; past the budget's room for that, its refusal, nothing allocated.
    fn reserve(&mut self, more: usize) -> Result<(), Refusal> {
        let mut len = self.buf.len();
        let mut needed = len.checked_add(more).ok_or_else(overflow)?;
        let capacity = self.buf.capacity();
        if needed <= capacity {
            return Ok(());
        }
        if self.cursor > 0 {
            self.compact();
            len = self.buf.len();
            needed = len.checked_add(more).ok_or_else(overflow)?;
            if needed <= self.buf.capacity() {
                return Ok(());
            }
        }
        let doubled = needed.max(self.buf.capacity().saturating_mul(2));
        let target = if self.held.cover(doubled).is_ok() {
            doubled
        } else {
            self.held.cover(needed)?;
            self.full = true;
            needed
        };
        self.buf.reserve_exact(target.saturating_sub(len));
        if self.held.cover(self.buf.capacity()).is_err() {
            self.full = true;
        }
        Ok(())
    }

    /// Appends `value` as one frame: the payload's length. Its bytes are charged before they are
    /// allocated; refused, the frames before it are left as they were.
    pub(crate) fn push<T: Serialize>(&mut self, value: &T) -> Result<usize, Refusal> {
        self.reserve(framed_size(value)?)?;
        self.encode(value)
    }

    /// Encodes a single-table `Tables` answer with zero columns and zero rows (a non-`RETURNING`
    /// write reply) directly into `self.buf` with zero `Vec<Table>` allocation.
    pub(crate) fn push_empty_table(
        &mut self,
        affected: u64,
        last_insert_rowid: i64,
    ) -> Result<(), Refusal> {
        let rowid = zigzag(last_insert_rowid);
        let payload = 4usize
            .saturating_add(varint_len(affected))
            .saturating_add(varint_len(rowid));
        let frame = LENGTH_BYTES.saturating_add(payload);
        self.reserve(frame)?;
        let at = self.buf.len();
        self.buf.extend_from_slice(&[0u8; LENGTH_BYTES]);
        varint(&mut self.buf, TABLES);
        varint(&mut self.buf, 1);
        self.buf.push(0);
        self.buf.push(0);
        varint(&mut self.buf, affected);
        varint(&mut self.buf, rowid);
        let _ = self.seal(at)?;
        Ok(())
    }

    /// Appends `refusal`'s answer as one frame, never refused for the budget: charged while the
    /// budget covers it, else held uncharged (a refusal's few bytes, as `serve.rs`'s
    /// `refused_frame` sends them) with the writer [`Self::full`], so its connection runs nothing
    /// more until it and every answer before it have left. A frame past what the buffer can
    /// address is refused, nothing of it kept.
    pub(crate) fn push_refusal(&mut self, refusal: Refusal) -> Result<(), Refusal> {
        let answer = SqlAnswer::Refused(refusal);
        let frame = framed_size(&answer)?;
        if self.reserve(frame).is_err() {
            self.buf.try_reserve_exact(frame).map_err(|_| overflow())?;
            self.full = true;
        }
        self.encode(&answer)?;
        Ok(())
    }

    /// Appends `value` as one frame into room already reserved: the payload's length. Failed, the
    /// frames before it are left as they were.
    fn encode<T: Serialize>(&mut self, value: &T) -> Result<usize, Refusal> {
        let at = self.buf.len();
        self.buf.extend_from_slice(&[0u8; LENGTH_BYTES]);
        let encoded =
            postcard::serialize_with_flavor::<T, Append<'_>, ()>(value, Append(&mut self.buf))
                .map_err(|e| amphora_api::invalid("SQL answer", &e.to_string()))
                .and_then(|()| self.seal(at));
        if encoded.is_err() {
            self.buf.truncate(at);
        }
        encoded
    }

    /// Writes the length of the frame begun at `at` (its payload: every byte after its length
    /// prefix) into that prefix: the payload's length.
    fn seal(&mut self, at: usize) -> Result<usize, Refusal> {
        let payload = self
            .buf
            .len()
            .saturating_sub(at)
            .saturating_sub(LENGTH_BYTES);
        let length = u32::try_from(payload).map_err(|_| Refusal::TooLarge {
            what: "a SQL answer frame".to_owned(),
            size: payload,
            limit: usize::try_from(u32::MAX).unwrap_or(usize::MAX),
        })?;
        let end = at.saturating_add(LENGTH_BYTES);
        if let Some(head) = self.buf.get_mut(at..end) {
            head.copy_from_slice(&length.to_le_bytes());
        }
        Ok(payload)
    }

    /// Records the answer encoded from relative byte `at` on, fenced on `fence`'s durability if it
    /// waits on one.
    pub(crate) fn answered(&mut self, at: usize, fence: Option<DurableFence>) {
        self.answered_batch(at, fence, 1);
    }

    /// Records `count` answers encoded starting at relative byte `at`, all sharing `fence`.
    pub(crate) fn answered_batch(&mut self, at: usize, fence: Option<DurableFence>, count: usize) {
        if count == 0 {
            return;
        }
        let abs = self.cursor.saturating_add(at);
        match (fence, self.fences.back_mut()) {
            (Some(fence), _) => self.fences.push_back(Fence {
                at: abs,
                fence,
                answers: count,
            }),
            (None, Some(last)) => last.answers = last.answers.saturating_add(count),
            (None, None) => {}
        }
        self.peaks.saw(self.len());
    }

    /// Whether the answers held leave the budget no room to double the buffer: the connection
    /// runs no more requests until they leave.
    pub(crate) fn full(&self) -> bool {
        self.full
    }

    /// The bytes that may be sent now that commits through `durable` are durable: every answer
    /// before the first that waits on a later commit or generation.
    pub(crate) fn ready(&mut self, durable: DurableFence) -> usize {
        while self
            .fences
            .front()
            .is_some_and(|entry| entry.fence <= durable)
        {
            let _ = self.fences.pop_front();
        }
        let end = self.fences.front().map_or(self.buf.len(), |entry| entry.at);
        end.saturating_sub(self.cursor)
    }

    /// The commit fence the first answer held back waits on.
    pub(crate) fn waiting_on(&self) -> Option<DurableFence> {
        self.fences.front().map(|entry| entry.fence)
    }

    /// The first `sent` bytes ([`Self::ready`]'s) left on the connection. With every answer gone
    /// the writer is not full, and keeps only the room its budget still covers.
    pub(crate) fn sent(&mut self, sent: usize) {
        self.cursor = self.cursor.saturating_add(sent).min(self.buf.len());
        if self.cursor >= self.buf.len() {
            self.buf.clear();
            self.cursor = 0;
            self.fences.clear();
            let keep = self.peaks.settle();
            self.buf.shrink_to(keep);
            if self.held.cover(self.buf.capacity()).is_err() {
                self.buf = Vec::new();
            }
            self.full = false;
        } else if self.cursor.saturating_mul(2) >= self.buf.len() {
            self.compact();
        }
        if self.held.cover(self.buf.capacity()).is_err() {
            self.full = true;
        }
    }

    /// Every answer held back, its commit's durability refused: replaced by `refused`, one for
    /// each ([`Self::push_refusal`]), so nothing undurable is acknowledged and every request is
    /// still answered in order.
    pub(crate) fn refuse_held(&mut self, refused: &Refusal) -> Result<(), Refusal> {
        let Some(first) = self.fences.front() else {
            return Ok(());
        };
        let at = first.at;
        let answers = self
            .fences
            .iter()
            .fold(0usize, |sum, fence| sum.saturating_add(fence.answers));
        self.fences.clear();
        self.buf.truncate(at);
        for _ in 0..answers {
            self.push_refusal(refused.clone())?;
        }
        self.peaks.saw(self.len());
        Ok(())
    }

    /// Drops every frame from relative byte `at` on (a frame [`Self::push`] made that must not be
    /// sent).
    pub(crate) fn truncate(&mut self, at: usize) {
        self.buf.truncate(self.cursor.saturating_add(at));
    }

    pub(crate) fn len(&self) -> usize {
        self.buf.len().saturating_sub(self.cursor)
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        self.buf.get(self.cursor..).unwrap_or_default()
    }

    /// Begins a `Tables` answer of one table whose rows come straight from the engine.
    pub(crate) fn begin_table(&mut self) -> Result<TableFrame<'_>, Refusal> {
        let at = self.buf.len();
        self.reserve(LENGTH_BYTES.saturating_add(2))?;
        self.buf.extend_from_slice(&[0u8; LENGTH_BYTES]);
        varint(&mut self.buf, TABLES);
        varint(&mut self.buf, 1);
        let rows_at = self.buf.len();
        Ok(TableFrame {
            writer: self,
            at,
            rows_at,
            rows: 0,
            decoded: 0,
            ended: false,
        })
    }

    /// Begins a single-row (or zero-row) `Tables` answer behind pre-encoded column bytes,
    /// streaming borrowed `ValueRef`s straight into `self.buf` with zero `rotate_right`.
    pub(crate) fn begin_point_table(
        &mut self,
        encoded_columns: &[u8],
        col_count: usize,
    ) -> Result<PointFrame<'_>, Refusal> {
        let at = self.buf.len();
        let prefix = LENGTH_BYTES
            .saturating_add(2)
            .saturating_add(encoded_columns.len())
            .saturating_add(1);
        self.reserve(prefix)?;
        self.buf.extend_from_slice(&[0u8; LENGTH_BYTES]);
        varint(&mut self.buf, TABLES);
        varint(&mut self.buf, 1);
        self.buf.extend_from_slice(encoded_columns);
        let row_count_at = self.buf.len();
        self.buf.push(0);
        Ok(PointFrame {
            writer: self,
            at,
            row_count_at,
            col_count_wire: u64::try_from(col_count).unwrap_or(u64::MAX),
            decoded: 0,
            has_row: false,
            ended: false,
        })
    }
}

impl TableFrame<'_> {
    /// One row, its values encoded as `amphora_api::Value`s, charged before its bytes are
    /// allocated. Past the rows a client's decoder takes, or the API's result bound once decoded
    /// (both bounds the table's answer as a table also meets), or past the budget's room: refused.
    pub(crate) fn encode_row<'v, I: Iterator<Item = &'v amphora_engine::Value>>(
        &mut self,
        count: usize,
        values: impl Fn() -> I,
    ) -> Result<(), Refusal> {
        let rows = self.rows.saturating_add(1);
        amphora_api::bound(
            "a SQL answer's rows",
            usize::try_from(rows).unwrap_or(usize::MAX),
            ROWS_MAX,
        )?;
        let count_wire = u64::try_from(count).unwrap_or(u64::MAX);
        let (wire, decoded) = values().fold(
            (
                varint_len(count_wire),
                std::mem::size_of::<Vec<amphora_api::Value>>(),
            ),
            |(wire, decoded), value| {
                (
                    wire.saturating_add(encoded_len(value)),
                    decoded
                        .saturating_add(std::mem::size_of::<amphora_api::Value>())
                        .saturating_add(payload(value)),
                )
            },
        );
        let decoded = self.decoded.saturating_add(decoded);
        amphora_api::bound("a SQL answer", decoded, amphora_api::RESULT_MAX)?;
        self.writer.reserve(wire)?;
        varint(&mut self.writer.buf, count_wire);
        for value in values() {
            encode_value(&mut self.writer.buf, value);
        }
        self.rows = rows;
        self.decoded = decoded;
        Ok(())
    }

    /// Ends the table using pre-encoded column bytes (`encode_columns`).
    pub(crate) fn end_encoded(
        mut self,
        encoded_columns: &[u8],
        affected: u64,
        last_insert_rowid: i64,
    ) -> Result<bool, Refusal> {
        let rowid = zigzag(last_insert_rowid);
        let more = encoded_columns
            .len()
            .saturating_add(varint_len(self.rows))
            .saturating_add(varint_len(affected))
            .saturating_add(varint_len(rowid));
        self.writer.reserve(more)?;
        let buf = &mut self.writer.buf;
        let rows_end = buf.len();
        buf.extend_from_slice(encoded_columns);
        varint(buf, self.rows);
        let prefix = buf.len().saturating_sub(rows_end);
        if let Some(moved) = buf.get_mut(self.rows_at..) {
            moved.rotate_right(prefix);
        }
        varint(buf, affected);
        varint(buf, rowid);
        let size = self.writer.seal(self.at)?;
        self.ended = size <= amphora_api::RESULT_MAX;
        Ok(self.ended)
    }
}

impl PointFrame<'_> {
    /// Streams one borrowed column value of the single matched row directly into the frame buffer,
    /// enforcing the exact `RESULT_MAX` decoded size and `Use::Sessions` budget bounds.
    pub(crate) fn push_column(
        &mut self,
        index: usize,
        value: amphora_engine::ValueRef<'_>,
    ) -> Result<(), Refusal> {
        if index == 0 {
            amphora_api::bound("a SQL answer's rows", 1, ROWS_MAX)?;
            let header_wire = varint_len(self.col_count_wire);
            self.decoded = std::mem::size_of::<Vec<amphora_api::Value>>();
            self.writer.reserve(header_wire)?;
            varint(&mut self.writer.buf, self.col_count_wire);
            self.has_row = true;
        }
        let wire = encoded_len_ref(value);
        let decoded = self
            .decoded
            .saturating_add(std::mem::size_of::<amphora_api::Value>())
            .saturating_add(payload_ref(value));
        amphora_api::bound("a SQL answer", decoded, amphora_api::RESULT_MAX)?;
        self.writer.reserve(wire)?;
        encode_value_ref(&mut self.writer.buf, value);
        self.decoded = decoded;
        Ok(())
    }

    /// Seals the point-lookup table frame (`found = true` for 1 row, `false` for 0 rows).
    pub(crate) fn finish(mut self, found: bool) -> Result<bool, Refusal> {
        if found {
            if !self.has_row {
                amphora_api::bound("a SQL answer's rows", 1, ROWS_MAX)?;
                self.writer.reserve(varint_len(self.col_count_wire))?;
                varint(&mut self.writer.buf, self.col_count_wire);
            }
            if let Some(slot) = self.writer.buf.get_mut(self.row_count_at) {
                *slot = 1;
            }
        }
        // `affected = 0` and `last_insert_rowid = 0` are one zero byte each in postcard varint.
        self.writer.reserve(2)?;
        self.writer.buf.push(0);
        self.writer.buf.push(0);
        let size = self.writer.seal(self.at)?;
        self.ended = size <= amphora_api::RESULT_MAX;
        Ok(self.ended)
    }
}

/// The bytes `n` takes as postcard's varint.
fn varint_len(n: u64) -> usize {
    let bits = u64::BITS.saturating_sub(n.leading_zeros()).max(1);
    usize::try_from(bits.div_ceil(7)).unwrap_or(usize::MAX)
}

/// The bytes [`encode_value`] writes for `value`.
fn encoded_len(value: &amphora_engine::Value) -> usize {
    use amphora_engine::Numeric;
    use amphora_engine::Value as Native;
    let tag = varint_len(NULL);
    match value {
        Native::Null => tag,
        Native::Numeric(Numeric::Integer(n)) => tag.saturating_add(varint_len(zigzag(*n))),
        Native::Numeric(Numeric::Float(_)) => tag.saturating_add(std::mem::size_of::<f64>()),
        Native::Text(_) | Native::Blob(_) => {
            let len = payload(value);
            tag.saturating_add(varint_len(u64::try_from(len).unwrap_or(u64::MAX)))
                .saturating_add(len)
        }
    }
}

/// The bytes `value`'s payload takes once decoded beside its `amphora_api::Value`: a text's or a
/// blob's length (`crate::sql::row_bytes`).
fn payload(value: &amphora_engine::Value) -> usize {
    use amphora_engine::Value as Native;
    match value {
        Native::Text(text) => text.as_str().len(),
        Native::Blob(blob) => blob.len(),
        Native::Null | Native::Numeric(_) => 0,
    }
}

/// `value` as postcard encodes an `amphora_api::Value`: its variant's index, then its payload
/// (an integer zigzagged, a real's eight little-endian bytes, text and bytes behind their length).
fn encode_value(buf: &mut Vec<u8>, value: &amphora_engine::Value) {
    use amphora_engine::Numeric;
    use amphora_engine::Value as Native;
    match value {
        Native::Null => varint(buf, NULL),
        Native::Numeric(Numeric::Integer(n)) => {
            varint(buf, INTEGER);
            varint(buf, zigzag(*n));
        }
        Native::Numeric(Numeric::Float(n)) => {
            varint(buf, REAL);
            buf.extend_from_slice(&f64::from(*n).to_le_bytes());
        }
        Native::Text(text) => {
            let text = text.as_str().as_bytes();
            varint(buf, TEXT);
            varint(buf, u64::try_from(text.len()).unwrap_or(u64::MAX));
            buf.extend_from_slice(text);
        }
        Native::Blob(bytes) => {
            let bytes = bytes.as_slice();
            varint(buf, BLOB);
            varint(buf, u64::try_from(bytes.len()).unwrap_or(u64::MAX));
            buf.extend_from_slice(bytes);
        }
    }
}

/// The bytes [`encode_value_ref`] writes for a borrowed engine `ValueRef`.
fn encoded_len_ref(value: amphora_engine::ValueRef<'_>) -> usize {
    use amphora_engine::{Numeric, ValueRef};
    let tag = varint_len(NULL);
    match value {
        ValueRef::Null => tag,
        ValueRef::Numeric(Numeric::Integer(n)) => tag.saturating_add(varint_len(zigzag(n))),
        ValueRef::Numeric(Numeric::Float(_)) => tag.saturating_add(std::mem::size_of::<f64>()),
        ValueRef::Text(_) | ValueRef::Blob(_) => {
            let len = payload_ref(value);
            tag.saturating_add(varint_len(u64::try_from(len).unwrap_or(u64::MAX)))
                .saturating_add(len)
        }
    }
}

fn payload_ref(value: amphora_engine::ValueRef<'_>) -> usize {
    use amphora_engine::ValueRef;
    match value {
        ValueRef::Text(text) => text.as_str().len(),
        ValueRef::Blob(blob) => blob.len(),
        ValueRef::Null | ValueRef::Numeric(_) => 0,
    }
}

fn encode_value_ref(buf: &mut Vec<u8>, value: amphora_engine::ValueRef<'_>) {
    use amphora_engine::{Numeric, ValueRef};
    match value {
        ValueRef::Null => varint(buf, NULL),
        ValueRef::Numeric(Numeric::Integer(n)) => {
            varint(buf, INTEGER);
            varint(buf, zigzag(n));
        }
        ValueRef::Numeric(Numeric::Float(n)) => {
            varint(buf, REAL);
            buf.extend_from_slice(&f64::from(n).to_le_bytes());
        }
        ValueRef::Text(text) => {
            let text = text.as_str().as_bytes();
            varint(buf, TEXT);
            varint(buf, u64::try_from(text.len()).unwrap_or(u64::MAX));
            buf.extend_from_slice(text);
        }
        ValueRef::Blob(bytes) => {
            varint(buf, BLOB);
            varint(buf, u64::try_from(bytes.len()).unwrap_or(u64::MAX));
            buf.extend_from_slice(bytes);
        }
    }
}

/// `n` as postcard's unsigned LEB128 varint: seven bits a byte, low first, the high bit set on
/// every byte but the last.
fn varint(buf: &mut Vec<u8>, mut n: u64) {
    loop {
        let low = u8::try_from(n & 0x7f).unwrap_or(0);
        n = n.checked_shr(7).unwrap_or(0);
        if n == 0 {
            buf.push(low);
            return;
        }
        buf.push(low | 0x80);
    }
}

/// `n` zigzagged, as postcard encodes a signed integer: small magnitudes, either sign, stay small.
fn zigzag(n: i64) -> u64 {
    u64::from_ne_bytes((n.wrapping_shl(1) ^ n.wrapping_shr(63)).to_ne_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::{SqlAnswer, Table};
    use amphora_api::Value;
    use amphora_engine::Value as Native;

    /// Protocol 4 (SQLITE-W3B, T-T1.3.1): a table encoded straight from the engine's values reads
    /// back, through postcard's own decoder, as the table postcard itself encodes: every value
    /// kind, both signs and both ends of i64, text and bytes. Expect the bytes equal.
    #[test]
    fn a_table_encoded_from_engine_values_is_the_bytes_postcard_encodes() {
        // A test input: a machine whose limit reads 4 GiB (every byte is charged before it is
        // allocated, so the limit must be readable), nothing resident yet.
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let natives = [
            vec![
                Native::Null,
                Native::from_i64(-5),
                Native::from_f64(1.5),
                Native::from_text("x"),
                Native::from_slice(&[1, 2, 255]).unwrap(),
            ],
            vec![
                Native::from_i64(i64::MIN),
                Native::from_i64(i64::MAX),
                Native::from_f64(-0.25),
                Native::from_text(""),
                Native::from_slice(&[]).unwrap(),
            ],
        ];
        let mut writer = FrameWriter::new(budget);
        let mut table = writer.begin_table().unwrap();
        for row in &natives {
            table.encode_row(row.len(), || row.iter()).unwrap();
        }
        let encoded_cols = encode_columns(&["a", "b", "c", "d", "e"]);
        assert!(table.end_encoded(&encoded_cols, 3, -9).unwrap());

        let expected = postcard::to_allocvec(&SqlAnswer::Tables(vec![Table {
            columns: ["a", "b", "c", "d", "e"].map(String::from).to_vec(),
            rows: vec![
                vec![
                    Value::Null,
                    Value::Integer(-5),
                    Value::Real(1.5),
                    Value::Text("x".into()),
                    Value::Blob(vec![1, 2, 255]),
                ],
                vec![
                    Value::Integer(i64::MIN),
                    Value::Integer(i64::MAX),
                    Value::Real(-0.25),
                    Value::Text(String::new()),
                    Value::Blob(vec![]),
                ],
            ],
            affected: 3,
            last_insert_rowid: -9,
        }]))
        .unwrap();
        let bytes = writer.bytes();
        assert_eq!(
            u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize,
            expected.len()
        );
        assert_eq!(&bytes[4..], expected.as_slice());
    }

    /// Protocol 4 (SQLITE-W3B): answers fenced on commits leave in the order asked. Ask three, the
    /// second fenced on commit 7: expect only the first sendable below 7, all three at 7, and a
    /// failed flush to replace every held answer with one refusal each.
    #[test]
    fn a_fenced_answer_holds_back_every_answer_after_it() {
        // A test input: a machine whose limit reads 4 GiB (every byte is charged before it is
        // allocated, so the limit must be readable), nothing resident yet.
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let mut writer = FrameWriter::new(budget);
        let first = writer.len();
        writer.push(&SqlAnswer::Closed).unwrap();
        writer.answered(first, None);
        let second = writer.len();
        writer.push(&SqlAnswer::Agreed(4)).unwrap();
        writer.answered(second, Some(DurableFence::new(0, 7)));
        let third = writer.len();
        writer.push(&SqlAnswer::Closed).unwrap();
        writer.answered(third, None);

        assert_eq!(writer.ready(DurableFence::new(0, 6)), second);
        assert_eq!(writer.waiting_on(), Some(DurableFence::new(0, 7)));
        assert_eq!(writer.ready(DurableFence::new(0, 7)), writer.len());
        assert_eq!(writer.waiting_on(), None);

        let mut held = FrameWriter::new(Arc::clone(&writer.held.budget));
        let first = held.len();
        held.push(&SqlAnswer::Closed).unwrap();
        held.answered(first, None);
        let second = held.len();
        held.push(&SqlAnswer::Agreed(4)).unwrap();
        held.answered(second, Some(DurableFence::new(0, 9)));
        let third = held.len();
        held.push(&SqlAnswer::Closed).unwrap();
        held.answered(third, None);
        held.refuse_held(&Refusal::UnknownOutcome).unwrap();
        let mut answers = Vec::new();
        let mut rest = held.bytes();
        while rest.len() >= 4 {
            let len = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
            answers.push(postcard::from_bytes::<SqlAnswer>(&rest[4..4 + len]).unwrap());
            rest = &rest[4 + len..];
        }
        assert!(matches!(answers[0], SqlAnswer::Closed));
        assert!(matches!(
            answers[1..],
            [
                SqlAnswer::Refused(Refusal::UnknownOutcome),
                SqlAnswer::Refused(Refusal::UnknownOutcome)
            ]
        ));
        assert_eq!(held.ready(DurableFence::MAX), held.len());
    }

    /// V2 P1 #6 (T-T1.3.1): a frame's 4-byte length naming `REQUEST_MAX` bytes, read by a reader
    /// whose `Use::Sessions` room is 1 MiB. Expect the room for that frame refused before it is
    /// allocated: the reader offers no buffer past what its budget can hold.
    #[test]
    fn a_frame_past_the_sessions_room_is_refused_before_its_buffer_grows() {
        let fed = crate::memory::tests::Fed::new(Some(1 << 20), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let mut reader = FrameReader::new(amphora_api::REQUEST_MAX, Arc::clone(&budget));
        let room = reader.room().unwrap();
        let len = room.len();
        room[..LENGTH_BYTES].copy_from_slice(
            &u32::try_from(amphora_api::REQUEST_MAX)
                .unwrap()
                .to_le_bytes(),
        );
        reader.filled(len, LENGTH_BYTES);
        assert!(matches!(reader.next(), Ok(Next::More)));
        assert!(matches!(reader.room(), Err(Refusal::TooLarge { .. })));
        let allocated = reader.buf.capacity() as u64;
        assert!(
            allocated <= budget.room(Use::Sessions).unwrap(),
            "allocated {allocated} bytes"
        );
        assert!(
            allocated <= budget.held(Use::Sessions),
            "{allocated} uncharged"
        );
    }

    /// V2 P1 #6 (T-T1.3.1): one 1 MiB frame read and taken, then a 4-byte one. Expect the 1 MiB
    /// charged while it is read, and given back, buffer and charge, once a burst without it ends.
    #[test]
    fn a_reader_gives_back_a_spike_once_its_frames_are_taken() {
        let fed = crate::memory::tests::Fed::new(Some(1 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let mut reader = FrameReader::new(amphora_api::REQUEST_MAX, Arc::clone(&budget));
        let feed = |reader: &mut FrameReader, frame: &[u8]| {
            let mut bytes = u32::try_from(frame.len()).unwrap().to_le_bytes().to_vec();
            bytes.extend_from_slice(frame);
            let mut sent = 0;
            loop {
                if let Next::Frame(range) = reader.next().unwrap() {
                    assert_eq!(reader.payload(range), frame);
                    return;
                }
                let room = reader.room().unwrap();
                let n = room.len().min(bytes.len() - sent);
                room[..n].copy_from_slice(&bytes[sent..sent + n]);
                let len = room.len();
                reader.filled(len, n);
                sent += n;
            }
        };
        feed(&mut reader, &vec![7u8; 1 << 20]);
        assert!(budget.held(Use::Sessions) >= 1 << 20);
        feed(&mut reader, &[1, 2, 3, 4]);
        feed(&mut reader, &[5, 6, 7, 8]);
        let _ = reader.room().unwrap();
        let allocated = reader.buf.capacity() as u64;
        assert!(allocated < 1 << 20, "{allocated} kept after the spike");
        assert!(
            allocated <= budget.held(Use::Sessions),
            "{allocated} uncharged"
        );
        assert!(budget.held(Use::Sessions) < 1 << 20);
    }

    /// V2 P1 #6 (T-T1.3.1): a 1 MiB answer sent, then a small one. Expect every byte the writer
    /// holds charged to `Use::Sessions`, and the spike given back once its answers have left.
    #[test]
    fn a_writer_gives_back_a_spike_once_its_answers_leave() {
        let fed = crate::memory::tests::Fed::new(Some(1 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let mut writer = FrameWriter::new(Arc::clone(&budget));
        for text in ["x".repeat(1 << 20), String::new()] {
            let at = writer.len();
            writer
                .push(&SqlAnswer::Tables(vec![Table {
                    columns: vec!["v".to_owned()],
                    rows: vec![vec![Value::Text(text)]],
                    affected: 0,
                    last_insert_rowid: 0,
                }]))
                .unwrap();
            writer.answered(at, None);
            let ready = writer.ready(DurableFence::MAX);
            writer.sent(ready);
        }
        let allocated = writer.buf.capacity() as u64;
        assert!(
            allocated <= budget.held(Use::Sessions),
            "{allocated} uncharged"
        );
        assert!(
            allocated < 1 << 20,
            "{allocated} still held after the spike"
        );
    }

    /// A `Tables` answer of one blob of `n` bytes.
    fn blob_answer(n: usize) -> SqlAnswer {
        SqlAnswer::Tables(vec![Table {
            columns: vec!["v".to_owned()],
            rows: vec![vec![Value::Blob(vec![7; n])]],
            affected: 0,
            last_insert_rowid: 0,
        }])
    }

    /// REV-SQLITE-W3B-R3 P1 #1 (T-T1.3.1, CLAUDE.md §3): a writer holding a read's answer, its
    /// budget's `Use::Sessions` room then all taken; a second answer pushed (refused for the
    /// budget), then a request's refusal and a committed write's `UnknownOutcome`. Expect the
    /// read's answer kept as it was with both refusals behind it, in order, and the writer full,
    /// so its connection sends them before it runs more: no request left unanswered.
    #[test]
    fn refusals_go_behind_held_answers_with_no_room_left() {
        // A test input: a machine whose limit reads 1 MiB, nothing resident yet.
        let fed = crate::memory::tests::Fed::new(Some(1 << 20), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let mut writer = FrameWriter::new(Arc::clone(&budget));
        let at = writer.len();
        writer.push(&SqlAnswer::Agreed(4)).unwrap();
        writer.answered(at, None);
        let kept = writer.bytes().to_vec();
        let room = budget.room(Use::Sessions).unwrap() - budget.held(Use::Sessions);
        budget.hold(Use::Sessions, room).unwrap();
        assert!(writer.push(&blob_answer(1 << 10)).is_err());
        assert_eq!(writer.bytes(), kept.as_slice());
        let refused = Refusal::TooLarge {
            what: "a SQL answer".to_owned(),
            size: 1 << 21,
            limit: 1 << 20,
        };
        writer.push_refusal(refused).unwrap();
        writer.push_refusal(Refusal::UnknownOutcome).unwrap();
        assert!(writer.full());
        assert_eq!(&writer.bytes()[..kept.len()], kept.as_slice());
        let mut answers = Vec::new();
        let mut rest = writer.bytes();
        while rest.len() >= 4 {
            let len = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
            answers.push(postcard::from_bytes::<SqlAnswer>(&rest[4..4 + len]).unwrap());
            rest = &rest[4 + len..];
        }
        assert!(
            matches!(
                answers.as_slice(),
                [
                    SqlAnswer::Agreed(4),
                    SqlAnswer::Refused(Refusal::TooLarge { .. }),
                    SqlAnswer::Refused(Refusal::UnknownOutcome)
                ]
            ),
            "{answers:?}"
        );
        let ready = writer.ready(DurableFence::MAX);
        assert_eq!(ready, writer.len());
        writer.sent(ready);
        assert!(!writer.full());
        budget.give(Use::Sessions, room);
    }

    /// R2 P0 #1 (T-T1.3.1, CLAUDE.md §2): under a 1.5 MiB `Use::Sessions` room, a 1.4 MiB answer
    /// sent, then a reader holding 600 KiB of a frame while a second 1.4 MiB answer is asked.
    /// Expect the second refused typed or held within the room, never a byte allocated before it
    /// is charged, and once every answer has left the writer not full: an empty writer that
    /// stayed full would spin its connection's task on its shard, never awaiting.
    #[test]
    fn an_empty_writer_is_never_full_and_holds_nothing_uncharged() {
        // A test input: a machine whose limit reads 1.5 MiB, nothing resident yet.
        let limit: u64 = 3 << 19;
        let fed = crate::memory::tests::Fed::new(Some(limit), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let big = 1400 << 10;
        let mut writer = FrameWriter::new(Arc::clone(&budget));
        let at = writer.len();
        writer.push(&blob_answer(big)).unwrap();
        writer.answered(at, None);
        let ready = writer.ready(DurableFence::MAX);
        writer.sent(ready);

        let mut reader = FrameReader::new(amphora_api::REQUEST_MAX, Arc::clone(&budget));
        let room = reader.room().unwrap();
        let len = room.len();
        room[..LENGTH_BYTES].copy_from_slice(&(600u32 << 10).to_le_bytes());
        reader.filled(len, LENGTH_BYTES);
        assert!(matches!(reader.next(), Ok(Next::More)));
        let room = reader.room().unwrap();
        let len = room.len();
        reader.filled(len, 500 << 10);

        let at = writer.len();
        match writer.push(&blob_answer(big)) {
            Ok(_) => writer.answered(at, None),
            Err(refusal) => {
                assert!(matches!(refusal, Refusal::TooLarge { .. }), "{refusal:?}");
                assert_eq!(writer.len(), at, "a refused answer leaves no bytes");
            }
        }
        let ready = writer.ready(DurableFence::MAX);
        if ready > 0 {
            writer.sent(ready);
        }
        assert_eq!(writer.len(), 0);
        assert!(
            !writer.full(),
            "an empty writer is full: its connection would spin"
        );
        let allocated = writer.buf.capacity() as u64;
        assert!(allocated <= writer.held.bytes, "{allocated} uncharged");
        assert!(budget.held(Use::Sessions) <= limit);
    }

    /// R2 P2 #4 (T-T1.3.1, CLAUDE.md §2): a pipeline's whole reads doubled the reader's room to
    /// 1 MiB, with 2 bytes of the next frame's length held, when the budget's room fell to
    /// 64 KiB. Expect the room the frame needs still offered (the speculative burst given up
    /// first, never the frame), and the 4-byte frame read whole.
    #[test]
    fn a_small_frame_is_read_when_the_budget_covers_it_but_not_the_burst() {
        // A test input: a machine whose limit reads 4 MiB, nothing resident yet.
        let limit: u64 = 4 << 20;
        let fed = crate::memory::tests::Fed::new(Some(limit), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let mut reader = FrameReader::new(amphora_api::REQUEST_MAX, Arc::clone(&budget));
        let frame = [4u8, 0, 0, 0, 1, 2, 3, 4];
        let room = reader.room().unwrap();
        let len = room.len();
        room[..2].copy_from_slice(&frame[..2]);
        reader.filled(len, 2);
        assert!(matches!(reader.next(), Ok(Next::More)));
        reader.burst = 1 << 20;
        let others = limit - (64 << 10);
        budget.hold(Use::Queues, others).unwrap();

        let mut rest = &frame[2..];
        let payload = loop {
            let room = reader.room();
            assert!(room.is_ok(), "{:?}", room.err());
            let room = room.unwrap();
            let n = room.len().min(rest.len());
            room[..n].copy_from_slice(&rest[..n]);
            let len = room.len();
            reader.filled(len, n);
            rest = &rest[n..];
            if let Next::Frame(range) = reader.next().unwrap() {
                break reader.payload(range).to_vec();
            }
            assert!(!rest.is_empty(), "the frame was not read whole");
        };
        assert_eq!(payload, &frame[4..]);
        assert!(reader.buf.capacity() as u64 <= reader.held.bytes);
        budget.give(Use::Queues, others);
    }

    /// V2 P1 #4 (T-T1.3.1): one-column `NULL` rows, encoded until the writer refuses one. Expect
    /// the refusal `TooLarge` within `ROWS_MAX` rows, and the table of every row it took decoded
    /// whole by a client's own bounded decoder (`transport::bounded::rows`): a client never meets
    /// an answer its decoder refuses.
    #[test]
    fn rows_are_refused_before_a_clients_decoder_would_refuse_them() {
        // A test input: a machine whose limit reads 4 GiB (every byte is charged before it is
        // allocated, so the limit must be readable), nothing resident yet.
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let row = [Native::Null];
        let mut writer = FrameWriter::new(Arc::clone(&budget));
        let mut table = writer.begin_table().unwrap();
        let mut taken = 0usize;
        let refusal = loop {
            match table.encode_row(1, || row.iter()) {
                Ok(()) => taken += 1,
                Err(refusal) => break refusal,
            }
            assert!(taken <= ROWS_MAX);
        };
        assert!(matches!(refusal, Refusal::TooLarge { .. }), "{refusal:?}");
        drop(table);
        assert_eq!(writer.len(), 0, "a table not ended leaves no bytes");

        let mut whole = FrameWriter::new(budget);
        let mut table = whole.begin_table().unwrap();
        for _ in 0..taken {
            table.encode_row(1, || row.iter()).unwrap();
        }
        let encoded_v = encode_columns(&["v"]);
        assert!(table.end_encoded(&encoded_v, 0, 0).unwrap());
        let SqlAnswer::Tables(tables) = postcard::from_bytes::<SqlAnswer>(&whole.bytes()[4..])
            .expect("a client decodes every row the writer took")
        else {
            panic!("not a table");
        };
        assert_eq!(tables[0].rows.len(), taken);
    }

    /// W2-5 (T-T1.3.1): a `PointFrame` streamed from borrowed `ValueRef`s behind pre-encoded
    /// columns produces the exact bytes postcard encodes, for both a matched 5-type row and a
    /// 0-row miss.
    #[test]
    fn a_point_frame_encoded_from_value_refs_matches_postcard_for_row_and_miss() {
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let cols = ["a", "b", "c", "d", "e"];
        let encoded_cols = encode_columns(&cols);
        let natives = [
            Native::Null,
            Native::from_i64(-5),
            Native::from_f64(1.5),
            Native::from_text("hello-λ"),
            Native::from_slice(&[0, 1, 255]).unwrap(),
        ];

        let mut writer = FrameWriter::new(Arc::clone(&budget));
        let mut frame = writer.begin_point_table(&encoded_cols, cols.len()).unwrap();
        for (idx, val) in natives.iter().enumerate() {
            frame.push_column(idx, val.as_ref()).unwrap();
        }
        assert!(frame.finish(true).unwrap());

        let expected_hit = postcard::to_allocvec(&SqlAnswer::Tables(vec![Table {
            columns: cols.map(String::from).to_vec(),
            rows: vec![vec![
                Value::Null,
                Value::Integer(-5),
                Value::Real(1.5),
                Value::Text("hello-λ".into()),
                Value::Blob(vec![0, 1, 255]),
            ]],
            affected: 0,
            last_insert_rowid: 0,
        }]))
        .unwrap();
        let bytes = writer.bytes();
        assert_eq!(
            u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize,
            expected_hit.len()
        );
        assert_eq!(&bytes[4..], expected_hit.as_slice());

        let mut miss_writer = FrameWriter::new(budget);
        let miss_frame = miss_writer
            .begin_point_table(&encoded_cols, cols.len())
            .unwrap();
        assert!(miss_frame.finish(false).unwrap());
        let expected_miss = postcard::to_allocvec(&SqlAnswer::Tables(vec![Table {
            columns: cols.map(String::from).to_vec(),
            rows: vec![],
            affected: 0,
            last_insert_rowid: 0,
        }]))
        .unwrap();
        let miss_bytes = miss_writer.bytes();
        assert_eq!(
            u32::from_le_bytes(miss_bytes[..4].try_into().unwrap()) as usize,
            expected_miss.len()
        );
        assert_eq!(&miss_bytes[4..], expected_miss.as_slice());
    }

    /// W2C (`T-T1.3.1`, `AC-MB.1.2`): `decode_prepared_exec` matches `postcard::from_bytes` across
    /// all 5 `Value` variants, reuses the caller's `Vec<Value>` with 0 reallocations across a
    /// 64-frame burst, returns `None` for non-exec variants, and drops capacity to 0 on error or
    /// `TX_MAX` overflow.
    #[test]
    fn decode_prepared_exec_matches_postcard_reuses_buffer_and_enforces_tx_max() {
        use crate::serve::SqlRequest;

        let cases = [
            (
                PreparedExec::Read(7),
                SqlRequest::ExecRead {
                    id: 7,
                    params: vec![
                        Value::Null,
                        Value::Integer(-42),
                        Value::Real(2.5),
                        Value::Text("abc-λ".into()),
                        Value::Blob(vec![0, 1, 255]),
                    ],
                },
            ),
            (
                PreparedExec::Write(99),
                SqlRequest::ExecWrite {
                    id: 99,
                    params: vec![Value::Integer(1), Value::Text("row".into())],
                },
            ),
            (
                PreparedExec::Read(0),
                SqlRequest::ExecRead {
                    id: 0,
                    params: vec![],
                },
            ),
        ];
        let mut scratch = Vec::new();
        for (want_exec, req) in cases {
            let encoded = postcard::to_allocvec(&req).unwrap();
            let got = decode_prepared_exec(&encoded, &mut scratch)
                .expect("ExecRead/ExecWrite handled")
                .unwrap();
            assert_eq!(got, want_exec);
            let want_params = match req {
                SqlRequest::ExecRead { params, .. } | SqlRequest::ExecWrite { params, .. } => {
                    params
                }
                _ => panic!("expected ExecRead or ExecWrite"),
            };
            assert_eq!(scratch, want_params);
        }

        // Warm 64-frame ExecRead reuse: pointer and capacity stay invariant (0 reallocs).
        let first_frame = postcard::to_allocvec(&SqlRequest::ExecRead {
            id: 3,
            params: vec![Value::Integer(1)],
        })
        .unwrap();
        assert_eq!(
            decode_prepared_exec(&first_frame, &mut scratch)
                .unwrap()
                .unwrap(),
            PreparedExec::Read(3)
        );
        let ptr_before = scratch.as_ptr();
        let cap_before = scratch.capacity();
        for k in 2..=64i64 {
            let frame = postcard::to_allocvec(&SqlRequest::ExecRead {
                id: 3,
                params: vec![Value::Integer(k)],
            })
            .unwrap();
            assert_eq!(
                decode_prepared_exec(&frame, &mut scratch).unwrap().unwrap(),
                PreparedExec::Read(3)
            );
            assert_eq!(scratch, [Value::Integer(k)]);
            assert_eq!(scratch.as_ptr(), ptr_before, "frame {k}: no realloc");
            assert_eq!(scratch.capacity(), cap_before, "frame {k}: cap stable");
        }

        // Non-exec variants return None.
        for other in [
            SqlRequest::Hello {
                oldest: 1,
                newest: 4,
            },
            SqlRequest::ClosePrepared { id: 1 },
            SqlRequest::Prepare {
                sql: "SELECT 1".into(),
            },
        ] {
            let encoded = postcard::to_allocvec(&other).unwrap();
            assert!(decode_prepared_exec(&encoded, &mut scratch).is_none());
        }

        // TX_MAX + 1 elements rejected and scratch capacity dropped to 0.
        let mut over = vec![EXEC_READ_TAG, 0];
        varint(&mut over, u64::try_from(amphora_api::TX_MAX + 1).unwrap());
        over.extend(std::iter::repeat_n(0u8, amphora_api::TX_MAX + 1));
        assert!(decode_prepared_exec(&over, &mut scratch).unwrap().is_err());
        assert_eq!(scratch.capacity(), 0);
    }

    /// W2C (`T-T1.3.1`): `FrameWriter::push_empty_table` matches postcard's encoding of a single
    /// empty-columns/empty-rows `SqlAnswer::Tables` across edge `affected` and `last_insert_rowid`
    /// values.
    #[test]
    fn push_empty_table_matches_postcard_across_bounds() {
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        for (affected, rowid) in [
            (0u64, 0i64),
            (1, 42),
            (12345, -99),
            (u64::MAX, i64::MIN),
            (7, i64::MAX),
        ] {
            let mut writer = FrameWriter::new(Arc::clone(&budget));
            writer.push_empty_table(affected, rowid).unwrap();
            let expected = postcard::to_allocvec(&SqlAnswer::Tables(vec![Table {
                columns: vec![],
                rows: vec![],
                affected,
                last_insert_rowid: rowid,
            }]))
            .unwrap();
            let bytes = writer.bytes();
            assert_eq!(
                u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize,
                expected.len()
            );
            assert_eq!(&bytes[4..], expected.as_slice());
        }
    }

    /// W2C (`AC-MB.1.1`, `T-T1.3.1`): fixed-size 64-frame pipelines grow `FrameReader` to read all
    /// 64 frames in one `room()` call without getting trapped at 1 frame per read or oscillating
    /// buffer capacity between `B` and `2*B`.
    #[test]
    fn a_reader_reaches_steady_single_read_on_fixed_size_pipelines_without_oscillating() {
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let mut reader = FrameReader::new(amphora_api::REQUEST_MAX, Arc::clone(&budget));

        let mut burst = Vec::new();
        for k in 0..64u8 {
            let payload = [k; 8];
            burst.extend_from_slice(&8u32.to_le_bytes());
            burst.extend_from_slice(&payload);
        }

        let feed_burst = |reader: &mut FrameReader| -> usize {
            let mut off = 0usize;
            let mut reads = 0usize;
            let mut frames = 0usize;
            while frames < 64 {
                while let Next::Frame(_) = reader.next().unwrap() {
                    frames += 1;
                }
                if frames == 64 {
                    break;
                }
                let room = reader.room().unwrap();
                let room_len = room.len();
                let n = room_len.min(burst.len() - off);
                room[..n].copy_from_slice(&burst[off..off + n]);
                reader.filled(room_len, n);
                off += n;
                reads += 1;
            }
            reads
        };

        // Warmup bursts settle `Peaks` to `burst.len() + 1` (and allocate that settled capacity on
        // the third burst's `room()` call).
        assert!(feed_burst(&mut reader) >= 1);
        assert!(feed_burst(&mut reader) >= 1);
        assert_eq!(feed_burst(&mut reader), 1);
        let cap_settled = reader.buf.capacity();
        for round in 0..4 {
            assert_eq!(
                feed_burst(&mut reader),
                1,
                "round {round}: steady fixed-size pipeline must arrive in 1 read"
            );
            assert_eq!(
                reader.buf.capacity(),
                cap_settled,
                "round {round}: capacity must not oscillate"
            );
        }
    }
}
