use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use amphora_api::Refusal;
use serde::Serialize;

use crate::memory::{Budget, Use};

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

    /// Whether bytes of an unfinished frame are buffered.
    pub(crate) fn holds_partial(&self) -> bool {
        self.buf.len() > self.taken
    }

    /// Room to read into: the frame being read whole, or the burst's room, whichever is larger.
    /// Frames already taken are dropped first. Growth is charged to `Use::Sessions` before it is
    /// allocated: past the budget's room, refused typed, nothing allocated. Call [`Self::filled`]
    /// with what was read.
    pub(crate) fn room(&mut self) -> Result<&mut [u8], Refusal> {
        self.buf.drain(..self.taken.min(self.buf.len()));
        self.taken = 0;
        let held = self.buf.len();
        if held == 0 {
            let keep = self.peaks.settle();
            self.burst = keep.max(LENGTH_BYTES).min(self.max.max(LENGTH_BYTES));
            self.buf.shrink_to(keep);
            self.held.cover(self.buf.capacity())?;
        }
        let target = self.wanted.max(self.burst).max(held.saturating_add(1));
        self.peaks.saw(target);
        if target > self.buf.capacity() {
            self.held.cover(target)?;
            self.buf.reserve_exact(target.saturating_sub(held));
            self.held.cover(self.buf.capacity())?;
        }
        self.buf.resize(target, 0);
        Ok(self.buf.get_mut(held..).unwrap_or_default())
    }

    /// `read` bytes of [`Self::room`] were filled.
    pub(crate) fn filled(&mut self, room: usize, read: usize) {
        let held = self.buf.len().saturating_sub(room);
        self.buf.truncate(held.saturating_add(read));
        if read == room {
            self.burst = self.burst.max(room.saturating_mul(2)).min(self.max);
        }
    }
}

/// A connection's answers, encoded in the order asked into one reused buffer, so every answer
/// that may go leaves in one write. An answer that waits on a commit's durability (a write's, or
/// a read's that may show an undurable commit) is fenced: it and every answer after it stay
/// unsent until the commit is durable, so no answer is sent before one asked earlier. The bytes
/// allocated are charged to the process's `Use::Sessions` budget; past its room the writer is
/// [`Self::full`] and its connection runs no more requests until answers leave. Once every answer
/// has left, the buffer keeps only what the last two bursts of answers needed ([`Peaks`]).
pub(crate) struct FrameWriter {
    buf: Vec<u8>,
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
    ts: u64,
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
/// take once decoded (`crate::sql::row_bytes`, as `transport::bounded::rows` counts them).
pub(crate) struct TableFrame {
    at: usize,
    rows_at: usize,
    rows: u64,
    decoded: usize,
}

impl FrameWriter {
    pub(crate) fn new(budget: Arc<Budget>) -> Self {
        Self {
            buf: Vec::new(),
            fences: VecDeque::new(),
            peaks: Peaks::default(),
            held: Held { budget, bytes: 0 },
            full: false,
        }
    }

    /// Charges the bytes allocated now: past the budget's room the writer is [`Self::full`].
    fn charge(&mut self) {
        self.peaks.saw(self.buf.len());
        self.full = self.held.cover(self.buf.capacity()).is_err();
    }

    /// Appends `value` as one frame: the payload's length.
    pub(crate) fn push<T: Serialize>(&mut self, value: &T) -> Result<usize, Refusal> {
        let at = self.buf.len();
        self.buf.extend_from_slice(&[0u8; LENGTH_BYTES]);
        let buf = std::mem::take(&mut self.buf);
        self.buf = postcard::to_extend(value, buf)
            .map_err(|e| amphora_api::invalid("SQL answer", &e.to_string()))?;
        self.seal(at)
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

    /// Records the answer encoded from byte `at` on, fenced on commit `fence`'s durability if it
    /// waits on one, and charges the bytes now held.
    pub(crate) fn answered(&mut self, at: usize, fence: Option<u64>) {
        match (fence, self.fences.back_mut()) {
            (Some(ts), _) => self.fences.push_back(Fence { at, ts, answers: 1 }),
            (None, Some(last)) => last.answers = last.answers.saturating_add(1),
            (None, None) => {}
        }
        self.charge();
    }

    /// Whether the answers held fill the budget's room: the connection runs no more requests
    /// until some leave.
    pub(crate) fn full(&self) -> bool {
        self.full
    }

    /// The bytes that may be sent now that commits through `durable` are durable: every answer
    /// before the first that waits on a later commit.
    pub(crate) fn ready(&mut self, durable: u64) -> usize {
        while self.fences.front().is_some_and(|fence| fence.ts <= durable) {
            let _ = self.fences.pop_front();
        }
        self.fences.front().map_or(self.buf.len(), |fence| fence.at)
    }

    /// The commit the first answer held back waits on.
    pub(crate) fn waiting_on(&self) -> Option<u64> {
        self.fences.front().map(|fence| fence.ts)
    }

    /// The first `sent` bytes ([`Self::ready`]'s) left on the connection.
    pub(crate) fn sent(&mut self, sent: usize) {
        if sent >= self.buf.len() {
            self.buf.clear();
            self.fences.clear();
            let keep = self.peaks.settle();
            self.buf.shrink_to(keep);
        } else {
            self.buf.drain(..sent);
            for fence in &mut self.fences {
                fence.at = fence.at.saturating_sub(sent);
            }
        }
        self.charge();
    }

    /// Every answer held back, its commit's durability refused: replaced by `refused`, one for
    /// each, so nothing undurable is acknowledged and every request is still answered in order.
    pub(crate) fn refuse_held<T: Serialize>(&mut self, refused: &T) -> Result<(), Refusal> {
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
            self.push(refused)?;
        }
        self.charge();
        Ok(())
    }

    /// Drops every frame from byte `at` on (a frame [`Self::push`] made that must not be sent).
    pub(crate) fn truncate(&mut self, at: usize) {
        self.buf.truncate(at);
    }

    pub(crate) fn len(&self) -> usize {
        self.buf.len()
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.buf
    }

    /// Begins a `Tables` answer of one table whose rows come straight from the engine.
    pub(crate) fn begin_table(&mut self) -> TableFrame {
        let at = self.buf.len();
        self.buf.extend_from_slice(&[0u8; LENGTH_BYTES]);
        varint(&mut self.buf, TABLES);
        varint(&mut self.buf, 1);
        TableFrame {
            at,
            rows_at: self.buf.len(),
            rows: 0,
            decoded: 0,
        }
    }

    /// One row of `table`, its values encoded as `amphora_api::Value`s: past the API's result
    /// bound, on the wire or once decoded, or past the rows a decoder takes, TooLarge (the caller
    /// answers the table another way).
    pub(crate) fn row<'v>(
        &mut self,
        table: &mut TableFrame,
        count: usize,
        values: impl Iterator<Item = &'v amphora_engine::Value>,
    ) -> Result<(), Refusal> {
        table.rows = table.rows.saturating_add(1);
        amphora_api::bound(
            "a SQL answer's rows",
            usize::try_from(table.rows).unwrap_or(usize::MAX),
            ROWS_MAX,
        )?;
        varint(&mut self.buf, u64::try_from(count).unwrap_or(u64::MAX));
        let mut decoded = std::mem::size_of::<Vec<amphora_api::Value>>();
        for value in values {
            decoded = decoded
                .saturating_add(std::mem::size_of::<amphora_api::Value>())
                .saturating_add(payload(value));
            encode_value(&mut self.buf, value);
        }
        table.decoded = table.decoded.saturating_add(decoded);
        amphora_api::bound("a SQL answer", table.decoded, amphora_api::RESULT_MAX)?;
        let size = self.buf.len().saturating_sub(table.at);
        amphora_api::bound("a SQL answer", size, amphora_api::RESULT_MAX)
    }

    /// Ends `table`: its columns' names put before its rows, then what SQLite counts after it.
    pub(crate) fn end_table<S: AsRef<str>>(
        &mut self,
        table: TableFrame,
        columns: impl ExactSizeIterator<Item = S>,
        affected: u64,
        last_insert_rowid: i64,
    ) -> Result<(), Refusal> {
        let rows_end = self.buf.len();
        varint(
            &mut self.buf,
            u64::try_from(columns.len()).unwrap_or(u64::MAX),
        );
        for name in columns {
            let name = name.as_ref().as_bytes();
            varint(&mut self.buf, u64::try_from(name.len()).unwrap_or(u64::MAX));
            self.buf.extend_from_slice(name);
        }
        varint(&mut self.buf, table.rows);
        let prefix = self.buf.len().saturating_sub(rows_end);
        if let Some(moved) = self.buf.get_mut(table.rows_at..) {
            moved.rotate_right(prefix);
        }
        varint(&mut self.buf, affected);
        varint(&mut self.buf, zigzag(last_insert_rowid));
        let size = self.seal(table.at)?;
        amphora_api::bound("a SQL answer", size, amphora_api::RESULT_MAX)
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
        let fed = crate::memory::tests::Fed::new(None, None);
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
        let mut table = writer.begin_table();
        for row in &natives {
            writer.row(&mut table, row.len(), row.iter()).unwrap();
        }
        writer
            .end_table(table, ["a", "b", "c", "d", "e"].iter(), 3, -9)
            .unwrap();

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
        let fed = crate::memory::tests::Fed::new(None, None);
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let mut writer = FrameWriter::new(budget);
        let first = writer.len();
        writer.push(&SqlAnswer::Closed).unwrap();
        writer.answered(first, None);
        let second = writer.len();
        writer.push(&SqlAnswer::Agreed(4)).unwrap();
        writer.answered(second, Some(7));
        let third = writer.len();
        writer.push(&SqlAnswer::Closed).unwrap();
        writer.answered(third, None);

        assert_eq!(writer.ready(6), second);
        assert_eq!(writer.waiting_on(), Some(7));
        assert_eq!(writer.ready(7), writer.len());
        assert_eq!(writer.waiting_on(), None);

        let mut held = FrameWriter::new(Arc::clone(&writer.held.budget));
        let first = held.len();
        held.push(&SqlAnswer::Closed).unwrap();
        held.answered(first, None);
        let second = held.len();
        held.push(&SqlAnswer::Agreed(4)).unwrap();
        held.answered(second, Some(9));
        let third = held.len();
        held.push(&SqlAnswer::Closed).unwrap();
        held.answered(third, None);
        held.refuse_held(&SqlAnswer::Refused(Refusal::UnknownOutcome))
            .unwrap();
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
        assert_eq!(held.ready(u64::MAX), held.len());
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
            let ready = writer.ready(u64::MAX);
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

    /// V2 P1 #4 (T-T1.3.1): one-column `NULL` rows, encoded until the writer refuses one. Expect
    /// the refusal `TooLarge` within `ROWS_MAX` rows, and the table of every row it took decoded
    /// whole by a client's own bounded decoder (`transport::bounded::rows`): a client never meets
    /// an answer its decoder refuses.
    #[test]
    fn rows_are_refused_before_a_clients_decoder_would_refuse_them() {
        let fed = crate::memory::tests::Fed::new(None, None);
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let row = [Native::Null];
        let mut writer = FrameWriter::new(Arc::clone(&budget));
        let mut table = writer.begin_table();
        let mut taken = 0usize;
        let refusal = loop {
            match writer.row(&mut table, 1, row.iter()) {
                Ok(()) => taken += 1,
                Err(refusal) => break refusal,
            }
            assert!(taken <= ROWS_MAX);
        };
        assert!(matches!(refusal, Refusal::TooLarge { .. }), "{refusal:?}");

        let mut whole = FrameWriter::new(budget);
        let mut table = whole.begin_table();
        for _ in 0..taken {
            whole.row(&mut table, 1, row.iter()).unwrap();
        }
        whole.end_table(table, ["v"].iter(), 0, 0).unwrap();
        let SqlAnswer::Tables(tables) = postcard::from_bytes::<SqlAnswer>(&whole.bytes()[4..])
            .expect("a client decodes every row the writer took")
        else {
            panic!("not a table");
        };
        assert_eq!(tables[0].rows.len(), taken);
    }
}
