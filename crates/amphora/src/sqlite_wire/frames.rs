use std::ops::Range;

use amphora_api::Refusal;
use serde::Serialize;

/// The `Q` wire's frame: a little-endian `u32` length, then that many postcard bytes.
const LENGTH_BYTES: usize = std::mem::size_of::<u32>();

/// A connection's received bytes, cut into frames (sans-IO: the shell reads into [`Self::room`]).
/// The buffer grows to the largest frame the connection has sent, so a request of that size or
/// less, or a burst of them, arrives in one read; no frame may pass `max`.
pub(crate) struct FrameReader {
    buf: Vec<u8>,
    taken: usize,
    wanted: usize,
    largest: usize,
    max: usize,
}

/// What the buffered bytes hold.
pub(crate) enum Next {
    /// A whole frame's payload, at this range of [`FrameReader::payload`]'s buffer.
    Frame(Range<usize>),
    /// Part of a frame at most: read more into [`FrameReader::room`].
    More,
}

impl FrameReader {
    pub(crate) fn new(max: usize) -> Self {
        Self {
            buf: Vec::new(),
            taken: 0,
            wanted: LENGTH_BYTES,
            largest: LENGTH_BYTES,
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
        self.largest = self.largest.max(whole);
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

    /// Room to read into: the frame being read whole, or the largest frame seen so far, whichever
    /// is larger. Frames already taken are dropped first. Call [`Self::filled`] with what was read.
    pub(crate) fn room(&mut self) -> &mut [u8] {
        self.buf.drain(..self.taken.min(self.buf.len()));
        self.taken = 0;
        let held = self.buf.len();
        let target = self.wanted.max(self.largest).max(held.saturating_add(1));
        self.buf.resize(target, 0);
        self.buf.get_mut(held..).unwrap_or_default()
    }

    /// `read` bytes of [`Self::room`] were filled.
    pub(crate) fn filled(&mut self, room: usize, read: usize) {
        let held = self.buf.len().saturating_sub(room);
        self.buf.truncate(held.saturating_add(read));
    }
}

/// One answer's frames, encoded into one reused buffer so they leave in one write.
pub(crate) struct FrameWriter {
    buf: Vec<u8>,
}

impl FrameWriter {
    pub(crate) fn new() -> Self {
        Self { buf: Vec::new() }
    }

    /// Empties the buffer for the next answer, keeping its capacity.
    pub(crate) fn clear(&mut self) {
        self.buf.clear();
    }

    /// Appends `value` as one frame: the payload's length.
    pub(crate) fn push<T: Serialize>(&mut self, value: &T) -> Result<usize, Refusal> {
        let at = self.buf.len();
        self.buf.extend_from_slice(&[0u8; LENGTH_BYTES]);
        let buf = std::mem::take(&mut self.buf);
        self.buf = postcard::to_extend(value, buf)
            .map_err(|e| amphora_api::invalid("SQL answer", &e.to_string()))?;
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
}
