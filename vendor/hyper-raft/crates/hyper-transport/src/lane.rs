//! Replication lanes (node.md §3.2; mantle note 32 T37, T38).
//!
//! Replication messages from one shard to one peer travel on one long-lived stream, so their order
//! is kept and the stream count does not grow with ranges. A lane is a unidirectional stream that
//! opens with its identifier and then carries frames, each a prefix and its bytes ([`crate::frame`];
//! a frame is a message with no body). A lane's queue is as wide as the core's window (T37): a core
//! that keeps its own window never finds its lane full, and one that does not is refused, typed.
//! A lane is always read: a frame whose class bound or budget cannot take it is skipped and
//! counted, as the replica already refuses what it cannot hold, so one full range never stalls the
//! stream for its shard.

use std::collections::VecDeque;
use std::time::Instant;

use hyper_quic::StreamId;

use crate::frame::{PREFIX_BYTES, Prefix};
use crate::{LaneId, Refusal, Reservation};

/// A lane's opening: its identifier and that identifier's CRC-32C, big-endian.
pub(crate) const OPENER_BYTES: usize = 8;

/// The most bytes a stream id takes in a note: a QUIC variable-length integer's longest encoding,
/// 8 bytes for its 62 usable bits (RFC 9000 §16, Table 4).
pub(crate) const VARINT_MOST: usize = 8;

/// The opening of lane `lane`.
pub(crate) fn opener(lane: LaneId) -> [u8; OPENER_BYTES] {
    let id = lane.to_be_bytes();
    let sum = crate::crc::crc32c(&id).to_be_bytes();
    let [a, b, c, d] = id;
    let [e, f, g, h] = sum;
    [a, b, c, d, e, f, g, h]
}

/// The lane an opening names, if it verifies.
pub(crate) fn opened(bytes: [u8; OPENER_BYTES]) -> Result<LaneId, Refusal> {
    let [a, b, c, d, e, f, g, h] = bytes;
    let id = [a, b, c, d];
    if crate::crc::crc32c(&id).to_be_bytes() != [e, f, g, h] {
        return Err(Refusal::Corrupt);
    }
    Ok(LaneId::from_be_bytes(id))
}

/// A lane to a peer.
#[derive(Debug)]
pub(crate) struct LaneOut {
    pub(crate) lane: LaneId,
    pub(crate) stream: Option<StreamId>,
    pub(crate) opener_written: usize,
    /// Frames waiting, each its prefix and bytes, with the rank of its class.
    pub(crate) queue: VecDeque<(u8, Reservation)>,
    /// What of the front frame was written.
    pub(crate) written: usize,
    /// The tightest queue limit at which a frame was refused since the lane last had room: once
    /// the queue drops below it, the endpoint says so ([`crate::Event::LaneRoom`]).
    pub(crate) refused_limit: Option<usize>,
    /// A [`crate::Event::LaneRoom`] of this lane waits to be polled: another says nothing more.
    pub(crate) room_waiting: bool,
}

impl LaneOut {
    pub(crate) fn new(lane: LaneId, window: usize) -> Self {
        Self {
            lane,
            stream: None,
            opener_written: 0,
            queue: VecDeque::with_capacity(window),
            written: 0,
            refused_limit: None,
            room_waiting: false,
        }
    }
}

/// The notes this side sends a peer on a connection ([`crate::NOTES_LANE`]): at most one a beat,
/// each the stream ids of the exchanges it serves whose owners said since the last that their work
/// advanced ([`crate::Endpoint::working`]).
#[derive(Debug, Default)]
pub(crate) struct NotesOut {
    pub(crate) stream: Option<StreamId>,
    pub(crate) opener_written: usize,
    /// The note being written, and how much of it was: a note is made only once the last is
    /// written whole, so a variable-length integer is never cut.
    pub(crate) note: Vec<u8>,
    pub(crate) written: usize,
    /// When the last note was made: the next waits a beat from it.
    pub(crate) made: Option<Instant>,
    /// An owner vouched for an exchange since the last note was made.
    pub(crate) pending: bool,
}

/// Where a lane from a peer stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reading {
    /// The opening is arriving.
    Opener,
    /// A frame's prefix is arriving.
    Prefix,
    /// A frame's bytes are arriving into a reservation.
    Frame,
    /// A frame's bytes are being skipped.
    Skipping,
    /// A lossless frame's prefix is read and its bytes wait for the budget to hold them
    /// ([`crate::Classes::lossless`]): the lane is not read until they can be.
    Reserving,
    /// The peer's notes ([`crate::NOTES_LANE`]): each the id of a stream it serves, a QUIC variable-
    /// length integer, accumulated in the lane's prefix until whole.
    Notes,
}

/// A lane from a peer.
#[derive(Debug)]
pub(crate) struct LaneIn {
    pub(crate) stream: StreamId,
    pub(crate) lane: LaneId,
    pub(crate) state: Reading,
    pub(crate) opener: [u8; OPENER_BYTES],
    pub(crate) prefix: [u8; PREFIX_BYTES],
    pub(crate) filled: usize,
    pub(crate) decoded: Option<Prefix>,
    /// The frame's kind code.
    pub(crate) kind: u16,
    pub(crate) frame: Option<Reservation>,
    /// The frame's bytes still to arrive.
    pub(crate) left: u64,
    /// The rank of the frame's class; a skipped frame's counts as the most urgent's.
    pub(crate) rank: u8,
    /// Its frames waiting for the owner: at most the core's window.
    pub(crate) queued: usize,
    /// It is not read until a seat for its next frame is free.
    pub(crate) paused: bool,
    /// Its owner holds it ([`crate::Endpoint::hold_lane`]): it is not read until let go.
    pub(crate) held: bool,
}

impl LaneIn {
    pub(crate) fn new(stream: StreamId) -> Self {
        Self {
            stream,
            lane: 0,
            state: Reading::Opener,
            opener: [0; OPENER_BYTES],
            prefix: [0; PREFIX_BYTES],
            filled: 0,
            decoded: None,
            kind: 0,
            frame: None,
            left: 0,
            rank: 0,
            queued: 0,
            paused: false,
            held: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_opening_names_its_lane_and_a_damaged_one_none() {
        let bytes = opener(0xDEAD_BEEF);
        assert_eq!(opened(bytes), Ok(0xDEAD_BEEF));
        let mut damaged = bytes;
        damaged[2] ^= 4;
        assert_eq!(opened(damaged), Err(Refusal::Corrupt));
    }
}
