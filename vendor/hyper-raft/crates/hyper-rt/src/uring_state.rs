//! io_uring's formats and its user words, apart from its system calls, so every host tests them
//! ([`crate::uring`] makes the calls).
//!
//! The layouts are the kernel's (`include/uapi/linux/io_uring.h`), covering persistent edge polls,
//! one-shot polls, provided buffer rings (`IORING_REGISTER_PBUF_RING`), and completion-based TCP
//! `IORING_OP_RECV` / `IORING_OP_SEND` / `IORING_OP_ASYNC_CANCEL`.
//!
//! Disjoint user-word partition (`u64`):
//! - bit 63 = `0`: persistent socket poll (`EdgeTable` packed `(slot, gen)`).
//! - bits 63..62 = `10`: one-shot handle poll (`OneShots`, bits 61..32 serial, bits 31..0 fd).
//! - bits 63..61 = `110`: completion TCP `OP_RECV` (`slot` + 29-bit generation).
//! - bits 63..61 = `111`: completion TCP `OP_SEND` (`slot` + 29-bit generation, capped below
//!   the three reserved words `u64::MAX - 2..=u64::MAX`).
//! - `u64::MAX`: kick eventfd poll (`KICK_WORD`).
//! - `u64::MAX - 1`: poll removal (`REMOVAL_WORD`).
//! - `u64::MAX - 2`: async cancel (`CANCEL_WORD`).

use std::collections::HashMap;

use crate::interests::{HANDLE_TAG, Readiness};

/// Format: `IORING_OP_POLL_ADD`.
const OP_POLL_ADD: u8 = 6;
/// Format: `IORING_OP_POLL_REMOVE`.
const OP_POLL_REMOVE: u8 = 7;
/// Format: `IORING_OP_ASYNC_CANCEL`.
const OP_ASYNC_CANCEL: u8 = 14;
/// Format: `IORING_OP_SEND`.
const OP_SEND: u8 = 26;
/// Format: `IORING_OP_RECV`.
const OP_RECV: u8 = 27;

/// Format: `IOSQE_BUFFER_SELECT` — select a receive buffer from `buf_group` upon readiness.
pub(crate) const IOSQE_BUFFER_SELECT: u8 = 1 << 5;
/// Format: `IORING_POLL_ADD_MULTI`: the poll completes at each edge until removed (Linux 5.13).
const POLL_ADD_MULTI: u32 = 1;
/// Format: `MSG_NOSIGNAL` on Linux (identical across x86_64 and aarch64).
pub(crate) const MSG_NOSIGNAL: u32 = 0x4000;
/// Format: `IORING_CQE_F_BUFFER`: `flags >> 16` carries the provided buffer ID `bid`.
const CQE_F_BUFFER: u32 = 1 << 0;
/// Format: `IORING_CQE_F_MORE`: the request goes on to make completions after this one.
const CQE_F_MORE: u32 = 1 << 1;
/// Format: `IORING_CQE_BUFFER_SHIFT`.
const CQE_BUFFER_SHIFT: u32 = 16;

/// Format: poll(2)'s bits, the same on every Linux architecture this crate runs on.
pub(crate) const POLLIN: u32 = 0x1;
const POLLPRI: u32 = 0x2;
pub(crate) const POLLOUT: u32 = 0x4;
const POLLERR: u32 = 0x8;
const POLLHUP: u32 = 0x10;
pub(crate) const POLLRDHUP: u32 = 0x2000;

/// Format: the user word of the kick eventfd's poll.
pub(crate) const KICK_WORD: u64 = u64::MAX;
/// Format: the user word of every poll removal.
const REMOVAL_WORD: u64 = u64::MAX - 1;
/// Format: the user word of every async cancel.
const CANCEL_WORD: u64 = u64::MAX - 2;

/// Format: bit 62 separates TCP completion words (`11x`) from one-shot handle polls (`10x`).
const TCP_OP_BIT: u64 = 1u64 << 62;
/// Format: bit 61 distinguishes TCP `OP_SEND` (`111`) from TCP `OP_RECV` (`110`).
const TCP_SEND_BIT: u64 = 1u64 << 61;
/// Format: prefix bits for TCP completion `OP_RECV` (`110`).
const TCP_RECV_PREFIX: u64 = HANDLE_TAG | TCP_OP_BIT;
/// Format: prefix bits for TCP completion `OP_SEND` (`111`).
const TCP_SEND_PREFIX: u64 = HANDLE_TAG | TCP_OP_BIT | TCP_SEND_BIT;
/// Format: 29-bit generation mask for TCP ops (capped below `0x1FFF_FFFD` so send words never
/// collide with `CANCEL_WORD`, `REMOVAL_WORD`, or `KICK_WORD`).
const TCP_GEN_MASK: u32 = (1u32 << 29) - 1;
/// Format: highest valid TCP op generation (leaves top 3 values free for reserved words).
const TCP_GEN_MAX: u32 = TCP_GEN_MASK - 3;

/// Format: where a one-shot's serial stands in its user word, between bits 63..62 and the
/// 32-bit descriptor.
const SERIAL_SHIFT: u32 = 32;
/// Format: 30-bit serial for one-shot handle polls (bit 62 stays clear).
const SERIAL_MASK: u32 = (1 << 30) - 1;

/// Packs a TCP `OP_RECV` user word from `(slot, serial)` (`serial` is normalized into `1..=TCP_GEN_MAX`).
pub(crate) fn tcp_recv_word(slot: u32, serial: u32) -> u64 {
    let g = (serial % TCP_GEN_MAX).saturating_add(1);
    TCP_RECV_PREFIX | (u64::from(g) << SERIAL_SHIFT) | u64::from(slot)
}

/// Packs a TCP `OP_SEND` user word from `(slot, serial)` (`serial` is normalized into `1..=TCP_GEN_MAX`).
pub(crate) fn tcp_send_word(slot: u32, serial: u32) -> u64 {
    let g = (serial % TCP_GEN_MAX).saturating_add(1);
    TCP_SEND_PREFIX | (u64::from(g) << SERIAL_SHIFT) | u64::from(slot)
}

/// `struct io_uring_sqe` (64 bytes, `include/uapi/linux/io_uring.h`).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Sqe {
    opcode: u8,
    flags: u8,
    ioprio: u16,
    fd: i32,
    off: u64,
    /// Pointer to buffer (for `OP_SEND`) or target `user_data` (for `OP_POLL_REMOVE` / `OP_ASYNC_CANCEL`).
    addr: u64,
    /// Byte length (`OP_RECV` / `OP_SEND`) or `IORING_POLL_*` flags (`OP_POLL_ADD`).
    len: u32,
    /// `poll32_events` (`OP_POLL_ADD`), `msg_flags` (`OP_SEND`/`OP_RECV`), or `cancel_flags`.
    op_flags: u32,
    user_data: u64,
    /// Provided buffer group ID (`buf_group` / `buf_index`, offset 40).
    buf_group: u16,
    personality: u16,
    splice_fd_in: i32,
    addr3: u64,
    pad2: u64,
}

impl Sqe {
    /// A poll of `fd` for `events` that completes at every edge, the state it finds first included.
    pub(crate) fn poll_edges(fd: i32, events: u32, word: u64) -> Self {
        Self {
            len: POLL_ADD_MULTI,
            ..Self::poll_once(fd, events, word)
        }
    }

    /// A poll of `fd` for `events` that completes once.
    pub(crate) fn poll_once(fd: i32, events: u32, word: u64) -> Self {
        Self {
            opcode: OP_POLL_ADD,
            fd,
            op_flags: swahw(events),
            user_data: word,
            ..Self::default()
        }
    }

    /// Takes back the poll whose user word is `word`, whose file the kernel then lets go of.
    pub(crate) fn removal(word: u64) -> Self {
        Self {
            opcode: OP_POLL_REMOVE,
            fd: -1,
            addr: word,
            user_data: REMOVAL_WORD,
            ..Self::default()
        }
    }

    /// One-shot `IORING_OP_RECV` selecting a buffer from provided buffer group `bgid`, capped at `len`.
    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn tcp_recv(fd: i32, len: u32, bgid: u16, word: u64) -> Self {
        Self {
            opcode: OP_RECV,
            flags: IOSQE_BUFFER_SELECT,
            fd,
            len,
            user_data: word,
            buf_group: bgid,
            ..Self::default()
        }
    }

    /// Batched `IORING_OP_SEND` (`MSG_NOSIGNAL`) from a pinned heap buffer at `addr` of `len` bytes.
    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn tcp_send(fd: i32, addr: u64, len: u32, word: u64) -> Self {
        Self {
            opcode: OP_SEND,
            fd,
            addr,
            len,
            op_flags: MSG_NOSIGNAL,
            user_data: word,
            ..Self::default()
        }
    }

    /// Cancels an in-flight async operation identified by `target_word`.
    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn async_cancel(target_word: u64) -> Self {
        Self {
            opcode: OP_ASYNC_CANCEL,
            fd: -1,
            addr: target_word,
            user_data: CANCEL_WORD,
            ..Self::default()
        }
    }
}

/// `poll32_events` as the kernel reads it: its halves swapped on a big-endian machine (`io_uring_enter(2)`).
const fn swahw(events: u32) -> u32 {
    if cfg!(target_endian = "big") {
        events.rotate_left(16)
    } else {
        events
    }
}

/// `struct io_uring_cqe` (16 bytes).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Cqe {
    pub(crate) user_data: u64,
    pub(crate) res: i32,
    pub(crate) flags: u32,
}

impl Cqe {
    /// Whether the request continues producing completions (`IORING_CQE_F_MORE`).
    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn goes_on(&self) -> bool {
        self.flags & CQE_F_MORE != 0
    }

    /// The positive byte/poll-bit count, or the negated Linux errno.
    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn outcome(&self) -> Result<u32, i32> {
        u32::try_from(self.res).map_err(|_| self.res.saturating_neg())
    }

    /// Provided buffer ID selected by the kernel for `IOSQE_BUFFER_SELECT` (`IORING_CQE_F_BUFFER`).
    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn buffer_id(&self) -> Option<u16> {
        (self.flags & CQE_F_BUFFER != 0)
            .then(|| u16::try_from(self.flags >> CQE_BUFFER_SHIFT).unwrap_or(0))
    }
}

/// `struct io_uring_buf` (16 bytes); entry 0's `resv` at offset 14 aliases the ring's `tail: u16`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct BufRingEntry {
    pub(crate) addr: u64,
    pub(crate) len: u32,
    pub(crate) bid: u16,
    pub(crate) resv: u16,
}

/// `struct io_uring_buf_reg` (40 bytes) for `IORING_REGISTER_PBUF_RING` / `IORING_UNREGISTER_PBUF_RING`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct BufReg {
    pub(crate) ring_addr: u64,
    pub(crate) ring_entries: u32,
    pub(crate) bgid: u16,
    pub(crate) flags: u16,
    pub(crate) resv: [u64; 3],
}

/// `struct io_sqring_offsets` (40 bytes).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SqOffsets {
    pub(crate) head: u32,
    pub(crate) tail: u32,
    pub(crate) ring_mask: u32,
    pub(crate) ring_entries: u32,
    pub(crate) flags: u32,
    pub(crate) dropped: u32,
    pub(crate) array: u32,
    resv1: u32,
    user_addr: u64,
}

/// `struct io_cqring_offsets` (40 bytes).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct CqOffsets {
    pub(crate) head: u32,
    pub(crate) tail: u32,
    pub(crate) ring_mask: u32,
    pub(crate) ring_entries: u32,
    pub(crate) overflow: u32,
    pub(crate) cqes: u32,
    pub(crate) flags: u32,
    resv1: u32,
    user_addr: u64,
}

/// `struct io_uring_params` (120 bytes).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Params {
    pub(crate) sq_entries: u32,
    pub(crate) cq_entries: u32,
    flags: u32,
    sq_thread_cpu: u32,
    sq_thread_idle: u32,
    pub(crate) features: u32,
    wq_fd: u32,
    resv: [u32; 3],
    pub(crate) sq_off: SqOffsets,
    pub(crate) cq_off: CqOffsets,
}

impl Params {
    /// What `io_uring_setup` is asked for: a ring with these `IORING_SETUP_*` flags.
    #[cfg(target_os = "linux")]
    pub(crate) fn asking(flags: u32) -> Self {
        Self {
            flags,
            ..Self::default()
        }
    }
}

/// `struct io_uring_getevents_arg` (24 bytes), carrying a wait's timeout into `io_uring_enter`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct GetEventsArg {
    sigmask: u64,
    sigmask_sz: u32,
    pad: u32,
    /// The address of a `struct __kernel_timespec`.
    ts: u64,
}

impl GetEventsArg {
    /// A wait that ends with the timeout at address `ts`.
    #[cfg(target_os = "linux")]
    pub(crate) fn until(ts: u64) -> Self {
        Self {
            ts,
            ..Self::default()
        }
    }
}

/// Where the next entry of a ring of `mask + 1` goes, for a cursor that only grows and wraps.
pub(crate) fn place(cursor: u32, mask: u32) -> usize {
    usize::try_from(cursor & mask).unwrap_or(0)
}

/// Sizes a power-of-two provided buffer ring from the host `page_size` so both 4 KiB and 64 KiB
/// Linux kernels keep per-shard provided-buffer memory bounded (at most ~1 MiB per active shard,
/// at least 16 entries, power of two).
pub(crate) fn pbuf_ring_shape(page_size: usize) -> (usize, u32) {
    let buf_bytes = page_size.max(4096);
    let target_entries = (1_048_576usize / buf_bytes).clamp(16, 256);
    let entries = target_entries.next_power_of_two().min(256);
    (buf_bytes, u32::try_from(entries).unwrap_or(16))
}

/// The directions poll(2)'s `bits` tell are ready, and those of them that have ended for good.
pub(crate) fn edge_of(bits: u32) -> (Readiness, Readiness) {
    let any = |of: u32| bits & of != 0;
    let mut fired = Readiness::NONE;
    if any(POLLIN | POLLPRI | POLLRDHUP | POLLERR | POLLHUP) {
        fired = fired.union(Readiness::READ);
    }
    if any(POLLOUT | POLLERR | POLLHUP) {
        fired = fired.union(Readiness::WRITE);
    }
    let mut ended = Readiness::NONE;
    if any(POLLRDHUP | POLLHUP) {
        ended = ended.union(Readiness::READ);
    }
    if any(POLLHUP) {
        ended = ended.union(Readiness::WRITE);
    }
    (fired, ended)
}

/// What a completion is of, by its user word.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Word {
    /// The kick eventfd's poll.
    Kick,
    /// A poll removal's own.
    Removal,
    /// An async cancellation's own.
    Cancel,
    /// A completion-based TCP `OP_RECV` (`slot`, full `word`).
    TcpRecv(u32),
    /// A completion-based TCP `OP_SEND` (`slot`, full `word`).
    TcpSend(u32),
    /// A one-shot poll of this descriptor.
    Once(i32),
    /// A socket's persistent poll.
    Socket,
}

impl Word {
    pub(crate) fn of(word: u64) -> Self {
        match word {
            KICK_WORD => Self::Kick,
            REMOVAL_WORD => Self::Removal,
            CANCEL_WORD => Self::Cancel,
            w if w & TCP_SEND_PREFIX == TCP_SEND_PREFIX => {
                Self::TcpSend(u32::try_from(w & u64::from(u32::MAX)).unwrap_or(0))
            }
            w if w & TCP_RECV_PREFIX == TCP_RECV_PREFIX => {
                Self::TcpRecv(u32::try_from(w & u64::from(u32::MAX)).unwrap_or(0))
            }
            w if w & HANDLE_TAG != 0 => {
                let low = u32::try_from(w & u64::from(u32::MAX)).unwrap_or(0);
                Self::Once(i32::from_ne_bytes(low.to_ne_bytes()))
            }
            _ => Self::Socket,
        }
    }
}

/// The one-shot polls outstanding on handles this crate did not open, at most one a handle.
#[derive(Debug, Default)]
pub(crate) struct OneShots {
    armed: HashMap<i32, (u64, u64)>,
    serial: u32,
}

impl OneShots {
    /// The user word of a new poll of `raw`, whose completions the loop knows by `tag`, and the
    /// word of the one it takes the place of.
    pub(crate) fn arm(&mut self, raw: i32, tag: u64) -> (u64, Option<u64>) {
        self.serial = self.serial.wrapping_add(1) & SERIAL_MASK;
        let low = u64::from(u32::from_ne_bytes(raw.to_ne_bytes()));
        let word = HANDLE_TAG | (u64::from(self.serial) << SERIAL_SHIFT) | low;
        let before = self.armed.insert(raw, (word, tag));
        (word, before.map(|(word, _)| word))
    }

    /// Takes `raw`'s poll back: its user word, if one is outstanding.
    pub(crate) fn disarm(&mut self, raw: i32) -> Option<u64> {
        self.armed.remove(&raw).map(|(word, _)| word)
    }

    /// The poll of `raw` with this user word completed: the tag the loop knows it by, or `None`
    /// for one taken back before.
    pub(crate) fn completed(&mut self, raw: i32, word: u64) -> Option<u64> {
        let (_, tag) = self.armed.get(&raw).filter(|(armed, _)| *armed == word)?;
        let tag = *tag;
        self.armed.remove(&raw);
        Some(tag)
    }

    /// Takes back every outstanding poll: its user word and the tag the loop knows it by.
    pub(crate) fn take_all(&mut self) -> impl Iterator<Item = (u64, u64)> + use<> {
        std::mem::take(&mut self.armed).into_values()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::interests::tag_of;
    use std::mem::{offset_of, size_of};

    /// T-T1-RT-URING-1: kernel ABI layouts (`include/uapi/linux/io_uring.h`).
    #[test]
    fn the_records_have_the_kernels_layout() {
        assert_eq!(size_of::<Sqe>(), 64);
        assert_eq!(offset_of!(Sqe, fd), 4);
        assert_eq!(offset_of!(Sqe, off), 8);
        assert_eq!(offset_of!(Sqe, addr), 16);
        assert_eq!(offset_of!(Sqe, len), 24);
        assert_eq!(offset_of!(Sqe, op_flags), 28);
        assert_eq!(offset_of!(Sqe, user_data), 32);
        assert_eq!(offset_of!(Sqe, buf_group), 40);
        assert_eq!(size_of::<Cqe>(), 16);
        assert_eq!(offset_of!(Cqe, res), 8);
        assert_eq!(offset_of!(Cqe, flags), 12);
        assert_eq!(size_of::<BufRingEntry>(), 16);
        assert_eq!(offset_of!(BufRingEntry, len), 8);
        assert_eq!(offset_of!(BufRingEntry, bid), 12);
        assert_eq!(offset_of!(BufRingEntry, resv), 14);
        assert_eq!(size_of::<BufReg>(), 40);
        assert_eq!(offset_of!(BufReg, ring_entries), 8);
        assert_eq!(offset_of!(BufReg, bgid), 12);
        assert_eq!(size_of::<SqOffsets>(), 40);
        assert_eq!(offset_of!(SqOffsets, array), 24);
        assert_eq!(size_of::<CqOffsets>(), 40);
        assert_eq!(offset_of!(CqOffsets, cqes), 20);
        assert_eq!(size_of::<Params>(), 120);
        assert_eq!(offset_of!(Params, features), 20);
        assert_eq!(offset_of!(Params, sq_off), 40);
        assert_eq!(offset_of!(Params, cq_off), 80);
        assert_eq!(size_of::<GetEventsArg>(), 24);
        assert_eq!(offset_of!(GetEventsArg, ts), 16);
    }

    /// T-T1-RT-URING-2: request builders for poll, removal, TCP recv/send, and cancel.
    #[test]
    fn the_requests_say_what_they_ask() {
        let edges = Sqe::poll_edges(7, POLLIN | POLLRDHUP, 42);
        assert_eq!(
            (
                edges.opcode,
                edges.fd,
                edges.len,
                edges.op_flags,
                edges.user_data
            ),
            (6, 7, 1, 0x2001, 42)
        );
        let once = Sqe::poll_once(7, POLLOUT, 43);
        assert_eq!(
            (once.opcode, once.len, once.op_flags, once.user_data),
            (6, 0, 4, 43)
        );
        let removal = Sqe::removal(42);
        assert_eq!((removal.opcode, removal.addr, removal.off), (7, 42, 0));
        assert_eq!(Word::of(removal.user_data), Word::Removal);

        let rw = tcp_recv_word(11, 5);
        let recv = Sqe::tcp_recv(9, 4096, 0, rw);
        assert_eq!(
            (
                recv.opcode,
                recv.flags,
                recv.fd,
                recv.len,
                recv.buf_group,
                Word::of(recv.user_data)
            ),
            (27, IOSQE_BUFFER_SELECT, 9, 4096, 0, Word::TcpRecv(11))
        );

        let sw = tcp_send_word(13, u32::MAX);
        let send = Sqe::tcp_send(9, 0x1000, 128, sw);
        assert_eq!(
            (
                send.opcode,
                send.fd,
                send.addr,
                send.len,
                send.op_flags,
                Word::of(send.user_data)
            ),
            (26, 9, 0x1000, 128, MSG_NOSIGNAL, Word::TcpSend(13))
        );

        let cancel = Sqe::async_cancel(rw);
        assert_eq!(
            (cancel.opcode, cancel.addr, Word::of(cancel.user_data)),
            (14, rw, Word::Cancel)
        );
    }

    /// T-T1-RT-URING-3: CQE outcome, continuation, and provided buffer ID decoding.
    #[test]
    fn a_completion_tells_its_bits_its_refusal_its_buffer_and_its_end() {
        let cqe = |res, flags| Cqe {
            user_data: 0,
            res,
            flags,
        };
        assert_eq!(cqe(5, 2).outcome(), Ok(5));
        assert!(cqe(5, 2).goes_on());
        assert!(!cqe(5, 0).goes_on());
        assert_eq!(
            cqe(64, CQE_F_BUFFER | (7u32 << CQE_BUFFER_SHIFT)).buffer_id(),
            Some(7)
        );
        assert_eq!(cqe(64, 0).buffer_id(), None);
        assert_eq!(cqe(-9, 0).outcome(), Err(9));
        assert_eq!(cqe(i32::MIN, 0).outcome(), Err(i32::MAX));
    }

    /// T-T1-RT-URING-4: poll bit translation.
    #[test]
    fn poll_bits_name_the_directions_ready_and_ended() {
        let both = Readiness::READ.union(Readiness::WRITE);
        assert_eq!(edge_of(0x1), (Readiness::READ, Readiness::NONE));
        assert_eq!(edge_of(0x4), (Readiness::WRITE, Readiness::NONE));
        assert_eq!(edge_of(0x2001), (Readiness::READ, Readiness::READ));
        assert_eq!(edge_of(0x10), (both, both));
        assert_eq!(edge_of(0x8), (both, Readiness::NONE));
        assert_eq!(edge_of(0), (Readiness::NONE, Readiness::NONE));
    }

    /// T-T1-RT-URING-5: one-shot, TCP completion, and reserved words never collide.
    #[test]
    fn a_one_shot_taken_back_completes_to_no_one() {
        let mut shots = OneShots::default();
        let tag = tag_of(9);
        let (first, none) = shots.arm(9, tag);
        assert_eq!((none, Word::of(first)), (None, Word::Once(9)));
        let (second, replaced) = shots.arm(9, tag);
        assert_eq!(replaced, Some(first));
        assert_ne!(first, second);
        assert_eq!(shots.completed(9, first), None);
        assert_eq!(shots.completed(9, second), Some(tag));
        assert_eq!(shots.completed(9, second), None);
        let (third, _) = shots.arm(9, tag);
        assert_eq!(shots.disarm(9), Some(third));
        assert_eq!(shots.disarm(9), None);
        let (fourth, _) = shots.arm(9, tag);
        assert_eq!(shots.take_all().collect::<Vec<_>>(), vec![(fourth, tag)]);
        assert_eq!(shots.completed(9, fourth), None);
        assert_eq!(Word::of(KICK_WORD), Word::Kick);
        assert_eq!(Word::of(REMOVAL_WORD), Word::Removal);
        assert_eq!(Word::of(CANCEL_WORD), Word::Cancel);
        assert_eq!(Word::of(42), Word::Socket);
        assert_eq!(Word::of(tcp_recv_word(3, 0)), Word::TcpRecv(3));
        assert_eq!(Word::of(tcp_send_word(3, TCP_GEN_MAX)), Word::TcpSend(3));
    }

    /// T-T1-RT-URING-6: 4 KiB and 64 KiB Linux page sizing both produce power-of-two <= 1 MiB rings.
    #[test]
    fn pbuf_ring_shape_fits_both_4k_and_64k_pages() {
        for page in [4096usize, 16_384, 65_536] {
            let (buf_bytes, entries) = pbuf_ring_shape(page);
            assert!(buf_bytes >= page);
            assert!(entries.is_power_of_two());
            assert!(entries >= 16);
            assert!(buf_bytes.saturating_mul(usize::try_from(entries).unwrap_or(0)) <= 1_048_576);
        }
    }

    /// T-T1-RT-URING-7: wrapping ring cursor.
    #[test]
    fn a_cursor_goes_round_the_ring_past_its_own_end() {
        let places: Vec<usize> = (0..5u32)
            .map(|step| place(u32::MAX.wrapping_sub(1).wrapping_add(step), 3))
            .collect();
        assert_eq!(places, vec![2, 3, 0, 1, 2]);
    }
}
