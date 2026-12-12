//! The Linux `io_uring` driver (Linux 6.1+, where permitted; automatic fallback to
//! [`crate::epoll::EpollDriver`] on `ENOSYS`/`EPERM`/`ENOMEM`/`EINVAL` or kernels lacking
//! `IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN`).
//!
//! Combines two paths on one per-shard ring:
//! 1. **Persistent readiness polls** (`IORING_POLL_ADD_MULTI`) for general sockets, listeners,
//!    and **all Linux `AF_UNIX` `LocalStream` sockets** (keeping UDS off `io_uring` recv/send to
//!    avoid the Linux `AF_UNIX` `io-wq` fallback penalty).
//! 2. **Completion-based TCP `IORING_OP_RECV` (provided buffer ring, `IOSQE_BUFFER_SELECT`) and
//!    batched `IORING_OP_SEND` (`MSG_NOSIGNAL`)**, reached exclusively by `TcpStream` via the
//!    shard-local [`TcpBridge`]. Pending TCP recv/send SQEs batch directly into the shard's
//!    `io_uring_enter` alongside polls, collapsing N per-socket syscalls into one submit+reap turn.
//!
//! The provided buffer ring is allocated lazily on the first TCP completion op (0 bytes on idle or
//! UDS-only servers) and sized from `rustix::param::page_size()` so both 4 KiB and 64 KiB Linux
//! x86_64/aarch64 kernels satisfy kernel page-alignment and stay within ~1 MiB per active shard.
#![allow(unsafe_code)]

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::pin::Pin;
use std::ptr::NonNull;
use std::rc::Rc;
use std::sync::atomic::{AtomicU16, AtomicU32, Ordering};
use std::task::{Context, Poll};

use rustix::io::Errno;

use crate::driver::{Completion, Driver, DriverKind, Kick, KickFd, nanos_since, refused};
use crate::epoll::{KernelTimespec, Slack, kernel_timespec};
use crate::epoll_state::{ArmAction, EdgeTable};
use crate::error::RtError;
use crate::interests::{HandleNews, Readiness, Refusal, is_socket_tag, socket_gen_of};
use crate::uring_state::{
    BufReg, BufRingEntry, Cqe, GetEventsArg, KICK_WORD, OneShots, POLLIN, POLLOUT, POLLRDHUP,
    Params, Sqe, Word, edge_of, pbuf_ring_shape, place, tcp_recv_word, tcp_send_word,
};
use crate::waker::polling_task;

/// Format: `IORING_SETUP_CLAMP`, `IORING_SETUP_SUBMIT_ALL`, `IORING_SETUP_TASKRUN_FLAG`,
/// `IORING_SETUP_SINGLE_ISSUER` and `IORING_SETUP_DEFER_TASKRUN`.
const SETUP_FLAGS: u32 = (1 << 4) | (1 << 7) | (1 << 9) | (1 << 12) | (1 << 13);
/// Format: `IORING_FEAT_SINGLE_MMAP`, `IORING_FEAT_NODROP` and `IORING_FEAT_EXT_ARG`.
const FEATURES: u32 = 1 | (1 << 1) | (1 << 8);
/// Format: `IORING_ENTER_GETEVENTS`.
const ENTER_GETEVENTS: u32 = 1;
/// Format: `IORING_ENTER_EXT_ARG`.
const ENTER_EXT_ARG: u32 = 1 << 3;
/// Format: `IORING_REGISTER_PBUF_RING` (Linux 5.19+).
const REGISTER_PBUF_RING: u32 = 22;
/// Format: `IORING_UNREGISTER_PBUF_RING`.
const UNREGISTER_PBUF_RING: u32 = 23;
/// Format: provided buffer group ID used by TCP `IORING_OP_RECV`.
const TCP_BGID: u16 = 0;
/// Format: `IORING_SQ_CQ_OVERFLOW | IORING_SQ_TASKRUN`.
const SQ_OWES: u32 = (1 << 1) | (1 << 2);
/// Format: `IORING_OFF_SQ_RING`.
const OFF_RINGS: libc::off_t = 0;
/// Format: `IORING_OFF_SQES`.
const OFF_SQES: libc::off_t = 0x1000_0000;
/// What a socket's persistent poll watches.
const SOCKET_EVENTS: u32 = POLLIN | POLLOUT | POLLRDHUP;
/// Offset of `tail: AtomicU16` inside `struct io_uring_buf_ring` (entry 0's `resv` field).
const BUF_RING_TAIL_OFFSET: usize = 14;
/// Maximum pooled send buffers retained per shard to bound idle memory.
const MAX_SEND_POOL: usize = 64;

/// Pages mapped with `mmap`, unmapped on drop.
#[derive(Debug)]
struct Shared {
    base: NonNull<u8>,
    bytes: usize,
}

impl Shared {
    fn map(ring: &OwnedFd, bytes: usize, offset: libc::off_t) -> Result<Self, RtError> {
        // SAFETY: mapping the ring's shared pages; checked against MAP_FAILED before use.
        let base = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                bytes,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED | libc::MAP_POPULATE,
                ring.as_raw_fd(),
                offset,
            )
        };
        if base == libc::MAP_FAILED {
            return Err(RtError::os("mmap(io_uring)"));
        }
        let base = NonNull::new(base.cast::<u8>()).ok_or(RtError::DriverRefused {
            call: "mmap(io_uring)",
            code: None,
        })?;
        Ok(Self { base, bytes })
    }

    fn map_anon(bytes: usize) -> Result<Self, RtError> {
        // SAFETY: fresh anonymous private mapping, page-aligned; checked against MAP_FAILED.
        let base = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                bytes,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if base == libc::MAP_FAILED {
            return Err(RtError::os("mmap(io_uring pbuf)"));
        }
        let base = NonNull::new(base.cast::<u8>()).ok_or(RtError::DriverRefused {
            call: "mmap(io_uring pbuf)",
            code: None,
        })?;
        Ok(Self { base, bytes })
    }

    fn at<T>(&self, offset: u32, count: u32) -> Result<NonNull<T>, RtError> {
        let outside = RtError::DriverRefused {
            call: "io_uring_setup's offsets",
            code: None,
        };
        let (Ok(offset), Ok(count)) = (usize::try_from(offset), usize::try_from(count)) else {
            return Err(outside);
        };
        let end = count
            .checked_mul(size_of::<T>())
            .and_then(|bytes| bytes.checked_add(offset));
        if end.is_none_or(|end| end > self.bytes) || !offset.is_multiple_of(align_of::<T>()) {
            return Err(outside);
        }
        // SAFETY: `offset` is inside the page-aligned mapping and aligned for `T`.
        Ok(unsafe { self.base.add(offset) }.cast::<T>())
    }
}

impl Drop for Shared {
    fn drop(&mut self) {
        // SAFETY: `base`/`bytes` came from `Shared::map` or `Shared::map_anon` and are unmapped once.
        unsafe { libc::munmap(self.base.as_ptr().cast::<libc::c_void>(), self.bytes) };
    }
}

/// Kernel-registered provided buffer ring (`IORING_REGISTER_PBUF_RING`) for zero-copy-to-kernel
/// `IORING_OP_RECV` buffer selection.
#[derive(Debug)]
struct BufRing {
    ring: Shared,
    backing: Shared,
    entries: u32,
    mask: u16,
    buf_bytes: usize,
    tail: u16,
}

impl BufRing {
    fn register(ring_fd: i32) -> Result<Self, RtError> {
        let page = rustix::param::page_size().max(4096);
        let (buf_bytes, entries) = pbuf_ring_shape(page);
        let entries_usize = usize::try_from(entries).unwrap_or(16);
        let ring_bytes = entries_usize
            .saturating_mul(size_of::<BufRingEntry>())
            .max(page);
        let backing_bytes = entries_usize.saturating_mul(buf_bytes);
        let ring = Shared::map_anon(ring_bytes)?;
        let backing = Shared::map_anon(backing_bytes)?;
        let reg = BufReg {
            ring_addr: u64::try_from(ring.base.as_ptr().addr()).unwrap_or(0),
            ring_entries: entries,
            bgid: TCP_BGID,
            flags: 0,
            resv: [0; 3],
        };
        // SAFETY: `ring_fd` is our open io_uring fd; `reg` points to our page-aligned mapping.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_io_uring_register,
                ring_fd,
                REGISTER_PBUF_RING,
                &raw const reg,
                1u32,
            )
        };
        if rc < 0 {
            return Err(RtError::os("io_uring_register(PBUF_RING)"));
        }
        let mask = u16::try_from(entries.saturating_sub(1)).unwrap_or(0);
        let mut pbuf = Self {
            ring,
            backing,
            entries,
            mask,
            buf_bytes,
            tail: 0,
        };
        for bid in 0..u16::try_from(entries).unwrap_or(0) {
            pbuf.recycle(bid);
        }
        Ok(pbuf)
    }

    fn buf_bytes(&self) -> usize {
        self.buf_bytes
    }

    fn slice_of(&self, bid: u16, len: usize) -> Option<&[u8]> {
        let idx = usize::from(bid);
        if idx >= usize::try_from(self.entries).unwrap_or(0) {
            return None;
        }
        let off = idx.checked_mul(self.buf_bytes)?;
        let take = len.min(self.buf_bytes);
        if off.checked_add(take)? > self.backing.bytes {
            return None;
        }
        // SAFETY: `off..off+take` is within `self.backing`; the kernel handed ownership of `bid`
        // back to user space via CQE until `recycle(bid)` advances `tail`.
        Some(unsafe { std::slice::from_raw_parts(self.backing.base.as_ptr().add(off), take) })
    }

    fn recycle(&mut self, bid: u16) {
        let idx = usize::from(bid);
        if idx >= usize::try_from(self.entries).unwrap_or(0) {
            return;
        }
        let Some(off) = idx.checked_mul(self.buf_bytes) else {
            return;
        };
        if off.saturating_add(self.buf_bytes) > self.backing.bytes {
            return;
        }
        let slot = usize::from(self.tail & self.mask);
        // SAFETY: `off` is within `self.backing`; `slot` is `< self.entries` within `self.ring`.
        let addr = unsafe { self.backing.base.as_ptr().add(off) }.addr();
        let entry = BufRingEntry {
            addr: u64::try_from(addr).unwrap_or(0),
            len: u32::try_from(self.buf_bytes).unwrap_or(4096),
            bid,
            resv: 0,
        };
        // SAFETY: `slot` is inside the ring mapping; `tail` is written with Release below.
        unsafe {
            let entries_ptr = self.ring.base.as_ptr().cast::<BufRingEntry>();
            entries_ptr.add(slot).write(entry);
            let tail_ptr = self
                .ring
                .base
                .as_ptr()
                .add(BUF_RING_TAIL_OFFSET)
                .cast::<AtomicU16>();
            self.tail = self.tail.wrapping_add(1);
            (*tail_ptr).store(self.tail, Ordering::Release);
        }
    }

    fn unregister(self, ring_fd: i32) {
        let reg = BufReg {
            ring_addr: 0,
            ring_entries: 0,
            bgid: TCP_BGID,
            flags: 0,
            resv: [0; 3],
        };
        // SAFETY: `ring_fd` is our open io_uring fd; unregister before unmapping `self.ring`/`self.backing`.
        let _ = unsafe {
            libc::syscall(
                libc::SYS_io_uring_register,
                ring_fd,
                UNREGISTER_PBUF_RING,
                &raw const reg,
                1u32,
            )
        };
    }
}

/// Outcome of one completion-based TCP `OP_RECV`.
#[derive(Debug)]
enum RecvState {
    Pending { task_word: u64 },
    Ready { res: i32, bid: Option<u16> },
    Cancelled,
}

#[derive(Debug)]
struct RecvOp {
    raw: i32,
    word: u64,
    state: RecvState,
}

/// Outcome of one completion-based TCP `OP_SEND`.
#[derive(Debug)]
enum SendState {
    Pending { task_word: u64 },
    Ready { res: i32 },
    Cancelled,
}

#[derive(Debug)]
struct SendOp {
    raw: i32,
    word: u64,
    /// Owned heap buffer pinned for the kernel's `OP_SEND` read until its CQE lands.
    buf: Vec<u8>,
    state: SendState,
}

/// Opaque shard-local handle to the `io_uring` completion-based TCP fast path (never used by
/// `LocalStream`).
#[derive(Clone, Debug)]
pub struct TcpIo(Rc<RefCell<TcpBridge>>);

impl TcpIo {
    fn new(bridge: TcpBridge) -> Self {
        Self(Rc::new(RefCell::new(bridge)))
    }

    fn borrow(&self) -> std::cell::Ref<'_, TcpBridge> {
        self.0.borrow()
    }

    fn borrow_mut(&self) -> std::cell::RefMut<'_, TcpBridge> {
        self.0.borrow_mut()
    }
}

/// Bridges shard-local `TcpStream` futures with [`UringDriver`]'s SQ/CQ without extra syscalls.
#[derive(Debug)]
struct TcpBridge {
    ring_fd: i32,
    pbuf: Option<BufRing>,
    pbuf_failed: bool,
    pending_sqes: VecDeque<Sqe>,
    recvs: Vec<Option<RecvOp>>,
    free_recvs: Vec<u32>,
    sends: Vec<Option<SendOp>>,
    free_sends: Vec<u32>,
    send_pool: Vec<Vec<u8>>,
    serial: u32,
}

impl TcpBridge {
    fn new(ring_fd: i32) -> Self {
        Self {
            ring_fd,
            pbuf: None,
            pbuf_failed: false,
            pending_sqes: VecDeque::new(),
            recvs: Vec::new(),
            free_recvs: Vec::new(),
            sends: Vec::new(),
            free_sends: Vec::new(),
            send_pool: Vec::new(),
            serial: 0,
        }
    }

    fn ensure_pbuf(&mut self) -> Option<&BufRing> {
        if self.pbuf.is_none() && !self.pbuf_failed {
            match BufRing::register(self.ring_fd) {
                Ok(ring) => self.pbuf = Some(ring),
                Err(_) => self.pbuf_failed = true,
            }
        }
        self.pbuf.as_ref()
    }

    fn has_pending_sqes(&self) -> bool {
        !self.pending_sqes.is_empty()
    }

    fn next_serial(&mut self) -> u32 {
        self.serial = self.serial.wrapping_add(1);
        self.serial
    }

    fn start_recv(&mut self, raw: i32, max_len: usize, task_word: u64) -> Option<(u32, u64)> {
        let cap = self.ensure_pbuf()?.buf_bytes();
        let ask = u32::try_from(max_len.min(cap)).unwrap_or(u32::MAX);
        if ask == 0 {
            return None;
        }
        let slot = if let Some(free) = self.free_recvs.pop() {
            free
        } else {
            let idx = u32::try_from(self.recvs.len()).ok()?;
            self.recvs.push(None);
            idx
        };
        let word = tcp_recv_word(slot, self.next_serial());
        let idx = usize::try_from(slot).ok()?;
        if let Some(cell) = self.recvs.get_mut(idx) {
            *cell = Some(RecvOp {
                raw,
                word,
                state: RecvState::Pending { task_word },
            });
        }
        self.pending_sqes
            .push_back(Sqe::tcp_recv(raw, ask, TCP_BGID, word));
        Some((slot, word))
    }

    fn poll_recv(
        &mut self,
        slot: u32,
        word: u64,
        dst: &mut [u8],
        task_word: u64,
    ) -> Poll<Result<Option<usize>, RtError>> {
        let Ok(idx) = usize::try_from(slot) else {
            return Poll::Ready(Ok(None));
        };
        let Some(Some(op)) = self.recvs.get_mut(idx) else {
            return Poll::Ready(Ok(None));
        };
        if op.word != word {
            return Poll::Ready(Ok(None));
        }
        match op.state {
            RecvState::Pending {
                task_word: ref mut tw,
            } => {
                *tw = task_word;
                Poll::Pending
            }
            RecvState::Ready { res, bid } => {
                if let Some(cell) = self.recvs.get_mut(idx) {
                    *cell = None;
                }
                self.free_recvs.push(slot);
                let out = if res > 0 {
                    let got = usize::try_from(res).unwrap_or(0);
                    let copied = if let (Some(b), Some(pbuf)) = (bid, self.pbuf.as_ref()) {
                        if let Some(src) = pbuf.slice_of(b, got) {
                            let n = src.len().min(dst.len());
                            if let (Some(d), Some(s)) = (dst.get_mut(..n), src.get(..n)) {
                                d.copy_from_slice(s);
                            }
                            n
                        } else {
                            0
                        }
                    } else {
                        0
                    };
                    if let (Some(b), Some(pbuf)) = (bid, self.pbuf.as_mut()) {
                        pbuf.recycle(b);
                    }
                    Ok(Some(copied))
                } else if res == 0 {
                    if let (Some(b), Some(pbuf)) = (bid, self.pbuf.as_mut()) {
                        pbuf.recycle(b);
                    }
                    Ok(Some(0))
                } else {
                    if let (Some(b), Some(pbuf)) = (bid, self.pbuf.as_mut()) {
                        pbuf.recycle(b);
                    }
                    let code = res.saturating_neg();
                    let errno = Errno::from_raw_os_error(code);
                    if matches!(
                        errno,
                        Errno::NOBUFS | Errno::AGAIN | Errno::INTR | Errno::CANCELED
                    ) {
                        // Fall back cleanly to readiness path without failing the socket.
                        Ok(None)
                    } else {
                        Err(refused("io_uring_recv", errno))
                    }
                };
                Poll::Ready(out)
            }
            RecvState::Cancelled => Poll::Ready(Ok(None)),
        }
    }

    fn cancel_recv(&mut self, slot: u32, word: u64) {
        let Ok(idx) = usize::try_from(slot) else {
            return;
        };
        let Some(Some(op)) = self.recvs.get_mut(idx) else {
            return;
        };
        if op.word != word {
            return;
        }
        match op.state {
            RecvState::Ready { bid, .. } => {
                if let (Some(b), Some(pbuf)) = (bid, self.pbuf.as_mut()) {
                    pbuf.recycle(b);
                }
                if let Some(cell) = self.recvs.get_mut(idx) {
                    *cell = None;
                }
                self.free_recvs.push(slot);
            }
            RecvState::Pending { .. } => {
                op.state = RecvState::Cancelled;
                self.pending_sqes.push_back(Sqe::async_cancel(word));
            }
            RecvState::Cancelled => {}
        }
    }

    fn start_send(&mut self, raw: i32, src: &[u8], task_word: u64) -> Option<(u32, u64)> {
        if src.is_empty() {
            return None;
        }
        let max_chunk = rustix::param::page_size().max(4096);
        let take = src.len().min(max_chunk);
        let slice = src.get(..take)?;
        let mut buf = self
            .send_pool
            .pop()
            .unwrap_or_else(|| Vec::with_capacity(take));
        buf.clear();
        buf.extend_from_slice(slice);
        let addr = u64::try_from(buf.as_ptr().addr()).unwrap_or(0);
        let len = u32::try_from(buf.len()).unwrap_or(0);
        if addr == 0 || len == 0 {
            self.return_send_buf(buf);
            return None;
        }
        let slot = if let Some(free) = self.free_sends.pop() {
            free
        } else {
            let idx = u32::try_from(self.sends.len()).ok()?;
            self.sends.push(None);
            idx
        };
        let word = tcp_send_word(slot, self.next_serial());
        let idx = usize::try_from(slot).ok()?;
        if let Some(cell) = self.sends.get_mut(idx) {
            *cell = Some(SendOp {
                raw,
                word,
                buf,
                state: SendState::Pending { task_word },
            });
        }
        self.pending_sqes
            .push_back(Sqe::tcp_send(raw, addr, len, word));
        Some((slot, word))
    }

    fn poll_send(
        &mut self,
        slot: u32,
        word: u64,
        task_word: u64,
    ) -> Poll<Result<Option<usize>, RtError>> {
        let Ok(idx) = usize::try_from(slot) else {
            return Poll::Ready(Ok(None));
        };
        let Some(Some(op)) = self.sends.get_mut(idx) else {
            return Poll::Ready(Ok(None));
        };
        if op.word != word {
            return Poll::Ready(Ok(None));
        }
        match op.state {
            SendState::Pending {
                task_word: ref mut tw,
            } => {
                *tw = task_word;
                Poll::Pending
            }
            SendState::Ready { res } => {
                let buf = self
                    .sends
                    .get_mut(idx)
                    .and_then(Option::take)
                    .map(|op| op.buf);
                self.free_sends.push(slot);
                if let Some(b) = buf {
                    self.return_send_buf(b);
                }
                if res >= 0 {
                    Poll::Ready(Ok(Some(usize::try_from(res).unwrap_or(0))))
                } else {
                    let errno = Errno::from_raw_os_error(res.saturating_neg());
                    if matches!(errno, Errno::AGAIN | Errno::INTR | Errno::CANCELED) {
                        Poll::Ready(Ok(None))
                    } else {
                        Poll::Ready(Err(refused("io_uring_send", errno)))
                    }
                }
            }
            SendState::Cancelled => Poll::Ready(Ok(None)),
        }
    }

    fn cancel_send(&mut self, slot: u32, word: u64) {
        let Ok(idx) = usize::try_from(slot) else {
            return;
        };
        let Some(Some(op)) = self.sends.get_mut(idx) else {
            return;
        };
        if op.word != word {
            return;
        }
        match op.state {
            SendState::Ready { .. } => {
                let buf = self
                    .sends
                    .get_mut(idx)
                    .and_then(Option::take)
                    .map(|op| op.buf);
                self.free_sends.push(slot);
                if let Some(b) = buf {
                    self.return_send_buf(b);
                }
            }
            SendState::Pending { .. } => {
                // Keep `op.buf` alive in `self.sends[idx]` until the kernel completes the send CQE!
                op.state = SendState::Cancelled;
                self.pending_sqes.push_back(Sqe::async_cancel(word));
            }
            SendState::Cancelled => {}
        }
    }

    fn return_send_buf(&mut self, mut buf: Vec<u8>) {
        if self.send_pool.len() < MAX_SEND_POOL {
            buf.clear();
            self.send_pool.push(buf);
        }
    }

    fn complete_recv(&mut self, slot: u32, cqe: Cqe) -> Option<u64> {
        let idx = usize::try_from(slot).ok()?;
        let op = self.recvs.get_mut(idx)?.as_mut()?;
        if op.word != cqe.user_data {
            if let (Some(b), Some(pbuf)) = (cqe.buffer_id(), self.pbuf.as_mut()) {
                pbuf.recycle(b);
            }
            return None;
        }
        match op.state {
            RecvState::Pending { task_word } => {
                op.state = RecvState::Ready {
                    res: cqe.res,
                    bid: cqe.buffer_id(),
                };
                Some(task_word)
            }
            RecvState::Cancelled => {
                if let (Some(b), Some(pbuf)) = (cqe.buffer_id(), self.pbuf.as_mut()) {
                    pbuf.recycle(b);
                }
                if let Some(cell) = self.recvs.get_mut(idx) {
                    *cell = None;
                }
                self.free_recvs.push(slot);
                None
            }
            RecvState::Ready { .. } => None,
        }
    }

    fn complete_send(&mut self, slot: u32, cqe: Cqe) -> Option<u64> {
        let idx = usize::try_from(slot).ok()?;
        let op = self.sends.get_mut(idx)?.as_mut()?;
        if op.word != cqe.user_data {
            return None;
        }
        match op.state {
            SendState::Pending { task_word } => {
                op.state = SendState::Ready { res: cqe.res };
                Some(task_word)
            }
            SendState::Cancelled => {
                let buf = self
                    .sends
                    .get_mut(idx)
                    .and_then(Option::take)
                    .map(|op| op.buf);
                self.free_sends.push(slot);
                if let Some(b) = buf {
                    self.return_send_buf(b);
                }
                None
            }
            SendState::Ready { .. } => None,
        }
    }

    fn cancel_fd(&mut self, raw: i32) {
        for op in self.recvs.iter_mut().flatten() {
            if op.raw == raw && matches!(op.state, RecvState::Pending { .. }) {
                op.state = RecvState::Cancelled;
                self.pending_sqes.push_back(Sqe::async_cancel(op.word));
            }
        }
        for op in self.sends.iter_mut().flatten() {
            if op.raw == raw && matches!(op.state, SendState::Pending { .. }) {
                op.state = SendState::Cancelled;
                self.pending_sqes.push_back(Sqe::async_cancel(op.word));
            }
        }
    }

    fn collect_cancel_words(&mut self) -> Vec<u64> {
        let mut out = Vec::new();
        for op in self.recvs.iter_mut().flatten() {
            if !matches!(op.state, RecvState::Ready { .. }) {
                op.state = RecvState::Cancelled;
                out.push(op.word);
            }
        }
        for op in self.sends.iter_mut().flatten() {
            if !matches!(op.state, SendState::Ready { .. }) {
                op.state = SendState::Cancelled;
                out.push(op.word);
            }
        }
        out
    }

    fn shutdown(&mut self, ring_fd: i32) {
        if let Some(pbuf) = self.pbuf.take() {
            pbuf.unregister(ring_fd);
        }
        self.pending_sqes.clear();
        self.recvs.clear();
        self.sends.clear();
        self.send_pool.clear();
    }
}

/// Future awaiting one completion-based `IORING_OP_RECV` (`IOSQE_BUFFER_SELECT`) for a TCP socket.
/// Returns `Ok(Some(n))` on completion, or `Ok(None)` when the caller should fall back to readiness.
pub(crate) struct TcpRecvFuture<'a> {
    io: TcpIo,
    raw: i32,
    dst: &'a mut [u8],
    armed: Option<(u32, u64)>,
}

impl<'a> TcpRecvFuture<'a> {
    pub(crate) fn new(io: TcpIo, raw: i32, dst: &'a mut [u8]) -> Self {
        Self {
            io,
            raw,
            dst,
            armed: None,
        }
    }
}

impl Future for TcpRecvFuture<'_> {
    type Output = Result<Option<usize>, RtError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some(task) = polling_task(cx.waker()) else {
            return Poll::Ready(Ok(None));
        };
        let task_word = task.word();
        let this = self.get_mut();
        let mut bridge = this.io.borrow_mut();
        if let Some((slot, word)) = this.armed {
            let res = bridge.poll_recv(slot, word, this.dst, task_word);
            if res.is_ready() {
                this.armed = None;
            }
            return res;
        }
        let Some((slot, word)) = bridge.start_recv(this.raw, this.dst.len(), task_word) else {
            return Poll::Ready(Ok(None));
        };
        this.armed = Some((slot, word));
        Poll::Pending
    }
}

impl Drop for TcpRecvFuture<'_> {
    fn drop(&mut self) {
        if let Some((slot, word)) = self.armed.take() {
            self.io.borrow_mut().cancel_recv(slot, word);
        }
    }
}

/// Future awaiting one batched `IORING_OP_SEND` (`MSG_NOSIGNAL`) for a TCP socket.
pub(crate) struct TcpSendFuture<'a> {
    io: TcpIo,
    raw: i32,
    src: &'a [u8],
    armed: Option<(u32, u64)>,
}

impl<'a> TcpSendFuture<'a> {
    pub(crate) fn new(io: TcpIo, raw: i32, src: &'a [u8]) -> Self {
        Self {
            io,
            raw,
            src,
            armed: None,
        }
    }
}

impl Future for TcpSendFuture<'_> {
    type Output = Result<Option<usize>, RtError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some(task) = polling_task(cx.waker()) else {
            return Poll::Ready(Ok(None));
        };
        let task_word = task.word();
        let this = self.get_mut();
        let mut bridge = this.io.borrow_mut();
        if let Some((slot, word)) = this.armed {
            let res = bridge.poll_send(slot, word, task_word);
            if res.is_ready() {
                this.armed = None;
            }
            return res;
        }
        let Some((slot, word)) = bridge.start_send(this.raw, this.src, task_word) else {
            return Poll::Ready(Ok(None));
        };
        this.armed = Some((slot, word));
        Poll::Pending
    }
}

impl Drop for TcpSendFuture<'_> {
    fn drop(&mut self) {
        if let Some((slot, word)) = self.armed.take() {
            self.io.borrow_mut().cancel_send(slot, word);
        }
    }
}

/// One thread's submission and completion rings.
#[derive(Debug)]
struct Ring {
    fd: OwnedFd,
    sq_head: NonNull<AtomicU32>,
    sq_tail: NonNull<AtomicU32>,
    sq_flags: NonNull<AtomicU32>,
    sq_array: NonNull<AtomicU32>,
    sqes: NonNull<Sqe>,
    sq_mask: u32,
    sq_next: u32,
    cq_head: NonNull<AtomicU32>,
    cq_tail: NonNull<AtomicU32>,
    cqes: NonNull<Cqe>,
    cq_mask: u32,
    cq_next: u32,
    _rings: Shared,
    _requests: Shared,
}

impl Ring {
    fn new() -> Result<Self, RtError> {
        let entries = rustix::param::page_size()
            .checked_div(size_of::<Sqe>())
            .and_then(|entries| u32::try_from(entries).ok())
            .unwrap_or(64)
            .max(64);
        let mut params = Params::asking(SETUP_FLAGS);
        // SAFETY: `params` is the kernel's `struct io_uring_params` (layout tested in `uring_state`).
        let fd = unsafe { libc::syscall(libc::SYS_io_uring_setup, entries, &raw mut params) };
        let Some(fd) = i32::try_from(fd).ok().filter(|fd| *fd >= 0) else {
            return Err(RtError::os("io_uring_setup"));
        };
        // SAFETY: fresh close-on-exec io_uring fd owned exclusively here.
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        if params.features & FEATURES != FEATURES {
            return Err(refused("io_uring_setup's features", Errno::OPNOTSUPP));
        }
        let (sq, cq) = (params.sq_off, params.cq_off);
        let span = |offset: u32, count: u32, each: usize| {
            usize::try_from(count)
                .ok()
                .and_then(|count| count.checked_mul(each))
                .zip(usize::try_from(offset).ok())
                .and_then(|(bytes, offset)| bytes.checked_add(offset))
                .ok_or(refused("io_uring_setup's sizes", Errno::OVERFLOW))
        };
        let rings = Shared::map(
            &fd,
            span(sq.array, params.sq_entries, size_of::<u32>())?.max(span(
                cq.cqes,
                params.cq_entries,
                size_of::<Cqe>(),
            )?),
            OFF_RINGS,
        )?;
        let requests = Shared::map(&fd, span(0, params.sq_entries, size_of::<Sqe>())?, OFF_SQES)?;
        let cq_head = rings.at::<AtomicU32>(cq.head, 1)?;
        Ok(Self {
            sq_head: rings.at(sq.head, 1)?,
            sq_tail: rings.at(sq.tail, 1)?,
            sq_flags: rings.at(sq.flags, 1)?,
            sq_array: rings.at(sq.array, params.sq_entries)?,
            sqes: requests.at(0, params.sq_entries)?,
            sq_mask: params.sq_entries.saturating_sub(1),
            sq_next: 0,
            cq_head,
            cq_tail: rings.at(cq.tail, 1)?,
            cqes: rings.at(cq.cqes, params.cq_entries)?,
            cq_mask: params.cq_entries.saturating_sub(1),
            cq_next: 0,
            fd,
            _rings: rings,
            _requests: requests,
        })
    }

    fn word(at: &NonNull<AtomicU32>) -> &AtomicU32 {
        // SAFETY: validated inside `Shared::at` and kept alive by `_rings`.
        unsafe { at.as_ref() }
    }

    fn unsubmitted(&self) -> u32 {
        self.sq_next
            .wrapping_sub(Self::word(&self.sq_head).load(Ordering::Acquire))
    }

    fn completed(&self) -> bool {
        Self::word(&self.cq_tail).load(Ordering::Acquire) != self.cq_next
    }

    fn owed(&self) -> bool {
        Self::word(&self.sq_flags).load(Ordering::Acquire) & SQ_OWES != 0
    }

    fn push(&mut self, request: Sqe) -> Result<(), RtError> {
        if self.unsubmitted() > self.sq_mask {
            self.enter(0, 0, None)
                .map_err(|e| refused("io_uring_enter(submit)", e))?;
            if self.unsubmitted() > self.sq_mask {
                return Err(refused("io_uring_enter(submit)", Errno::BUSY));
            }
        }
        let at = place(self.sq_next, self.sq_mask);
        // SAFETY: `at <= sq_mask`, inside both mappings; kernel only reads after `sq_tail` Release.
        unsafe {
            self.sqes.add(at).write(request);
            self.sq_array
                .add(at)
                .as_ref()
                .store(u32::try_from(at).unwrap_or(0), Ordering::Relaxed);
        }
        self.sq_next = self.sq_next.wrapping_add(1);
        Self::word(&self.sq_tail).store(self.sq_next, Ordering::Release);
        Ok(())
    }

    fn peek(&self) -> Option<Cqe> {
        self.completed().then(|| {
            // SAFETY: `place(cq_next, cq_mask)` is inside `cqes` and published by kernel `cq_tail`.
            unsafe { self.cqes.add(place(self.cq_next, self.cq_mask)).read() }
        })
    }

    fn take(&mut self) -> Option<Cqe> {
        let cqe = self.peek()?;
        self.cq_next = self.cq_next.wrapping_add(1);
        Self::word(&self.cq_head).store(self.cq_next, Ordering::Release);
        Some(cqe)
    }

    fn enter(&self, least: u32, flags: u32, timeout: Option<&KernelTimespec>) -> Result<(), Errno> {
        let arg = timeout.map(|ts| {
            GetEventsArg::until(u64::try_from(std::ptr::from_ref(ts).addr()).unwrap_or(0))
        });
        let (arg_at, arg_bytes, flags) = match &arg {
            Some(arg) => (
                std::ptr::from_ref(arg),
                size_of::<GetEventsArg>(),
                flags | ENTER_EXT_ARG,
            ),
            None => (std::ptr::null(), 0, flags),
        };
        // SAFETY: `self.fd` is open; `arg` and `ts` live across the call; pinned send/pbuf buffers
        // stay owned by `TcpBridge` until their CQEs are reaped.
        let taken = unsafe {
            libc::syscall(
                libc::SYS_io_uring_enter,
                self.fd.as_raw_fd(),
                self.unsubmitted(),
                least,
                flags,
                arg_at,
                arg_bytes,
            )
        };
        if taken < 0 {
            let code = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
            return Err(Errno::from_raw_os_error(code));
        }
        Ok(())
    }
}

/// The Linux `io_uring` shard driver (readiness + completion-based TCP).
#[derive(Debug)]
pub struct UringDriver {
    ring: Ring,
    efd: KickFd,
    epoch: u64,
    nops: Vec<u64>,
    edges: EdgeTable,
    once: OneShots,
    touched: Vec<u64>,
    late: Vec<u64>,
    slack: Slack,
    tcp_io: TcpIo,
}

impl UringDriver {
    /// Builds the driver over its registry-owned eventfd on the shard thread. Returns an error on
    /// kernels < 6.1, seccomp restrictions, `kernel.io_uring_disabled`, or memory limits so
    /// [`crate::driver::os_driver`] automatically falls back to [`crate::epoll::EpollDriver`].
    pub fn with_eventfd(efd: KickFd) -> Result<Self, RtError> {
        let ring = Ring::new()?;
        let ring_fd = ring.fd.as_raw_fd();
        let tcp_io = TcpIo::new(TcpBridge::new(ring_fd));
        let mut driver = Self {
            ring,
            efd,
            epoch: crate::machine::clock::shard_clock_ns(),
            nops: Vec::new(),
            edges: EdgeTable::new(),
            once: OneShots::default(),
            touched: Vec::new(),
            late: Vec::new(),
            slack: Slack::default(),
            tcp_io,
        };
        driver.watch_kick()?;
        driver
            .ring
            .enter(0, ENTER_GETEVENTS, None)
            .map_err(|e| refused("io_uring_enter", e))?;
        match driver.ring.peek().map(|cqe| cqe.outcome()) {
            Some(Err(code)) => Err(RtError::DriverRefused {
                call: "io_uring poll",
                code: Some(code),
            }),
            _ => Ok(driver),
        }
    }

    fn watch_kick(&mut self) -> Result<(), RtError> {
        let raw = self.efd.raw().ok_or(RtError::DriverLost)?;
        self.ring.push(Sqe::poll_edges(raw, POLLIN, KICK_WORD))
    }

    fn take_back(&mut self, word: u64) {
        if self.ring.push(Sqe::removal(word)).is_err() {
            self.late.push(word);
        }
    }

    fn drain_tcp_sqes(&mut self) -> Result<(), RtError> {
        let mut bridge = self.tcp_io.borrow_mut();
        while let Some(sqe) = bridge.pending_sqes.pop_front() {
            if let Err(err) = self.ring.push(sqe) {
                bridge.pending_sqes.push_front(sqe);
                return Err(err);
            }
        }
        Ok(())
    }

    fn harvest(&mut self, out: &mut Vec<Completion>) -> Result<(), RtError> {
        while let Some(cqe) = self.ring.take() {
            match Word::of(cqe.user_data) {
                Word::Removal | Word::Cancel => {}
                Word::Kick if cqe.outcome() == Err(Errno::CANCELED.raw_os_error()) => {}
                Word::Kick if cqe.goes_on() => {}
                Word::Kick => self.watch_kick().map_err(|_| RtError::DriverLost)?,
                Word::TcpRecv(slot) => {
                    if let Some(task_word) = self.tcp_io.borrow_mut().complete_recv(slot, cqe) {
                        out.push(Completion {
                            user_data: task_word,
                            result: 0,
                        });
                    }
                }
                Word::TcpSend(slot) => {
                    if let Some(task_word) = self.tcp_io.borrow_mut().complete_send(slot, cqe) {
                        out.push(Completion {
                            user_data: task_word,
                            result: 0,
                        });
                    }
                }
                Word::Once(raw) => {
                    if let Some(tag) = self.once.completed(raw, cqe.user_data) {
                        let news = match cqe.outcome() {
                            Ok(bits) => HandleNews {
                                fired: edge_of(bits).0,
                                refused: None,
                            },
                            Err(code) => refusal(code),
                        };
                        out.push(Completion {
                            user_data: tag,
                            result: news.result(),
                        });
                    }
                }
                Word::Socket => self.socket_told(cqe, out),
            }
        }
        for word in self.touched.drain(..) {
            out.extend(self.edges.deliver(word));
        }
        Ok(())
    }

    fn socket_told(&mut self, cqe: Cqe, out: &mut Vec<Completion>) {
        let word = cqe.user_data;
        let Some(raw) = self.edges.raw_of(word) else {
            return;
        };
        let told = cqe.outcome().and_then(|bits| {
            let (fired, ended) = edge_of(bits);
            self.edges.note(word, fired, ended);
            self.touched.push(word);
            if cqe.goes_on() {
                return Ok(());
            }
            self.ring
                .push(Sqe::poll_edges(raw, SOCKET_EVENTS, word))
                .map_err(|_| Errno::BUSY.raw_os_error())
        });
        if let Err(code) = told
            && let Some(tag) = self.edges.refuse(raw, word)
        {
            out.push(Completion {
                user_data: tag,
                result: refusal(code).result(),
            });
        }
    }

    fn renew(&mut self, out: &mut Vec<Completion>) -> Result<(), RtError> {
        self.take_back(KICK_WORD);
        self.watch_kick()?;
        for slot in 0..self.edges.slots() {
            if let Some((raw, before, word)) = self.edges.renew(slot) {
                self.take_back(before);
                self.ring.push(Sqe::poll_edges(raw, SOCKET_EVENTS, word))?;
            }
        }
        for (word, tag) in self.once.take_all() {
            self.take_back(word);
            out.push(Completion {
                user_data: tag,
                result: BOTH.bits(),
            });
        }
        Ok(())
    }
}

const BOTH: Readiness = Readiness::READ.union(Readiness::WRITE);

fn refusal(code: i32) -> HandleNews {
    HandleNews {
        fired: Readiness::NONE,
        refused: Some(Refusal {
            directions: BOTH,
            code,
        }),
    }
}

impl Drop for UringDriver {
    fn drop(&mut self) {
        let mut words = std::mem::take(&mut self.late);
        words.extend(self.edges.words());
        words.extend(self.once.take_all().map(|(word, _)| word));
        words.push(KICK_WORD);
        for &word in &words {
            if self.ring.push(Sqe::removal(word)).is_err() {
                break;
            }
        }
        let cancels = self.tcp_io.borrow_mut().collect_cancel_words();
        for &word in &cancels {
            if self.ring.push(Sqe::async_cancel(word)).is_err() {
                break;
            }
        }
        let total = words.len().saturating_add(cancels.len());
        for _ in 0..=total {
            if self.ring.enter(0, ENTER_GETEVENTS, None).is_err() {
                break;
            }
            while self.ring.take().is_some() {}
            if self.ring.unsubmitted() == 0 && !self.ring.owed() {
                break;
            }
        }
        self.tcp_io.borrow_mut().shutdown(self.ring.fd.as_raw_fd());
    }
}

impl Driver for UringDriver {
    fn kind(&self) -> DriverKind {
        DriverKind::IoUring
    }

    fn kick_handle(&self) -> Kick {
        Kick::Eventfd(self.efd)
    }

    fn now_ns(&self) -> u64 {
        nanos_since(self.epoch)
    }

    fn clock(&self) -> crate::driver::Clock {
        crate::driver::Clock::Since(self.epoch)
    }

    fn tcp_io(&self) -> Option<TcpIo> {
        Some(self.tcp_io.clone())
    }

    fn wait(&mut self, timeout_ns: Option<u64>, out: &mut Vec<Completion>) -> Result<(), RtError> {
        let mut at_once = timeout_ns == Some(0);
        if !self.nops.is_empty() {
            out.extend(self.nops.drain(..).map(|user_data| Completion {
                user_data,
                result: 0,
            }));
            at_once = true;
        }
        at_once |= self.edges.drain_pending(out);
        for word in std::mem::take(&mut self.late) {
            self.take_back(word);
        }
        self.drain_tcp_sqes()?;
        let asked = if !at_once && !self.ring.completed() {
            let timeout = timeout_ns.map(kernel_timespec);
            self.ring.enter(1, ENTER_GETEVENTS, timeout.as_ref())
        } else if self.ring.unsubmitted() > 0 || self.ring.owed() {
            self.ring.enter(0, ENTER_GETEVENTS, None)
        } else {
            Ok(())
        };
        let outcome = match asked {
            Ok(()) | Err(Errno::INTR | Errno::TIME) => Ok(()),
            Err(Errno::BADF) => return Err(RtError::DriverLost),
            Err(Errno::BADR) => self.renew(out),
            Err(other) => Err(refused("io_uring_enter", other)),
        };
        self.harvest(out)?;
        outcome
    }

    fn submit_nop(&mut self, user_data: u64) -> Result<(), RtError> {
        self.nops.push(user_data);
        Ok(())
    }

    fn arm(&mut self, raw: i32, want: Readiness, tag: u64) -> Result<(), RtError> {
        if raw < 0 {
            return Err(refused("io_uring poll", Errno::BADF));
        }
        if is_socket_tag(tag) && socket_gen_of(tag) != 0 {
            let stale = self.edges.other_at(raw, tag);
            return match self.edges.arm(raw, want, tag)? {
                ArmAction::None => Ok(()),
                ArmAction::Add { data } | ArmAction::Replace { data } => {
                    if let Some(stale) = stale {
                        self.take_back(stale);
                    }
                    self.ring
                        .push(Sqe::poll_edges(raw, SOCKET_EVENTS, data))
                        .inspect_err(|_| self.edges.rollback_add(raw, data))
                }
            };
        }
        let mut events = 0;
        if want.contains(Readiness::READ) {
            events |= POLLIN;
        }
        if want.contains(Readiness::WRITE) {
            events |= POLLOUT;
        }
        let (word, before) = self.once.arm(raw, tag);
        if let Some(before) = before {
            self.take_back(before);
        }
        self.ring
            .push(Sqe::poll_once(raw, events, word))
            .inspect_err(|_| {
                let _ = self.once.disarm(raw);
            })
    }

    fn disarm(&mut self, raw: i32) {
        self.edges.disarm(raw);
        if let Some(word) = self.once.disarm(raw) {
            self.take_back(word);
        }
    }

    fn clear_readiness(&mut self, raw: i32, direction: Readiness, tag: u64) {
        if is_socket_tag(tag) && socket_gen_of(tag) != 0 {
            self.edges.clear_readiness(raw, direction, tag);
        }
    }

    fn deregister(&mut self, raw: i32, tag: u64) {
        if let Some(word) = self.edges.word_of(raw, tag)
            && self.edges.deregister(raw, tag)
        {
            self.take_back(word);
        }
        self.tcp_io.borrow_mut().cancel_fd(raw);
    }

    fn reserve_handles(&mut self, handles: usize) -> Result<(), RtError> {
        self.edges.reserve_handles(handles);
        Ok(())
    }

    fn has_pending(&self) -> bool {
        !self.nops.is_empty()
            || self.edges.has_pending()
            || self.ring.completed()
            || self.ring.owed()
            || self.ring.unsubmitted() > 0
            || !self.late.is_empty()
            || self.tcp_io.borrow().has_pending_sqes()
    }

    fn set_timer_slack_ns(&mut self, slack_ns: u64) -> Result<(), RtError> {
        self.slack.set(slack_ns)
    }
}
