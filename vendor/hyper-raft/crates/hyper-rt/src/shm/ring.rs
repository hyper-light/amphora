//! Safe, `unsafe`-free bidirectional shared-memory SPSC ring channel and listener.
//!
//! All reads and writes go through [`super::os::Mapping`]'s atomic copy-out/copy-in primitives and
//! locally validated monotonic ring cursors.

use std::path::Path;
use std::sync::atomic::{Ordering, fence};
use std::time::{Duration, Instant};

use super::layout::{
    FRAME_HEADER_BYTES, FRAME_MAGIC, OFF_CLOSED_CREATOR, OFF_CLOSED_PEER, OFF_MAGIC,
    OFF_RING_BYTES, OFF_VERSION, RingOffsets, RingSide, SHM_MAGIC, SHM_VERSION, ShmError,
    frame_wire_bytes, max_payload_bytes, validate_capacity,
};
use super::os::{
    Mapping, OsListener, WakeChannel, client_handshake, connect_ctrl_async, connect_ctrl_blocking,
    create_pair, server_handshake,
};
use crate::local::PeerIdentity;

fn init_shm_header(mapping: &Mapping, ring_bytes: usize) {
    let cap = u32::try_from(ring_bytes).unwrap_or(0);
    if let Some(a) = mapping.atomic_u32(OFF_VERSION) {
        a.store(SHM_VERSION, Ordering::Relaxed);
    }
    if let Some(a) = mapping.atomic_u32(OFF_RING_BYTES) {
        a.store(cap, Ordering::Relaxed);
    }
    if let Some(a) = mapping.atomic_u32(OFF_CLOSED_CREATOR) {
        a.store(0, Ordering::Relaxed);
    }
    if let Some(a) = mapping.atomic_u32(OFF_CLOSED_PEER) {
        a.store(0, Ordering::Relaxed);
    }
    for side in [RingSide::Creator, RingSide::Peer] {
        let tx = side.tx_offsets(ring_bytes);
        if let Some(a) = mapping.atomic_u64(tx.tail) {
            a.store(0, Ordering::Relaxed);
        }
        if let Some(a) = mapping.atomic_u32(tx.prod_parked) {
            a.store(0, Ordering::Relaxed);
        }
        if let Some(a) = mapping.atomic_u64(tx.head) {
            a.store(0, Ordering::Relaxed);
        }
        if let Some(a) = mapping.atomic_u32(tx.cons_parked) {
            a.store(0, Ordering::Relaxed);
        }
    }
    if let Some(a) = mapping.atomic_u64(OFF_MAGIC) {
        a.store(SHM_MAGIC, Ordering::Release);
    }
}

fn verify_shm_header(mapping: &Mapping, expected_ring_bytes: usize) -> Result<(), ShmError> {
    let magic = mapping
        .atomic_u64(OFF_MAGIC)
        .ok_or(ShmError::InvalidHeader)?
        .load(Ordering::Acquire);
    let version = mapping
        .atomic_u32(OFF_VERSION)
        .ok_or(ShmError::InvalidHeader)?
        .load(Ordering::Acquire);
    let ring = mapping
        .atomic_u32(OFF_RING_BYTES)
        .ok_or(ShmError::InvalidHeader)?
        .load(Ordering::Acquire);
    let expected = u32::try_from(expected_ring_bytes).map_err(|_| ShmError::InvalidHeader)?;
    if magic != SHM_MAGIC || version != SHM_VERSION || ring != expected {
        return Err(ShmError::InvalidHeader);
    }
    Ok(())
}

/// Server-side listener accepting cross-process [`ShmChannel`] connections on a local socket path.
#[derive(Debug)]
pub struct ShmListener {
    inner: OsListener,
    ring_bytes: usize,
}

impl ShmListener {
    /// Binds a shared-memory listener at `path` where each accepted channel has `ring_bytes` bytes
    /// per direction (must be a power of two in [`super::MIN_RING_BYTES`]..=[`super::MAX_RING_BYTES`]).
    pub fn bind(path: &Path, ring_bytes: usize) -> Result<Self, ShmError> {
        let _ = validate_capacity(ring_bytes)?;
        let inner = OsListener::bind(path)?;
        Ok(Self { inner, ring_bytes })
    }

    /// Blocks the calling thread until a peer connects and completes the sealed-SHM handshake.
    pub fn accept_blocking(&self) -> Result<ShmChannel, ShmError> {
        let ctrl = self.inner.accept_blocking()?;
        let ring_bytes = self.ring_bytes;
        let (mapping, wake) =
            server_handshake(ctrl, ring_bytes, |m| init_shm_header(m, ring_bytes))?;
        Ok(ShmChannel::from_parts(
            mapping,
            wake,
            RingSide::Creator,
            ring_bytes,
        ))
    }

    /// Awaits a peer connection on the current `hyper-rt` shard and completes the sealed-SHM handshake.
    pub async fn accept(&self) -> Result<ShmChannel, ShmError> {
        loop {
            if let Some(ctrl) = self.inner.accept_nonblock()? {
                let ring_bytes = self.ring_bytes;
                let (mapping, wake) =
                    server_handshake(ctrl, ring_bytes, |m| init_shm_header(m, ring_bytes))?;
                return Ok(ShmChannel::from_parts(
                    mapping,
                    wake,
                    RingSide::Creator,
                    ring_bytes,
                ));
            }
            crate::readiness::readable(self.inner.raw_fd()).await?;
        }
    }
}

/// Bidirectional cross-process shared-memory SPSC ring channel.
///
/// Every read atomically copies frame headers and payloads into caller-owned buffers before any
/// validation or parsing, and every peer head/tail cursor is bounds- and monotonicity-checked
/// against locally cached shadow cursors.
#[derive(Debug)]
pub struct ShmChannel {
    mapping: Mapping,
    wake: WakeChannel,
    side: RingSide,
    ring_bytes: usize,
    tx: RingOffsets,
    rx: RingOffsets,
    /// Local shadow of outbound write cursor (monotonically non-decreasing).
    tx_tail: u64,
    /// Last validated outbound peer read cursor (monotonically non-decreasing).
    tx_peer_head: u64,
    /// Local shadow of inbound read cursor (monotonically non-decreasing).
    rx_head: u64,
    /// Last validated inbound peer write cursor (monotonically non-decreasing).
    rx_peer_tail: u64,
    closed: bool,
}

impl Drop for ShmChannel {
    fn drop(&mut self) {
        self.close();
    }
}

impl ShmChannel {
    fn from_parts(mapping: Mapping, wake: WakeChannel, side: RingSide, ring_bytes: usize) -> Self {
        Self {
            mapping,
            wake,
            side,
            ring_bytes,
            tx: side.tx_offsets(ring_bytes),
            rx: side.rx_offsets(ring_bytes),
            tx_tail: 0,
            tx_peer_head: 0,
            rx_head: 0,
            rx_peer_tail: 0,
            closed: false,
        }
    }

    /// Creates a connected bidirectional pair with `ring_bytes` bytes per direction.
    pub fn pair(ring_bytes: usize) -> Result<(Self, Self), ShmError> {
        let _ = validate_capacity(ring_bytes)?;
        let ((map_a, wake_a), (map_b, wake_b)) =
            create_pair(ring_bytes, |m| init_shm_header(m, ring_bytes))?;
        verify_shm_header(&map_b, ring_bytes)?;
        Ok((
            Self::from_parts(map_a, wake_a, RingSide::Creator, ring_bytes),
            Self::from_parts(map_b, wake_b, RingSide::Peer, ring_bytes),
        ))
    }

    /// Connects to a [`ShmListener`] bound at `path` (blocking thread API).
    pub fn connect_blocking(path: &Path) -> Result<Self, ShmError> {
        let ctrl = connect_ctrl_blocking(path)?;
        let (mapping, wake, ring_bytes) = client_handshake(ctrl)?;
        verify_shm_header(&mapping, ring_bytes)?;
        Ok(Self::from_parts(mapping, wake, RingSide::Peer, ring_bytes))
    }

    /// Connects to a [`ShmListener`] bound at `path` on the current `hyper-rt` shard.
    pub async fn connect(path: &Path) -> Result<Self, ShmError> {
        let ctrl = connect_ctrl_async(path).await?;
        let (mapping, wake, ring_bytes) = client_handshake(ctrl)?;
        verify_shm_header(&mapping, ring_bytes)?;
        Ok(Self::from_parts(mapping, wake, RingSide::Peer, ring_bytes))
    }

    /// Per-direction ring byte capacity.
    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.ring_bytes
    }

    /// Maximum single-frame payload size in bytes accepted by [`Self::try_send`] / [`Self::send`].
    #[must_use]
    pub const fn max_message_bytes(&self) -> usize {
        max_payload_bytes(self.ring_bytes)
    }

    /// Kernel-verified identity of the connected peer process.
    pub fn peer_identity(&self) -> Result<PeerIdentity, ShmError> {
        self.wake.peer_identity()
    }

    /// Explicitly closes this endpoint, publishing the closed bit and waking a parked peer.
    pub fn close(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        if let Some(flag) = self.mapping.atomic_u32(self.side.own_closed_offset()) {
            flag.store(1, Ordering::Release);
        }
        fence(Ordering::SeqCst);
        self.wake.wake();
        self.wake.shutdown();
    }

    fn peer_closed(&self) -> bool {
        self.mapping
            .atomic_u32(self.side.peer_closed_offset())
            .is_some_and(|flag| flag.load(Ordering::Acquire) != 0)
    }

    /// Loads and validates the peer's RX head (for our TX ring).
    fn load_validated_tx_peer_head(&mut self) -> Result<u64, ShmError> {
        let head = self
            .mapping
            .atomic_u64(self.tx.head)
            .ok_or(ShmError::InvalidHeader)?
            .load(Ordering::Acquire);
        let cap = u64::try_from(self.ring_bytes).map_err(|_| ShmError::CorruptIndex)?;
        if head < self.tx_peer_head
            || head > self.tx_tail
            || self.tx_tail.saturating_sub(head) > cap
        {
            return Err(ShmError::CorruptIndex);
        }
        self.tx_peer_head = head;
        Ok(head)
    }

    /// Loads and validates the peer's TX tail (for our RX ring).
    fn load_validated_rx_peer_tail(&mut self) -> Result<u64, ShmError> {
        let tail = self
            .mapping
            .atomic_u64(self.rx.tail)
            .ok_or(ShmError::InvalidHeader)?
            .load(Ordering::Acquire);
        let cap = u64::try_from(self.ring_bytes).map_err(|_| ShmError::CorruptIndex)?;
        if tail < self.rx_peer_tail
            || tail < self.rx_head
            || tail.saturating_sub(self.rx_head) > cap
        {
            return Err(ShmError::CorruptIndex);
        }
        self.rx_peer_tail = tail;
        Ok(tail)
    }

    /// Atomically writes `src` into a wrap-around ring starting at monotonic byte cursor `cursor`.
    fn copy_ring_write(&self, base: usize, cursor: u64, src: &[u8]) -> Result<(), ShmError> {
        let mask = self.ring_bytes.saturating_sub(1);
        let start = usize::try_from(cursor & u64::try_from(mask).unwrap_or(0))
            .map_err(|_| ShmError::CorruptIndex)?;
        let first_len = self.ring_bytes.saturating_sub(start).min(src.len());
        let first = src.get(..first_len).ok_or(ShmError::CorruptIndex)?;
        if !self.mapping.copy_to_shm(base.saturating_add(start), first) {
            return Err(ShmError::CorruptIndex);
        }
        let rest_len = src.len().saturating_sub(first_len);
        if rest_len > 0 {
            let rest = src.get(first_len..).ok_or(ShmError::CorruptIndex)?;
            if !self.mapping.copy_to_shm(base, rest) {
                return Err(ShmError::CorruptIndex);
            }
        }
        Ok(())
    }

    /// Atomically copies `dst.len()` bytes out of a wrap-around ring starting at `cursor`.
    fn copy_ring_read(&self, base: usize, cursor: u64, dst: &mut [u8]) -> Result<(), ShmError> {
        let mask = self.ring_bytes.saturating_sub(1);
        let start = usize::try_from(cursor & u64::try_from(mask).unwrap_or(0))
            .map_err(|_| ShmError::CorruptIndex)?;
        let first_len = self.ring_bytes.saturating_sub(start).min(dst.len());
        let first = dst.get_mut(..first_len).ok_or(ShmError::CorruptIndex)?;
        if !self
            .mapping
            .copy_from_shm(base.saturating_add(start), first)
        {
            return Err(ShmError::CorruptIndex);
        }
        let rest_len = dst.len().saturating_sub(first_len);
        if rest_len > 0 {
            let rest = dst.get_mut(first_len..).ok_or(ShmError::CorruptIndex)?;
            if !self.mapping.copy_from_shm(base, rest) {
                return Err(ShmError::CorruptIndex);
            }
        }
        Ok(())
    }

    /// Attempts to enqueue one framed message without blocking.
    ///
    /// Returns `Ok(())` on success, `Err(ShmError::WouldBlock)` when the ring lacks space,
    /// `Err(ShmError::PeerDisconnected)` if the peer closed, or `Err(ShmError::CorruptIndex)` if
    /// the peer corrupted its shared head cursor.
    pub fn try_send(&mut self, payload: &[u8]) -> Result<(), ShmError> {
        if self.closed || self.peer_closed() {
            return Err(ShmError::PeerDisconnected);
        }
        let max = self.max_message_bytes();
        if payload.len() > max {
            return Err(ShmError::MessageTooLarge {
                len: payload.len(),
                max,
            });
        }
        let wire_bytes = frame_wire_bytes(payload.len()).ok_or(ShmError::MessageTooLarge {
            len: payload.len(),
            max,
        })?;
        let head = self.load_validated_tx_peer_head()?;
        let used = usize::try_from(self.tx_tail.saturating_sub(head))
            .map_err(|_| ShmError::CorruptIndex)?;
        let free = self.ring_bytes.saturating_sub(used);
        if wire_bytes > free {
            return Err(ShmError::WouldBlock);
        }

        let len_u32 = u32::try_from(payload.len()).map_err(|_| ShmError::MessageTooLarge {
            len: payload.len(),
            max,
        })?;
        let mut hdr = [0u8; FRAME_HEADER_BYTES];
        if let Some(s) = hdr.get_mut(0..4) {
            s.copy_from_slice(&len_u32.to_le_bytes());
        }
        if let Some(s) = hdr.get_mut(4..8) {
            s.copy_from_slice(&FRAME_MAGIC.to_le_bytes());
        }
        let cursor = self.tx_tail;
        self.copy_ring_write(self.tx.data, cursor, &hdr)?;
        let payload_cursor = cursor.saturating_add(u64::try_from(FRAME_HEADER_BYTES).unwrap_or(8));
        self.copy_ring_write(self.tx.data, payload_cursor, payload)?;

        let new_tail = cursor
            .checked_add(u64::try_from(wire_bytes).map_err(|_| ShmError::CorruptIndex)?)
            .ok_or(ShmError::CorruptIndex)?;
        self.tx_tail = new_tail;
        self.mapping
            .atomic_u64(self.tx.tail)
            .ok_or(ShmError::InvalidHeader)?
            .store(new_tail, Ordering::Release);
        fence(Ordering::SeqCst);
        if self
            .mapping
            .atomic_u32(self.tx.cons_parked)
            .is_some_and(|p| p.load(Ordering::Acquire) != 0)
        {
            self.wake.wake();
        }
        Ok(())
    }

    /// Sends one framed message, parking in the OS kernel (`0%` idle CPU) when the ring is full.
    pub fn send_blocking(
        &mut self,
        payload: &[u8],
        timeout: Option<Duration>,
    ) -> Result<(), ShmError> {
        let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
        loop {
            match self.try_send(payload) {
                Ok(()) => return Ok(()),
                Err(ShmError::WouldBlock) => {}
                Err(e) => return Err(e),
            }
            if let Some(flag) = self.mapping.atomic_u32(self.tx.prod_parked) {
                flag.store(1, Ordering::SeqCst);
            }
            let retry = self.try_send(payload);
            if !matches!(retry, Err(ShmError::WouldBlock)) {
                if let Some(flag) = self.mapping.atomic_u32(self.tx.prod_parked) {
                    flag.store(0, Ordering::Release);
                }
                return retry;
            }
            let rem = match deadline {
                None => None,
                Some(end) => {
                    let now = Instant::now();
                    if now >= end {
                        if let Some(flag) = self.mapping.atomic_u32(self.tx.prod_parked) {
                            flag.store(0, Ordering::Release);
                        }
                        return Err(ShmError::WouldBlock);
                    }
                    Some(end.saturating_duration_since(now))
                }
            };
            let waited = self.wake.wait_blocking(rem);
            if let Some(flag) = self.mapping.atomic_u32(self.tx.prod_parked) {
                flag.store(0, Ordering::Release);
            }
            if !waited? {
                return Err(ShmError::WouldBlock);
            }
        }
    }

    /// Sends one framed message on the current `hyper-rt` shard, parking via the shard's driver
    /// (`0%` idle CPU) when the ring is full.
    pub async fn send(&mut self, payload: &[u8]) -> Result<(), ShmError> {
        loop {
            match self.try_send(payload) {
                Ok(()) => return Ok(()),
                Err(ShmError::WouldBlock) => {}
                Err(e) => return Err(e),
            }
            if let Some(flag) = self.mapping.atomic_u32(self.tx.prod_parked) {
                flag.store(1, Ordering::SeqCst);
            }
            let retry = self.try_send(payload);
            if !matches!(retry, Err(ShmError::WouldBlock)) {
                if let Some(flag) = self.mapping.atomic_u32(self.tx.prod_parked) {
                    flag.store(0, Ordering::Release);
                }
                return retry;
            }
            let waited = self.wake.wait_async().await;
            if let Some(flag) = self.mapping.atomic_u32(self.tx.prod_parked) {
                flag.store(0, Ordering::Release);
            }
            waited?;
        }
    }

    /// Inspects and validates the next queued frame header via copy-out without advancing `rx_head`.
    /// Returns `Ok(None)` when empty, or `Ok(Some((payload_len, wire_bytes)))`.
    fn peek_next_frame(&mut self) -> Result<Option<(usize, usize)>, ShmError> {
        let tail = self.load_validated_rx_peer_tail()?;
        let available = usize::try_from(tail.saturating_sub(self.rx_head))
            .map_err(|_| ShmError::CorruptIndex)?;
        if available == 0 {
            return Ok(None);
        }
        if available < FRAME_HEADER_BYTES {
            return Err(ShmError::CorruptFrame);
        }
        // Copy-out-before-parse: copy 8-byte header into private stack array first.
        let mut hdr = [0u8; FRAME_HEADER_BYTES];
        self.copy_ring_read(self.rx.data, self.rx_head, &mut hdr)?;
        let len_bytes: [u8; 4] = hdr
            .get(0..4)
            .and_then(|s| s.try_into().ok())
            .ok_or(ShmError::CorruptFrame)?;
        let magic_bytes: [u8; 4] = hdr
            .get(4..8)
            .and_then(|s| s.try_into().ok())
            .ok_or(ShmError::CorruptFrame)?;
        let payload_len =
            usize::try_from(u32::from_le_bytes(len_bytes)).map_err(|_| ShmError::CorruptFrame)?;
        let magic = u32::from_le_bytes(magic_bytes);
        if magic != FRAME_MAGIC || payload_len > self.max_message_bytes() {
            return Err(ShmError::CorruptFrame);
        }
        let wire_bytes = frame_wire_bytes(payload_len).ok_or(ShmError::CorruptFrame)?;
        if wire_bytes > available {
            return Err(ShmError::CorruptFrame);
        }
        Ok(Some((payload_len, wire_bytes)))
    }

    /// Attempts to receive one framed message by atomic copy-out into caller-owned `dst`.
    ///
    /// Returns `Ok(Some(len))` when a frame was copied into `dst[..len]`, `Ok(None)` when no frame
    /// is queued yet, `Err(ShmError::BufferTooSmall { needed, available })` without consuming the
    /// frame if `dst` is too short, or a typed corruption/disconnect error.
    pub fn try_recv_into(&mut self, dst: &mut [u8]) -> Result<Option<usize>, ShmError> {
        let Some((payload_len, wire_bytes)) = self.peek_next_frame()? else {
            if self.peer_closed() {
                return Err(ShmError::PeerDisconnected);
            }
            return Ok(None);
        };
        if dst.len() < payload_len {
            return Err(ShmError::BufferTooSmall {
                needed: payload_len,
                available: dst.len(),
            });
        }
        let payload_cursor = self
            .rx_head
            .saturating_add(u64::try_from(FRAME_HEADER_BYTES).unwrap_or(8));
        let slice = dst.get_mut(..payload_len).ok_or(ShmError::CorruptFrame)?;
        self.copy_ring_read(self.rx.data, payload_cursor, slice)?;

        let new_head = self
            .rx_head
            .checked_add(u64::try_from(wire_bytes).map_err(|_| ShmError::CorruptIndex)?)
            .ok_or(ShmError::CorruptIndex)?;
        self.rx_head = new_head;
        self.mapping
            .atomic_u64(self.rx.head)
            .ok_or(ShmError::InvalidHeader)?
            .store(new_head, Ordering::Release);
        fence(Ordering::SeqCst);
        if self
            .mapping
            .atomic_u32(self.rx.prod_parked)
            .is_some_and(|p| p.load(Ordering::Acquire) != 0)
        {
            self.wake.wake();
        }
        Ok(Some(payload_len))
    }

    /// Attempts to receive one framed message into a newly allocated owned `Vec<u8>`.
    pub fn try_recv_vec(&mut self) -> Result<Option<Vec<u8>>, ShmError> {
        let Some((payload_len, _)) = self.peek_next_frame()? else {
            if self.peer_closed() {
                return Err(ShmError::PeerDisconnected);
            }
            return Ok(None);
        };
        let mut buf = Vec::new();
        buf.try_reserve_exact(payload_len)
            .map_err(|_| ShmError::Os {
                call: "try_reserve_exact",
                code: None,
            })?;
        buf.resize(payload_len, 0);
        match self.try_recv_into(&mut buf)? {
            Some(n) => {
                buf.truncate(n);
                Ok(Some(buf))
            }
            None => Ok(None),
        }
    }

    /// Receives one framed message into `dst`, parking in the OS kernel (`0%` idle CPU) until a
    /// frame arrives, the peer disconnects/dies, or `timeout` elapses.
    pub fn recv_blocking(
        &mut self,
        dst: &mut [u8],
        timeout: Option<Duration>,
    ) -> Result<usize, ShmError> {
        let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
        loop {
            if let Some(n) = self.try_recv_into(dst)? {
                return Ok(n);
            }
            if let Some(flag) = self.mapping.atomic_u32(self.rx.cons_parked) {
                flag.store(1, Ordering::SeqCst);
            }
            let recheck = self.try_recv_into(dst);
            match recheck {
                Ok(Some(n)) => {
                    if let Some(flag) = self.mapping.atomic_u32(self.rx.cons_parked) {
                        flag.store(0, Ordering::Release);
                    }
                    return Ok(n);
                }
                Err(e) => {
                    if let Some(flag) = self.mapping.atomic_u32(self.rx.cons_parked) {
                        flag.store(0, Ordering::Release);
                    }
                    return Err(e);
                }
                Ok(None) => {}
            }
            let rem = match deadline {
                None => None,
                Some(end) => {
                    let now = Instant::now();
                    if now >= end {
                        if let Some(flag) = self.mapping.atomic_u32(self.rx.cons_parked) {
                            flag.store(0, Ordering::Release);
                        }
                        return Err(ShmError::WouldBlock);
                    }
                    Some(end.saturating_duration_since(now))
                }
            };
            let waited = self.wake.wait_blocking(rem);
            if let Some(flag) = self.mapping.atomic_u32(self.rx.cons_parked) {
                flag.store(0, Ordering::Release);
            }
            match waited {
                Ok(true) => {}
                Ok(false) => return Err(ShmError::WouldBlock),
                Err(ShmError::PeerDisconnected) => {
                    if let Some(n) = self.try_recv_into(dst)? {
                        return Ok(n);
                    }
                    return Err(ShmError::PeerDisconnected);
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Receives one framed message into `dst` on the current `hyper-rt` shard (`0%` idle CPU while parked).
    pub async fn recv_into(&mut self, dst: &mut [u8]) -> Result<usize, ShmError> {
        loop {
            if let Some(n) = self.try_recv_into(dst)? {
                return Ok(n);
            }
            if let Some(flag) = self.mapping.atomic_u32(self.rx.cons_parked) {
                flag.store(1, Ordering::SeqCst);
            }
            let recheck = self.try_recv_into(dst);
            match recheck {
                Ok(Some(n)) => {
                    if let Some(flag) = self.mapping.atomic_u32(self.rx.cons_parked) {
                        flag.store(0, Ordering::Release);
                    }
                    return Ok(n);
                }
                Err(e) => {
                    if let Some(flag) = self.mapping.atomic_u32(self.rx.cons_parked) {
                        flag.store(0, Ordering::Release);
                    }
                    return Err(e);
                }
                Ok(None) => {}
            }
            let waited = self.wake.wait_async().await;
            if let Some(flag) = self.mapping.atomic_u32(self.rx.cons_parked) {
                flag.store(0, Ordering::Release);
            }
            match waited {
                Ok(()) => {}
                Err(ShmError::PeerDisconnected) => {
                    if let Some(n) = self.try_recv_into(dst)? {
                        return Ok(n);
                    }
                    return Err(ShmError::PeerDisconnected);
                }
                Err(e) => return Err(e),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pair_round_trips_and_wraps_cleanly() {
        let (mut a, mut b) = ShmChannel::pair(4096).unwrap();
        let mut buf = [0u8; 256];
        for i in 0u32..512 {
            let msg = format!("frame-{i:04}-payload-bytes");
            a.try_send(msg.as_bytes()).unwrap();
            let n = b.try_recv_into(&mut buf).unwrap().unwrap();
            assert_eq!(&buf[..n], msg.as_bytes());
            b.try_send(&buf[..n]).unwrap();
            let m = a.try_recv_into(&mut buf).unwrap().unwrap();
            assert_eq!(&buf[..m], msg.as_bytes());
        }
    }

    #[test]
    fn buffer_too_small_preserves_frame_for_retry() {
        let (mut a, mut b) = ShmChannel::pair(4096).unwrap();
        a.try_send(b"hello-world-12345").unwrap();
        let mut small = [0u8; 4];
        assert_eq!(
            b.try_recv_into(&mut small),
            Err(ShmError::BufferTooSmall {
                needed: 17,
                available: 4
            })
        );
        let mut big = [0u8; 32];
        let n = b.try_recv_into(&mut big).unwrap().unwrap();
        assert_eq!(&big[..n], b"hello-world-12345");
    }

    #[test]
    fn corrupt_peer_indices_and_frame_lengths_return_typed_errors() {
        let (a, mut b) = ShmChannel::pair(4096).unwrap();
        let mut buf = [0u8; 64];

        // 1. Out-of-bounds tail (> capacity) -> CorruptIndex.
        a.mapping
            .atomic_u64(a.tx.tail)
            .unwrap()
            .store(8192, Ordering::Release);
        assert_eq!(b.try_recv_into(&mut buf), Err(ShmError::CorruptIndex));

        // Reset tail to valid 16 bytes, write bad frame magic -> CorruptFrame.
        let (a2, mut b2) = ShmChannel::pair(4096).unwrap();
        let bad_hdr = [8u8, 0, 0, 0, 0xDE, 0xAD, 0xBE, 0xEF];
        a2.copy_ring_write(a2.tx.data, 0, &bad_hdr).unwrap();
        a2.mapping
            .atomic_u64(a2.tx.tail)
            .unwrap()
            .store(16, Ordering::Release);
        assert_eq!(b2.try_recv_into(&mut buf), Err(ShmError::CorruptFrame));

        // Valid magic, but payload_len exceeds committed available bytes -> CorruptFrame.
        let (a3, mut b3) = ShmChannel::pair(4096).unwrap();
        let mut over_hdr = [0u8; 8];
        over_hdr[0..4].copy_from_slice(&1024u32.to_le_bytes());
        over_hdr[4..8].copy_from_slice(&FRAME_MAGIC.to_le_bytes());
        a3.copy_ring_write(a3.tx.data, 0, &over_hdr).unwrap();
        a3.mapping
            .atomic_u64(a3.tx.tail)
            .unwrap()
            .store(16, Ordering::Release);
        assert_eq!(b3.try_recv_into(&mut buf), Err(ShmError::CorruptFrame));
    }

    #[test]
    fn bad_capacity_is_rejected() {
        assert_eq!(
            ShmChannel::pair(1024).unwrap_err(),
            ShmError::BadCapacity { requested: 1024 }
        );
        assert_eq!(
            ShmChannel::pair(5000).unwrap_err(),
            ShmError::BadCapacity { requested: 5000 }
        );
    }
}
