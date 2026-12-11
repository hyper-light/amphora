//! Wire layout, geometry validation, and typed errors for the `HRTSHM01` shared-memory ring
//! protocol (`vendor/hyper-raft/crates/hyper-rt/src/shm/layout.rs`).
//!
//! Pure, `unsafe`-free definitions shared across macOS, Linux, and Windows.

use std::fmt;

/// Format: 8-byte shared-memory header magic (`"HRTSHM01"`).
pub const SHM_MAGIC: u64 = 0x4852_5453_484D_3031;

/// Format: shared-memory ring layout version.
pub const SHM_VERSION: u32 = 1;

/// Format: 4-byte per-frame magic (`"HRTF"`) checked after atomic copy-out.
pub const FRAME_MAGIC: u32 = 0x4852_5446;

/// Format: size of a frame header `[len: u32, magic: u32]` in bytes.
pub const FRAME_HEADER_BYTES: usize = 8;

/// Format: alignment of every frame in the ring buffer (matches 64-bit atomic word copy).
pub const FRAME_ALIGN: usize = 8;

/// Format: size of the shared-memory header page in bytes (one 4 KiB base page).
pub const HEADER_BYTES: usize = 4096;

/// Derived: minimum per-direction ring capacity (one 4 KiB page so both data rings begin on page
/// boundaries and total mapping size is always page-aligned).
pub const MIN_RING_BYTES: usize = 4096;

/// Derived: maximum per-direction ring capacity (256 MiB, so two rings plus the header page fit
/// well within 32-bit `u32` frame lengths and `isize` offsets on every target).
pub const MAX_RING_BYTES: usize = 1usize << 28;

/// Byte offset of header magic (`AtomicU64`).
pub const OFF_MAGIC: usize = 0;
/// Byte offset of header version (`AtomicU32`).
pub const OFF_VERSION: usize = 8;
/// Byte offset of per-direction ring byte capacity (`AtomicU32`).
pub const OFF_RING_BYTES: usize = 12;
/// Byte offset of creator-side closed flag (`AtomicU32`).
pub const OFF_CLOSED_CREATOR: usize = 16;
/// Byte offset of peer-side closed flag (`AtomicU32`).
pub const OFF_CLOSED_PEER: usize = 20;

/// Byte offset of Creator->Peer ring producer tail (`AtomicU64`), cache line 1.
pub const OFF_AB_TAIL: usize = 128;
/// Byte offset of Creator->Peer ring producer parked flag (`AtomicU32`), cache line 1.
pub const OFF_AB_PROD_PARKED: usize = 136;

/// Byte offset of Creator->Peer ring consumer head (`AtomicU64`), cache line 2.
pub const OFF_AB_HEAD: usize = 256;
/// Byte offset of Creator->Peer ring consumer parked flag (`AtomicU32`), cache line 2.
pub const OFF_AB_CONS_PARKED: usize = 264;

/// Byte offset of Peer->Creator ring producer tail (`AtomicU64`), cache line 3.
pub const OFF_BA_TAIL: usize = 384;
/// Byte offset of Peer->Creator ring producer parked flag (`AtomicU32`), cache line 3.
pub const OFF_BA_PROD_PARKED: usize = 392;

/// Byte offset of Peer->Creator ring consumer head (`AtomicU64`), cache line 4.
pub const OFF_BA_HEAD: usize = 512;
/// Byte offset of Peer->Creator ring consumer parked flag (`AtomicU32`), cache line 4.
pub const OFF_BA_CONS_PARKED: usize = 520;

/// Byte offset of what the creator says of itself (`SaidOffsets`), cache line 5.
pub const OFF_CREATOR_SAYS: usize = 640;
/// Byte offset of what the peer says of itself (`SaidOffsets`), cache line 6.
pub const OFF_PEER_SAYS: usize = 768;

/// Format: size of the fixed binary control-socket handshake payload
/// `[magic: u64, version: u32, ring_bytes: u32]`.
pub const HANDSHAKE_BYTES: usize = 16;

/// Format: single-byte Windows client handshake acknowledgement (`hyper-rt/src/shm/os.rs`).
#[cfg(any(windows, test))]
pub const WINDOWS_HANDSHAKE_ACK: u8 = 0xAC;

/// Typed errors returned by `amphora-pq-shm` operations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShmError {
    /// Requested ring byte capacity is not a power of two in [`MIN_RING_BYTES`]..=[`MAX_RING_BYTES`].
    BadCapacity { requested: usize },
    /// Shared-memory header magic, version, or geometry did not match `HRTSHM01`.
    InvalidHeader,
    /// Shared-memory descriptor lacked kernel-enforced shrink/truncation protection.
    UnsealedMapping,
    /// Shared-memory backing object or mapped region was smaller than required.
    TruncatedMapping { expected: usize, actual: usize },
    /// Peer published an out-of-bounds or non-monotonic ring head/tail index.
    CorruptIndex,
    /// Peer wrote an invalid frame header or a frame length exceeding committed ring bytes.
    CorruptFrame,
    /// Message payload exceeds the maximum single-frame capacity of this ring.
    MessageTooLarge { len: usize, max: usize },
    /// Caller's destination buffer is smaller than the next queued frame.
    BufferTooSmall { needed: usize, available: usize },
    /// Peer closed the channel or terminated abruptly.
    PeerDisconnected,
    /// Non-blocking operation could not proceed without waiting.
    WouldBlock,
    /// Underlying operating-system call failed.
    Os {
        call: &'static str,
        code: Option<i32>,
    },
}

impl fmt::Display for ShmError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BadCapacity { requested } => write!(
                f,
                "invalid shm ring capacity {requested} (must be power of two in {MIN_RING_BYTES}..={MAX_RING_BYTES})"
            ),
            Self::InvalidHeader => write!(f, "invalid shared-memory ring header"),
            Self::UnsealedMapping => {
                write!(f, "shared-memory mapping lacks kernel shrink protection")
            }
            Self::TruncatedMapping { expected, actual } => write!(
                f,
                "shared-memory mapping truncated (expected {expected} bytes, got {actual})"
            ),
            Self::CorruptIndex => write!(f, "peer published corrupt shared-memory ring index"),
            Self::CorruptFrame => write!(f, "peer wrote corrupt shared-memory frame header"),
            Self::MessageTooLarge { len, max } => {
                write!(f, "message of {len} bytes exceeds ring maximum {max}")
            }
            Self::BufferTooSmall { needed, available } => write!(
                f,
                "receive buffer too small (needed {needed} bytes, available {available})"
            ),
            Self::PeerDisconnected => write!(f, "shared-memory peer disconnected"),
            Self::WouldBlock => write!(f, "shared-memory ring operation would block"),
            Self::Os {
                call,
                code: Some(c),
            } => write!(f, "{call} failed (os error {c})"),
            Self::Os { call, code: None } => write!(f, "{call} failed"),
        }
    }
}

impl std::error::Error for ShmError {}

/// Which endpoint of a bidirectional shared-memory pair a handle represents.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RingSide {
    /// Server / creator (Role A): produces to A->B, consumes from B->A.
    Creator,
    /// Attaching client / peer (Role B): produces to B->A, consumes from A->B.
    Peer,
}

/// Offsets for one unidirectional SPSC ring inside the shared mapping.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RingOffsets {
    pub tail: usize,
    pub prod_parked: usize,
    pub head: usize,
    pub cons_parked: usize,
    pub data: usize,
}

/// Offsets of what one side says of itself in its private cache line (`OFF_CREATOR_SAYS` /
/// `OFF_PEER_SAYS`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SaidOffsets {
    /// When it last rang its peer, by the host's clock (`AtomicU64`).
    pub rang_ns: usize,
    /// Since when it had been awake as it did (`AtomicU64`).
    pub awake_ns: usize,
    /// Whether it sleeps as soon as it finds nothing (`AtomicU32`).
    pub sleeps: usize,
}

impl SaidOffsets {
    const fn at(line: usize) -> Self {
        Self {
            rang_ns: line,
            awake_ns: line.saturating_add(8),
            sleeps: line.saturating_add(16),
        }
    }
}

impl RingSide {
    /// Offsets of what this endpoint says of itself.
    #[must_use]
    pub const fn own_says(self) -> SaidOffsets {
        match self {
            Self::Creator => SaidOffsets::at(OFF_CREATOR_SAYS),
            Self::Peer => SaidOffsets::at(OFF_PEER_SAYS),
        }
    }

    /// Offsets of what the peer endpoint says of itself.
    #[must_use]
    pub const fn peer_says(self) -> SaidOffsets {
        match self {
            Self::Creator => Self::Peer.own_says(),
            Self::Peer => Self::Creator.own_says(),
        }
    }

    /// Offsets of the outbound (TX) ring for this endpoint.
    #[must_use]
    pub const fn tx_offsets(self, ring_bytes: usize) -> RingOffsets {
        match self {
            Self::Creator => RingOffsets {
                tail: OFF_AB_TAIL,
                prod_parked: OFF_AB_PROD_PARKED,
                head: OFF_AB_HEAD,
                cons_parked: OFF_AB_CONS_PARKED,
                data: HEADER_BYTES,
            },
            Self::Peer => RingOffsets {
                tail: OFF_BA_TAIL,
                prod_parked: OFF_BA_PROD_PARKED,
                head: OFF_BA_HEAD,
                cons_parked: OFF_BA_CONS_PARKED,
                data: HEADER_BYTES.saturating_add(ring_bytes),
            },
        }
    }

    /// Offsets of the inbound (RX) ring for this endpoint.
    #[must_use]
    pub const fn rx_offsets(self, ring_bytes: usize) -> RingOffsets {
        match self {
            Self::Creator => RingOffsets {
                tail: OFF_BA_TAIL,
                prod_parked: OFF_BA_PROD_PARKED,
                head: OFF_BA_HEAD,
                cons_parked: OFF_BA_CONS_PARKED,
                data: HEADER_BYTES.saturating_add(ring_bytes),
            },
            Self::Peer => RingOffsets {
                tail: OFF_AB_TAIL,
                prod_parked: OFF_AB_PROD_PARKED,
                head: OFF_AB_HEAD,
                cons_parked: OFF_AB_CONS_PARKED,
                data: HEADER_BYTES,
            },
        }
    }

    /// Header offset of this endpoint's own closed flag.
    #[must_use]
    pub const fn own_closed_offset(self) -> usize {
        match self {
            Self::Creator => OFF_CLOSED_CREATOR,
            Self::Peer => OFF_CLOSED_PEER,
        }
    }

    /// Header offset of the peer endpoint's closed flag.
    #[must_use]
    pub const fn peer_closed_offset(self) -> usize {
        match self {
            Self::Creator => OFF_CLOSED_PEER,
            Self::Peer => OFF_CLOSED_CREATOR,
        }
    }
}

/// Validates a per-direction ring capacity and returns the total shared mapping size in bytes.
pub fn validate_capacity(ring_bytes: usize) -> Result<usize, ShmError> {
    if !(MIN_RING_BYTES..=MAX_RING_BYTES).contains(&ring_bytes) || !ring_bytes.is_power_of_two() {
        return Err(ShmError::BadCapacity {
            requested: ring_bytes,
        });
    }
    ring_bytes
        .checked_mul(2)
        .and_then(|both| both.checked_add(HEADER_BYTES))
        .ok_or(ShmError::BadCapacity {
            requested: ring_bytes,
        })
}

/// Maximum single-frame payload length accepted by a ring of `ring_bytes`.
#[must_use]
pub const fn max_payload_bytes(ring_bytes: usize) -> usize {
    ring_bytes.saturating_sub(FRAME_HEADER_BYTES)
}

/// Derived chunk size for streaming writes: half the ring minus one frame header so at least two
/// full stream chunks fit concurrently in the ring without deadlocking.
#[must_use]
pub const fn stream_chunk_bytes(ring_bytes: usize) -> usize {
    let half = ring_bytes / 2;
    let payload = half.saturating_sub(FRAME_HEADER_BYTES);
    if payload == 0 { 1 } else { payload }
}

/// Rounds `bytes` up to an 8-byte boundary.
#[must_use]
pub const fn align_up_8(bytes: usize) -> Option<usize> {
    match bytes.checked_add(FRAME_ALIGN - 1) {
        Some(sum) => Some(sum & !(FRAME_ALIGN - 1)),
        None => None,
    }
}

/// Total wire bytes occupied in the ring by a frame with `payload_len` bytes.
#[must_use]
pub const fn frame_wire_bytes(payload_len: usize) -> Option<usize> {
    match payload_len.checked_add(FRAME_HEADER_BYTES) {
        Some(total) => align_up_8(total),
        None => None,
    }
}

/// Encodes the 16-byte control-socket handshake payload.
pub fn encode_handshake(ring_bytes: usize) -> Result<[u8; HANDSHAKE_BYTES], ShmError> {
    let _ = validate_capacity(ring_bytes)?;
    let cap = u32::try_from(ring_bytes).map_err(|_| ShmError::BadCapacity {
        requested: ring_bytes,
    })?;
    let mut out = [0u8; HANDSHAKE_BYTES];
    if let Some(slot) = out.get_mut(0..8) {
        slot.copy_from_slice(&SHM_MAGIC.to_le_bytes());
    }
    if let Some(slot) = out.get_mut(8..12) {
        slot.copy_from_slice(&SHM_VERSION.to_le_bytes());
    }
    if let Some(slot) = out.get_mut(12..16) {
        slot.copy_from_slice(&cap.to_le_bytes());
    }
    Ok(out)
}

/// Decodes and validates the 16-byte control-socket handshake payload, returning
/// `(ring_bytes, total_bytes)`.
pub fn decode_handshake(buf: &[u8; HANDSHAKE_BYTES]) -> Result<(usize, usize), ShmError> {
    let magic_bytes: [u8; 8] = buf
        .get(0..8)
        .and_then(|s| s.try_into().ok())
        .ok_or(ShmError::InvalidHeader)?;
    let ver_bytes: [u8; 4] = buf
        .get(8..12)
        .and_then(|s| s.try_into().ok())
        .ok_or(ShmError::InvalidHeader)?;
    let ring_bytes_raw: [u8; 4] = buf
        .get(12..16)
        .and_then(|s| s.try_into().ok())
        .ok_or(ShmError::InvalidHeader)?;
    let magic = u64::from_le_bytes(magic_bytes);
    let version = u32::from_le_bytes(ver_bytes);
    let ring_u32 = u32::from_le_bytes(ring_bytes_raw);
    if magic != SHM_MAGIC || version != SHM_VERSION {
        return Err(ShmError::InvalidHeader);
    }
    let ring_bytes = usize::try_from(ring_u32).map_err(|_| ShmError::InvalidHeader)?;
    let total_bytes = validate_capacity(ring_bytes)?;
    Ok((ring_bytes, total_bytes))
}
