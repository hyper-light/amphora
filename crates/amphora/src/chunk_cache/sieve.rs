//! Sharded two-tier `SIEVE` cache (Zhang et al., NSDI 2024) bounded by [`crate::memory::Budget`]
//! (`AC-MB.1.2` in `docs/requirements.toml`) with optional immutable local NVMe circular-file
//! backing and constant-time SHA-256 verification (`docs/design/DISTRIBUTED.md`, Phase 15 Item
//! 15.2).

use std::collections::{HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::mem::size_of;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use amphora_api::Refusal;

use super::{BlockDigest, CacheBlockKey, CacheError, CachedBlock};
use crate::memory::{Budget, Use};

/// Memory ceiling mode for [`SieveCache`]. Both modes charge every live RAM entry against
/// [`crate::memory::Budget`] (`Use::Caches`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryCap {
    /// Bound solely by the process [`crate::memory::Budget`] (`Use::Caches`) room.
    BudgetOnly,
    /// Bound by both the process [`crate::memory::Budget`] and a fixed byte cap.
    Fixed(NonZeroU64),
}

/// Optional local NVMe circular-file backing for evicted RAM blocks.
///
/// Cached blocks are immutable, cryptographically verified copies of Item 14.4 chunk-mesh
/// segments, so writes incur zero `fsync` / `sync_data` durability barriers. `path` must not
/// already exist: the backing file is created exclusively (`OpenOptions::create_new(true)`) so
/// existing files are never silently truncated and two nodes cannot clobber one backing file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskTierConfig {
    pub path: PathBuf,
    pub capacity_bytes: NonZeroU64,
}

/// Configuration for [`SieveCache`].
pub struct SieveCacheConfig {
    pub budget: Arc<Budget>,
    pub memory_cap: MemoryCap,
    pub disk: Option<DiskTierConfig>,
    /// Shard count; defaults to `std::thread::available_parallelism()` when `None`.
    pub shards: Option<NonZeroUsize>,
}

/// Which cache tier served a verified local hit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheTier {
    Memory,
    Disk,
}

/// A verified block returned directly from local cache storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalHit {
    pub bytes: CachedBlock,
    pub tier: CacheTier,
}

/// Physical byte span of a cached block inside the local circular NVMe backing file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskBlockSpan {
    pub offset: u64,
    pub len: u32,
}

/// Point-in-time snapshot of [`SieveCache`] counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SieveStatsSnapshot {
    pub ram_hits: u64,
    pub disk_hits: u64,
    pub misses: u64,
    pub insertions: u64,
    pub evictions: u64,
    pub disk_spills: u64,
    pub tamper_refusals: u64,
    pub disk_read_errors: u64,
}

/// Atomic telemetry counters for [`SieveCache`].
#[derive(Default)]
pub struct SieveStats {
    ram_hits: AtomicU64,
    disk_hits: AtomicU64,
    misses: AtomicU64,
    insertions: AtomicU64,
    evictions: AtomicU64,
    disk_spills: AtomicU64,
    tamper_refusals: AtomicU64,
    disk_read_errors: AtomicU64,
}

impl SieveStats {
    #[must_use]
    pub fn snapshot(&self) -> SieveStatsSnapshot {
        SieveStatsSnapshot {
            ram_hits: self.ram_hits.load(Ordering::Relaxed),
            disk_hits: self.disk_hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            insertions: self.insertions.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            disk_spills: self.disk_spills.load(Ordering::Relaxed),
            tamper_refusals: self.tamper_refusals.load(Ordering::Relaxed),
            disk_read_errors: self.disk_read_errors.load(Ordering::Relaxed),
        }
    }
}

/// Exact metadata overhead charged per RAM cache entry alongside its payload bytes.
const RAM_ENTRY_METADATA_BYTES: usize =
    size_of::<ArenaSlot>() + size_of::<CacheBlockKey>() + size_of::<u32>();

struct RamEntry {
    key: CacheBlockKey,
    digest: BlockDigest,
    bytes: CachedBlock,
    charge: u64,
    visited: AtomicBool,
    prev: Option<u32>,
    next: Option<u32>,
}

enum ArenaSlot {
    Vacant { next_free: Option<u32> },
    Occupied(RamEntry),
}

struct EvictedEntry {
    key: CacheBlockKey,
    digest: BlockDigest,
    bytes: CachedBlock,
    charge: u64,
}

/// Single `SIEVE` (NSDI 2024) queue shard backed by a flat slot arena.
struct SieveShardInner {
    index: HashMap<CacheBlockKey, u32>,
    arena: Vec<ArenaSlot>,
    free_head: Option<u32>,
    head: Option<u32>,
    tail: Option<u32>,
    hand: Option<u32>,
    len: usize,
    bytes_used: u64,
}

impl SieveShardInner {
    fn new() -> Self {
        Self {
            index: HashMap::new(),
            arena: Vec::new(),
            free_head: None,
            head: None,
            tail: None,
            hand: None,
            len: 0,
            bytes_used: 0,
        }
    }

    fn slot_mut(&mut self, idx: u32) -> Result<&mut ArenaSlot, CacheError> {
        let pos = usize::try_from(idx).map_err(|_| CacheError::Overflow {
            what: "sieve slot index",
        })?;
        self.arena.get_mut(pos).ok_or(CacheError::Overflow {
            what: "sieve arena bounds",
        })
    }

    fn slot(&self, idx: u32) -> Result<&ArenaSlot, CacheError> {
        let pos = usize::try_from(idx).map_err(|_| CacheError::Overflow {
            what: "sieve slot index",
        })?;
        self.arena.get(pos).ok_or(CacheError::Overflow {
            what: "sieve arena bounds",
        })
    }

    /// Unlinks `idx` from the doubly-linked queue, frees its arena slot, and returns its entry.
    fn remove_slot(&mut self, idx: u32) -> Result<Option<EvictedEntry>, CacheError> {
        let pos = usize::try_from(idx).map_err(|_| CacheError::Overflow {
            what: "sieve remove slot index",
        })?;
        let Some(slot_ref) = self.arena.get_mut(pos) else {
            return Ok(None);
        };
        let prev_free = self.free_head;
        let replaced = std::mem::replace(
            slot_ref,
            ArenaSlot::Vacant {
                next_free: prev_free,
            },
        );
        let ArenaSlot::Occupied(entry) = replaced else {
            *slot_ref = replaced;
            return Ok(None);
        };
        self.free_head = Some(idx);

        if self.hand == Some(idx) {
            self.hand = entry.prev;
        }
        match entry.prev {
            Some(prev_idx) => {
                if let ArenaSlot::Occupied(prev_entry) = self.slot_mut(prev_idx)? {
                    prev_entry.next = entry.next;
                }
            }
            None => {
                self.head = entry.next;
            }
        }
        match entry.next {
            Some(next_idx) => {
                if let ArenaSlot::Occupied(next_entry) = self.slot_mut(next_idx)? {
                    next_entry.prev = entry.prev;
                }
            }
            None => {
                self.tail = entry.prev;
            }
        }

        self.index.remove(&entry.key);
        self.len = self.len.saturating_sub(1);
        self.bytes_used = self.bytes_used.saturating_sub(entry.charge);
        Ok(Some(EvictedEntry {
            key: entry.key,
            digest: entry.digest,
            bytes: entry.bytes,
            charge: entry.charge,
        }))
    }

    /// Removes `key` from this shard if present, returning its evicted payload and byte charge.
    fn remove_key(&mut self, key: CacheBlockKey) -> Result<Option<EvictedEntry>, CacheError> {
        let Some(idx) = self.index.get(&key).copied() else {
            return Ok(None);
        };
        self.remove_slot(idx)
    }

    /// Executes one `SIEVE` eviction step (Zhang et al., NSDI 2024 Algorithm 1): advances the
    /// sifting hand from `tail` toward `head`, clearing `visited` bits until an unvisited victim
    /// is evicted.
    fn evict_one(&mut self) -> Result<Option<EvictedEntry>, CacheError> {
        if self.len == 0 {
            return Ok(None);
        }
        let max_steps = self
            .len
            .checked_mul(2)
            .and_then(|v| v.checked_add(1))
            .ok_or(CacheError::Overflow {
                what: "sieve scan budget",
            })?;
        let mut cursor = self.hand.or(self.tail);
        for _ in 0..max_steps {
            let Some(idx) = cursor else {
                return Ok(None);
            };
            let (is_visited, prev_idx) = match self.slot(idx)? {
                ArenaSlot::Occupied(entry) => (entry.visited.load(Ordering::Acquire), entry.prev),
                ArenaSlot::Vacant { .. } => return Ok(None),
            };
            if is_visited {
                if let ArenaSlot::Occupied(entry) = self.slot(idx)? {
                    entry.visited.store(false, Ordering::Release);
                }
                cursor = prev_idx.or(self.tail);
            } else {
                self.hand = prev_idx;
                return self.remove_slot(idx);
            }
        }
        Ok(None)
    }

    /// Admits a new verified entry at `head` with `visited = false`.
    fn push_head(
        &mut self,
        key: CacheBlockKey,
        digest: BlockDigest,
        bytes: CachedBlock,
        charge: u64,
    ) -> Result<(), CacheError> {
        let old_head = self.head;
        let entry = RamEntry {
            key,
            digest,
            bytes,
            charge,
            visited: AtomicBool::new(false),
            prev: None,
            next: old_head,
        };
        let new_idx = if let Some(free_idx) = self.free_head {
            let pos = usize::try_from(free_idx).map_err(|_| CacheError::Overflow {
                what: "sieve free slot",
            })?;
            let slot = self.arena.get_mut(pos).ok_or(CacheError::Overflow {
                what: "sieve free slot bounds",
            })?;
            let next_free = match *slot {
                ArenaSlot::Vacant { next_free } => next_free,
                ArenaSlot::Occupied(_) => {
                    return Err(CacheError::Overflow {
                        what: "sieve free list invariant",
                    });
                }
            };
            *slot = ArenaSlot::Occupied(entry);
            self.free_head = next_free;
            free_idx
        } else {
            let next_idx = u32::try_from(self.arena.len()).map_err(|_| CacheError::Overflow {
                what: "sieve arena capacity",
            })?;
            self.arena.push(ArenaSlot::Occupied(entry));
            next_idx
        };

        if let Some(old_head_idx) = old_head
            && let ArenaSlot::Occupied(old_entry) = self.slot_mut(old_head_idx)?
        {
            old_entry.prev = Some(new_idx);
        }
        self.head = Some(new_idx);
        if self.tail.is_none() {
            self.tail = Some(new_idx);
        }
        self.index.insert(key, new_idx);
        self.len = self
            .len
            .checked_add(1)
            .ok_or(CacheError::Overflow { what: "sieve len" })?;
        self.bytes_used = self
            .bytes_used
            .checked_add(charge)
            .ok_or(CacheError::Overflow {
                what: "sieve bytes_used",
            })?;
        Ok(())
    }
}

/// 128-byte aligned shard avoiding false sharing across cores on both Apple Silicon and x86_64.
#[repr(align(128))]
struct SieveShard {
    inner: RwLock<SieveShardInner>,
}

impl SieveShard {
    fn new() -> Self {
        Self {
            inner: RwLock::new(SieveShardInner::new()),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct DiskEntry {
    log_pos: u64,
    physical_offset: u64,
    len: u32,
    digest: BlockDigest,
}

struct DiskTierState {
    path: PathBuf,
    file: File,
    capacity_bytes: u64,
    write_cursor: u64,
    index: HashMap<CacheBlockKey, DiskEntry>,
    order: VecDeque<(u64, CacheBlockKey)>,
}

impl DiskTierState {
    fn open(config: &DiskTierConfig) -> Result<Self, CacheError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&config.path)
            .map_err(|err| CacheError::io("create disk cache file", &err))?;
        Ok(Self {
            path: config.path.clone(),
            file,
            capacity_bytes: config.capacity_bytes.get(),
            write_cursor: 0,
            index: HashMap::new(),
            order: VecDeque::new(),
        })
    }

    fn valid_floor(&self) -> u64 {
        self.write_cursor.saturating_sub(self.capacity_bytes)
    }

    fn prune_overwritten(&mut self) {
        let floor = self.valid_floor();
        while let Some(&(pos, key)) = self.order.front() {
            if pos >= floor {
                break;
            }
            self.order.pop_front();
            if self
                .index
                .get(&key)
                .is_some_and(|entry| entry.log_pos == pos)
            {
                self.index.remove(&key);
            }
        }
    }

    /// Writes `bytes` contiguously into the circular file with zero fsync barrier.
    fn write_block(
        &mut self,
        key: CacheBlockKey,
        digest: BlockDigest,
        bytes: &[u8],
    ) -> Result<bool, CacheError> {
        let len_u64 = u64::try_from(bytes.len()).map_err(|_| CacheError::Overflow {
            what: "disk block length",
        })?;
        let len_u32 = u32::try_from(bytes.len()).map_err(|_| CacheError::Overflow {
            what: "disk block length u32",
        })?;
        if len_u64 == 0 || len_u64 > self.capacity_bytes {
            return Ok(false);
        }
        let floor = self.valid_floor();
        if let Some(existing) = self.index.get(&key)
            && existing.log_pos >= floor
            && existing.digest == digest
            && existing.len == len_u32
        {
            return Ok(false);
        }

        let phys =
            self.write_cursor
                .checked_rem(self.capacity_bytes)
                .ok_or(CacheError::Overflow {
                    what: "disk circular offset",
                })?;
        let end_in_file = phys.checked_add(len_u64).ok_or(CacheError::Overflow {
            what: "disk write end",
        })?;
        if end_in_file > self.capacity_bytes {
            let pad = self
                .capacity_bytes
                .checked_sub(phys)
                .ok_or(CacheError::Overflow {
                    what: "disk wrap padding",
                })?;
            self.write_cursor = self
                .write_cursor
                .checked_add(pad)
                .ok_or(CacheError::Overflow {
                    what: "disk wrap cursor",
                })?;
        }

        let log_pos = self.write_cursor;
        let physical_offset =
            log_pos
                .checked_rem(self.capacity_bytes)
                .ok_or(CacheError::Overflow {
                    what: "disk physical offset",
                })?;
        let next_cursor = log_pos.checked_add(len_u64).ok_or(CacheError::Overflow {
            what: "disk next cursor",
        })?;

        self.file
            .seek(SeekFrom::Start(physical_offset))
            .map_err(|err| CacheError::io("seek disk cache write", &err))?;
        self.file
            .write_all(bytes)
            .map_err(|err| CacheError::io("write disk cache block", &err))?;
        self.write_cursor = next_cursor;

        self.index.insert(
            key,
            DiskEntry {
                log_pos,
                physical_offset,
                len: len_u32,
                digest,
            },
        );
        self.order.push_back((log_pos, key));
        self.prune_overwritten();
        Ok(true)
    }

    fn read_raw(&mut self, key: CacheBlockKey) -> Result<Option<(u64, Vec<u8>)>, CacheError> {
        let floor = self.valid_floor();
        let Some(entry) = self.index.get(&key).copied() else {
            return Ok(None);
        };
        if entry.log_pos < floor {
            self.index.remove(&key);
            return Ok(None);
        }
        if entry.len != key.block_len() {
            self.index.remove(&key);
            let actual = usize::try_from(entry.len).map_err(|_| CacheError::Overflow {
                what: "disk block len usize",
            })?;
            return Err(CacheError::BlockLengthMismatch {
                key,
                expected: key.block_len(),
                actual,
            });
        }
        let len_usize = usize::try_from(entry.len).map_err(|_| CacheError::Overflow {
            what: "disk read len",
        })?;
        let mut buf = Vec::new();
        buf.try_reserve_exact(len_usize)
            .map_err(|_| CacheError::MemoryBudgetExceeded {
                asked: u64::from(entry.len),
                limit: 0,
            })?;
        buf.resize(len_usize, 0);
        if let Err(err) = self.file.seek(SeekFrom::Start(entry.physical_offset)) {
            self.remove_if_pos(key, entry.log_pos);
            return Err(CacheError::io("seek disk cache read", &err));
        }
        if let Err(err) = self.file.read_exact(&mut buf) {
            self.remove_if_pos(key, entry.log_pos);
            return Err(CacheError::io("read disk cache block", &err));
        }
        Ok(Some((entry.log_pos, buf)))
    }

    fn remove_if_pos(&mut self, key: CacheBlockKey, expected_pos: u64) {
        if self
            .index
            .get(&key)
            .is_some_and(|entry| entry.log_pos == expected_pos)
        {
            self.index.remove(&key);
        }
    }
}

struct DiskTier {
    state: Mutex<DiskTierState>,
    path: PathBuf,
}

impl DiskTier {
    fn open(config: &DiskTierConfig) -> Result<Self, CacheError> {
        let state = DiskTierState::open(config)?;
        let path = state.path.clone();
        Ok(Self {
            state: Mutex::new(state),
            path,
        })
    }

    fn write_block(
        &self,
        key: CacheBlockKey,
        digest: BlockDigest,
        bytes: &[u8],
    ) -> Result<bool, CacheError> {
        let mut guard = self.state.lock().map_err(|_| CacheError::LockPoisoned {
            what: "disk tier write",
        })?;
        guard.write_block(key, digest, bytes)
    }

    fn read_verified(
        &self,
        key: CacheBlockKey,
        expected: BlockDigest,
    ) -> Result<Option<CachedBlock>, CacheError> {
        let raw = {
            let mut guard = self.state.lock().map_err(|_| CacheError::LockPoisoned {
                what: "disk tier read",
            })?;
            guard.read_raw(key)?
        };
        let Some((log_pos, buf)) = raw else {
            return Ok(None);
        };
        match expected.verify_block(key, &buf) {
            Ok(()) => Ok(Some(CachedBlock::from_vec(buf))),
            Err(mismatch) => {
                let mut guard = self.state.lock().map_err(|_| CacheError::LockPoisoned {
                    what: "disk tier tamper remove",
                })?;
                guard.remove_if_pos(key, log_pos);
                Err(mismatch)
            }
        }
    }

    fn remove(&self, key: CacheBlockKey) -> Result<bool, CacheError> {
        let mut guard = self.state.lock().map_err(|_| CacheError::LockPoisoned {
            what: "disk tier remove",
        })?;
        Ok(guard.index.remove(&key).is_some())
    }

    fn block_span(&self, key: CacheBlockKey) -> Result<Option<DiskBlockSpan>, CacheError> {
        let guard = self.state.lock().map_err(|_| CacheError::LockPoisoned {
            what: "disk tier span",
        })?;
        let floor = guard.valid_floor();
        Ok(guard
            .index
            .get(&key)
            .filter(|entry| entry.log_pos >= floor)
            .map(|entry| DiskBlockSpan {
                offset: entry.physical_offset,
                len: entry.len,
            }))
    }

    fn len(&self) -> Result<usize, CacheError> {
        let mut guard = self.state.lock().map_err(|_| CacheError::LockPoisoned {
            what: "disk tier len",
        })?;
        guard.prune_overwritten();
        Ok(guard.index.len())
    }
}

/// RAII byte reservation against both `SieveCache::ram_bytes` and `crate::memory::Budget`.
struct RamReservation<'a> {
    cache: &'a SieveCache,
    bytes: u64,
    armed: bool,
}

impl RamReservation<'_> {
    fn commit(mut self) {
        self.armed = false;
    }
}

impl Drop for RamReservation<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.cache.release_ram_charge(self.bytes);
        }
    }
}

enum EvictionReason {
    FixedCap { cap: u64 },
    ProcessBudget { room: u64 },
}

enum ReserveOutcome<'a> {
    Reserved(RamReservation<'a>),
    NeedsEviction { limit: u64, reason: EvictionReason },
}

/// Two-tier `SIEVE` cache bounded by [`crate::memory::Budget`] with optional circular NVMe disk
/// backing and constant-time SHA-256 verification on every read back.
pub struct SieveCache {
    shards: Box<[SieveShard]>,
    budget: Arc<Budget>,
    memory_cap: MemoryCap,
    ram_bytes: AtomicU64,
    disk: Option<DiskTier>,
    stats: SieveStats,
}

impl SieveCache {
    /// Creates a new two-tier `SIEVE` cache.
    ///
    /// # Errors
    /// Returns [`CacheError::Io`] if optional disk backing cannot be created exclusively
    /// (including [`std::io::ErrorKind::AlreadyExists`] when `path` already exists).
    pub fn new(config: SieveCacheConfig) -> Result<Self, CacheError> {
        let shard_count = config.shards.map_or_else(
            || std::thread::available_parallelism().map_or(1, NonZeroUsize::get),
            NonZeroUsize::get,
        );
        let shards: Box<[SieveShard]> = (0..shard_count).map(|_| SieveShard::new()).collect();
        let disk = match config.disk {
            Some(ref disk_cfg) => Some(DiskTier::open(disk_cfg)?),
            None => None,
        };
        Ok(Self {
            shards,
            budget: config.budget,
            memory_cap: config.memory_cap,
            ram_bytes: AtomicU64::new(0),
            disk,
            stats: SieveStats::default(),
        })
    }

    /// Exact memory bytes charged to [`crate::memory::Budget`] for a cached block of `block_len`
    /// payload bytes (payload + slot metadata).
    ///
    /// # Errors
    /// [`CacheError::Overflow`] if the sum overflows `u64`.
    pub fn entry_footprint(block_len: u32) -> Result<u64, CacheError> {
        let meta = u64::try_from(RAM_ENTRY_METADATA_BYTES).map_err(|_| CacheError::Overflow {
            what: "ram entry metadata bytes",
        })?;
        u64::from(block_len)
            .checked_add(meta)
            .ok_or(CacheError::Overflow {
                what: "ram entry footprint",
            })
    }

    #[must_use]
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    #[must_use]
    pub fn ram_bytes_used(&self) -> u64 {
        self.ram_bytes.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn stats(&self) -> SieveStatsSnapshot {
        self.stats.snapshot()
    }

    /// Path of the local disk backing file, if enabled.
    #[must_use]
    pub fn disk_backing_path(&self) -> Option<&Path> {
        self.disk.as_ref().map(|disk| disk.path.as_path())
    }

    /// Physical byte span of `key` in the local disk backing file, if currently resident on disk.
    ///
    /// # Errors
    /// [`CacheError::LockPoisoned`] if the disk tier lock is poisoned.
    pub fn disk_block_span(&self, key: CacheBlockKey) -> Result<Option<DiskBlockSpan>, CacheError> {
        match &self.disk {
            Some(disk) => disk.block_span(key),
            None => Ok(None),
        }
    }

    /// Number of blocks currently resident in RAM across all shards.
    ///
    /// # Errors
    /// [`CacheError::LockPoisoned`] if any shard lock is poisoned.
    pub fn ram_len(&self) -> Result<usize, CacheError> {
        let mut total: usize = 0;
        for shard in &self.shards {
            let guard = shard.inner.read().map_err(|_| CacheError::LockPoisoned {
                what: "sieve shard len",
            })?;
            total = total
                .checked_add(guard.len)
                .ok_or(CacheError::Overflow { what: "ram len" })?;
        }
        Ok(total)
    }

    /// Number of live blocks indexed in the disk backing tier (0 if disabled).
    ///
    /// # Errors
    /// [`CacheError::LockPoisoned`] if the disk tier lock is poisoned.
    pub fn disk_len(&self) -> Result<usize, CacheError> {
        match &self.disk {
            Some(disk) => disk.len(),
            None => Ok(0),
        }
    }

    /// Returns whether `key` is currently indexed in either RAM or disk.
    ///
    /// # Errors
    /// [`CacheError::LockPoisoned`] if a lock is poisoned.
    pub fn contains(&self, key: CacheBlockKey) -> Result<bool, CacheError> {
        let shard = self.shard_for(key)?;
        let in_ram = {
            let guard = shard.inner.read().map_err(|_| CacheError::LockPoisoned {
                what: "sieve contains",
            })?;
            guard.index.contains_key(&key)
        };
        if in_ram {
            return Ok(true);
        }
        Ok(self.disk_block_span(key)?.is_some())
    }

    fn shard_index(&self, key: CacheBlockKey) -> Result<usize, CacheError> {
        let len_u64 = u64::try_from(self.shards.len()).map_err(|_| CacheError::Overflow {
            what: "sieve shard count",
        })?;
        let rem = key
            .mix_hash()
            .checked_rem(len_u64)
            .ok_or(CacheError::Overflow {
                what: "sieve shard index",
            })?;
        usize::try_from(rem).map_err(|_| CacheError::Overflow {
            what: "sieve shard index usize",
        })
    }

    fn shard_for(&self, key: CacheBlockKey) -> Result<&SieveShard, CacheError> {
        let idx = self.shard_index(key)?;
        self.shards.get(idx).ok_or(CacheError::Overflow {
            what: "sieve shard lookup",
        })
    }

    fn sub_ram_bytes(&self, bytes: u64) {
        let _prev = self
            .ram_bytes
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                Some(cur.saturating_sub(bytes))
            });
    }

    fn release_ram_charge(&self, bytes: u64) {
        self.sub_ram_bytes(bytes);
        self.budget.give(Use::Caches, bytes);
    }

    fn budget_shortfall(&self, room: u64, cost: u64) -> (u128, u128) {
        let held = self.budget.held(Use::Caches);
        let self_held = self.ram_bytes_used();
        let needed = u128::from(held).saturating_add(u128::from(cost));
        let shortfall = needed.saturating_sub(u128::from(room));
        (shortfall, u128::from(self_held))
    }

    fn try_reserve_ram(&self, cost: u64) -> Result<ReserveOutcome<'_>, CacheError> {
        if let MemoryCap::Fixed(fixed) = self.memory_cap {
            let cap = fixed.get();
            let updated = self
                .ram_bytes
                .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                    cur.checked_add(cost).filter(|after| *after <= cap)
                });
            if updated.is_err() {
                return Ok(ReserveOutcome::NeedsEviction {
                    limit: cap,
                    reason: EvictionReason::FixedCap { cap },
                });
            }
            match self.budget.hold(Use::Caches, cost) {
                Ok(()) => {
                    return Ok(ReserveOutcome::Reserved(RamReservation {
                        cache: self,
                        bytes: cost,
                        armed: true,
                    }));
                }
                Err(Refusal::TooLarge { limit, .. }) => {
                    self.sub_ram_bytes(cost);
                    let room = u64::try_from(limit).unwrap_or(u64::MAX);
                    return Ok(ReserveOutcome::NeedsEviction {
                        limit: room.min(cap),
                        reason: EvictionReason::ProcessBudget { room },
                    });
                }
                Err(other) => {
                    self.sub_ram_bytes(cost);
                    return Err(CacheError::BudgetRefused(other));
                }
            }
        }

        match self.budget.hold(Use::Caches, cost) {
            Ok(()) => {
                self.ram_bytes.fetch_add(cost, Ordering::AcqRel);
                Ok(ReserveOutcome::Reserved(RamReservation {
                    cache: self,
                    bytes: cost,
                    armed: true,
                }))
            }
            Err(Refusal::TooLarge { limit, .. }) => {
                let room = u64::try_from(limit).unwrap_or(u64::MAX);
                Ok(ReserveOutcome::NeedsEviction {
                    limit: room,
                    reason: EvictionReason::ProcessBudget { room },
                })
            }
            Err(other) => Err(CacheError::BudgetRefused(other)),
        }
    }

    /// Reads `key` from RAM (then disk if configured) and verifies its constant-time SHA-256
    /// digest against `expected`.
    ///
    /// On a digest mismatch, immediately evicts the corrupt entry from both tiers, releases its
    /// memory budget charge, increments `tamper_refusals`, and returns
    /// [`CacheError::DigestMismatch`].
    ///
    /// # Errors
    /// [`CacheError::DigestMismatch`], [`CacheError::BlockLengthMismatch`], [`CacheError::Io`],
    /// or [`CacheError::LockPoisoned`].
    pub fn get(
        &self,
        key: CacheBlockKey,
        expected: BlockDigest,
    ) -> Result<Option<LocalHit>, CacheError> {
        let shard_idx = self.shard_index(key)?;
        let shard = self.shards.get(shard_idx).ok_or(CacheError::Overflow {
            what: "sieve shard read",
        })?;

        let ram_candidate = {
            let guard = shard.inner.read().map_err(|_| CacheError::LockPoisoned {
                what: "sieve shard read",
            })?;
            if let Some(&slot_idx) = guard.index.get(&key)
                && let ArenaSlot::Occupied(entry) = guard.slot(slot_idx)?
            {
                if !entry.visited.load(Ordering::Relaxed) {
                    entry.visited.store(true, Ordering::Relaxed);
                }
                Some(entry.bytes.clone())
            } else {
                None
            }
        };

        if let Some(bytes) = ram_candidate {
            if bytes.len() != usize::try_from(key.block_len()).unwrap_or(usize::MAX) {
                self.evict_key_everywhere(shard_idx, key)?;
                return Err(CacheError::BlockLengthMismatch {
                    key,
                    expected: key.block_len(),
                    actual: bytes.len(),
                });
            }
            match expected.verify_block(key, &bytes) {
                Ok(()) => {
                    self.stats.ram_hits.fetch_add(1, Ordering::Relaxed);
                    return Ok(Some(LocalHit {
                        bytes,
                        tier: CacheTier::Memory,
                    }));
                }
                Err(mismatch) => {
                    self.evict_key_everywhere(shard_idx, key)?;
                    self.stats.tamper_refusals.fetch_add(1, Ordering::Relaxed);
                    return Err(mismatch);
                }
            }
        }

        if let Some(ref disk) = self.disk {
            match disk.read_verified(key, expected) {
                Ok(Some(bytes)) => {
                    self.stats.disk_hits.fetch_add(1, Ordering::Relaxed);
                    // Promote verified disk hit back into RAM when it fits the memory cap;
                    // a memory-budget refusal still serves the verified disk hit cleanly.
                    match self.insert_verified_block(key, expected, bytes.clone()) {
                        Ok(())
                        | Err(
                            CacheError::MemoryBudgetExceeded { .. } | CacheError::BudgetRefused(_),
                        ) => {}
                        Err(err) => return Err(err),
                    }
                    return Ok(Some(LocalHit {
                        bytes,
                        tier: CacheTier::Disk,
                    }));
                }
                Ok(None) => {}
                Err(err @ CacheError::DigestMismatch { .. }) => {
                    self.stats.tamper_refusals.fetch_add(1, Ordering::Relaxed);
                    return Err(err);
                }
                Err(err @ CacheError::Io { .. }) => {
                    self.stats.disk_read_errors.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        target: "amphora.chunk_cache.disk",
                        event = "disk_read_fault_evicted",
                        %err,
                    );
                    return Err(err);
                }
                Err(other) => return Err(other),
            }
        }

        self.stats.misses.fetch_add(1, Ordering::Relaxed);
        Ok(None)
    }

    /// Removes `key` from both RAM and disk tiers, returning `true` if either tier held it.
    ///
    /// # Errors
    /// [`CacheError::LockPoisoned`] if a lock is poisoned.
    pub fn evict(&self, key: CacheBlockKey) -> Result<bool, CacheError> {
        let shard_idx = self.shard_index(key)?;
        self.evict_key_everywhere(shard_idx, key)
    }

    fn evict_key_everywhere(
        &self,
        shard_idx: usize,
        key: CacheBlockKey,
    ) -> Result<bool, CacheError> {
        let shard = self.shards.get(shard_idx).ok_or(CacheError::Overflow {
            what: "sieve evict shard",
        })?;
        let removed_ram = {
            let mut guard = shard.inner.write().map_err(|_| CacheError::LockPoisoned {
                what: "sieve shard evict",
            })?;
            guard.remove_key(key)?
        };
        let ram_existed = if let Some(entry) = removed_ram {
            self.release_ram_charge(entry.charge);
            true
        } else {
            false
        };
        let disk_existed = match &self.disk {
            Some(disk) => disk.remove(key)?,
            None => false,
        };
        Ok(ram_existed || disk_existed)
    }

    /// Verifies `bytes` against `key.block_len()` and `expected` SHA-256 digest, then inserts it
    /// into the RAM `SIEVE` tier (evicting cold entries to optional disk backing if needed).
    ///
    /// # Errors
    /// [`CacheError::BlockLengthMismatch`], [`CacheError::DigestMismatch`],
    /// [`CacheError::MemoryBudgetExceeded`], [`CacheError::BudgetRefused`], or
    /// [`CacheError::LockPoisoned`].
    pub fn insert(
        &self,
        key: CacheBlockKey,
        bytes: CachedBlock,
        expected: BlockDigest,
    ) -> Result<(), CacheError> {
        let expected_len = usize::try_from(key.block_len()).map_err(|_| CacheError::Overflow {
            what: "block len usize",
        })?;
        if bytes.len() != expected_len {
            return Err(CacheError::BlockLengthMismatch {
                key,
                expected: key.block_len(),
                actual: bytes.len(),
            });
        }
        expected.verify_block(key, &bytes)?;
        self.insert_verified_block(key, expected, bytes)
    }

    fn insert_verified_block(
        &self,
        key: CacheBlockKey,
        digest: BlockDigest,
        bytes: CachedBlock,
    ) -> Result<(), CacheError> {
        let shard_idx = self.shard_index(key)?;
        let cost = Self::entry_footprint(key.block_len())?;

        // Fast check: if already resident with matching digest, mark visited without reallocating.
        {
            let shard = self.shards.get(shard_idx).ok_or(CacheError::Overflow {
                what: "sieve insert shard",
            })?;
            let guard = shard.inner.read().map_err(|_| CacheError::LockPoisoned {
                what: "sieve insert fast check",
            })?;
            if let Some(&slot_idx) = guard.index.get(&key)
                && let ArenaSlot::Occupied(entry) = guard.slot(slot_idx)?
                && entry.digest == digest
            {
                if !entry.visited.load(Ordering::Relaxed) {
                    entry.visited.store(true, Ordering::Relaxed);
                }
                return Ok(());
            }
        }

        let reservation = self.reserve_with_sieve_eviction(shard_idx, cost)?;

        let shard = self.shards.get(shard_idx).ok_or(CacheError::Overflow {
            what: "sieve insert write shard",
        })?;
        let mut guard = shard.inner.write().map_err(|_| CacheError::LockPoisoned {
            what: "sieve insert write",
        })?;
        if let Some(&slot_idx) = guard.index.get(&key)
            && let ArenaSlot::Occupied(entry) = guard.slot(slot_idx)?
        {
            if entry.digest == digest {
                if !entry.visited.load(Ordering::Relaxed) {
                    entry.visited.store(true, Ordering::Relaxed);
                }
                // Drop `reservation` without committing to refund duplicate charge.
                return Ok(());
            }
            if let Some(old) = guard.remove_key(key)? {
                self.release_ram_charge(old.charge);
            }
        }

        guard.push_head(key, digest, bytes, cost)?;
        reservation.commit();
        self.stats.insertions.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn reserve_with_sieve_eviction(
        &self,
        start_shard: usize,
        cost: u64,
    ) -> Result<RamReservation<'_>, CacheError> {
        let shard_count = self.shards.len();
        let mut last_limit: u64;
        let mut prev_budget: Option<(u64, u128)> = None;

        match self.try_reserve_ram(cost)? {
            ReserveOutcome::Reserved(res) => return Ok(res),
            ReserveOutcome::NeedsEviction { limit, reason } => {
                last_limit = limit;
                match reason {
                    EvictionReason::FixedCap { cap } => {
                        if cost > cap {
                            return Err(CacheError::MemoryBudgetExceeded {
                                asked: cost,
                                limit: last_limit,
                            });
                        }
                    }
                    EvictionReason::ProcessBudget { room } => {
                        let (shortfall, self_held) = self.budget_shortfall(room, cost);
                        if shortfall > self_held {
                            return Err(CacheError::MemoryBudgetExceeded {
                                asked: cost,
                                limit: last_limit,
                            });
                        }
                        prev_budget = Some((room, shortfall));
                    }
                }
            }
        }

        // Bounded eviction loop: bound sweeps by live resident count plus shard count so
        // concurrent thrash on a tiny budget always terminates with a typed refusal.
        let max_sweeps = self
            .ram_len()?
            .saturating_add(shard_count)
            .saturating_mul(2)
            .max(1);
        for _ in 0..max_sweeps {
            let mut evicted_any = false;
            for offset in 0..shard_count {
                let idx = start_shard
                    .checked_add(offset)
                    .and_then(|v| v.checked_rem(shard_count))
                    .ok_or(CacheError::Overflow {
                        what: "sieve eviction shard wrap",
                    })?;
                let shard = self.shards.get(idx).ok_or(CacheError::Overflow {
                    what: "sieve eviction shard",
                })?;
                let evicted = {
                    let mut guard = shard.inner.write().map_err(|_| CacheError::LockPoisoned {
                        what: "sieve eviction write",
                    })?;
                    guard.evict_one()?
                };
                if let Some(victim) = evicted {
                    evicted_any = true;
                    self.release_ram_charge(victim.charge);
                    self.stats.evictions.fetch_add(1, Ordering::Relaxed);
                    if let Some(ref disk) = self.disk {
                        match disk.write_block(victim.key, victim.digest, &victim.bytes) {
                            Ok(true) => {
                                self.stats.disk_spills.fetch_add(1, Ordering::Relaxed);
                            }
                            Ok(false) => {}
                            Err(err) => {
                                tracing::warn!(
                                    target: "amphora.chunk_cache.disk",
                                    event = "disk_spill_failed",
                                    %err,
                                );
                            }
                        }
                    }
                    match self.try_reserve_ram(cost)? {
                        ReserveOutcome::Reserved(res) => return Ok(res),
                        ReserveOutcome::NeedsEviction { limit, reason } => {
                            last_limit = limit;
                            match reason {
                                EvictionReason::FixedCap { cap } => {
                                    if cost > cap {
                                        return Err(CacheError::MemoryBudgetExceeded {
                                            asked: cost,
                                            limit: last_limit,
                                        });
                                    }
                                }
                                EvictionReason::ProcessBudget { room } => {
                                    let (shortfall, self_held) = self.budget_shortfall(room, cost);
                                    if shortfall > self_held {
                                        return Err(CacheError::MemoryBudgetExceeded {
                                            asked: cost,
                                            limit: last_limit,
                                        });
                                    }
                                    // Per AC-MB.1.2, when process resident RSS exceeds counted
                                    // charges, releasing `Use::Caches` shrinks `room` in lockstep
                                    // without lowering `shortfall`; abort instead of wiping RAM.
                                    if let Some((prev_room, prev_shortfall)) = prev_budget
                                        && room < prev_room
                                        && shortfall >= prev_shortfall
                                    {
                                        tracing::warn!(
                                            target: "amphora.chunk_cache.admit",
                                            event = "sieve_eviction_aborted_external_pressure",
                                            asked = cost,
                                            room,
                                        );
                                        return Err(CacheError::MemoryBudgetExceeded {
                                            asked: cost,
                                            limit: last_limit,
                                        });
                                    }
                                    prev_budget = Some((room, shortfall));
                                }
                            }
                        }
                    }
                }
            }
            if !evicted_any {
                break;
            }
        }
        Err(CacheError::MemoryBudgetExceeded {
            asked: cost,
            limit: last_limit,
        })
    }
}

impl Drop for SieveCache {
    fn drop(&mut self) {
        let held = self.ram_bytes.swap(0, Ordering::AcqRel);
        if held > 0 {
            self.budget.give(Use::Caches, held);
        }
    }
}
