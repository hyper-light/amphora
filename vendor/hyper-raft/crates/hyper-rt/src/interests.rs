//! Who waits on which handle, in which direction (docs/runtime.md §3.7): the loop's table between the
//! tasks' readiness waits and the driver's one registration per handle.
//!
//! A driver keeps one registration per handle: epoll's `EPOLL_CTL_MOD` replaces the mask and the user word
//! together, kqueue's `EV_ADD` replaces a filter's `udata`, and an AFD poll is one request per socket. So
//! the loop keeps the waiters itself and arms the driver once per handle with the union of the directions
//! waited for; a completion says which directions fired, and each waiter of those is woken. A reader and a
//! writer of one full-duplex stream, or two readers of one socket, each get their wake (mantle's review of
//! hyper-rt, finding 2: a writable registration used to erase the readable one, and the reader slept for
//! good).
//!
//! **One node per wait** (mantle's final review, finding 1): two waits of one task on one handle and
//! direction — a `join` of a read with a `race` of another read and a timer — are two nodes, each named by
//! its wait's ticket, so the race's loser withdraws its own node and the join's still fires. A task's word
//! used to be the node's identity, and the loser's withdrawal stranded the survivor.
//!
//! **Bounded, and grown only to its bound**: at most `bound` waiters (the shard's `interests_per_shard`,
//! which also bounds the desk's wait slots, so the table is never the first to refuse), in an arena of that
//! many nodes with a free list reserved at the build, indexed by an open-addressed table of handles this
//! module owns: linear probing, and deletion by backward shift, so no tombstone accumulates (a std map may
//! resize when its tombstones use up its growth room). The handle table starts at a base page of entries
//! and doubles when one more handle would load it past a half, up to a power of two at least twice `bound`;
//! a doubling the allocator refuses is the registration's typed refusal (`Mem`), and past the largest size
//! nothing is reallocated.

use std::cell::Cell;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use crate::error::RtError;
use crate::shard::Ticket;

/// Format: the bit that marks a completion's `user_data` as a handle's tag, not a task's word. A task word
/// is `shard:16 | slot:24 | generation:24` with the shard below `registry::MAX_SHARDS` (1,024), so its top
/// bit is never set.
pub const HANDLE_TAG: u64 = 1 << 63;

/// Format: the bit that marks a handle's tag as a socket's, a handle this crate opened as one. A driver
/// watches it as a socket without asking the OS what it is (kqueue's FIFO check, `KqueueDriver::arm`); the
/// handle's completions carry the tag back, so the loop arms it again as the same kind. Below the handle
/// tag's bit and above every descriptor's 32 bits.
pub const SOCKET_TAG: u64 = 1 << 62;

/// Format: shift of the 30-bit per-socket generation inside a socket handle tag (bits 32..62).
const SOCKET_GEN_SHIFT: u32 = 32;

/// Format: mask of the 30-bit per-socket generation (bits 32..62, below `SOCKET_TAG` and `HANDLE_TAG`).
const SOCKET_GEN_MASK: u32 = (1u32 << 30) - 1;

/// The tag a handle's readiness completions carry.
pub fn tag_of(raw: i32) -> u64 {
    HANDLE_TAG | u64::from(u32::from_ne_bytes(raw.to_ne_bytes()))
}

/// The tag of a handle this crate opened as a socket: [`tag_of`] with [`SOCKET_TAG`].
pub fn socket_tag_of(raw: i32) -> u64 {
    tag_of(raw) | SOCKET_TAG
}

/// The tag of a crate-owned socket with its non-zero 30-bit generation encoded in bits 32..62 so
/// persistent edge-triggered drivers distinguish fd reuse across close/open cycles.
pub(crate) fn socket_tag_of_gen(raw: i32, generation: u32) -> u64 {
    socket_tag_of(raw) | (u64::from(generation & SOCKET_GEN_MASK) << SOCKET_GEN_SHIFT)
}

/// The 30-bit per-socket generation carried by a socket tag, or 0 for an untagged handle.
#[cfg(any(target_os = "linux", target_os = "windows", test))]
pub(crate) fn socket_gen_of(tag: u64) -> u32 {
    u32::try_from((tag >> SOCKET_GEN_SHIFT) & u64::from(SOCKET_GEN_MASK)).unwrap_or(0)
}

/// Mints a non-zero 30-bit socket generation with amortized zero cross-thread contention on the hot
/// path: each thread claims a disjoint batch of 1,024 generations from a global counter so spawning
/// thousands of ephemeral threads never wraps onto an earlier thread's prefix.
pub(crate) fn next_socket_gen() -> u32 {
    const BATCH: u32 = 1024;
    static NEXT_BASE: AtomicU32 = AtomicU32::new(1);
    thread_local! {
        static LOCAL_RANGE: Cell<(u32, u32)> = const { Cell::new((0, 0)) };
    }
    LOCAL_RANGE.with(|cell| {
        let (mut next, mut remaining) = cell.get();
        if remaining == 0 {
            next = NEXT_BASE.fetch_add(BATCH, Ordering::Relaxed);
            remaining = BATCH;
        }
        let mut candidate = next & SOCKET_GEN_MASK;
        next = next.wrapping_add(1);
        remaining = remaining.saturating_sub(1);
        if candidate == 0 {
            if remaining == 0 {
                next = NEXT_BASE.fetch_add(BATCH, Ordering::Relaxed);
                remaining = BATCH;
            }
            candidate = next & SOCKET_GEN_MASK;
            next = next.wrapping_add(1);
            remaining = remaining.saturating_sub(1);
            if candidate == 0 {
                candidate = 1;
            }
        }
        cell.set((next, remaining));
        candidate
    })
}

/// Routes a persistent-driver deregistration for `(raw, generation)` to `packed_holder`: directly
/// onto the current shard's local deregister queue when running on `packed_holder`, else onto that
/// shard's lock-free foreign deregister inbox.
fn route_deregister(packed_holder: u64, raw: i32, generation: u32) {
    let Some(holder) = crate::registry::SlotHolder::unpack(packed_holder) else {
        return;
    };
    let queued_local = crate::registry::with_current(|ctx| {
        if ctx.incarnation() == Some(holder) {
            ctx.deregister_socket(raw, generation);
            true
        } else {
            false
        }
    })
    .unwrap_or(false);
    if !queued_local {
        let _ = crate::registry::with_holder(holder, |entry| {
            entry.push_foreign_deregister(raw, generation);
        });
    }
}

/// Per-socket readiness registration metadata owned by crate-managed OS sockets (`tcpsys::Stream`,
/// `netsys::Socket`): tracks a unique non-zero generation, the owning persistent-driver shard
/// incarnation (for local or off-shard deregistration), and the shard wait epoch at which each
/// direction was last found with nothing left ([`SocketRegistration::note_eagain`]).
#[derive(Debug)]
pub(crate) struct SocketRegistration {
    raw: i32,
    generation: u32,
    owner: AtomicU64,
    read_eagain_epoch: AtomicU64,
    write_eagain_epoch: AtomicU64,
}

impl SocketRegistration {
    /// Creates registration state for a freshly opened or adopted socket handle `raw`.
    pub(crate) fn new(raw: i32) -> Self {
        Self {
            raw,
            generation: next_socket_gen(),
            owner: AtomicU64::new(0),
            read_eagain_epoch: AtomicU64::new(0),
            write_eagain_epoch: AtomicU64::new(0),
        }
    }

    /// The socket's non-zero 30-bit generation.
    pub(crate) fn generation(&self) -> u32 {
        self.generation
    }

    #[inline]
    fn eagain_slot(&self, direction: Readiness) -> Option<&AtomicU64> {
        if direction == Readiness::READ {
            Some(&self.read_eagain_epoch)
        } else if direction == Readiness::WRITE {
            Some(&self.write_eagain_epoch)
        } else {
            None
        }
    }

    /// Records that a non-blocking syscall in `direction` left nothing there during the current shard
    /// wait epoch: it returned `WouldBlock`/`EAGAIN`, or it was a stream's read that came back short.
    /// No-op on non-persistent drivers or off-shard threads.
    #[inline]
    pub(crate) fn note_eagain(&self, direction: Readiness) {
        let Some(slot) = self.eagain_slot(direction) else {
            return;
        };
        let epoch = crate::registry::with_current(|ctx| {
            if ctx.persistent_sockets() {
                ctx.wait_epoch()
            } else {
                0
            }
        })
        .unwrap_or(0);
        if epoch != 0 {
            slot.store(epoch, Ordering::Relaxed);
        }
    }

    /// Records `WouldBlock`/`EAGAIN` tagged with an explicit `epoch` captured before the syscall
    /// (used by batched Linux `recvmmsg`).
    #[cfg(target_os = "linux")]
    #[inline]
    pub(crate) fn note_eagain_at(&self, direction: Readiness, epoch: u64) {
        if epoch != 0
            && let Some(slot) = self.eagain_slot(direction)
        {
            slot.store(epoch, Ordering::Relaxed);
        }
    }

    /// Clears any pending `EAGAIN` marker for `direction` when a non-blocking syscall succeeded, so
    /// a partial read/write never leaves a stale clear pending for a subsequent await.
    #[inline]
    pub(crate) fn note_ready(&self, direction: Readiness) {
        if let Some(slot) = self.eagain_slot(direction)
            && slot.load(Ordering::Relaxed) != 0
        {
            slot.store(0, Ordering::Relaxed);
        }
    }

    /// Whether `direction` was last found with nothing to tell in the current wait epoch
    /// ([`SocketRegistration::note_eagain`]): after every edge this shard's driver told so far. False on
    /// non-persistent drivers and off a shard.
    #[inline]
    pub(crate) fn drained(&self, direction: Readiness) -> bool {
        let recorded = self
            .eagain_slot(direction)
            .map_or(0, |slot| slot.load(Ordering::Relaxed));
        recorded != 0
            && crate::registry::with_current(|ctx| {
                ctx.persistent_sockets() && ctx.wait_epoch() == recorded
            })
            .unwrap_or(false)
    }

    /// Consumes any recorded `EAGAIN` epoch for `direction` and binds this socket to the current
    /// persistent-driver shard (deregistering any previous persistent shard owner). Returns the
    /// shard wait epoch to check before clearing cached edge readiness (`0` = do not clear).
    #[inline]
    pub(crate) fn prepare_target(&self, direction: Readiness) -> u64 {
        let recorded = self.eagain_slot(direction).map_or(0, |slot| {
            if slot.load(Ordering::Relaxed) != 0 {
                slot.swap(0, Ordering::Relaxed)
            } else {
                0
            }
        });
        crate::registry::with_current(|ctx| {
            if !ctx.persistent_sockets() {
                return 0;
            }
            let epoch = ctx.wait_epoch();
            let mut switched_shard = false;
            if let Some(holder) = ctx.incarnation() {
                let packed = holder.pack();
                if self.owner.load(Ordering::Relaxed) != packed {
                    let prev = self.owner.swap(packed, Ordering::AcqRel);
                    if prev != 0 && prev != packed {
                        route_deregister(prev, self.raw, self.generation);
                        switched_shard = true;
                    }
                }
            }
            if !switched_shard && recorded == epoch {
                epoch
            } else {
                0
            }
        })
        .unwrap_or(0)
    }

    /// Queues persistent driver deregistration on this socket's owning shard, if any.
    pub(crate) fn deregister(&self) {
        let prev = self.owner.swap(0, Ordering::AcqRel);
        if prev != 0 {
            route_deregister(prev, self.raw, self.generation);
        }
    }
}

impl Drop for SocketRegistration {
    fn drop(&mut self) {
        self.deregister();
    }
}

/// Whether a handle's tag says it is a socket.
pub fn is_socket_tag(tag: u64) -> bool {
    tag & (HANDLE_TAG | SOCKET_TAG) == HANDLE_TAG | SOCKET_TAG
}

/// The handle a completion's tag names, if it is one.
pub fn handle_of(user_data: u64) -> Option<i32> {
    if user_data & HANDLE_TAG == 0 {
        return None;
    }
    let low = u32::try_from(user_data & u64::from(u32::MAX)).ok()?;
    Some(i32::from_ne_bytes(low.to_ne_bytes()))
}

/// Directions of readiness, as a set.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Readiness(u8);

impl Readiness {
    /// Nothing.
    pub const NONE: Readiness = Readiness(0);
    /// Readable: data, a connection to accept, end of stream, an error.
    pub const READ: Readiness = Readiness(1);
    /// Writable: send-buffer space, a connect's result, an error.
    pub const WRITE: Readiness = Readiness(2);

    /// One direction.
    pub const fn of(writable: bool) -> Readiness {
        if writable { Self::WRITE } else { Self::READ }
    }

    /// Whether `other`'s directions are all in this set.
    pub const fn contains(self, other: Readiness) -> bool {
        self.0 & other.0 == other.0 && other.0 != 0
    }

    /// Whether the set is empty.
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// Both sets' directions.
    #[must_use]
    pub const fn union(self, other: Readiness) -> Readiness {
        Readiness(self.0 | other.0)
    }

    /// Directions present in both sets.
    #[must_use]
    pub const fn intersection(self, other: Readiness) -> Readiness {
        Readiness(self.0 & other.0)
    }

    /// Directions in `self` that are not in `other`.
    #[must_use]
    pub const fn difference(self, other: Readiness) -> Readiness {
        Readiness(self.0 & !other.0)
    }

    /// The set as bits, for a completion's `result`.
    pub fn bits(self) -> i32 {
        i32::from(self.0)
    }

    /// The set a completion's `result` names.
    pub fn from_bits(bits: i32) -> Readiness {
        Readiness(u8::try_from(bits & 0b11).unwrap_or(0))
    }
}

/// What a handle's completion reports: the directions that fired, and the directions whose registration
/// the OS refused ([`crate::driver::Driver::arm`]). A driver reports a handle at most once a wait, its news
/// merged ([`HandleNews::merge`]), so the loop never arms again a direction that fires later in the same
/// batch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HandleNews {
    /// The directions that fired.
    pub fired: Readiness,
    /// The directions whose registration the OS refused, if any.
    pub refused: Option<Refusal>,
}

/// Directions whose registration the OS refused, and the code it refused them with (an `errno`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refusal {
    /// The directions refused: both for a descriptor the OS does not hold open (`EBADF`), else the
    /// direction whose filter it refused.
    pub directions: Readiness,
    /// The OS error code, positive.
    pub code: i32,
}

/// Format: a refusal's `result` is negative, its magnitude the code above the refused directions' two bits
/// above the fired directions' two.
const REFUSED_SHIFT: u32 = 2;
/// Format: see [`REFUSED_SHIFT`].
const CODE_SHIFT: u32 = 4;

impl HandleNews {
    /// The news a completion's `result` carries: a non-negative `result` is the directions that fired.
    pub fn of(result: i32) -> HandleNews {
        if result >= 0 {
            return HandleNews {
                fired: Readiness::from_bits(result),
                refused: None,
            };
        }
        let packed = result.checked_neg().unwrap_or(i32::MAX);
        HandleNews {
            fired: Readiness::from_bits(packed),
            refused: Some(Refusal {
                directions: Readiness::from_bits(packed.checked_shr(REFUSED_SHIFT).unwrap_or(0)),
                code: packed.checked_shr(CODE_SHIFT).unwrap_or(0),
            }),
        }
    }

    /// The `result` a completion carries this news in ([`HandleNews::of`]); a code past what it can carry
    /// (no `errno` is) is carried as the largest it can.
    pub fn result(self) -> i32 {
        let Some(refusal) = self.refused else {
            return self.fired.bits();
        };
        let code = refusal
            .code
            .clamp(1, i32::MAX.checked_shr(CODE_SHIFT).unwrap_or(1));
        let packed = code.checked_shl(CODE_SHIFT).unwrap_or(0)
            | refusal
                .directions
                .bits()
                .checked_shl(REFUSED_SHIFT)
                .unwrap_or(0)
            | self.fired.bits();
        packed.checked_neg().unwrap_or(i32::MIN)
    }

    /// Both news at once: the directions either fired, and the directions either refused, under the first
    /// refusal's code.
    #[must_use]
    pub fn merge(self, other: HandleNews) -> HandleNews {
        let refused = match (self.refused, other.refused) {
            (Some(first), Some(second)) => Some(Refusal {
                directions: first.directions.union(second.directions),
                code: first.code,
            }),
            (first, second) => first.or(second),
        };
        HandleNews {
            fired: self.fired.union(other.fired),
            refused,
        }
    }
}

/// Format: the end of a list, and an empty table slot.
const END: u32 = u32::MAX;

/// One waiter: its task word, its wait's ticket, and the next waiter of the same handle and direction.
#[derive(Clone, Copy, Debug)]
struct Node {
    word: u64,
    ticket: Ticket,
    next: u32,
}

/// One handle's waiters: a list per direction.
#[derive(Clone, Copy, Debug)]
struct Lists {
    read: u32,
    write: u32,
}

impl Lists {
    /// Format: no waiter in either direction.
    const EMPTY: Lists = Lists {
        read: END,
        write: END,
    };

    fn head(&mut self, writable: bool) -> &mut u32 {
        if writable {
            &mut self.write
        } else {
            &mut self.read
        }
    }

    /// The directions with waiters.
    fn wanted(self) -> Readiness {
        let read = if self.read == END {
            Readiness::NONE
        } else {
            Readiness::READ
        };
        let write = if self.write == END {
            Readiness::NONE
        } else {
            Readiness::WRITE
        };
        read.union(write)
    }
}

/// One slot of the handle table: a handle and its lists, or empty.
#[derive(Clone, Copy, Debug)]
struct Entry {
    raw: i32,
    lists: Lists,
    used: bool,
}

/// Format: an empty slot of the handle table.
const VACANT: Entry = Entry {
    raw: 0,
    lists: Lists::EMPTY,
    used: false,
};

/// The table.
#[derive(Debug)]
pub(crate) struct Interests {
    nodes: Vec<Node>,
    free: Vec<u32>,
    /// The handle table, open-addressed at a load of a half or less: a base page of slots at the build,
    /// doubled as handles come, to at most `max_slots`.
    handles: Box<[Entry]>,
    /// The slots the table grows to for `bound` handles.
    max_slots: usize,
    /// Handles in the table now.
    used: usize,
    bound: usize,
    /// Node/free-list initial and minimum growth step (one base page of [`Node`]s).
    node_step: usize,
}

/// A handle table of `slots` vacant slots, or the allocator's refusal.
fn vacant_table(slots: usize) -> Result<Box<[Entry]>, RtError> {
    let mut handles = Vec::new();
    handles.try_reserve_exact(slots).map_err(|_| {
        RtError::Mem(crate::mem::MemError::RegionRefused {
            len: slots.saturating_mul(std::mem::size_of::<Entry>()),
            code: None,
        })
    })?;
    handles.resize(slots, VACANT);
    Ok(handles.into_boxed_slice())
}

/// The table's home slot for `raw` among `slots` (a power of two): Fibonacci hashing of the handle's
/// bits (Knuth, TAOCP vol. 3 §6.4), so consecutive descriptors spread instead of clustering.
fn home(raw: i32, slots: usize) -> usize {
    let bits = u64::from(u32::from_ne_bytes(raw.to_ne_bytes()));
    let mixed = bits.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let shift = 64u32.saturating_sub(slots.trailing_zeros());
    usize::try_from(mixed.checked_shr(shift).unwrap_or(0)).unwrap_or(0)
}

impl Interests {
    /// A table for at most `bound` waiters: its handle table, node arena and free list each start at one
    /// base page of `page_bytes` (clamped to `bound`) and double lazily as waiters arrive, never exceeding
    /// `bound`. `Capacity` when the initial reservation fails.
    pub(crate) fn new(bound: usize, page_bytes: usize) -> Result<Interests, RtError> {
        let refused = || RtError::Capacity {
            what: "readiness waiters",
            bound,
        };
        let node_step = page_bytes
            .checked_div(std::mem::size_of::<Node>())
            .unwrap_or(1)
            .max(1);
        let initial_nodes = bound.min(node_step);
        let mut nodes = Vec::new();
        nodes
            .try_reserve_exact(initial_nodes)
            .map_err(|_| refused())?;
        let mut free = Vec::new();
        free.try_reserve_exact(initial_nodes)
            .map_err(|_| refused())?;
        // At most `bound` handles at a load of a half or less: probes stay short and one is always vacant.
        let max_slots = bound
            .max(1)
            .checked_mul(2)
            .and_then(usize::checked_next_power_of_two)
            .ok_or_else(refused)?;
        let page_slots = page_bytes
            .checked_div(std::mem::size_of::<Entry>())
            .unwrap_or(1)
            .max(2);
        let slots = 1usize
            .checked_shl(page_slots.ilog2())
            .unwrap_or(max_slots)
            .min(max_slots);
        Ok(Interests {
            nodes,
            free,
            handles: vacant_table(slots).map_err(|_| refused())?,
            max_slots,
            used: 0,
            bound,
            node_step,
        })
    }

    /// Doubles the handle table when one more handle would load it past a half: every handle moved to its
    /// place in the larger table. `Mem` when the allocator refuses the larger table.
    fn grow_for_one_more(&mut self) -> Result<(), RtError> {
        let slots = self.handles.len();
        if self.used.saturating_add(1).saturating_mul(2) <= slots || slots >= self.max_slots {
            return Ok(());
        }
        let grown = slots.saturating_mul(2).min(self.max_slots);
        let mut table = vacant_table(grown)?;
        let mask = grown.saturating_sub(1);
        for entry in self.handles.iter().filter(|entry| entry.used) {
            let mut at = home(entry.raw, grown);
            for _ in 0..grown {
                let Some(slot) = table.get_mut(at) else {
                    break;
                };
                if !slot.used {
                    *slot = *entry;
                    break;
                }
                at = at.wrapping_add(1) & mask;
            }
        }
        self.handles = table;
        Ok(())
    }

    /// Whether no task waits on any handle: then nothing is armed in the driver for this table, and the
    /// driver has no readiness to report but a fire to no one (`remove`'s note).
    pub(crate) fn is_empty(&self) -> bool {
        self.nodes.len() == self.free.len()
    }

    /// Waiters now.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.nodes.len().saturating_sub(self.free.len())
    }

    /// The table slot holding `raw`, if it is there.
    fn find(&self, raw: i32) -> Option<usize> {
        let slots = self.handles.len();
        let mask = slots.checked_sub(1)?;
        let mut at = home(raw, slots);
        for _ in 0..slots {
            let entry = self.handles.get(at)?;
            if !entry.used {
                return None;
            }
            if entry.raw == raw {
                return Some(at);
            }
            at = at.wrapping_add(1) & mask;
        }
        None
    }

    fn lists(&self, raw: i32) -> Lists {
        self.find(raw)
            .and_then(|at| self.handles.get(at))
            .map_or(Lists::EMPTY, |entry| entry.lists)
    }

    /// Stores `raw`'s lists, or forgets the handle when none waits; the directions wanted. `Capacity` when
    /// a new handle would pass the bound.
    fn store(&mut self, raw: i32, lists: Lists) -> Result<Readiness, RtError> {
        let wanted = lists.wanted();
        match (self.find(raw), wanted.is_empty()) {
            (Some(at), true) => self.vacate(at),
            (Some(at), false) => {
                if let Some(entry) = self.handles.get_mut(at) {
                    entry.lists = lists;
                }
            }
            (None, true) => {}
            (None, false) => self.insert(raw, lists)?,
        }
        Ok(wanted)
    }

    fn insert(&mut self, raw: i32, lists: Lists) -> Result<(), RtError> {
        let refused = RtError::Capacity {
            what: "readiness handles",
            bound: self.bound,
        };
        if self.used >= self.bound {
            return Err(refused);
        }
        self.grow_for_one_more()?;
        let slots = self.handles.len();
        let mask = slots.checked_sub(1).ok_or(refused.clone())?;
        let mut at = home(raw, slots);
        for _ in 0..slots {
            let Some(entry) = self.handles.get_mut(at) else {
                break;
            };
            if !entry.used {
                *entry = Entry {
                    raw,
                    lists,
                    used: true,
                };
                self.used = self.used.saturating_add(1);
                return Ok(());
            }
            at = at.wrapping_add(1) & mask;
        }
        Err(refused)
    }

    /// Empties slot `at` and shifts back the entries after it whose probe passed through it (Knuth's
    /// Algorithm R, TAOCP vol. 3 §6.4): no tombstone is left.
    fn vacate(&mut self, at: usize) {
        let slots = self.handles.len();
        let Some(mask) = slots.checked_sub(1) else {
            return;
        };
        let mut hole = at;
        let mut next = at.wrapping_add(1) & mask;
        for _ in 0..slots {
            let Some(entry) = self.handles.get(next).copied() else {
                break;
            };
            if !entry.used {
                break;
            }
            let want = home(entry.raw, slots);
            // `entry` may fill the hole when its home is not cyclically within (hole, next].
            let distance_home = next.wrapping_sub(want) & mask;
            let distance_hole = next.wrapping_sub(hole) & mask;
            if distance_home >= distance_hole {
                if let Some(slot) = self.handles.get_mut(hole) {
                    *slot = entry;
                }
                hole = next;
            }
            next = next.wrapping_add(1) & mask;
        }
        if let Some(slot) = self.handles.get_mut(hole) {
            *slot = VACANT;
        }
        self.used = self.used.saturating_sub(1);
    }

    /// A free node holding `word` and `ticket`, or `Capacity` / `Mem`.
    fn node(&mut self, word: u64, ticket: Ticket, next: u32) -> Result<u32, RtError> {
        let fresh = Node { word, ticket, next };
        if let Some(index) = self.free.pop()
            && let Some(node) = self
                .nodes
                .get_mut(usize::try_from(index).unwrap_or(usize::MAX))
        {
            *node = fresh;
            return Ok(index);
        }
        let refused = RtError::Capacity {
            what: "readiness waiters",
            bound: self.bound,
        };
        if self.nodes.len() >= self.bound {
            return Err(refused);
        }
        let needed = self.nodes.len().saturating_add(1);
        if needed > self.nodes.capacity() || needed > self.free.capacity() {
            let want = self
                .nodes
                .capacity()
                .saturating_mul(2)
                .max(self.node_step)
                .max(needed)
                .min(self.bound);
            if want > self.nodes.capacity() {
                self.nodes
                    .try_reserve_exact(want.saturating_sub(self.nodes.len()))
                    .map_err(|_| {
                        RtError::Mem(crate::mem::MemError::RegionRefused {
                            len: want.saturating_mul(std::mem::size_of::<Node>()),
                            code: None,
                        })
                    })?;
            }
            if want > self.free.capacity() {
                self.free
                    .try_reserve_exact(want.saturating_sub(self.free.len()))
                    .map_err(|_| {
                        RtError::Mem(crate::mem::MemError::RegionRefused {
                            len: want.saturating_mul(std::mem::size_of::<u32>()),
                            code: None,
                        })
                    })?;
            }
        }
        let index = u32::try_from(self.nodes.len()).map_err(|_| refused)?;
        // Within the reservation: no allocation.
        self.nodes.push(fresh);
        Ok(index)
    }

    fn get(&self, index: u32) -> Option<Node> {
        self.nodes.get(usize::try_from(index).ok()?).copied()
    }

    /// Adds the wait `ticket` names, for task `word`, as a waiter of `raw` in one direction; the directions
    /// now wanted of `raw`, which the loop arms. Every wait is its own node.
    pub(crate) fn add(
        &mut self,
        raw: i32,
        writable: bool,
        word: u64,
        ticket: Ticket,
    ) -> Result<Readiness, RtError> {
        let mut lists = self.lists(raw);
        let head = *lists.head(writable);
        let index = self.node(word, ticket, head)?;
        *lists.head(writable) = index;
        self.store(raw, lists).inspect_err(|_| {
            // Room for it: it came off the free list or the reserved arena.
            self.free.push(index);
        })
    }

    /// Removes the wait `ticket` names from `raw`'s waiters in one direction (a wait dropped before it
    /// fired); the directions still wanted.
    pub(crate) fn remove(&mut self, raw: i32, writable: bool, ticket: Ticket) -> Readiness {
        let Some(at) = self.find(raw) else {
            return Readiness::NONE;
        };
        let mut lists = self
            .handles
            .get(at)
            .map_or(Lists::EMPTY, |entry| entry.lists);
        let mut previous = END;
        let mut at_node = *lists.head(writable);
        // A list is as long as the waiters of one handle and direction, bounded by `bound`.
        for _ in 0..self.bound {
            let Some(node) = self.get(at_node) else {
                break;
            };
            if node.ticket == ticket {
                if previous == END {
                    *lists.head(writable) = node.next;
                } else if let Some(before) = self
                    .nodes
                    .get_mut(usize::try_from(previous).unwrap_or(usize::MAX))
                {
                    before.next = node.next;
                }
                self.free.push(at_node);
                break;
            }
            previous = at_node;
            at_node = node.next;
        }
        // An existing handle: storing its lists never inserts.
        self.store(raw, lists).unwrap_or(Readiness::NONE)
    }

    /// Hands every waiter of `raw` in the directions `fired` to `wake` (its word and ticket); the directions
    /// still wanted, which the loop arms again.
    pub(crate) fn fire(
        &mut self,
        raw: i32,
        fired: Readiness,
        mut wake: impl FnMut(u64, Ticket),
    ) -> Readiness {
        let Some(at) = self.find(raw) else {
            return Readiness::NONE;
        };
        let mut lists = self
            .handles
            .get(at)
            .map_or(Lists::EMPTY, |entry| entry.lists);
        for writable in [false, true] {
            if !fired.contains(Readiness::of(writable)) {
                continue;
            }
            let mut at_node = std::mem::replace(lists.head(writable), END);
            for _ in 0..self.bound {
                let Some(node) = self.get(at_node) else {
                    break;
                };
                wake(node.word, node.ticket);
                self.free.push(at_node);
                at_node = node.next;
            }
        }
        self.store(raw, lists).unwrap_or(Readiness::NONE)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(slot: u32) -> Ticket {
        Ticket::for_test(slot)
    }

    /// Do: carry a refusal of both directions beside a fired write, its code at and past the format's
    /// edges. Expect: the hand-packed `result`, negative; a code at or below zero carried as 1 and one past
    /// `i32::MAX >> 4` as that, the directions intact (REV-1000X-HYPER-RT-R2 P5).
    #[test]
    fn a_refusals_code_past_the_format_is_carried_as_its_nearest_edge() {
        let both = Readiness::READ.union(Readiness::WRITE);
        let top = 0x07FF_FFFF;
        for (code, carried, result) in [
            (0, 1, -(1 << 4 | 0b11 << 2 | 0b10)),
            (-9, 1, -(1 << 4 | 0b11 << 2 | 0b10)),
            (i32::MIN, 1, -(1 << 4 | 0b11 << 2 | 0b10)),
            (top, top, -0x7FFF_FFFE),
            (top + 1, top, -0x7FFF_FFFE),
            (i32::MAX, top, -0x7FFF_FFFE),
        ] {
            let news = HandleNews {
                fired: Readiness::WRITE,
                refused: Some(Refusal {
                    directions: both,
                    code,
                }),
            };
            assert_eq!(news.result(), result, "code {code}");
            assert_eq!(
                HandleNews::of(result),
                HandleNews {
                    fired: Readiness::WRITE,
                    refused: Some(Refusal {
                        directions: both,
                        code: carried,
                    }),
                },
                "code {code}"
            );
        }
    }

    /// Do: read the most negative `result`, whose negation overflows. Expect: a refusal of both directions
    /// under the largest code, both fired: never news of readiness alone (REV-1000X-HYPER-RT-R2 P5).
    #[test]
    fn the_most_negative_result_reads_as_a_refusal() {
        let both = Readiness::READ.union(Readiness::WRITE);
        assert_eq!(
            HandleNews::of(i32::MIN),
            HandleNews {
                fired: both,
                refused: Some(Refusal {
                    directions: both,
                    code: 0x07FF_FFFF,
                }),
            }
        );
    }

    /// Do: merge two refusals of one handle each way round, and a refusal with readiness alone. Expect: the
    /// directions of both, under the first refusal's code (REV-1000X-HYPER-RT-R2 P5).
    #[test]
    fn a_merge_keeps_the_first_refusals_code_and_every_direction() {
        let both = Readiness::READ.union(Readiness::WRITE);
        let read_badf = HandleNews {
            fired: Readiness::READ,
            refused: Some(Refusal {
                directions: Readiness::READ,
                code: 9,
            }),
        };
        let write_inval = HandleNews {
            fired: Readiness::NONE,
            refused: Some(Refusal {
                directions: Readiness::WRITE,
                code: 22,
            }),
        };
        for (first, second, code) in [(read_badf, write_inval, 9), (write_inval, read_badf, 22)] {
            assert_eq!(
                first.merge(second),
                HandleNews {
                    fired: Readiness::READ,
                    refused: Some(Refusal {
                        directions: both,
                        code,
                    }),
                }
            );
        }
        let written = HandleNews {
            fired: Readiness::WRITE,
            refused: None,
        };
        let merged = HandleNews {
            fired: both,
            refused: read_badf.refused,
        };
        assert_eq!(written.merge(read_badf), merged);
        assert_eq!(read_badf.merge(written), merged);
    }

    /// Do: tag negative descriptors, as a socket and not, and read the tags back. Expect: the hand-packed
    /// tags, each naming its descriptor, a socket's alone a socket's, and a word without the handle bit
    /// naming none (REV-1000X-HYPER-RT-R2 P5).
    #[test]
    fn negative_descriptors_tag_and_read_back_whole() {
        assert_eq!(tag_of(-1), 0x8000_0000_FFFF_FFFF);
        assert_eq!(socket_tag_of(-1), 0xC000_0000_FFFF_FFFF);
        assert_eq!(tag_of(i32::MIN), 0x8000_0000_8000_0000);
        for raw in [-1, i32::MIN] {
            assert_eq!(handle_of(tag_of(raw)), Some(raw));
            assert_eq!(handle_of(socket_tag_of(raw)), Some(raw));
            assert!(is_socket_tag(socket_tag_of(raw)));
            assert!(!is_socket_tag(tag_of(raw)));
        }
        assert_eq!(handle_of(0x5EAD), None);
        assert_eq!(handle_of(SOCKET_TAG | 0x5EAD), None);
        assert!(!is_socket_tag(SOCKET_TAG | 0x5EAD));
    }

    #[test]
    fn a_reader_and_a_writer_of_one_handle_each_get_their_wake() {
        let mut table = Interests::new(8, 4096).unwrap();
        assert_eq!(table.add(5, false, 100, t(0)).unwrap(), Readiness::READ);
        assert_eq!(
            table.add(5, true, 200, t(1)).unwrap(),
            Readiness::READ.union(Readiness::WRITE)
        );
        let mut woken = Vec::new();
        let left = table.fire(5, Readiness::WRITE, |word, _| woken.push(word));
        assert_eq!(woken, vec![200]);
        assert_eq!(left, Readiness::READ, "the reader still waits, armed again");
        let left = table.fire(5, Readiness::READ, |word, _| woken.push(word));
        assert_eq!(woken, vec![200, 100]);
        assert!(left.is_empty());
        assert_eq!(table.len(), 0);
    }

    /// Finding 1 (mantle's final review): one task's two waits on one handle and direction are two
    /// nodes; withdrawing one leaves the other to fire.
    #[test]
    fn one_tasks_two_waits_on_a_handle_are_two_nodes() {
        let mut table = Interests::new(8, 4096).unwrap();
        table.add(3, false, 1, t(0)).unwrap();
        table.add(3, false, 1, t(1)).unwrap();
        assert_eq!(table.len(), 2);
        assert_eq!(
            table.remove(3, false, t(1)),
            Readiness::READ,
            "the other wait still wants the handle"
        );
        let mut woken = Vec::new();
        table.fire(3, Readiness::READ, |word, ticket| {
            woken.push((word, ticket))
        });
        assert_eq!(woken, vec![(1, t(0))], "the surviving wait fires");
    }

    #[test]
    fn a_dropped_wait_leaves_and_the_bound_holds() {
        let mut table = Interests::new(2, 4096).unwrap();
        table.add(1, false, 10, t(0)).unwrap();
        table.add(2, true, 20, t(1)).unwrap();
        assert!(matches!(
            table.add(3, false, 30, t(2)),
            Err(RtError::Capacity { .. })
        ));
        assert_eq!(table.remove(1, false, t(0)), Readiness::NONE);
        assert_eq!(
            table.add(3, false, 30, t(2)).unwrap(),
            Readiness::READ,
            "the freed node is reused"
        );
        let mut woken = Vec::new();
        table.fire(1, Readiness::READ, |word, _| woken.push(word));
        assert!(woken.is_empty(), "the dropped wait is not woken");
    }

    /// T-T1-RT-SLAB-15: do add a wait on each of 5,000 handles, one at a time, to a table bounded at 5,000
    /// on 4, 16 and 64 KiB pages, then fire each. Expect the handle table to start at a page of entries or
    /// less, double as it loads past a half and end at twice the bound rounded up to a power of two, every
    /// handle found after the growth, the 5,001st wait refused `Capacity`, and each fire to wake its own wait.
    #[test]
    fn the_handle_table_doubles_from_a_page_to_its_bound_keeping_every_handle() {
        const BOUND: usize = 5_000;
        for page in [4096, 16384, 65536] {
            let mut table = Interests::new(BOUND, page).unwrap();
            let mut sizes = vec![table.handles.len()];
            assert!(sizes[0] * std::mem::size_of::<Entry>() <= page);
            for raw in 0..BOUND {
                let word = u64::try_from(raw).unwrap();
                let raw = i32::try_from(raw).unwrap();
                table
                    .add(raw, false, word, t(u32::try_from(raw).unwrap()))
                    .unwrap();
                if sizes.last() != Some(&table.handles.len()) {
                    sizes.push(table.handles.len());
                }
            }
            assert!(
                sizes.windows(2).all(|pair| pair[1] == 2 * pair[0]),
                "doubling, page {page}: {sizes:?}"
            );
            assert_eq!(sizes.last(), Some(&(2 * BOUND).next_power_of_two()));
            let past = i32::try_from(BOUND).unwrap();
            assert!(matches!(
                table.add(past, false, 0, t(0)),
                Err(RtError::Capacity { .. })
            ));
            for raw in 0..BOUND {
                let word = u64::try_from(raw).unwrap();
                let raw = i32::try_from(raw).unwrap();
                assert!(table.find(raw).is_some(), "handle {raw}, page {page}");
                let mut woken = Vec::new();
                table.fire(raw, Readiness::READ, |word, _| woken.push(word));
                assert_eq!(woken, vec![word], "page {page}");
            }
        }
    }

    /// The handle table against a model: handles added and removed in a churning order (deletion by
    /// backward shift must keep every remaining handle findable), with no growth past the bound.
    #[test]
    fn the_handle_table_agrees_with_a_model_under_churn() {
        const BOUND: usize = 64;
        let mut table = Interests::new(BOUND, 64).unwrap();
        let mut model = std::collections::BTreeMap::new();
        let mut state: u64 = 0x2545_F491_4F6C_DD1D;
        for round in 0..20_000u32 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            // Descriptors from a small range collide in the table and recur, as reused fds do.
            let raw = i32::try_from(state % 97).unwrap();
            let ticket = t(round);
            if model.len() < BOUND && !model.contains_key(&raw) && state & 1 == 0 {
                table.add(raw, false, u64::from(round), ticket).unwrap();
                model.insert(raw, ticket);
            } else if let Some(held) = model.remove(&raw) {
                assert_eq!(table.remove(raw, false, held), Readiness::NONE);
            }
            for &raw in model.keys() {
                assert!(
                    table.find(raw).is_some(),
                    "handle {raw} lost at round {round}"
                );
            }
            assert_eq!(table.used, model.len());
        }
    }

    #[test]
    fn next_socket_gen_is_nonzero_and_unique_past_1024_threads() {
        let mut seen = std::collections::HashSet::with_capacity(1100);
        for _ in 0..1100 {
            let g = std::thread::spawn(next_socket_gen).join().unwrap();
            assert_ne!(g, 0);
            assert!(g <= SOCKET_GEN_MASK);
            assert!(seen.insert(g), "duplicate socket generation {g}");
        }
    }
}
