//! Generation-tagged state machine of the sockets registered once with an edge-triggered queue: Linux's
//! `EpollDriver` (`EPOLLET`) and macOS's `KqueueDriver` (`EV_CLEAR`).
//!
//! Separated from kernel syscalls so every transition — persistent first-arm `ADD`, re-arm with no
//! kernel change, `EAGAIN` readiness clearing, cached-edge immediate delivery, wait cancellation
//! (`disarm`), close deregistration (`deregister`), and fd-reuse generation replacement — is verified on
//! every host OS alongside the native drivers' tests.
//!
//! Packed encoding of the registration's user word (`epoll_event.data`, `kevent.udata`):
//! - bit 63: `0` (disjoint from [`crate::interests::HANDLE_TAG`], `KICK_TAG`, and `TIMER_TAG`, all of
//!   which set bit 63).
//! - bits 32..63: 31-bit non-zero `entry_gen` (`1..=ENTRY_GEN_MASK`), incremented on every slot reuse,
//!   replace, or deregister so any in-flight kernel event for a prior occupant is discarded in O(1).
//! - bits 0..32: `slot` index in `entries`.

use crate::driver::Completion;
use crate::error::RtError;
use crate::interests::Readiness;
use crate::mem::MemError;

/// Format: mask of the 31-bit non-zero entry generation carried in bits 32..63 of `epoll_event.data`.
/// Bit 63 is kept clear so persistent socket tokens never collide with `HANDLE_TAG` (one-shot external
/// fds), `KICK_TAG`, or `TIMER_TAG`.
const ENTRY_GEN_MASK: u32 = (1u32 << 31) - 1;

/// Format: bit shift of `entry_gen` inside packed `epoll_event.data`.
const ENTRY_GEN_SHIFT: u32 = 32;

/// Sentinel for an empty bucket in the open-addressed fd lookup table.
const EMPTY_SLOT: u32 = u32::MAX;

/// Initial power-of-two bucket table size when the first persistent socket registers (one 64-entry
/// page-friendly step, 256 bytes, avoiding eager multi-MiB startup reservation).
const INITIAL_BUCKETS: usize = 64;

/// What kernel `epoll_ctl` operation (if any) [`EdgeTable::arm`] requires.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ArmAction {
    /// Socket is already persistently registered with the matching generation; zero `epoll_ctl` calls.
    None,
    /// First registration for this fd: call `epoll_ctl(EPOLL_CTL_ADD)` with `data`.
    Add { data: u64 },
    /// Fd number was reused by a newer socket generation: delete any stale kernel entry and add with `data`.
    Replace { data: u64 },
}

/// Counters for verifying zero-`MOD` steady-state and stale-event filtering.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct EdgeStats {
    /// Initial persistent `EPOLL_CTL_ADD` registrations issued.
    pub adds: u64,
    /// Generation-mismatch fd-reuse replacements issued.
    pub replaces: u64,
    /// Persistent deregistrations (`EPOLL_CTL_DEL`) issued.
    pub dels: u64,
    /// Awaits satisfied immediately from cached edge readiness without an `epoll_ctl` or park.
    pub immediate_hits: u64,
    /// Stale kernel events rejected due to mismatched `entry_gen` or unoccupied slot.
    pub stale_events: u64,
}

#[derive(Clone, Copy, Debug)]
struct EdgeEntry {
    raw: i32,
    entry_gen: u32,
    /// The socket's tag, its number and its generation together, so one tag names one socket.
    tag: u64,
    wanted: Readiness,
    ready: Readiness,
    /// Directions the kernel told the end of, which no later edge tells again: ready for as long as the
    /// socket is registered, whatever its reads found.
    ended: Readiness,
    occupied: bool,
}

impl EdgeEntry {
    const fn empty() -> Self {
        Self {
            raw: -1,
            entry_gen: 0,
            tag: 0,
            wanted: Readiness::NONE,
            ready: Readiness::NONE,
            ended: Readiness::NONE,
            occupied: false,
        }
    }
}

/// Advances `gen` to the next non-zero 31-bit generation.
fn next_entry_gen(current: u32) -> u32 {
    let next = current.wrapping_add(1) & ENTRY_GEN_MASK;
    if next == 0 { 1 } else { next }
}

/// Packs `(slot, entry_gen)` into a 64-bit `epoll_event.data` word with bit 63 always zero.
fn pack_data(slot: u32, entry_gen: u32) -> u64 {
    let gen_bits = u64::from(entry_gen & ENTRY_GEN_MASK) << ENTRY_GEN_SHIFT;
    gen_bits | u64::from(slot)
}

/// Unpacks `(slot, entry_gen)` from a persistent `epoll_event.data` word.
fn unpack_data(data: u64) -> (u32, u32) {
    let slot = u32::try_from(data & u64::from(u32::MAX)).unwrap_or(u32::MAX);
    let entry_gen =
        u32::try_from((data >> ENTRY_GEN_SHIFT) & u64::from(ENTRY_GEN_MASK)).unwrap_or(0);
    (slot, entry_gen)
}

/// Multiplicative hash mixing a file descriptor into a power-of-two bucket index.
fn hash_fd(raw: i32, mask: usize) -> usize {
    let bits = u32::from_ne_bytes(raw.to_ne_bytes());
    let mixed = bits.wrapping_mul(0x9E37_79B1);
    usize::try_from(mixed).unwrap_or(0) & mask
}

fn oom(len: usize) -> RtError {
    RtError::Mem(MemError::RegionRefused { len, code: None })
}

/// Bounded, lazily grown table of persistent edge-triggered socket registrations.
#[derive(Debug)]
pub(crate) struct EdgeTable {
    entries: Vec<EdgeEntry>,
    free: Vec<u32>,
    /// Open-addressed hash table storing slot indices (`EMPTY_SLOT` when vacant), backward-shift deleted.
    buckets: Vec<u32>,
    live: usize,
    bound: usize,
    /// Immediate completions ready from cached edge state (drained by `wait()`).
    pending: Vec<Completion>,
    #[cfg(test)]
    stats: EdgeStats,
}

impl EdgeTable {
    /// Creates an empty table with no upfront allocation; storage grows lazily up to `reserve_handles`.
    pub(crate) fn new() -> Self {
        Self {
            entries: Vec::new(),
            free: Vec::new(),
            buckets: Vec::new(),
            live: 0,
            bound: usize::MAX,
            pending: Vec::new(),
            #[cfg(test)]
            stats: EdgeStats::default(),
        }
    }

    /// Sets the maximum number of simultaneously tracked persistent sockets without eager allocation.
    pub(crate) fn reserve_handles(&mut self, bound: usize) {
        self.bound = bound;
    }

    /// Whether cached-edge completions are ready to deliver without blocking.
    pub(crate) fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Drains cached-edge completions into `out`; returns whether any were appended.
    pub(crate) fn drain_pending(&mut self, out: &mut Vec<Completion>) -> bool {
        if self.pending.is_empty() {
            return false;
        }
        out.append(&mut self.pending);
        true
    }

    /// Statistics for observability and verification tests.
    #[cfg(test)]
    pub(crate) fn stats(&self) -> EdgeStats {
        self.stats
    }

    /// Clears cached readiness for `raw` in `direction` after the caller found nothing left there
    /// (`WouldBlock`/`EAGAIN`, or a stream read that came back short), except the end of it, which stays.
    pub(crate) fn clear_readiness(&mut self, raw: i32, direction: Readiness, tag: u64) {
        let Some(slot) = self.find_slot(raw) else {
            return;
        };
        let Some(entry) = self.entries.get_mut(slot) else {
            return;
        };
        if entry.occupied && entry.tag == tag {
            entry.ready = entry.ready.difference(direction).union(entry.ended);
        }
    }

    /// Arms persistent edge tracking for crate-owned socket `(raw, tag)` wanting `want`.
    /// Returns the kernel change required (if any); steady-state re-arms return `ArmAction::None`.
    pub(crate) fn arm(
        &mut self,
        raw: i32,
        want: Readiness,
        tag: u64,
    ) -> Result<ArmAction, RtError> {
        if let Some(slot) = self.find_slot(raw) {
            return self.arm_existing(slot, want, tag);
        }
        self.arm_new(raw, want, tag)
    }

    fn arm_existing(
        &mut self,
        slot: usize,
        want: Readiness,
        tag: u64,
    ) -> Result<ArmAction, RtError> {
        let Some(entry) = self.entries.get_mut(slot) else {
            return Err(RtError::Capacity {
                what: "socket edge table",
                bound: self.bound,
            });
        };
        if entry.tag == tag {
            entry.wanted = want;
            let immediate = entry.wanted.intersection(entry.ready);
            if !immediate.is_empty() {
                entry.wanted = entry.wanted.difference(immediate);
                self.pending
                    .try_reserve(1)
                    .map_err(|_| oom(std::mem::size_of::<Completion>()))?;
                self.pending.push(Completion {
                    user_data: tag,
                    result: immediate.bits(),
                });
                #[cfg(test)]
                {
                    self.stats.immediate_hits = self.stats.immediate_hits.saturating_add(1);
                }
            }
            return Ok(ArmAction::None);
        }
        // Fd number was reused by a new socket (old one dropped off-shard or via close): rotate entry_gen
        // so any stale kernel event is discarded, reset cached readiness, and replace the kernel registration.
        let slot_u32 = u32::try_from(slot).map_err(|_| RtError::Capacity {
            what: "socket edge table",
            bound: self.bound,
        })?;
        entry.entry_gen = next_entry_gen(entry.entry_gen);
        entry.tag = tag;
        entry.wanted = want;
        entry.ready = Readiness::NONE;
        entry.ended = Readiness::NONE;
        #[cfg(test)]
        {
            self.stats.replaces = self.stats.replaces.saturating_add(1);
        }
        Ok(ArmAction::Replace {
            data: pack_data(slot_u32, entry.entry_gen),
        })
    }

    fn arm_new(&mut self, raw: i32, want: Readiness, tag: u64) -> Result<ArmAction, RtError> {
        if self.live >= self.bound {
            return Err(RtError::Capacity {
                what: "socket edge handles",
                bound: self.bound,
            });
        }
        self.ensure_bucket_room()?;
        let slot = self.alloc_slot()?;
        let Some(entry) = self.entries.get_mut(slot) else {
            return Err(RtError::Capacity {
                what: "socket edge handles",
                bound: self.bound,
            });
        };
        let entry_gen = next_entry_gen(entry.entry_gen);
        *entry = EdgeEntry {
            raw,
            entry_gen,
            tag,
            wanted: want,
            ready: Readiness::NONE,
            ended: Readiness::NONE,
            occupied: true,
        };
        let slot_u32 = u32::try_from(slot).unwrap_or(u32::MAX);
        self.insert_bucket(raw, slot_u32);
        self.live = self.live.saturating_add(1);
        #[cfg(test)]
        {
            self.stats.adds = self.stats.adds.saturating_add(1);
        }
        Ok(ArmAction::Add {
            data: pack_data(slot_u32, entry_gen),
        })
    }

    /// Reverts a newly allocated entry when `epoll_ctl(ADD)` failed in the kernel.
    pub(crate) fn rollback_add(&mut self, raw: i32, data: u64) {
        let (slot_u32, ev_gen) = unpack_data(data);
        let Ok(slot) = usize::try_from(slot_u32) else {
            return;
        };
        let matches = self
            .entries
            .get(slot)
            .is_some_and(|e| e.occupied && e.raw == raw && e.entry_gen == ev_gen);
        if matches {
            self.remove_slot(raw, slot, slot_u32);
        }
    }

    /// Takes back the entry whose registration `data` the kernel refused in a later call than
    /// [`EdgeTable::arm`]'s, giving the tag its waits are known by; `None` once the socket is gone.
    pub(crate) fn refuse(&mut self, raw: i32, data: u64) -> Option<u64> {
        let (slot_u32, ev_gen) = unpack_data(data);
        let tag = self
            .entries
            .get(usize::try_from(slot_u32).ok()?)
            .filter(|e| e.occupied && e.raw == raw && e.entry_gen == ev_gen)?
            .tag;
        self.rollback_add(raw, data);
        Some(tag)
    }

    /// The user word of socket `(raw, tag)`'s registration.
    #[cfg(target_os = "linux")]
    pub(crate) fn word_of(&self, raw: i32, tag: u64) -> Option<u64> {
        self.word_where(raw, |held| held == tag)
    }

    /// The user word of the registration another socket left at `raw`, its number this one's now.
    #[cfg(target_os = "linux")]
    pub(crate) fn other_at(&self, raw: i32, tag: u64) -> Option<u64> {
        self.word_where(raw, |held| held != tag)
    }

    #[cfg(target_os = "linux")]
    fn word_where(&self, raw: i32, is: impl Fn(u64) -> bool) -> Option<u64> {
        let slot = self.find_slot(raw)?;
        let entry = self.entries.get(slot).filter(|entry| is(entry.tag))?;
        Some(pack_data(u32::try_from(slot).ok()?, entry.entry_gen))
    }

    /// The socket whose registration carries `data`, unless it has gone since.
    #[cfg(target_os = "linux")]
    pub(crate) fn raw_of(&self, data: u64) -> Option<i32> {
        let (slot, entry_gen) = unpack_data(data);
        self.entries
            .get(usize::try_from(slot).ok()?)
            .filter(|entry| entry.occupied && entry.entry_gen == entry_gen)
            .map(|entry| entry.raw)
    }

    /// How many places the table has, taken or not.
    #[cfg(target_os = "linux")]
    pub(crate) fn slots(&self) -> usize {
        self.entries.len()
    }

    /// Gives the registration at `slot` a new user word, so nothing told of the old one counts.
    #[cfg(target_os = "linux")]
    pub(crate) fn renew(&mut self, slot: usize) -> Option<(i32, u64, u64)> {
        let at = u32::try_from(slot).ok()?;
        let entry = self.entries.get_mut(slot).filter(|entry| entry.occupied)?;
        let before = pack_data(at, entry.entry_gen);
        entry.entry_gen = next_entry_gen(entry.entry_gen);
        Some((entry.raw, before, pack_data(at, entry.entry_gen)))
    }

    /// Every registration's user word.
    #[cfg(target_os = "linux")]
    pub(crate) fn words(&self) -> impl Iterator<Item = u64> + '_ {
        self.entries
            .iter()
            .zip(0u32..)
            .filter_map(|(entry, slot)| entry.occupied.then(|| pack_data(slot, entry.entry_gen)))
    }

    /// Clears `wanted` when all waits on `raw` were withdrawn/cancelled while keeping the persistent
    /// kernel registration intact so the next await still makes no kernel change.
    pub(crate) fn disarm(&mut self, raw: i32) {
        let Some(slot) = self.find_slot(raw) else {
            return;
        };
        if let Some(entry) = self.entries.get_mut(slot) {
            entry.wanted = Readiness::NONE;
        }
    }

    /// Releases the persistent entry for closing/moving socket `(raw, tag)` and increments `entry_gen`
    /// so any stale kernel event is rejected. Returns `true` when the caller should delete the kernel's
    /// registration.
    pub(crate) fn deregister(&mut self, raw: i32, tag: u64) -> bool {
        let Some(slot) = self.find_slot(raw) else {
            return false;
        };
        let matches = self
            .entries
            .get(slot)
            .is_some_and(|e| e.occupied && e.tag == tag);
        if !matches {
            return false;
        }
        let Ok(slot_u32) = u32::try_from(slot) else {
            return false;
        };
        self.remove_slot(raw, slot, slot_u32);
        #[cfg(test)]
        {
            self.stats.dels = self.stats.dels.saturating_add(1);
        }
        true
    }

    /// Processes a kernel edge event carrying packed `data` in O(1): the directions that `fired`, and those
    /// of them that `ended` for good (the peer closed its half, or the connection is gone).
    /// Discards stale events (mismatched `entry_gen` or unoccupied slot).
    pub(crate) fn on_kernel_event(
        &mut self,
        data: u64,
        fired: Readiness,
        ended: Readiness,
    ) -> Option<Completion> {
        self.note(data, fired, ended);
        self.deliver(data)
    }

    /// Takes the news of a kernel event, for [`EdgeTable::deliver`] to tell.
    pub(crate) fn note(&mut self, data: u64, fired: Readiness, ended: Readiness) {
        if let Some(entry) = self.registered(data) {
            entry.ready = entry.ready.union(fired);
            entry.ended = entry.ended.union(ended);
        } else {
            #[cfg(test)]
            {
                self.stats.stale_events = self.stats.stale_events.saturating_add(1);
            }
        }
    }

    fn registered(&mut self, data: u64) -> Option<&mut EdgeEntry> {
        let (slot, entry_gen) = unpack_data(data);
        self.entries
            .get_mut(usize::try_from(slot).ok()?)
            .filter(|entry| entry.occupied && entry.entry_gen == entry_gen)
    }

    /// The directions waited for that are ready, told once.
    pub(crate) fn deliver(&mut self, data: u64) -> Option<Completion> {
        let entry = self.registered(data)?;
        let deliverable = entry.wanted.intersection(entry.ready);
        if deliverable.is_empty() {
            return None;
        }
        entry.wanted = entry.wanted.difference(deliverable);
        Some(Completion {
            user_data: entry.tag,
            result: deliverable.bits(),
        })
    }

    fn alloc_slot(&mut self) -> Result<usize, RtError> {
        if let Some(slot_u32) = self.free.pop() {
            return usize::try_from(slot_u32).map_err(|_| RtError::Capacity {
                what: "socket edge handles",
                bound: self.bound,
            });
        }
        let next = self.entries.len();
        if next >= self.bound || next >= usize::try_from(EMPTY_SLOT).unwrap_or(usize::MAX) {
            return Err(RtError::Capacity {
                what: "socket edge handles",
                bound: self.bound,
            });
        }
        self.entries
            .try_reserve(1)
            .map_err(|_| oom(std::mem::size_of::<EdgeEntry>()))?;
        self.entries.push(EdgeEntry::empty());
        Ok(next)
    }

    fn remove_slot(&mut self, raw: i32, slot: usize, slot_u32: u32) {
        self.delete_bucket(raw, slot_u32);
        if let Some(entry) = self.entries.get_mut(slot) {
            entry.occupied = false;
            entry.entry_gen = next_entry_gen(entry.entry_gen);
            entry.wanted = Readiness::NONE;
            entry.ready = Readiness::NONE;
            entry.ended = Readiness::NONE;
        }
        self.live = self.live.saturating_sub(1);
        if self.free.try_reserve(1).is_ok() {
            self.free.push(slot_u32);
        }
    }

    fn find_slot(&self, raw: i32) -> Option<usize> {
        let len = self.buckets.len();
        if len == 0 {
            return None;
        }
        let mask = len.saturating_sub(1);
        let mut idx = hash_fd(raw, mask);
        for _ in 0..len {
            let slot_u32 = *self.buckets.get(idx)?;
            if slot_u32 == EMPTY_SLOT {
                return None;
            }
            let slot = usize::try_from(slot_u32).ok()?;
            if self
                .entries
                .get(slot)
                .is_some_and(|e| e.occupied && e.raw == raw)
            {
                return Some(slot);
            }
            idx = idx.wrapping_add(1) & mask;
        }
        None
    }

    fn ensure_bucket_room(&mut self) -> Result<(), RtError> {
        let needed = self.live.saturating_add(1).saturating_mul(2);
        if self.buckets.len() >= needed && !self.buckets.is_empty() {
            return Ok(());
        }
        let target = needed
            .max(INITIAL_BUCKETS)
            .checked_next_power_of_two()
            .ok_or(RtError::Capacity {
                what: "socket edge buckets",
                bound: self.bound,
            })?;
        let mut fresh = Vec::new();
        fresh
            .try_reserve_exact(target)
            .map_err(|_| oom(target.saturating_mul(std::mem::size_of::<u32>())))?;
        fresh.resize(target, EMPTY_SLOT);
        let mask = target.saturating_sub(1);
        for (slot, entry) in self.entries.iter().enumerate() {
            if !entry.occupied {
                continue;
            }
            let Ok(slot_u32) = u32::try_from(slot) else {
                continue;
            };
            let mut idx = hash_fd(entry.raw, mask);
            for _ in 0..target {
                if let Some(bucket) = fresh.get_mut(idx)
                    && *bucket == EMPTY_SLOT
                {
                    *bucket = slot_u32;
                    break;
                }
                idx = idx.wrapping_add(1) & mask;
            }
        }
        self.buckets = fresh;
        Ok(())
    }

    fn insert_bucket(&mut self, raw: i32, slot_u32: u32) {
        let len = self.buckets.len();
        if len == 0 {
            return;
        }
        let mask = len.saturating_sub(1);
        let mut idx = hash_fd(raw, mask);
        for _ in 0..len {
            if let Some(bucket) = self.buckets.get_mut(idx)
                && *bucket == EMPTY_SLOT
            {
                *bucket = slot_u32;
                return;
            }
            idx = idx.wrapping_add(1) & mask;
        }
    }

    fn delete_bucket(&mut self, raw: i32, slot_u32: u32) {
        let len = self.buckets.len();
        if len == 0 {
            return;
        }
        let mask = len.saturating_sub(1);
        let mut idx = hash_fd(raw, mask);
        let mut found = None;
        for _ in 0..len {
            let Some(&entry) = self.buckets.get(idx) else {
                return;
            };
            if entry == EMPTY_SLOT {
                return;
            }
            if entry == slot_u32 {
                found = Some(idx);
                break;
            }
            idx = idx.wrapping_add(1) & mask;
        }
        let Some(mut hole) = found else {
            return;
        };
        // Backward-shift deletion preserves linear-probe invariants with zero tombstones.
        let mut scan = hole.wrapping_add(1) & mask;
        for _ in 0..len {
            let Some(&candidate) = self.buckets.get(scan) else {
                break;
            };
            if candidate == EMPTY_SLOT {
                break;
            }
            let cand_raw = usize::try_from(candidate)
                .ok()
                .and_then(|s| self.entries.get(s))
                .map_or(0, |e| e.raw);
            let home = hash_fd(cand_raw, mask);
            let dist_scan = scan.wrapping_sub(home) & mask;
            let dist_hole = hole.wrapping_sub(home) & mask;
            if dist_hole < dist_scan {
                if let Some(dst) = self.buckets.get_mut(hole) {
                    *dst = candidate;
                }
                hole = scan;
            }
            scan = scan.wrapping_add(1) & mask;
        }
        if let Some(dst) = self.buckets.get_mut(hole) {
            *dst = EMPTY_SLOT;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::interests::{HANDLE_TAG, socket_tag_of_gen};

    #[test]
    fn persistent_registration_needs_one_add_and_zero_mods_across_rounds() {
        let mut table = EdgeTable::new();
        table.reserve_handles(64);
        let tag = socket_tag_of_gen(42, 7);

        let ArmAction::Add { data } = table.arm(42, Readiness::READ, tag).unwrap() else {
            panic!("first arm must issue ADD");
        };
        assert_eq!(data & HANDLE_TAG, 0, "bit 63 must stay clear");

        for _ in 0..64 {
            let completion = table
                .on_kernel_event(data, Readiness::READ, Readiness::NONE)
                .expect("wanted READ must deliver");
            assert_eq!(completion.user_data, tag);
            assert_eq!(completion.result, Readiness::READ.bits());

            // Caller drains until EAGAIN, clears readiness, and re-arms with zero epoll_ctl.
            table.clear_readiness(42, Readiness::READ, tag);
            let action = table.arm(42, Readiness::READ, tag).unwrap();
            assert_eq!(action, ArmAction::None);
            assert!(!table.has_pending());
        }

        assert_eq!(table.stats().adds, 1);
        assert_eq!(table.stats().replaces, 0);
        assert_eq!(table.stats().dels, 0);
    }

    #[test]
    fn cached_edge_delivers_immediately_without_eagain_and_parks_after_eagain() {
        let mut table = EdgeTable::new();
        table.reserve_handles(16);
        let tag = socket_tag_of_gen(11, 3);

        let ArmAction::Add { data } = table.arm(11, Readiness::READ, tag).unwrap() else {
            panic!("expected ADD");
        };
        // Kernel reports READ; entry.ready caches READ.
        let c1 = table
            .on_kernel_event(data, Readiness::READ, Readiness::NONE)
            .unwrap();
        assert_eq!(c1.result, Readiness::READ.bits());

        // Caller did a partial read without hitting EAGAIN, then awaits readable() again.
        let action = table.arm(11, Readiness::READ, tag).unwrap();
        assert_eq!(action, ArmAction::None);
        assert!(
            table.has_pending(),
            "cached edge must satisfy await immediately"
        );
        let mut out = Vec::new();
        assert!(table.drain_pending(&mut out));
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].user_data, tag);
        assert_eq!(out[0].result, Readiness::READ.bits());
        assert_eq!(table.stats().immediate_hits, 1);

        // Now caller hits EAGAIN -> clears READ -> parks cleanly with no immediate hit.
        table.clear_readiness(11, Readiness::READ, tag);
        let action = table.arm(11, Readiness::READ, tag).unwrap();
        assert_eq!(action, ArmAction::None);
        assert!(!table.has_pending());
    }

    #[test]
    fn cancel_disarm_keeps_registration_and_rearms_without_syscall() {
        let mut table = EdgeTable::new();
        table.reserve_handles(16);
        let tag = socket_tag_of_gen(15, 9);

        let ArmAction::Add { data } = table.arm(15, Readiness::READ, tag).unwrap() else {
            panic!("expected ADD");
        };
        table.disarm(15);
        // Kernel edge arriving while nobody is waiting caches readiness without waking anyone.
        assert!(
            table
                .on_kernel_event(data, Readiness::READ, Readiness::NONE)
                .is_none()
        );

        // Subsequent re-arm costs zero epoll_ctl and sees the cached edge immediately.
        let action = table.arm(15, Readiness::READ, tag).unwrap();
        assert_eq!(action, ArmAction::None);
        assert!(table.has_pending());
        assert_eq!(table.stats().adds, 1);
        assert_eq!(table.stats().dels, 0);
    }

    #[test]
    fn fd_reuse_generation_change_replaces_and_discards_stale_events() {
        let mut table = EdgeTable::new();
        table.reserve_handles(16);
        let old_tag = socket_tag_of_gen(7, 100);
        let new_tag = socket_tag_of_gen(7, 101);

        let ArmAction::Add { data: old_data } = table.arm(7, Readiness::READ, old_tag).unwrap()
        else {
            panic!("expected ADD");
        };
        // Old socket was closed off-shard; kernel reused fd 7 for a new socket (gen 101).
        let ArmAction::Replace { data: new_data } = table.arm(7, Readiness::READ, new_tag).unwrap()
        else {
            panic!("expected Replace on fd reuse with new generation");
        };
        assert_ne!(old_data, new_data);

        // In-flight stale event carrying old_data must be discarded.
        assert!(
            table
                .on_kernel_event(old_data, Readiness::READ, Readiness::NONE)
                .is_none()
        );
        assert_eq!(table.stats().stale_events, 1);

        // Fresh event carrying new_data delivers new_tag.
        let done = table
            .on_kernel_event(new_data, Readiness::READ, Readiness::NONE)
            .unwrap();
        assert_eq!(done.user_data, new_tag);
        assert_eq!(done.result, Readiness::READ.bits());
    }

    #[test]
    fn deregister_bumps_generation_and_discards_in_flight_event() {
        let mut table = EdgeTable::new();
        table.reserve_handles(16);
        let tag1 = socket_tag_of_gen(9, 55);
        let tag_wrong = socket_tag_of_gen(9, 56);

        let ArmAction::Add { data } = table.arm(9, Readiness::READ, tag1).unwrap() else {
            panic!("expected ADD");
        };
        // Rollback after a failed kernel ADD frees the slot cleanly and advances generation.
        table.rollback_add(9, data);
        assert!(
            table
                .on_kernel_event(data, Readiness::READ, Readiness::NONE)
                .is_none()
        );
        let ArmAction::Add { data } = table.arm(9, Readiness::READ, tag1).unwrap() else {
            panic!("expected ADD after rollback");
        };
        // Wrong generation cannot deregister live socket.
        assert!(!table.deregister(9, tag_wrong));
        assert!(table.deregister(9, tag1));
        assert_eq!(table.stats().dels, 1);

        // Stale kernel event from before deregister is ignored.
        assert!(
            table
                .on_kernel_event(data, Readiness::READ, Readiness::NONE)
                .is_none()
        );
        assert_eq!(table.stats().stale_events, 2);
    }

    #[test]
    fn full_duplex_caches_unwanted_direction_and_delivers_both_on_err_hup() {
        let mut table = EdgeTable::new();
        table.reserve_handles(16);
        let tag = socket_tag_of_gen(20, 4);

        let ArmAction::Add { data } = table.arm(20, Readiness::READ, tag).unwrap() else {
            panic!("expected ADD");
        };
        // Initial EPOLLOUT arrives while only READ is wanted -> cached silently.
        assert!(
            table
                .on_kernel_event(data, Readiness::WRITE, Readiness::NONE)
                .is_none()
        );

        // Later a writer arms READ | WRITE -> WRITE fires immediately while READ stays wanted.
        let action = table
            .arm(20, Readiness::READ.union(Readiness::WRITE), tag)
            .unwrap();
        assert_eq!(action, ArmAction::None);
        let mut out = Vec::new();
        assert!(table.drain_pending(&mut out));
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].result, Readiness::WRITE.bits());

        // Peer closes / resets (ERR | HUP maps to READ | WRITE): READ waiter is woken.
        let done = table
            .on_kernel_event(
                data,
                Readiness::READ.union(Readiness::WRITE),
                Readiness::NONE,
            )
            .unwrap();
        assert_eq!(done.result, Readiness::READ.bits());
    }

    /// Do: tell a socket's last bytes and its stream's end in one edge, clear the readiness as a read that
    /// came back short does, and wait again, twice; then give the number to another socket. Expect: each wait
    /// is answered at once, no edge being left to tell the end, and the next socket inherits none of it.
    #[test]
    fn an_end_told_with_the_last_bytes_outlives_the_reads_that_empty_the_socket() {
        let mut table = EdgeTable::new();
        table.reserve_handles(16);
        let tag = socket_tag_of_gen(12, 6);
        let ArmAction::Add { data } = table.arm(12, Readiness::READ, tag).unwrap() else {
            panic!("expected ADD");
        };
        let done = table
            .on_kernel_event(data, Readiness::READ, Readiness::READ)
            .unwrap();
        assert_eq!(done.result, Readiness::READ.bits());
        for _ in 0..2 {
            table.clear_readiness(12, Readiness::READ, tag);
            assert_eq!(
                table.arm(12, Readiness::READ, tag).unwrap(),
                ArmAction::None
            );
            let mut out = Vec::new();
            assert!(table.drain_pending(&mut out), "the end is still there");
            assert_eq!(out[0].user_data, tag);
            assert_eq!(out[0].result, Readiness::READ.bits());
        }

        let next = socket_tag_of_gen(12, 7);
        assert!(matches!(
            table.arm(12, Readiness::READ, next).unwrap(),
            ArmAction::Replace { .. }
        ));
        assert!(
            !table.has_pending(),
            "another socket's end is not this one's"
        );
        assert!(table.deregister(12, next));
        table.arm(12, Readiness::READ, tag).unwrap();
        assert!(
            !table.has_pending(),
            "nor does a registration made anew have one"
        );
    }

    /// Do: tell an edge that ends nothing (data, or an error a datagram socket lives through), clear the
    /// readiness after the read that found no more, and wait again. Expect: the wait goes on, so a receive
    /// loop sleeps after an error instead of asking for ever.
    #[test]
    fn an_edge_that_ends_nothing_is_cleared_by_the_read_that_finds_no_more() {
        let mut table = EdgeTable::new();
        table.reserve_handles(16);
        let tag = socket_tag_of_gen(13, 2);
        let ArmAction::Add { data } = table.arm(13, Readiness::READ, tag).unwrap() else {
            panic!("expected ADD");
        };
        assert!(
            table
                .on_kernel_event(
                    data,
                    Readiness::READ.union(Readiness::WRITE),
                    Readiness::NONE
                )
                .is_some()
        );
        table.clear_readiness(13, Readiness::READ, tag);
        table.arm(13, Readiness::READ, tag).unwrap();
        assert!(!table.has_pending());
    }

    #[test]
    fn capacity_bound_is_enforced_and_reclaimed_on_deregister() {
        let mut table = EdgeTable::new();
        table.reserve_handles(4);
        for fd in 0..4 {
            let tag = socket_tag_of_gen(fd, u32::try_from(fd + 1).unwrap());
            assert!(matches!(
                table.arm(fd, Readiness::READ, tag),
                Ok(ArmAction::Add { .. })
            ));
        }
        let overflow_tag = socket_tag_of_gen(99, 5);
        assert!(matches!(
            table.arm(99, Readiness::READ, overflow_tag),
            Err(RtError::Capacity { bound: 4, .. })
        ));
        assert!(table.deregister(2, socket_tag_of_gen(2, 3)));
        assert!(matches!(
            table.arm(99, Readiness::READ, overflow_tag),
            Ok(ArmAction::Add { .. })
        ));
    }

    #[test]
    fn packed_data_never_sets_handle_tag_across_generation_wrap() {
        let mut entry_gen = ENTRY_GEN_MASK - 2;
        for _ in 0..8 {
            entry_gen = next_entry_gen(entry_gen);
            assert_ne!(entry_gen, 0);
            let packed = pack_data(123, entry_gen);
            assert_eq!(packed & HANDLE_TAG, 0);
            assert_ne!(packed, u64::MAX);
            assert_ne!(packed, u64::MAX - 1);
            assert_eq!(unpack_data(packed), (123, entry_gen));
        }
    }
}
