//! Bounded generational handle tables (docs/CONCURRENCY_DESIGN_PT2.md, Item 12.1 and §13.1 risk 7).
//!
//! A binding holds a [`HandleId`] (its kind's tag in the top 4 bits, then a 28-bit generation, then
//! a 32-bit slot), never a pointer or a reference count. Parsing the id into a [`Handle`] of a kind
//! refuses an id of another kind [`FfiErrorKind::InvalidInput`]. Closing a handle moves its slot to
//! the next generation, so every later use of the old id, from any thread, is refused
//! [`FfiErrorKind::Closed`] instead of reaching freed or reused state. A table holds at most its budget's `max_handles`; slots are
//! allocated in power-of-two buckets as they are first needed, so memory follows the most handles
//! ever open at once, not the budget. Tables for snapshots and branches take an idle lease:
//! [`HandleTable::reap_expired`] closes what a garbage collector forgot to.
//!
//! A [`HandleTable`] is shared: any thread may use it, and opening or closing a handle takes its
//! table's free-list lock. Statements and cursors are opened and closed far more often than
//! connections, so each connection keeps its own in a [`LocalHandleTable`], reached through
//! `&mut` from inside its connection's slot (PT2 adaptation §6.3, H7): N threads on N
//! connections prepare, step and finalize with no lock or cache line in common.
//!
//! [`FfiErrorKind::Closed`]: crate::FfiErrorKind::Closed
//! [`FfiErrorKind::InvalidInput`]: crate::FfiErrorKind::InvalidInput

use std::marker::PhantomData;
use std::num::{NonZeroU32, NonZeroU64};
use std::sync::OnceLock;

use parking_lot::Mutex;

use crate::error::FfiError;

/// The first generation a slot issues. Generation 0 never is, so a zeroed id names nothing.
const FIRST_GENERATION: u32 = 1;

/// The bits of an id below its kind tag.
const TAG_SHIFT: u32 = 60;
/// The bits of an id below its generation.
const GENERATION_SHIFT: u32 = 32;
/// A generation's bits, between the kind tag and the slot.
const GENERATION_MASK: u64 = (1 << (TAG_SHIFT - GENERATION_SHIFT)) - 1;
/// The last generation a slot issues: closing it retires the slot.
const LAST_GENERATION: u32 = (1 << (TAG_SHIFT - GENERATION_SHIFT)) - 1;

/// A handle as it crosses the FFI boundary: `kind << 60 | generation << 32 | slot`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct HandleId(u64);

impl HandleId {
    #[must_use]
    pub const fn raw(self) -> u64 {
        self.0
    }

    /// The tag of the kind it names ([`HandleKind::TAG`]).
    #[must_use]
    pub fn kind_tag(self) -> u8 {
        let [top, ..] = self.0.to_be_bytes();
        top.wrapping_shr(4)
    }

    #[must_use]
    pub fn generation(self) -> u32 {
        u32::try_from(self.0.wrapping_shr(GENERATION_SHIFT) & GENERATION_MASK).unwrap_or(0)
    }

    #[must_use]
    pub fn slot(self) -> u32 {
        let [.., e, f, g, h] = self.0.to_be_bytes();
        u32::from_be_bytes([e, f, g, h])
    }

    fn pack(tag: u8, generation: u32, slot: u32) -> Self {
        Self(
            u64::from(tag).wrapping_shl(TAG_SHIFT)
                | (u64::from(generation) & GENERATION_MASK).wrapping_shl(GENERATION_SHIFT)
                | u64::from(slot),
        )
    }
}

/// What a table's handles name.
pub trait HandleKind {
    /// The name its errors use.
    const NAME: &'static str;
    /// Its tag in a [`HandleId`]'s top 4 bits: `1..=15`, one per kind, so a zeroed id names none.
    const TAG: u8;
}

macro_rules! kinds {
    ($($kind:ident, $handle:ident, $name:literal, $tag:literal;)*) => {$(
        #[doc = concat!("The kind of a ", $name, " handle.")]
        #[derive(Debug)]
        pub enum $kind {}
        impl HandleKind for $kind {
            const NAME: &'static str = $name;
            const TAG: u8 = $tag;
        }
        #[doc = concat!("A ", $name, " handle.")]
        pub type $handle = Handle<$kind>;
    )*};
}

kinds! {
    Db, DbHandle, "database", 1;
    Txn, TxnHandle, "transaction", 2;
    Stmt, StmtHandle, "statement", 3;
    Branch, BranchHandle, "branch", 4;
    View, ViewHandle, "view", 5;
    Snapshot, SnapshotHandle, "snapshot", 6;
}

/// A handle of one kind: the binding parses the raw id it holds into the kind its object is, once,
/// where the call enters ([`Handle::try_from_raw`]).
pub struct Handle<K> {
    id: HandleId,
    kind: PhantomData<fn() -> K>,
}

impl<K: HandleKind> Handle<K> {
    /// Refused [`crate::FfiErrorKind::InvalidInput`] when `raw` is tagged with another kind (or
    /// none): a handle of one kind passed where another is expected.
    pub fn try_from_raw(raw: u64) -> Result<Self, FfiError> {
        let id = HandleId(raw);
        if id.kind_tag() != K::TAG {
            return Err(FfiError::invalid(
                &format!("{} handle {raw:#018x}", K::NAME),
                "it is tagged as another kind",
            ));
        }
        Ok(Self {
            id,
            kind: PhantomData,
        })
    }
}

impl<K> Handle<K> {
    #[must_use]
    pub const fn id(self) -> HandleId {
        self.id
    }
}

impl<K> Clone for Handle<K> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<K> Copy for Handle<K> {}

impl<K> PartialEq for Handle<K> {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl<K> Eq for Handle<K> {}

impl<K: HandleKind> std::fmt::Debug for Handle<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}Handle({:#018x})", K::NAME, self.id.0)
    }
}

/// What the caller allows a table: its most open handles and, for kinds that pin storage
/// (snapshots, branches), how long a handle may sit unused before [`HandleTable::reap_expired`]
/// closes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HandleBudget {
    pub max_handles: NonZeroU32,
    pub idle_lease_ns: Option<NonZeroU64>,
}

enum Slot<T> {
    Vacant {
        generation: u32,
    },
    Live {
        generation: u32,
        value: T,
        last_used_ns: u64,
    },
    /// Its generations are spent: it is never issued again, so no id can name two objects.
    Retired,
}

impl<T> Slot<T> {
    /// Makes a vacant slot live on `value`, giving the generation its id carries; `None` (and
    /// `value` dropped) when the slot is not vacant.
    fn fill(&mut self, value: T, now_ns: u64) -> Option<u32> {
        let Slot::Vacant { generation } = *self else {
            return None;
        };
        *self = Slot::Live {
            generation,
            value,
            last_used_ns: now_ns,
        };
        Some(generation)
    }

    /// The live object an id of `generation` names, its idle lease renewed at `now_ns`.
    fn live(&mut self, generation: u32, now_ns: u64) -> Option<&mut T> {
        match self {
            Slot::Live {
                generation: issued,
                value,
                last_used_ns,
            } if *issued == generation => {
                *last_used_ns = (*last_used_ns).max(now_ns);
                Some(value)
            }
            Slot::Live { .. } | Slot::Vacant { .. } | Slot::Retired => None,
        }
    }

    /// Moves the live object out if `chosen(generation, last_used_ns)`, leaving the slot vacant at
    /// the next generation, or retired when its generations are spent. Gives the generation the
    /// object was issued at, the object, and whether the slot may be issued again.
    fn take_if(&mut self, chosen: impl FnOnce(u32, u64) -> bool) -> Option<(u32, T, bool)> {
        let (generation, value) = match std::mem::replace(self, Slot::Retired) {
            Slot::Live {
                generation,
                value,
                last_used_ns,
            } if chosen(generation, last_used_ns) => (generation, value),
            other => {
                *self = other;
                return None;
            }
        };
        let reusable = match generation.checked_add(1) {
            Some(next) if next <= LAST_GENERATION => {
                *self = Slot::Vacant { generation: next };
                true
            }
            Some(_) | None => false,
        };
        Some((generation, value, reusable))
    }
}

struct Alloc {
    /// Closed slots to issue again. Its capacity is kept at `issued` or more, so closing never
    /// allocates.
    free: Vec<u32>,
    /// Slots `0..issued` have been handed out at least once.
    issued: u32,
}

/// Bucket `b` holds slots `2^b - 1 ..= 2^(b+1) - 2`, allocated when the first is issued.
type Bucket<T> = OnceLock<Box<[Mutex<Slot<T>>]>>;

/// One kind's handles.
pub struct HandleTable<K, T> {
    buckets: Box<[Bucket<T>]>,
    /// Held while a bucket is first allocated, so racing inserts allocate it once.
    bucket_init: Mutex<()>,
    alloc: Mutex<Alloc>,
    budget: HandleBudget,
    kind: PhantomData<fn() -> K>,
}

impl<K: HandleKind, T> HandleTable<K, T> {
    #[must_use]
    pub fn new(budget: HandleBudget) -> Self {
        let count = budget.max_handles.ilog2().saturating_add(1);
        Self {
            buckets: (0..count).map(|_| OnceLock::new()).collect(),
            bucket_init: Mutex::new(()),
            alloc: Mutex::new(Alloc {
                free: Vec::new(),
                issued: 0,
            }),
            budget,
            kind: PhantomData,
        }
    }

    #[must_use]
    pub fn budget(&self) -> HandleBudget {
        self.budget
    }

    /// Opens a handle on `value`, used at `now_ns`. Refused [`crate::FfiErrorKind::MemoryBudget`]
    /// when the table holds `max_handles`; `value` is then dropped.
    pub fn insert(&self, value: T, now_ns: u64) -> Result<Handle<K>, FfiError> {
        let index = self.take_index()?;
        let slot = match self.slot_or_alloc(index) {
            Ok(slot) => slot,
            Err(error) => {
                self.alloc.lock().free.push(index);
                return Err(error);
            }
        };
        let generation = slot.lock().fill(value, now_ns).ok_or_else(not_vacant)?;
        Ok(Handle {
            id: HandleId::pack(K::TAG, generation, index),
            kind: PhantomData,
        })
    }

    /// Runs `f` on the handle's object, renewing its idle lease at `now_ns`. `f` runs under the
    /// slot's lock: it must not use the same handle of this table again.
    pub fn with<R>(
        &self,
        handle: Handle<K>,
        now_ns: u64,
        f: impl FnOnce(&mut T) -> R,
    ) -> Result<R, FfiError> {
        let id = handle.id;
        let slot = self.slot(id.slot()).ok_or_else(|| closed::<K>(id))?;
        let mut guard = slot.lock();
        let value = guard
            .live(id.generation(), now_ns)
            .ok_or_else(|| closed::<K>(id))?;
        Ok(f(value))
    }

    /// Closes the handle and gives its object back for the caller to release. A second close, or
    /// a close racing another, is refused [`crate::FfiErrorKind::Closed`].
    pub fn close(&self, handle: Handle<K>) -> Result<T, FfiError> {
        let id = handle.id;
        let slot = self.slot(id.slot()).ok_or_else(|| closed::<K>(id))?;
        self.vacate(id.slot(), slot, |generation, _| {
            generation == id.generation()
        })
        .map(|(_, value)| value)
        .ok_or_else(|| closed::<K>(id))
    }

    /// Closes every handle unused for the idle lease or longer at `now_ns`, handing each to
    /// `reclaimed` to release; returns how many. A table without a lease reclaims nothing. The
    /// sweep visits each slot ever issued once.
    pub fn reap_expired(&self, now_ns: u64, mut reclaimed: impl FnMut(Handle<K>, T)) -> usize {
        let Some(lease) = self.budget.idle_lease_ns else {
            return 0;
        };
        let issued = self.alloc.lock().issued;
        let mut count = 0usize;
        for index in 0..issued {
            let Some(slot) = self.slot(index) else {
                continue;
            };
            let idle = |_, last_used_ns: u64| now_ns.saturating_sub(last_used_ns) >= lease.get();
            if let Some((id, value)) = self.vacate(index, slot, idle) {
                count = count.saturating_add(1);
                reclaimed(
                    Handle {
                        id,
                        kind: PhantomData,
                    },
                    value,
                );
            }
        }
        count
    }

    /// Moves the slot's live object out if `chosen(generation, last_used_ns)`, advancing its
    /// generation, or retiring it when the generations are spent.
    fn vacate(
        &self,
        index: u32,
        slot: &Mutex<Slot<T>>,
        chosen: impl Fn(u32, u64) -> bool,
    ) -> Option<(HandleId, T)> {
        let (generation, value, reusable) = slot.lock().take_if(chosen)?;
        if reusable {
            self.alloc.lock().free.push(index);
        }
        Some((HandleId::pack(K::TAG, generation, index), value))
    }

    fn take_index(&self) -> Result<u32, FfiError> {
        let mut alloc = self.alloc.lock();
        if let Some(index) = alloc.free.pop() {
            return Ok(index);
        }
        let index = alloc.issued;
        let max = self.budget.max_handles.get();
        if index >= max {
            return Err(FfiError::memory_budget(
                &format!("the {} handle table", K::NAME),
                u64::from(max),
            ));
        }
        let issued = index
            .checked_add(1)
            .ok_or_else(|| FfiError::internal("handle slot count overflowed"))?;
        let room = usize::try_from(issued)
            .map_err(|_| FfiError::internal("handle slot count is over the address space"))?;
        alloc
            .free
            .try_reserve(room)
            .map_err(|_| FfiError::memory_budget("the handle free list", u64::from(issued)))?;
        alloc.issued = issued;
        Ok(index)
    }

    fn slot(&self, index: u32) -> Option<&Mutex<Slot<T>>> {
        let (bucket, offset) = locate(index)?;
        self.buckets.get(bucket)?.get()?.get(offset)
    }

    fn slot_or_alloc(&self, index: u32) -> Result<&Mutex<Slot<T>>, FfiError> {
        let missing = || FfiError::internal("a handle slot is outside its table");
        let (bucket, offset) = locate(index).ok_or_else(missing)?;
        let cell = self.buckets.get(bucket).ok_or_else(missing)?;
        if cell.get().is_none() {
            let _init = self.bucket_init.lock();
            if cell.get().is_none() {
                let len = bucket_len(bucket, self.budget.max_handles).ok_or_else(missing)?;
                let mut slots = Vec::new();
                slots.try_reserve_exact(len).map_err(|_| {
                    FfiError::memory_budget(
                        &format!("the {} handle table", K::NAME),
                        u64::try_from(len).unwrap_or(u64::MAX),
                    )
                })?;
                slots.extend((0..len).map(|_| {
                    Mutex::new(Slot::Vacant {
                        generation: FIRST_GENERATION,
                    })
                }));
                cell.set(slots.into_boxed_slice()).map_err(|_| {
                    FfiError::internal("a handle bucket was set outside its initialization lock")
                })?;
            }
        }
        cell.get()
            .and_then(|slots| slots.get(offset))
            .ok_or_else(missing)
    }
}

/// One owner's handles, used through `&mut` and so without a lock: a connection's statements and
/// cursors, kept in its binding object and reached from inside its connection's
/// [`HandleTable::with`]. Ids, generations, retirement, the budget and the idle lease follow
/// [`HandleTable`]'s rules. A statement id names a slot of its own connection's table; a binding
/// keeps each statement object beside the connection it was prepared on, as SQLite's
/// `sqlite3_stmt` belongs to its `sqlite3`.
pub struct LocalHandleTable<K, T> {
    slots: Vec<Slot<T>>,
    /// Closed slots to issue again. Its capacity is kept at `slots.capacity()` or more, so closing
    /// never allocates.
    free: Vec<u32>,
    budget: HandleBudget,
    kind: PhantomData<fn() -> K>,
}

impl<K: HandleKind, T> LocalHandleTable<K, T> {
    /// An empty table: it allocates when its first handle opens.
    #[must_use]
    pub fn new(budget: HandleBudget) -> Self {
        Self {
            slots: Vec::new(),
            free: Vec::new(),
            budget,
            kind: PhantomData,
        }
    }

    #[must_use]
    pub fn budget(&self) -> HandleBudget {
        self.budget
    }

    /// Opens a handle on `value`, used at `now_ns`. Refused [`crate::FfiErrorKind::MemoryBudget`]
    /// when the table holds `max_handles`; `value` is then dropped.
    pub fn insert(&mut self, value: T, now_ns: u64) -> Result<Handle<K>, FfiError> {
        let index = match self.free.pop() {
            Some(index) => index,
            None => self.grow()?,
        };
        let generation = self
            .slots
            .get_mut(usize::try_from(index).map_err(|_| not_vacant())?)
            .and_then(|slot| slot.fill(value, now_ns))
            .ok_or_else(not_vacant)?;
        Ok(Handle {
            id: HandleId::pack(K::TAG, generation, index),
            kind: PhantomData,
        })
    }

    /// The handle's object, its idle lease renewed at `now_ns`. Refused
    /// [`crate::FfiErrorKind::Closed`] once the handle is closed, even after its slot is issued
    /// again.
    pub fn get_mut(&mut self, handle: Handle<K>, now_ns: u64) -> Result<&mut T, FfiError> {
        let id = handle.id;
        self.slot_mut(id.slot())
            .and_then(|slot| slot.live(id.generation(), now_ns))
            .ok_or_else(|| closed::<K>(id))
    }

    /// Closes the handle and gives its object back for the caller to release. A second close is
    /// refused [`crate::FfiErrorKind::Closed`].
    pub fn close(&mut self, handle: Handle<K>) -> Result<T, FfiError> {
        let id = handle.id;
        let (_, value, reusable) = self
            .slot_mut(id.slot())
            .and_then(|slot| slot.take_if(|generation, _| generation == id.generation()))
            .ok_or_else(|| closed::<K>(id))?;
        if reusable {
            self.free.push(id.slot());
        }
        Ok(value)
    }

    /// Closes every handle unused for the idle lease or longer at `now_ns`, handing each to
    /// `reclaimed` to release; returns how many. A table without a lease reclaims nothing.
    pub fn reap_expired(&mut self, now_ns: u64, mut reclaimed: impl FnMut(Handle<K>, T)) -> usize {
        let Some(lease) = self.budget.idle_lease_ns else {
            return 0;
        };
        let mut count = 0usize;
        for (index, slot) in (0..=u32::MAX).zip(self.slots.iter_mut()) {
            let idle = |_, last_used_ns: u64| now_ns.saturating_sub(last_used_ns) >= lease.get();
            if let Some((generation, value, reusable)) = slot.take_if(idle) {
                if reusable {
                    self.free.push(index);
                }
                count = count.saturating_add(1);
                reclaimed(
                    Handle {
                        id: HandleId::pack(K::TAG, generation, index),
                        kind: PhantomData,
                    },
                    value,
                );
            }
        }
        count
    }

    fn slot_mut(&mut self, index: u32) -> Option<&mut Slot<T>> {
        self.slots.get_mut(usize::try_from(index).ok()?)
    }

    /// Issues a slot never issued before. Room doubles when full, capped at `max_handles`, as
    /// [`HandleTable`]'s power-of-two buckets do: memory follows the most handles open at once,
    /// never past the budget.
    fn grow(&mut self) -> Result<u32, FfiError> {
        let max = self.budget.max_handles.get();
        let full = || FfiError::memory_budget(&format!("the {} handle table", K::NAME), max.into());
        let index = u32::try_from(self.slots.len()).map_err(|_| full())?;
        if index >= max {
            return Err(full());
        }
        if self.slots.len() == self.slots.capacity() {
            let max = usize::try_from(max).map_err(|_| full())?;
            let room = self
                .slots
                .len()
                .max(1)
                .min(max.saturating_sub(self.slots.len()));
            let capacity = self.slots.len().checked_add(room).ok_or_else(full)?;
            self.free
                .try_reserve_exact(capacity.saturating_sub(self.free.len()))
                .map_err(|_| full())?;
            self.slots.try_reserve_exact(room).map_err(|_| full())?;
        }
        self.slots.push(Slot::Vacant {
            generation: FIRST_GENERATION,
        });
        Ok(index)
    }
}

fn not_vacant() -> FfiError {
    FfiError::internal("a handle slot taken from the free list was not vacant")
}

fn closed<K: HandleKind>(id: HandleId) -> FfiError {
    FfiError::closed(K::NAME, id.raw())
}

/// The bucket of slot `index` and its place in that bucket.
fn locate(index: u32) -> Option<(usize, usize)> {
    let position = NonZeroU64::new(u64::from(index).checked_add(1)?)?;
    let bucket = position.ilog2();
    let offset = position.get().checked_sub(1u64.checked_shl(bucket)?)?;
    Some((usize::try_from(bucket).ok()?, usize::try_from(offset).ok()?))
}

/// How many slots bucket `bucket` holds: `2^bucket`, the last cut to the table's most.
fn bucket_len(bucket: usize, max_handles: NonZeroU32) -> Option<usize> {
    let full = 1u64.checked_shl(u32::try_from(bucket).ok()?)?;
    let first = full.checked_sub(1)?;
    let room = u64::from(max_handles.get()).checked_sub(first)?;
    usize::try_from(full.min(room)).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A slot issued at the last 28-bit generation retires when closed: its id keeps its kind
    /// tag and generation `2^28 - 1`, is refused `Closed` after, and the next insert takes a
    /// fresh slot instead of wrapping the generation into one an old id names.
    #[test]
    fn the_last_generation_retires_its_slot() {
        let table = HandleTable::<Stmt, u8>::new(HandleBudget {
            max_handles: NonZeroU32::new(4).unwrap(),
            idle_lease_ns: None,
        });
        let first = table.insert(1, 0).unwrap();
        assert_eq!(table.close(first).unwrap(), 1);
        *table.slot(first.id().slot()).unwrap().lock() = Slot::Vacant {
            generation: LAST_GENERATION,
        };
        let last = table.insert(2, 0).unwrap();
        assert_eq!(last.id().slot(), first.id().slot());
        assert_eq!(last.id().generation(), (1 << 28) - 1);
        assert_eq!(last.id().kind_tag(), Stmt::TAG);
        assert_eq!(table.close(last).unwrap(), 2);
        assert!(matches!(
            *table.slot(last.id().slot()).unwrap().lock(),
            Slot::Retired
        ));
        let error = table.with(last, 0, |_| ()).unwrap_err();
        assert_eq!(error.kind, crate::FfiErrorKind::Closed);
        let next = table.insert(3, 0).unwrap();
        assert_ne!(next.id().slot(), last.id().slot());
        assert_eq!(next.id().generation(), FIRST_GENERATION);
    }

    /// The same in a connection's own table: the slot issued at generation `2^28 - 1` retires
    /// when closed, its id is refused `Closed` after, and the next statement takes a fresh slot.
    #[test]
    fn the_last_generation_retires_a_local_slot() {
        let mut table = LocalHandleTable::<Stmt, u8>::new(HandleBudget {
            max_handles: NonZeroU32::new(4).unwrap(),
            idle_lease_ns: None,
        });
        let first = table.insert(1, 0).unwrap();
        assert_eq!(table.close(first).unwrap(), 1);
        *table.slot_mut(first.id().slot()).unwrap() = Slot::Vacant {
            generation: LAST_GENERATION,
        };
        let last = table.insert(2, 0).unwrap();
        assert_eq!(last.id().slot(), first.id().slot());
        assert_eq!(last.id().generation(), (1 << 28) - 1);
        assert_eq!(table.close(last).unwrap(), 2);
        assert!(matches!(
            table.slot_mut(last.id().slot()),
            Some(Slot::Retired)
        ));
        let error = table.get_mut(last, 0).unwrap_err();
        assert_eq!(error.kind, crate::FfiErrorKind::Closed);
        let next = table.insert(3, 0).unwrap();
        assert_ne!(next.id().slot(), last.id().slot());
        assert_eq!(next.id().generation(), FIRST_GENERATION);
    }

    /// Fill a connection's table of 5 one statement at a time, then once more. Expect the sixth
    /// refused `MemoryBudget`, and room for exactly 5 slots and 5 free-list entries: growth
    /// doubles but never past the budget, and closing all 5 allocates nothing.
    #[test]
    fn a_local_table_never_allocates_past_its_budget() {
        let mut table = LocalHandleTable::<Stmt, u8>::new(HandleBudget {
            max_handles: NonZeroU32::new(5).unwrap(),
            idle_lease_ns: None,
        });
        let handles: Vec<_> = (0..5).map(|n| table.insert(n, 0).unwrap()).collect();
        let error = table.insert(5, 0).unwrap_err();
        assert_eq!(error.kind, crate::FfiErrorKind::MemoryBudget);
        assert_eq!(table.slots.capacity(), 5);
        let free_room = table.free.capacity();
        assert!(free_room >= 5);
        for handle in handles {
            table.close(handle).unwrap();
        }
        assert_eq!(table.free.capacity(), free_room);
        assert_eq!(table.free.len(), 5);
    }
}
