//! Bounded generational handle tables (docs/CONCURRENCY_DESIGN_PT2.md, Item 12.1 and §13.1 risk 7).
//!
//! A binding holds a [`HandleId`] (generation in the high 32 bits, slot in the low 32), never a
//! pointer or a reference count. Closing a handle moves its slot to the next generation, so every
//! later use of the old id, from any thread, is refused [`FfiErrorKind::Closed`] instead of
//! reaching freed or reused state. A table holds at most its budget's `max_handles`; slots are
//! allocated in power-of-two buckets as they are first needed, so memory follows the most handles
//! ever open at once, not the budget. Tables for snapshots and branches take an idle lease:
//! [`HandleTable::reap_expired`] closes what a garbage collector forgot to.
//!
//! [`FfiErrorKind::Closed`]: crate::FfiErrorKind::Closed

use std::marker::PhantomData;
use std::num::{NonZeroU32, NonZeroU64};
use std::sync::OnceLock;

use parking_lot::Mutex;

use crate::error::FfiError;

/// The first generation a slot issues. Generation 0 never is, so a zeroed id names nothing.
const FIRST_GENERATION: u32 = 1;

/// A handle as it crosses the FFI boundary: `generation << 32 | slot`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct HandleId(u64);

impl HandleId {
    #[must_use]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    #[must_use]
    pub const fn raw(self) -> u64 {
        self.0
    }

    #[must_use]
    pub fn generation(self) -> u32 {
        let [a, b, c, d, ..] = self.0.to_be_bytes();
        u32::from_be_bytes([a, b, c, d])
    }

    #[must_use]
    pub fn slot(self) -> u32 {
        let [.., e, f, g, h] = self.0.to_be_bytes();
        u32::from_be_bytes([e, f, g, h])
    }

    fn pack(generation: u32, slot: u32) -> Self {
        Self(u64::from(generation).wrapping_shl(32) | u64::from(slot))
    }
}

/// What a table's handles name.
pub trait HandleKind {
    /// The name its errors use.
    const NAME: &'static str;
}

macro_rules! kinds {
    ($($kind:ident, $handle:ident, $name:literal;)*) => {$(
        #[doc = concat!("The kind of a ", $name, " handle.")]
        #[derive(Debug)]
        pub enum $kind {}
        impl HandleKind for $kind {
            const NAME: &'static str = $name;
        }
        #[doc = concat!("A ", $name, " handle.")]
        pub type $handle = Handle<$kind>;
    )*};
}

kinds! {
    Db, DbHandle, "database";
    Txn, TxnHandle, "transaction";
    Stmt, StmtHandle, "statement";
    Branch, BranchHandle, "branch";
    View, ViewHandle, "view";
    Snapshot, SnapshotHandle, "snapshot";
}

/// A handle of one kind: the binding parses the raw id it holds into the kind its object is, once,
/// where the call enters ([`Handle::from_raw`]).
pub struct Handle<K> {
    id: HandleId,
    kind: PhantomData<fn() -> K>,
}

impl<K> Handle<K> {
    #[must_use]
    pub const fn from_raw(raw: u64) -> Self {
        Self {
            id: HandleId(raw),
            kind: PhantomData,
        }
    }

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
        let mut guard = slot.lock();
        match &*guard {
            Slot::Vacant { generation } => {
                let generation = *generation;
                *guard = Slot::Live {
                    generation,
                    value,
                    last_used_ns: now_ns,
                };
                Ok(Handle {
                    id: HandleId::pack(generation, index),
                    kind: PhantomData,
                })
            }
            Slot::Live { .. } | Slot::Retired => Err(FfiError::internal(
                "a handle slot taken from the free list was not vacant",
            )),
        }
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
        match &mut *guard {
            Slot::Live {
                generation,
                value,
                last_used_ns,
            } if *generation == id.generation() => {
                *last_used_ns = (*last_used_ns).max(now_ns);
                Ok(f(value))
            }
            Slot::Live { .. } | Slot::Vacant { .. } | Slot::Retired => Err(closed::<K>(id)),
        }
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
        let mut guard = slot.lock();
        let (generation, value) = match std::mem::replace(&mut *guard, Slot::Retired) {
            Slot::Live {
                generation,
                value,
                last_used_ns,
            } if chosen(generation, last_used_ns) => (generation, value),
            other => {
                *guard = other;
                return None;
            }
        };
        let reusable = match generation.checked_add(1) {
            Some(next) => {
                *guard = Slot::Vacant { generation: next };
                true
            }
            None => false,
        };
        drop(guard);
        if reusable {
            self.alloc.lock().free.push(index);
        }
        Some((HandleId::pack(generation, index), value))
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
            // Another insert may have set this bucket first; its slots are the ones used.
            let _ = cell.set(slots.into_boxed_slice());
        }
        cell.get()
            .and_then(|slots| slots.get(offset))
            .ok_or_else(missing)
    }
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
