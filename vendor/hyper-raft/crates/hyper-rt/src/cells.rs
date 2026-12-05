//! The shapes a shard's desk is built from (docs/runtime.md §3.4): a bounded first-in-first-out ring, a
//! bounded stack, and a bounded table grown a page at a time ([`Slab`], [`SlotTable`]).
//!
//! A ring or stack value is moved in by `set` and moved out by `take`: no reference into either structure
//! ever escapes a call, so there is no borrow to check and nothing to refuse but "full" and "empty". They
//! are single-threaded (`Cell` is `!Sync`): only the shard's own thread touches a desk.
//!
//! A table's bound is the shard's configured count, but its memory is the slots it has handed out, rounded
//! up to whole base pages: a shard sized for half a million descriptors and holding a dozen tasks keeps a
//! page of each table, not the bound's worth of initialized slots (686 MiB idle at `ulimit -n` 1,048,576,
//! research note `idle_rss_hyper_rt_slabs.md`).

use std::cell::{Cell, OnceCell};
use std::collections::VecDeque;

use crate::error::RtError;
use crate::mem::MemError;

/// How many slots of `slot_bytes` a chunk holds, as a shift: the largest power of two whose slots fit one
/// base page of `page_bytes` (at least one slot), so a chunk is a page or less and an index splits into
/// its chunk and place by a shift and a mask.
fn chunk_shift(page_bytes: usize, slot_bytes: usize) -> u32 {
    let slots = page_bytes.checked_div(slot_bytes).unwrap_or(1).max(1);
    slots.ilog2()
}

/// What growing a chunk of `slots` slots of `T` would have asked the allocator for, for its refusal.
fn chunk_bytes<T>(slots: usize) -> usize {
    slots.saturating_mul(std::mem::size_of::<T>())
}

/// `slots` values made by `make`, or the allocator's refusal: a chunk is reserved before it is filled.
fn try_chunk<T>(slots: usize, mut make: impl FnMut() -> T) -> Result<Box<[T]>, RtError> {
    let mut values = Vec::new();
    values.try_reserve_exact(slots).map_err(|_| {
        RtError::Mem(MemError::RegionRefused {
            len: chunk_bytes::<T>(slots),
            code: None,
        })
    })?;
    values.extend(std::iter::repeat_with(&mut make).take(slots));
    Ok(values.into_boxed_slice())
}

/// A table of at most `capacity` values, grown a chunk at a time as its slots are first used. Index `i` is
/// in chunk `i >> shift`, at `i & mask`; the chunk directory is sized once, at the build, one pointer a
/// chunk, and a grown chunk never moves or shrinks, so a reference into it lives as long as the table.
pub(crate) struct Slab<T> {
    chunks: Box<[OnceCell<Box<[T]>>]>,
    shift: u32,
    capacity: usize,
}

impl<T> std::fmt::Debug for Slab<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Slab")
            .field("capacity", &self.capacity)
            .field("chunk", &self.chunk_slots())
            .field("grown", &self.grown_chunks())
            .finish()
    }
}

impl<T> Slab<T> {
    /// A table of at most `capacity` values in chunks of one base page of `page_bytes`; nothing grown.
    pub(crate) fn new(capacity: usize, page_bytes: usize) -> Self {
        let shift = chunk_shift(page_bytes, std::mem::size_of::<T>());
        let chunk = 1usize.checked_shl(shift).unwrap_or(usize::MAX);
        Self {
            chunks: (0..capacity.div_ceil(chunk))
                .map(|_| OnceCell::new())
                .collect(),
            shift,
            capacity,
        }
    }

    /// A table grown whole: `values` in one chunk.
    pub(crate) fn whole(values: Box<[T]>) -> Self {
        let capacity = values.len();
        let shift = capacity
            .max(1)
            .checked_next_power_of_two()
            .map_or(usize::BITS.saturating_sub(1), usize::ilog2);
        let chunk = OnceCell::new();
        let _ = chunk.set(values);
        Self {
            chunks: Box::new([chunk]),
            shift,
            capacity,
        }
    }

    /// The values it may hold.
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    /// Slots a chunk holds.
    pub(crate) fn chunk_slots(&self) -> usize {
        1usize.checked_shl(self.shift).unwrap_or(usize::MAX)
    }

    /// Chunks grown so far.
    pub(crate) fn grown_chunks(&self) -> usize {
        self.chunks
            .iter()
            .filter(|chunk| chunk.get().is_some())
            .count()
    }

    fn mask(&self) -> usize {
        self.chunk_slots().wrapping_sub(1)
    }

    /// Slots chunk `chunk` holds: a whole chunk, or what is left of the capacity for the last.
    fn chunk_len(&self, chunk: usize) -> usize {
        let start = chunk.checked_shl(self.shift).unwrap_or(usize::MAX);
        self.capacity.saturating_sub(start).min(self.chunk_slots())
    }

    /// The value at `index`, if its chunk is grown.
    #[inline]
    pub(crate) fn get(&self, index: usize) -> Option<&T> {
        self.chunks
            .get(index.checked_shr(self.shift)?)?
            .get()?
            .get(index & self.mask())
    }

    /// The value at `index`, if its chunk is grown.
    #[inline]
    pub(crate) fn get_mut(&mut self, index: usize) -> Option<&mut T> {
        let mask = self.mask();
        self.chunks
            .get_mut(index.checked_shr(self.shift)?)?
            .get_mut()?
            .get_mut(index & mask)
    }

    /// Grows the chunk holding `index`, its values made by `make`, unless it is grown: `Capacity` past the
    /// table's bound, `Mem` when the allocator refuses the chunk.
    pub(crate) fn grow(&self, index: usize, make: impl FnMut() -> T) -> Result<&T, RtError> {
        let refused = RtError::Capacity {
            what: "slab slots",
            bound: self.capacity,
        };
        if index >= self.capacity {
            return Err(refused);
        }
        let chunk = index.checked_shr(self.shift).unwrap_or(usize::MAX);
        let cell = self.chunks.get(chunk).ok_or(refused)?;
        if cell.get().is_none() {
            let _ = cell.set(try_chunk(self.chunk_len(chunk), make)?);
        }
        cell.get()
            .and_then(|values| values.get(index & self.mask()))
            .ok_or(RtError::Capacity {
                what: "slab slots",
                bound: self.capacity,
            })
    }

    /// The grown values with their indices, in index order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (usize, &T)> {
        let shift = self.shift;
        self.chunks
            .iter()
            .enumerate()
            .filter_map(|(chunk, values)| Some((chunk, values.get()?)))
            .flat_map(move |(chunk, values)| {
                let start = chunk.checked_shl(shift).unwrap_or(usize::MAX);
                values
                    .iter()
                    .enumerate()
                    .map(move |(at, value)| (start.saturating_add(at), value))
            })
    }

    /// The grown values with their indices, in index order.
    pub(crate) fn iter_mut(&mut self) -> impl Iterator<Item = (usize, &mut T)> {
        let shift = self.shift;
        self.chunks
            .iter_mut()
            .enumerate()
            .filter_map(|(chunk, values)| Some((chunk, values.get_mut()?)))
            .flat_map(move |(chunk, values)| {
                let start = chunk.checked_shl(shift).unwrap_or(usize::MAX);
                values
                    .iter_mut()
                    .enumerate()
                    .map(move |(at, value)| (start.saturating_add(at), value))
            })
    }
}

/// A table of slots handed out and given back: [`Slab`]'s values, the slots given back (taken again last
/// in, first out, as a stack full of every slot was), and the slots never yet handed out above a high-water
/// mark, so a fresh slot's chunk is grown when it is first handed out. The given-back stack's room grows in
/// the same step, so giving a slot back never asks the allocator and is never refused.
pub(crate) struct SlotTable<T> {
    slots: Slab<T>,
    returned: Cell<Vec<u32>>,
    /// Slots ever handed out: `0..fresh`.
    fresh: Cell<usize>,
}

impl<T> std::fmt::Debug for SlotTable<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlotTable")
            .field("slots", &self.slots)
            .field("fresh", &self.fresh.get())
            .finish()
    }
}

impl<T> SlotTable<T> {
    /// A table of at most `capacity` slots in chunks of one base page of `page_bytes`; nothing grown.
    pub(crate) fn new(capacity: usize, page_bytes: usize) -> Self {
        Self {
            slots: Slab::new(capacity, page_bytes),
            returned: Cell::new(Vec::new()),
            fresh: Cell::new(0),
        }
    }

    /// The slots it may hand out.
    pub(crate) fn capacity(&self) -> usize {
        self.slots.capacity()
    }

    /// Slots handed out and not given back.
    pub(crate) fn held(&self) -> usize {
        let returned = self.returned.take();
        let held = self.fresh.get().saturating_sub(returned.len());
        self.returned.set(returned);
        held
    }

    /// Slots ever handed out: every slot below it has its chunk grown.
    pub(crate) fn high_water(&self) -> usize {
        self.fresh.get()
    }

    /// The slot `slot`'s value, once it was ever handed out.
    #[inline]
    pub(crate) fn get(&self, slot: u32) -> Option<&T> {
        self.slots.get(usize::try_from(slot).ok()?)
    }

    /// The handed-out values with their slots, in slot order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (usize, &T)> {
        self.slots.iter()
    }

    /// Grows the chunk of the next fresh slot and the given-back stack's room for it, and tells `fresh` its
    /// number, without handing it out: the build grows each table's first chunk so a shard's first slots
    /// cost no allocation where they are taken.
    pub(crate) fn grow_next(
        &self,
        make: impl FnMut() -> T,
        fresh: impl FnOnce(usize) -> Result<(), RtError>,
    ) -> Result<(), RtError> {
        let next = self.fresh.get();
        if next >= self.slots.capacity() {
            return Ok(());
        }
        self.slots.grow(next, make)?;
        self.reserve_returned(next)?;
        fresh(next)
    }

    /// Room on the given-back stack for every slot of the chunk holding `next`.
    fn reserve_returned(&self, next: usize) -> Result<(), RtError> {
        let mut returned = self.returned.take();
        let room = returned.capacity();
        let grown = if room <= next {
            let want = next
                .saturating_add(self.slots.chunk_slots())
                .min(self.slots.capacity());
            returned
                .try_reserve_exact(want.saturating_sub(returned.len()))
                .map_err(|_| {
                    RtError::Mem(MemError::RegionRefused {
                        len: chunk_bytes::<u32>(want.saturating_sub(room)),
                        code: None,
                    })
                })
        } else {
            Ok(())
        };
        self.returned.set(returned);
        grown
    }

    /// Hands out a slot: the last given back, or the next fresh one, whose chunk `make` fills when it is the
    /// chunk's first, and whose number `fresh` is told before it is handed out (the structures sized by the
    /// slots handed out grow there). `Ok(None)` when every slot is held; `Err` when growing was refused, the
    /// slot then not handed out.
    pub(crate) fn take(
        &self,
        make: impl FnMut() -> T,
        fresh: impl FnOnce(usize) -> Result<(), RtError>,
    ) -> Result<Option<u32>, RtError> {
        let mut returned = self.returned.take();
        let given_back = returned.pop();
        self.returned.set(returned);
        if given_back.is_some() {
            return Ok(given_back);
        }
        let next = self.fresh.get();
        if next >= self.slots.capacity() {
            return Ok(None);
        }
        let Ok(slot) = u32::try_from(next) else {
            return Ok(None);
        };
        self.slots.grow(next, make)?;
        self.reserve_returned(next)?;
        fresh(next)?;
        self.fresh.set(next.saturating_add(1));
        Ok(Some(slot))
    }

    /// Gives `slot` back, to be handed out again; a slot never handed out is handed back as refused.
    pub(crate) fn give_back(&self, slot: u32) -> Result<(), u32> {
        let index = usize::try_from(slot).unwrap_or(usize::MAX);
        if index >= self.fresh.get() {
            return Err(slot);
        }
        let mut returned = self.returned.take();
        let pushed = if returned.len() < returned.capacity() {
            returned.push(slot);
            Ok(())
        } else {
            Err(slot)
        };
        self.returned.set(returned);
        pushed
    }
}

/// A chunk grown and not yet adopted, or none.
type StagedChunk<T> = Cell<Option<Box<[T]>>>;

/// Chunks of a table the shard's loop owns, grown by the desk as it hands out the first slot each holds and
/// moved into the loop's [`Slab`] at the loop's next look ([`Stage::adopt_into`]): the growth happens where a
/// refusal can be returned to the task asking, and the loop never asks the allocator for a slot. Its
/// chunks are the loop's table's, the same values in a base page.
pub(crate) struct Stage<T> {
    chunks: Box<[StagedChunk<T>]>,
    shift: u32,
    capacity: usize,
    /// Chunks grown so far, in order: slots are handed out in order, so chunk `n` is grown after `n - 1`.
    grown: Cell<usize>,
    /// Whether a grown chunk waits to be adopted.
    pending: Cell<bool>,
    make: fn() -> T,
}

impl<T> std::fmt::Debug for Stage<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Stage")
            .field("capacity", &self.capacity)
            .field("grown", &self.grown.get())
            .finish()
    }
}

impl<T> Stage<T> {
    /// Chunks of a table of at most `capacity` values in base pages of `page_bytes`, each value made by
    /// `make`; nothing grown.
    pub(crate) fn new(capacity: usize, page_bytes: usize, make: fn() -> T) -> Self {
        let shift = chunk_shift(page_bytes, std::mem::size_of::<T>());
        let chunk = 1usize.checked_shl(shift).unwrap_or(usize::MAX);
        Self {
            chunks: (0..capacity.div_ceil(chunk))
                .map(|_| Cell::new(None))
                .collect(),
            shift,
            capacity,
            grown: Cell::new(0),
            pending: Cell::new(false),
            make,
        }
    }

    /// A table the loop owns with this stage's chunks: empty until it adopts them.
    pub(crate) fn table(&self) -> Slab<T> {
        Slab {
            chunks: (0..self.chunks.len()).map(|_| OnceCell::new()).collect(),
            shift: self.shift,
            capacity: self.capacity,
        }
    }

    /// Grows the chunk holding `index`, unless it was grown: `Capacity` past the bound, `Mem` when the
    /// allocator refuses the chunk.
    pub(crate) fn grow(&self, index: usize) -> Result<(), RtError> {
        let refused = RtError::Capacity {
            what: "slab slots",
            bound: self.capacity,
        };
        if index >= self.capacity {
            return Err(refused);
        }
        let chunk = index.checked_shr(self.shift).unwrap_or(usize::MAX);
        if chunk < self.grown.get() {
            return Ok(());
        }
        let cell = self.chunks.get(chunk).ok_or(refused)?;
        let start = chunk.checked_shl(self.shift).unwrap_or(usize::MAX);
        let slots = self
            .capacity
            .saturating_sub(start)
            .min(1usize.checked_shl(self.shift).unwrap_or(usize::MAX));
        cell.set(Some(try_chunk(slots, self.make)?));
        self.grown.set(chunk.saturating_add(1));
        self.pending.set(true);
        Ok(())
    }

    /// Moves every chunk grown since the last look into `table`, which [`Stage::table`] made: one load when
    /// none was.
    #[inline]
    pub(crate) fn adopt_into(&self, table: &mut Slab<T>) {
        if !self.pending.replace(false) {
            return;
        }
        for (staged, owned) in self.chunks.iter().zip(table.chunks.iter_mut()) {
            if let Some(values) = staged.take() {
                let _ = owned.set(values);
            }
        }
    }
}

/// Room for `slots` more values in `deque`, grown to at least one base page of values past `at_least`
/// and at most `bound`: the step a desk's ring grows by when a fresh slot raises what it may hold.
pub(crate) fn reserve_ring<T>(
    deque: &mut VecDeque<T>,
    at_least: usize,
    bound: usize,
    page_bytes: usize,
) -> Result<(), RtError> {
    let room = deque.capacity();
    if room >= at_least.min(bound) {
        return Ok(());
    }
    let step = 1usize
        .checked_shl(chunk_shift(page_bytes, std::mem::size_of::<T>()))
        .unwrap_or(1);
    let want = at_least.max(room.saturating_add(step)).min(bound);
    deque
        .try_reserve_exact(want.saturating_sub(deque.len()))
        .map_err(|_| {
            RtError::Mem(MemError::RegionRefused {
                len: chunk_bytes::<T>(want.saturating_sub(room)),
                code: None,
            })
        })
}

/// A value alone on its cache line: the largest line the runtime targets, Apple silicon's 128 bytes (64 on
/// the x86_64 and other aarch64 cores it runs on). A word one set of threads writes, kept off a line another
/// thread reads, moves only between the threads that write it.
#[repr(align(128))]
#[derive(Debug, Default)]
pub(crate) struct Padded<T>(pub(crate) T);

/// A bounded first-in-first-out ring of `T`, its room grown with the slots that may list in it
/// ([`CellRing::reserve`]): a push never asks the allocator, and is refused only when the ring holds as
/// many values as it has room for.
pub(crate) struct CellRing<T: Copy> {
    values: Cell<VecDeque<T>>,
    bound: usize,
    page_bytes: usize,
}

impl<T: Copy> std::fmt::Debug for CellRing<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CellRing")
            .field("bound", &self.bound)
            .field("len", &self.len())
            .finish()
    }
}

impl<T: Copy> CellRing<T> {
    /// A ring that holds at most `bound` values, with no room yet: [`CellRing::reserve`] grows it a base
    /// page of `page_bytes` at a time.
    pub(crate) fn new(bound: usize, page_bytes: usize) -> Self {
        Self {
            values: Cell::new(VecDeque::new()),
            bound,
            page_bytes,
        }
    }

    /// The values it may ever hold.
    pub(crate) fn capacity(&self) -> usize {
        self.bound
    }

    /// Values held now.
    pub(crate) fn len(&self) -> usize {
        let values = self.values.take();
        let len = values.len();
        self.values.set(values);
        len
    }

    /// Room for at least `at_least` values (at most the bound): `Mem` when the allocator refuses it.
    pub(crate) fn reserve(&self, at_least: usize) -> Result<(), RtError> {
        let mut values = self.values.take();
        let reserved = reserve_ring(&mut values, at_least, self.bound, self.page_bytes);
        self.values.set(values);
        reserved
    }

    /// Appends `value`, or hands it back when the ring is full.
    #[inline]
    pub(crate) fn push(&self, value: T) -> Result<(), T> {
        let mut values = self.values.take();
        let pushed = if values.len() < values.capacity().min(self.bound) {
            values.push_back(value);
            Ok(())
        } else {
            Err(value)
        };
        self.values.set(values);
        pushed
    }

    /// Takes the oldest value.
    #[inline]
    pub(crate) fn pop(&self) -> Option<T> {
        let mut values = self.values.take();
        let value = values.pop_front();
        self.values.set(values);
        value
    }
}

/// A bounded stack of `Copy` values.
pub(crate) struct CellStack<T: Copy> {
    slots: Box<[Cell<T>]>,
    len: Cell<usize>,
}

impl<T: Copy> std::fmt::Debug for CellStack<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CellStack")
            .field("capacity", &self.slots.len())
            .field("len", &self.len.get())
            .finish()
    }
}

impl<T: Copy> CellStack<T> {
    /// A stack holding `values`, the last of them on top.
    pub(crate) fn full_of(values: impl ExactSizeIterator<Item = T>) -> Self {
        let slots: Box<[Cell<T>]> = values.map(Cell::new).collect();
        let len = slots.len();
        Self {
            slots,
            len: Cell::new(len),
        }
    }

    /// Takes the most recently pushed value.
    pub(crate) fn pop(&self) -> Option<T> {
        let len = self.len.get().checked_sub(1)?;
        let value = self.slots.get(len)?.get();
        self.len.set(len);
        Some(value)
    }

    /// Puts `value` back, or hands it back when the stack is full.
    pub(crate) fn push(&self, value: T) -> Result<(), T> {
        let len = self.len.get();
        let Some(slot) = self.slots.get(len) else {
            return Err(value);
        };
        slot.set(value);
        self.len.set(len.saturating_add(1));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ring_is_first_in_first_out_and_refuses_past_its_capacity() {
        let ring = CellRing::new(3, 4096);
        ring.reserve(3).unwrap();
        for value in 0..3 {
            ring.push(value).unwrap();
        }
        assert_eq!(ring.push(9), Err(9));
        assert_eq!(ring.pop(), Some(0));
        ring.push(3).unwrap();
        assert_eq!(
            std::iter::from_fn(|| ring.pop()).collect::<Vec<_>>(),
            [1, 2, 3]
        );
        assert_eq!(ring.len(), 0);
        assert_eq!(ring.pop(), None);
    }

    #[test]
    fn a_ring_of_no_capacity_refuses_everything() {
        let ring = CellRing::new(0, 4096);
        ring.reserve(3).unwrap();
        assert_eq!(ring.push(1), Err(1));
        assert_eq!(ring.pop(), None);
    }

    /// The two base pages the tests grow across: 4 KiB (x86_64, most aarch64 Linux) and 64 KiB (aarch64
    /// Linux built for 64 KiB pages).
    const PAGES: [usize; 2] = [4096, 65536];

    /// T-T1-RT-SLAB-1: do grow a table of `u64` across three whole chunks and a partial fourth, one index at
    /// a time; expect each chunk to hold one base page of values (4096 / 8 = 512, 65536 / 8 = 8192), only
    /// the chunks touched to be grown, every index below the capacity readable once its chunk is, and the
    /// first index past the capacity refused as `Capacity` naming the bound.
    #[test]
    fn a_slab_grows_a_page_of_slots_at_a_time_and_refuses_past_its_capacity() {
        for page in PAGES {
            let chunk = page / 8;
            let capacity = 3 * chunk + 5;
            let slab: Slab<u64> = Slab::new(capacity, page);
            assert_eq!(slab.chunk_slots(), chunk);
            assert_eq!(slab.grown_chunks(), 0, "nothing grown at the build");
            assert!(slab.get(0).is_none());
            assert_eq!(*slab.grow(0, || 7).unwrap(), 7);
            assert_eq!(slab.grown_chunks(), 1);
            assert!(slab.get(chunk - 1).is_some(), "the whole first chunk");
            assert!(slab.get(chunk).is_none(), "and nothing past it");
            assert_eq!(*slab.grow(capacity - 1, || 9).unwrap(), 9);
            assert_eq!(
                slab.grown_chunks(),
                2,
                "the last chunk alone, not those between"
            );
            assert!(slab.get(2 * chunk).is_none());
            assert!(slab.get(capacity - 1).is_some());
            assert!(slab.get(capacity).is_none());
            assert_eq!(
                slab.grow(capacity, || 0).unwrap_err(),
                RtError::Capacity {
                    what: "slab slots",
                    bound: capacity
                }
            );
            assert_eq!(
                slab.iter().map(|(index, _)| index).collect::<Vec<_>>(),
                (0..chunk).chain(3 * chunk..capacity).collect::<Vec<_>>(),
                "the grown slots, in order"
            );
        }
    }

    /// T-T1-RT-SLAB-2: do take every slot of a table spanning several chunks, give back one from the
    /// first chunk and one from the last, then take twice more and once past the bound; expect fresh slots in
    /// order `0..capacity`, each chunk grown when its first slot is taken (the hook told each fresh slot
    /// once), the given-back slots taken again last in first out, and `Ok(None)` when every slot is held.
    #[test]
    fn a_slot_table_hands_out_fresh_slots_in_order_and_reuses_given_back_ones_across_chunks() {
        for page in PAGES {
            let chunk = page / 8;
            let capacity = 2 * chunk + 3;
            let table: SlotTable<u64> = SlotTable::new(capacity, page);
            let told = Cell::new(0usize);
            for expected in 0..capacity {
                let slot = table
                    .take(
                        || 0,
                        |fresh| {
                            assert_eq!(fresh, expected);
                            told.set(told.get() + 1);
                            Ok(())
                        },
                    )
                    .unwrap();
                assert_eq!(slot, Some(u32::try_from(expected).unwrap()));
                assert_eq!(table.slots.grown_chunks(), expected / chunk + 1);
            }
            assert_eq!(told.get(), capacity);
            assert_eq!(
                table.take(|| 0, |_| Ok(())).unwrap(),
                None,
                "every slot held"
            );
            assert_eq!(table.held(), capacity);
            let (first, last) = (3u32, u32::try_from(capacity - 1).unwrap());
            table.give_back(first).unwrap();
            table.give_back(last).unwrap();
            assert_eq!(table.held(), capacity - 2);
            let no_fresh = |_| {
                Err(RtError::Capacity {
                    what: "a given-back slot grows nothing",
                    bound: 0,
                })
            };
            assert_eq!(table.take(|| 0, no_fresh).unwrap(), Some(last));
            assert_eq!(table.take(|| 0, no_fresh).unwrap(), Some(first));
            assert_eq!(table.take(|| 0, |_| Ok(())).unwrap(), None);
            assert_eq!(
                table.give_back(u32::try_from(capacity).unwrap()),
                Err(u32::try_from(capacity).unwrap()),
                "a slot never handed out is refused"
            );
        }
    }

    /// T-T1-RT-SLAB-3: do refuse a fresh slot's growth in the hook, then take again; expect the refusal
    /// returned, the slot not handed out (`held` unchanged), and the next take handing out that same slot.
    #[test]
    fn a_refused_growth_hands_out_nothing_and_the_next_take_retries_the_same_slot() {
        let table: SlotTable<u64> = SlotTable::new(4, 4096);
        assert_eq!(table.take(|| 0, |_| Ok(())).unwrap(), Some(0));
        let refusal = RtError::Capacity {
            what: "test",
            bound: 1,
        };
        assert_eq!(
            table.take(|| 0, |_| Err(refusal.clone())).unwrap_err(),
            refusal
        );
        assert_eq!(table.held(), 1);
        assert_eq!(table.take(|| 0, |_| Ok(())).unwrap(), Some(1));
    }

    /// T-T1-RT-SLAB-4: do reserve a ring of `u32` a step at a time and push past its room; expect a push
    /// refused once the ring holds as many values as it has room for, its room growing at least a base
    /// page of values (4096 / 4 = 1024) a step and never past its bound, and first-in-first-out order kept
    /// across a growth while the ring is wrapped.
    #[test]
    fn a_ring_grows_its_room_by_reserve_alone_and_keeps_its_order_across_a_growth() {
        let ring = CellRing::new(3000, 4096);
        assert_eq!(ring.push(1), Err(1), "no room before a reserve");
        ring.reserve(1).unwrap();
        for value in 0..1024 {
            ring.push(value).unwrap();
        }
        assert_eq!(ring.push(9999), Err(9999), "a page of values, then full");
        for value in 0..10 {
            assert_eq!(ring.pop(), Some(value));
        }
        for value in 1024..1034 {
            ring.push(value).unwrap();
        }
        ring.reserve(1035).unwrap();
        ring.push(1034).unwrap();
        assert_eq!(
            std::iter::from_fn(|| ring.pop()).collect::<Vec<_>>(),
            (10..1035).collect::<Vec<_>>()
        );
        ring.reserve(usize::MAX).unwrap();
        for value in 0..3000 {
            ring.push(value).unwrap();
        }
        assert_eq!(ring.push(3000), Err(3000), "never past its bound");
    }

    /// T-T1-RT-SLAB-5: do grow a stage's chunks for the first slot of two chunks and adopt them into the
    /// loop's table; expect the table to read nothing before the adoption, every slot of both chunks
    /// after, and a second growth for a slot of an already grown chunk to allocate nothing more.
    #[test]
    fn a_stage_grows_chunks_the_loops_table_adopts_whole() {
        let stage: Stage<u64> = Stage::new(1500, 4096, || 5);
        let mut table = stage.table();
        stage.grow(0).unwrap();
        stage.grow(512).unwrap();
        assert!(table.get(0).is_none(), "nothing before the adoption");
        stage.adopt_into(&mut table);
        assert_eq!(table.get(511), Some(&5));
        assert_eq!(table.get(1023), Some(&5));
        assert!(table.get(1024).is_none());
        stage.grow(700).unwrap();
        stage.adopt_into(&mut table);
        assert_eq!(table.grown_chunks(), 2);
        assert!(stage.grow(1500).is_err(), "past the bound");
    }

    #[test]
    fn a_stack_hands_back_what_was_pushed_last_and_refuses_past_its_capacity() {
        let stack = CellStack::full_of([1u32, 2, 3].into_iter());
        assert_eq!(stack.pop(), Some(3));
        assert_eq!(stack.pop(), Some(2));
        stack.push(7).unwrap();
        assert_eq!(stack.pop(), Some(7));
        assert_eq!(stack.pop(), Some(1));
        assert_eq!(stack.pop(), None);
        for value in 0..3 {
            stack.push(value).unwrap();
        }
        assert_eq!(stack.push(9), Err(9));
    }
}
