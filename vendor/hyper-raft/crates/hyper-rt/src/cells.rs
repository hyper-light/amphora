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

/// The room a buffer of `room` values grows to so it holds `at_least` (at most `bound`): `None` when it
/// already does, else double its room, at least `step` values and `at_least`, never past `bound`. Doubling
/// moves a buffer filled one value at a time `log2` times rather than once a step.
fn grow_room(room: usize, at_least: usize, step: usize, bound: usize) -> Option<usize> {
    (room < at_least.min(bound)).then(|| room.saturating_mul(2).max(step).max(at_least).min(bound))
}

/// The refusal of a buffer grown to `want` values of `T`: the bytes it asked the allocator for.
fn refused_room<T>(want: usize) -> RtError {
    RtError::Mem(MemError::RegionRefused {
        len: chunk_bytes::<T>(want),
        code: None,
    })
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

/// The slots of chunk `chunk` of a table of `capacity` slots in chunks of `1 << shift`: a whole chunk, or
/// what is left of the capacity for the last.
fn chunk_len(capacity: usize, shift: u32, chunk: usize) -> usize {
    let start = chunk.checked_shl(shift).unwrap_or(usize::MAX);
    capacity
        .saturating_sub(start)
        .min(1usize.checked_shl(shift).unwrap_or(usize::MAX))
}

/// The power-of-two fanout of a two-level chunk directory (`isqrt(chunks)` rounded up to a power of
/// two): keeps both the root directory and each leaf group `O(sqrt(chunks))` so a million-slot slab
/// dirties a few hundred bytes at startup instead of tens of kilobytes.
fn dir_shift(total_chunks: usize) -> u32 {
    let fanout = total_chunks
        .isqrt()
        .max(1)
        .checked_next_power_of_two()
        .unwrap_or(1);
    fanout.trailing_zeros()
}

/// One leaf directory group of lazy slab chunks.
type SlabGroup<T> = Box<[OnceCell<Box<[T]>>]>;

/// A table of at most `capacity` values, grown a chunk at a time as its slots are first used, every chunk
/// below the highest grown one grown too. Index `i` is in chunk `i >> shift`, at `i & mask`; the chunk
/// directory is two-level (`O(sqrt(chunks))` root, leaf groups grown lazily), and a grown chunk never
/// moves or shrinks, so a reference into it lives as long as the table.
pub(crate) struct Slab<T> {
    groups: Box<[OnceCell<SlabGroup<T>>]>,
    total_chunks: usize,
    shift: u32,
    dir_shift: u32,
    capacity: usize,
    /// Chunks grown: `0..grown`.
    grown: Cell<usize>,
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
        Self::with_shift(capacity, shift)
    }

    /// A table of at most `capacity` values in power-of-two chunks of `chunk_slots` (floored to a power
    /// of two, at least one); nothing grown.
    pub(crate) fn with_chunk_slots(capacity: usize, chunk_slots: usize) -> Self {
        let shift = chunk_slots.max(1).ilog2();
        Self::with_shift(capacity, shift)
    }

    fn with_shift(capacity: usize, shift: u32) -> Self {
        let chunk = 1usize.checked_shl(shift).unwrap_or(usize::MAX);
        let total_chunks = capacity.div_ceil(chunk);
        let dir = dir_shift(total_chunks);
        let group_chunks = 1usize.checked_shl(dir).unwrap_or(usize::MAX);
        Self {
            groups: (0..total_chunks.div_ceil(group_chunks))
                .map(|_| OnceCell::new())
                .collect(),
            total_chunks,
            shift,
            dir_shift: dir,
            capacity,
            grown: Cell::new(0),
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
        let group = OnceCell::new();
        let _ = group.set(Box::new([chunk]) as Box<[OnceCell<Box<[T]>>]>);
        Self {
            groups: Box::new([group]),
            total_chunks: 1,
            shift,
            dir_shift: 0,
            capacity,
            grown: Cell::new(1),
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
        self.grown.get()
    }

    fn mask(&self) -> usize {
        self.chunk_slots().wrapping_sub(1)
    }

    fn dir_mask(&self) -> usize {
        1usize
            .checked_shl(self.dir_shift)
            .unwrap_or(1)
            .wrapping_sub(1)
    }

    /// The value at `index`, if its chunk is grown.
    #[inline]
    pub(crate) fn get(&self, index: usize) -> Option<&T> {
        let chunk = index.checked_shr(self.shift)?;
        self.groups
            .get(chunk.checked_shr(self.dir_shift)?)?
            .get()?
            .get(chunk & self.dir_mask())?
            .get()?
            .get(index & self.mask())
    }

    /// The value at `index`, if its chunk is grown.
    #[inline]
    pub(crate) fn get_mut(&mut self, index: usize) -> Option<&mut T> {
        let mask = self.mask();
        let dir_mask = self.dir_mask();
        let chunk = index.checked_shr(self.shift)?;
        self.groups
            .get_mut(chunk.checked_shr(self.dir_shift)?)?
            .get_mut()?
            .get_mut(chunk & dir_mask)?
            .get_mut()?
            .get_mut(index & mask)
    }

    /// Grows the chunk holding `index` and every chunk below it not yet grown, their values made by `make`:
    /// `Capacity` past the table's bound, `Mem` when the allocator refuses a chunk (the chunks below it kept).
    pub(crate) fn grow(&self, index: usize, mut make: impl FnMut() -> T) -> Result<&T, RtError> {
        let refused = || RtError::Capacity {
            what: "slab slots",
            bound: self.capacity,
        };
        if index >= self.capacity {
            return Err(refused());
        }
        let target = index.checked_shr(self.shift).unwrap_or(usize::MAX);
        let dir_mask = self.dir_mask();
        for chunk in self.grown.get()..=target {
            let group_index = chunk.checked_shr(self.dir_shift).unwrap_or(usize::MAX);
            let group_cell = self.groups.get(group_index).ok_or_else(refused)?;
            let group = match group_cell.get() {
                Some(group) => group,
                None => {
                    let len = chunk_len(self.total_chunks, self.dir_shift, group_index);
                    let built = try_chunk(len, OnceCell::new)?;
                    let _ = group_cell.set(built);
                    group_cell.get().ok_or_else(refused)?
                }
            };
            let cell = group.get(chunk & dir_mask).ok_or_else(refused)?;
            if cell.get().is_none() {
                let _ = cell.set(try_chunk(
                    chunk_len(self.capacity, self.shift, chunk),
                    &mut make,
                )?);
            }
            self.grown.set(chunk.saturating_add(1));
        }
        self.get(index).ok_or_else(refused)
    }

    /// The grown values with their indices, in index order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (usize, &T)> {
        let shift = self.shift;
        let dir_shift = self.dir_shift;
        let grown = self.grown.get();
        self.groups
            .iter()
            .enumerate()
            .filter_map(|(group_index, group)| Some((group_index, group.get()?)))
            .flat_map(move |(group_index, group)| {
                let group_base = group_index.checked_shl(dir_shift).unwrap_or(usize::MAX);
                group.iter().enumerate().filter_map(move |(sub, values)| {
                    let chunk = group_base.saturating_add(sub);
                    (chunk < grown).then(|| Some((chunk, values.get()?)))?
                })
            })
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
        let dir_shift = self.dir_shift;
        let grown = self.grown.get();
        self.groups
            .iter_mut()
            .enumerate()
            .filter_map(|(group_index, group)| Some((group_index, group.get_mut()?)))
            .flat_map(move |(group_index, group)| {
                let group_base = group_index.checked_shl(dir_shift).unwrap_or(usize::MAX);
                group
                    .iter_mut()
                    .enumerate()
                    .filter_map(move |(sub, values)| {
                        let chunk = group_base.saturating_add(sub);
                        (chunk < grown).then(|| Some((chunk, values.get_mut()?)))?
                    })
            })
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

    /// Slots a single chunk holds.
    pub(crate) fn chunk_slots(&self) -> usize {
        self.slots.chunk_slots()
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

    /// Room on the given-back stack for slot `next` and every slot below it: doubled when it runs out, from a
    /// chunk's slots, up to the capacity, so `n` fresh slots move the stack `log2(n)` times.
    fn reserve_returned(&self, next: usize) -> Result<(), RtError> {
        let mut returned = self.returned.take();
        let grown = grow_room(
            returned.capacity(),
            next.saturating_add(1),
            self.slots.chunk_slots(),
            self.slots.capacity(),
        )
        .map_or(Ok(()), |want| {
            returned
                .try_reserve_exact(want.saturating_sub(returned.len()))
                .map_err(|_| refused_room::<u32>(want))
        });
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

/// One leaf directory group of staged chunks.
type StageGroup<T> = Box<[StagedChunk<T>]>;

/// An empty leaf directory group grown for the loop's [`Slab`] and not yet moved into it.
type StagedGroup<T> = Cell<Option<SlabGroup<T>>>;

/// Chunks of a table the shard's loop owns, grown by the desk as it hands out the first slot each holds and
/// moved into the loop's [`Slab`] at the loop's next look ([`Stage::adopt_into`]): the growth happens where a
/// refusal can be returned to the task asking, and the loop never asks the allocator for a slot. Its
/// chunks are the loop's table's, the same values in a base page, organized in the same two-level directory
/// so idle startup stays `O(sqrt(chunks))` and adoption stays allocation-free.
pub(crate) struct Stage<T> {
    groups: Box<[OnceCell<StageGroup<T>>]>,
    /// Empty companion leaf groups allocated on the desk when a group is first touched, moved into the
    /// loop's [`Slab`] on adoption so `adopt_into` never calls the allocator.
    slab_groups: Box<[StagedGroup<T>]>,
    total_chunks: usize,
    shift: u32,
    dir_shift: u32,
    capacity: usize,
    /// Chunks grown: `0..grown`, each with every chunk below it.
    grown: Cell<usize>,
    /// Chunks the loop's table took: `0..adopted`; `adopted..grown` wait for its next look.
    adopted: Cell<usize>,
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
        let total_chunks = capacity.div_ceil(chunk);
        let dir = dir_shift(total_chunks);
        let group_chunks = 1usize.checked_shl(dir).unwrap_or(usize::MAX);
        let root_len = total_chunks.div_ceil(group_chunks);
        Self {
            groups: (0..root_len).map(|_| OnceCell::new()).collect(),
            slab_groups: (0..root_len).map(|_| Cell::new(None)).collect(),
            total_chunks,
            shift,
            dir_shift: dir,
            capacity,
            grown: Cell::new(0),
            adopted: Cell::new(0),
            make,
        }
    }

    /// Slots a single chunk holds.
    pub(crate) fn chunk_slots(&self) -> usize {
        1usize.checked_shl(self.shift).unwrap_or(usize::MAX)
    }

    fn dir_mask(&self) -> usize {
        1usize
            .checked_shl(self.dir_shift)
            .unwrap_or(1)
            .wrapping_sub(1)
    }

    /// The table the loop owns with this stage's chunks: those grown so far, and the later ones as it adopts
    /// them ([`Stage::adopt_into`]). A stage has one table.
    pub(crate) fn table(&self) -> Slab<T> {
        let mut table = Slab {
            groups: (0..self.groups.len()).map(|_| OnceCell::new()).collect(),
            total_chunks: self.total_chunks,
            shift: self.shift,
            dir_shift: self.dir_shift,
            capacity: self.capacity,
            grown: Cell::new(0),
        };
        self.adopt_into(&mut table);
        table
    }

    /// Grows the chunk holding `index` and every chunk below it not yet grown: `Capacity` past the bound,
    /// `Mem` when the allocator refuses a chunk (the chunks below it kept).
    pub(crate) fn grow(&self, index: usize) -> Result<(), RtError> {
        let refused = || RtError::Capacity {
            what: "slab slots",
            bound: self.capacity,
        };
        if index >= self.capacity {
            return Err(refused());
        }
        let target = index.checked_shr(self.shift).unwrap_or(usize::MAX);
        let dir_mask = self.dir_mask();
        for chunk in self.grown.get()..=target {
            let group_index = chunk.checked_shr(self.dir_shift).unwrap_or(usize::MAX);
            let group_cell = self.groups.get(group_index).ok_or_else(refused)?;
            let group = match group_cell.get() {
                Some(group) => group,
                None => {
                    let len = chunk_len(self.total_chunks, self.dir_shift, group_index);
                    let slab_group = try_chunk(len, OnceCell::new)?;
                    let staged_group = try_chunk(len, || Cell::new(None))?;
                    if let Some(slot) = self.slab_groups.get(group_index) {
                        slot.set(Some(slab_group));
                    }
                    let _ = group_cell.set(staged_group);
                    group_cell.get().ok_or_else(refused)?
                }
            };
            let cell = group.get(chunk & dir_mask).ok_or_else(refused)?;
            cell.set(Some(try_chunk(
                chunk_len(self.capacity, self.shift, chunk),
                self.make,
            )?));
            self.grown.set(chunk.saturating_add(1));
        }
        Ok(())
    }

    /// Moves every chunk grown since the last look into `table`, which [`Stage::table`] made: two loads when
    /// none was, and one move a chunk when some were, with zero allocations.
    #[inline]
    pub(crate) fn adopt_into(&self, table: &mut Slab<T>) {
        let (adopted, grown) = (self.adopted.get(), self.grown.get());
        if adopted >= grown {
            return;
        }
        let dir_mask = self.dir_mask();
        for chunk in adopted..grown {
            let group_index = chunk.checked_shr(self.dir_shift).unwrap_or(usize::MAX);
            if let (Some(staged_group), Some(dst_group)) = (
                self.slab_groups.get(group_index),
                table.groups.get(group_index),
            ) && dst_group.get().is_none()
                && let Some(group) = staged_group.take()
            {
                let _ = dst_group.set(group);
            }
            if let (Some(src), Some(dst)) = (
                self.groups
                    .get(group_index)
                    .and_then(OnceCell::get)
                    .and_then(|g| g.get(chunk & dir_mask)),
                table
                    .groups
                    .get(group_index)
                    .and_then(OnceCell::get)
                    .and_then(|g| g.get(chunk & dir_mask)),
            ) && let Some(values) = src.take()
            {
                let _ = dst.set(values);
            }
        }
        self.adopted.set(grown);
        table.grown.set(grown);
    }
}

/// Room in `deque` for at least `at_least` values, at most `bound`: its room doubled when it runs out, from
/// `step` values. The step a desk's ring grows by when a fresh slot raises what it may hold; `n` fresh slots
/// move the ring `log2(n)` times.
pub(crate) fn reserve_ring<T>(
    deque: &mut VecDeque<T>,
    at_least: usize,
    bound: usize,
    step: usize,
) -> Result<(), RtError> {
    grow_room(deque.capacity(), at_least, step.max(1), bound).map_or(Ok(()), |want| {
        deque
            .try_reserve_exact(want.saturating_sub(deque.len()))
            .map_err(|_| refused_room::<T>(want))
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
    /// `values.len()`, kept by `push` and `pop`: the loop's idle checks read one word rather than moving the
    /// ring out of its cell and back.
    len: Cell<usize>,
    bound: usize,
    step: usize,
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
    /// A ring that holds at most `bound` values, with no room yet: [`CellRing::reserve`] grows it from one
    /// base page of `page_bytes` of values.
    pub(crate) fn new(bound: usize, page_bytes: usize) -> Self {
        let step = 1usize
            .checked_shl(chunk_shift(page_bytes, std::mem::size_of::<T>()))
            .unwrap_or(1);
        Self::with_step(bound, step)
    }

    /// A ring that holds at most `bound` values, with no room yet: [`CellRing::reserve`] grows it from
    /// `step` values (the owning slot table's chunk), doubling up to `bound`.
    pub(crate) fn with_step(bound: usize, step: usize) -> Self {
        Self {
            values: Cell::new(VecDeque::new()),
            len: Cell::new(0),
            bound,
            step: step.max(1),
        }
    }

    /// The values it may ever hold.
    pub(crate) fn capacity(&self) -> usize {
        self.bound
    }

    /// Values held now.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len.get()
    }

    /// Whether it holds nothing.
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.len.get() == 0
    }

    /// Room for at least `at_least` values (at most the bound): `Mem` when the allocator refuses it.
    pub(crate) fn reserve(&self, at_least: usize) -> Result<(), RtError> {
        let mut values = self.values.take();
        let reserved = reserve_ring(&mut values, at_least, self.bound, self.step);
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
        self.len.set(values.len());
        self.values.set(values);
        pushed
    }

    /// Takes the oldest value.
    #[inline]
    pub(crate) fn pop(&self) -> Option<T> {
        if self.is_empty() {
            return None;
        }
        let mut values = self.values.take();
        let value = values.pop_front();
        self.len.set(values.len());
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

    /// The base pages the tests grow across: 4 KiB (x86_64, most aarch64 Linux), 16 KiB (Apple silicon) and
    /// 64 KiB (aarch64 Linux built for 64 KiB pages).
    const PAGES: [usize; 3] = [4096, 16384, 65536];

    /// T-T1-RT-SLAB-1: do grow a table of `u64` across three whole chunks and a partial fourth, first its
    /// first index, then its last; expect each chunk to hold one base page of values (4096 / 8 = 512,
    /// 16384 / 8 = 2048, 65536 / 8 = 8192), the first growth to grow the first chunk alone, the growth of
    /// the last index to grow every chunk below it too (REV-HYPER-RT-SLABS P2: a slot's room is room for
    /// every slot below it), every index below the capacity readable, and the first index past the capacity
    /// refused as `Capacity` naming the bound.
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
            assert_eq!(slab.grown_chunks(), 4, "the last chunk and those between");
            assert_eq!(slab.get(chunk - 1), Some(&7), "a grown chunk is kept");
            assert_eq!(slab.get(2 * chunk), Some(&9));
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
                (0..capacity).collect::<Vec<_>>(),
                "the grown slots, in order"
            );
        }
    }

    /// T-T1-RT-SLAB-11: do build tables of no slot and of one, and a table whose slot is larger than a base
    /// page. Expect the empty table to refuse its first growth and hand out nothing, the one-slot table to
    /// hand out slot 0 once and again after it is given back, and the large slots to take a chunk each,
    /// every chunk below the last grown with it.
    #[test]
    fn tables_of_no_slot_one_slot_and_slots_past_a_page_hold_their_bounds() {
        for page in PAGES {
            let empty: SlotTable<u64> = SlotTable::new(0, page);
            assert_eq!(empty.take(|| 0, |_| Ok(())).unwrap(), None);
            assert!(Slab::<u64>::new(0, page).grow(0, || 0).is_err());
            let one: SlotTable<u64> = SlotTable::new(1, page);
            assert_eq!(one.take(|| 0, |_| Ok(())).unwrap(), Some(0));
            assert_eq!(one.take(|| 0, |_| Ok(())).unwrap(), None);
            one.give_back(0).unwrap();
            assert_eq!(one.take(|| 0, |_| Ok(())).unwrap(), Some(0));
            let large: Slab<[u8; 65537]> = Slab::new(3, page);
            assert_eq!(large.chunk_slots(), 1, "one slot a chunk past a page");
            assert_eq!(large.grow(2, || [5; 65537]).unwrap()[0], 5);
            assert_eq!(large.grown_chunks(), 3);
            assert!(large.get(0).is_some() && large.get(1).is_some());
        }
    }

    /// T-T1-RT-SLAB-12 (REV-HYPER-RT-SLABS P2): do take every slot of a table of 100,000 one at a time,
    /// and reserve a ring of 100,000 one value at a time, counting the times each one's room changes. Expect
    /// at most `log2(100,000 / chunk) + 2` moves each (doubling), not one a chunk, and room for every slot
    /// at the end, never past the bound.
    #[test]
    fn fresh_slots_move_the_given_back_stack_and_rings_a_logarithmic_number_of_times() {
        const SLOTS: usize = 100_000;
        for page in PAGES {
            let table: SlotTable<u64> = SlotTable::new(SLOTS, page);
            let ring: CellRing<u32> = CellRing::new(SLOTS, page);
            let (mut stack_moves, mut ring_moves) = (0usize, 0usize);
            let (mut stack_room, mut ring_room) = (0usize, 0usize);
            for slot in 0..SLOTS {
                table.take(|| 0, |_| Ok(())).unwrap();
                ring.reserve(slot + 1).unwrap();
                let returned = table.returned.take();
                if returned.capacity() != stack_room {
                    stack_room = returned.capacity();
                    stack_moves += 1;
                }
                table.returned.set(returned);
                let values = ring.values.take();
                if values.capacity() != ring_room {
                    ring_room = values.capacity();
                    ring_moves += 1;
                }
                ring.values.set(values);
            }
            let chunk = table.slots.chunk_slots();
            let most = usize::try_from((SLOTS / chunk).max(1).ilog2()).unwrap() + 2;
            assert!(stack_moves <= most, "{stack_moves} > {most}, page {page}");
            assert!(ring_moves <= most + 2, "{ring_moves} > {most}, page {page}");
            assert!(stack_room >= SLOTS && ring_room >= SLOTS);
            for slot in 0..SLOTS {
                table.give_back(u32::try_from(slot).unwrap()).unwrap();
            }
            for value in 0..SLOTS {
                ring.push(u32::try_from(value).unwrap()).unwrap();
            }
            assert_eq!(ring.push(0), Err(0), "never past its bound");
            assert_eq!(ring.len(), SLOTS);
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

    /// T-T1-RT-SLAB-13 (REV-HYPER-RT-SLABS P2/P3): do grow a stage at its first slot, adopt, then grow it at
    /// a slot several chunks on, skipping those between, and adopt again; also make a table from a stage
    /// already grown. Expect every chunk up to the far slot grown and readable in the loop's table after the
    /// second adoption, and a table made after a growth to read that growth with no adoption.
    #[test]
    fn a_stage_grown_past_its_next_chunk_grows_those_between_and_a_new_table_holds_what_was_grown()
    {
        for page in PAGES {
            let chunk = page / 8;
            let stage: Stage<u64> = Stage::new(5 * chunk, page, || 3);
            let mut table = stage.table();
            stage.grow(0).unwrap();
            stage.adopt_into(&mut table);
            stage.grow(4 * chunk).unwrap();
            stage.adopt_into(&mut table);
            assert_eq!(table.grown_chunks(), 5);
            for index in [chunk, 2 * chunk + 1, 3 * chunk, 5 * chunk - 1] {
                assert_eq!(table.get(index), Some(&3), "slot {index}, page {page}");
            }
            let grown_first: Stage<u64> = Stage::new(chunk + 1, page, || 4);
            grown_first.grow(0).unwrap();
            let table = grown_first.table();
            assert_eq!(table.get(chunk - 1), Some(&4), "no adoption, page {page}");
            assert!(table.get(chunk).is_none());
        }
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
