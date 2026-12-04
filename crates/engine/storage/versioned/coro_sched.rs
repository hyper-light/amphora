//! Amphora: cooperative stackless coroutines for B-link probes on one core
//! (`docs/CONCURRENCY_DESIGN_PT2.md`, Phase 6 Item 6.1; CoroBase, PVLDB 2021; LeanStore's
//! cooperative asynchronous I/O, PVLDB 2024).
//!
//! A probe (one B-link descent, reading or writing at its leaf) is a flat state machine,
//! [`ProbeStep`], kept in a slot of a table allocated once ([`CoreCoroScheduler::new`]). A sweep
//! ([`CoreCoroScheduler::run`]) interleaves the ready probes: before a probe reads a resident frame
//! it asks for the frame's first line ([`prefetch_read`]) and yields, so the line loads while the
//! next ready probe runs. A page not in memory is a read handed to the backend's ring under a ring
//! token, its probe parked until [`CoreCoroScheduler::complete_io`] reports that token done or
//! [`CoreCoroScheduler::fail_io`] reports it failed, which ends the probe with the ring's error and
//! frees its slot. With one probe runnable there is nothing to hide its stalls behind, so the sweep
//! runs it straight through with no prefetch and no dispatch (the design's §13.1, risk 1).
//!
//! The core is sans-IO: what a page holds, where its frame lives and how a read is issued belong to
//! a [`CoroProbeBackend`] (the buffer pool and I/O ring in the engine, simulators in tests).

use super::prefetch::prefetch_read;
use crate::error::LimboError;
use crate::storage::machine_profile::MachineProfile;
use crate::Result;
use std::num::NonZeroUsize;

/// The most slots a scheduler holds: one bit each in its `u64` masks.
const MASK_BITS: u32 = u64::BITS;

/// The low bits of a ring token that name its slot: enough for every bit of a mask.
const SLOT_BITS: u32 = MASK_BITS.trailing_zeros();

/// Where one probe's descent stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeStep {
    /// Page `page_id`, at tree level `level`, is to be looked up.
    Descend { page_id: u64, level: u8 },
    /// Frame `frame_idx` was found holding page `page_id`, which is read next: at once by a lone
    /// probe, else on the probe's next turn, its line asked for before it yielded.
    Prefetched {
        frame_idx: u32,
        page_id: u64,
        level: u8,
    },
    /// The read of page `page_id` is in the ring under `ring_token`; the probe waits for it.
    WaitingIo {
        ring_token: u32,
        page_id: u64,
        level: u8,
    },
    /// The probe reached its leaf; `found` is whether its key was there.
    Done { found: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SlotState<R> {
    Free,
    Probing {
        request: R,
        step: ProbeStep,
    },
    /// A cancelled probe's read is still in the ring: the slot takes no probe until the read's
    /// completion drains it, so the completion can never land on a probe that reused the slot.
    DrainingCancelled {
        ring_token: u32,
    },
}

/// One slot of a scheduler's table. `generation` counts the probes the slot has held, so a ticket
/// of a probe that left it is refused instead of reaching the probe that came after.
#[derive(Debug, Clone, Copy)]
pub struct ProbeSlot<R> {
    generation: u64,
    state: SlotState<R>,
}

/// How one turn of a probe ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepOutcome {
    /// A resident frame's line was asked for; the probe stays ready behind the other ready ones.
    YieldPrefetch,
    /// The probe's page was handed to the ring; the probe is parked until its completion.
    ParkedOnIo,
    /// The probe reached its leaf.
    Finished,
    /// The sweep's step budget ran out mid-turn; the probe stays ready where it stopped.
    Spent,
}

/// Where a page is, as the backend's buffer pool says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Frame {
    /// In memory, in frame `frame_idx`, whose first line is at `line` (a prefetch address only;
    /// the scheduler never dereferences it).
    Resident { frame_idx: u32, line: *const u8 },
    /// Not in memory: it has to be read.
    Missing,
}

/// One step of a probe on a resident frame, as the backend reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Inspected {
    /// The page to visit next: a child, a right sibling past a split, or the same page again when
    /// the frame changed under the probe.
    Descend { page_id: u64, level: u8 },
    /// The probe's leaf answered: `found` is whether its key was there.
    Done { found: bool },
}

/// What the scheduler needs from storage: the buffer pool's frames, the pages' contents and the
/// I/O ring's reads. Each call is one step; the scheduler never calls one while another runs.
pub trait CoroProbeBackend {
    /// What a probe looks for and does at its leaf, kept in its slot.
    type Request: Copy;

    /// Where page `page_id` is now.
    fn locate(&mut self, page_id: u64) -> Result<Frame>;

    /// One step of `request`'s descent on frame `frame_idx`, which held page `page_id` at level
    /// `level` when it was located. A step that changes the tree (a write at its leaf, a split)
    /// happens whole within the call: no other probe runs during it.
    fn inspect(
        &mut self,
        request: &Self::Request,
        frame_idx: u32,
        page_id: u64,
        level: u8,
    ) -> Result<Inspected>;

    /// Hands the read of page `page_id` to the ring under `ring_token`. Its end is to be reported
    /// once with the same token: by [`CoreCoroScheduler::complete_io`] when the read filled the
    /// page, by [`CoreCoroScheduler::fail_io`] when the ring failed it; an `Err` means no read was
    /// issued.
    fn submit_read(&mut self, page_id: u64, ring_token: u32) -> Result<()>;
}

/// A submitted probe's claim on its slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ProbeTicket {
    slot: usize,
    generation: u64,
}

impl ProbeTicket {
    /// The slot the probe was given.
    #[must_use]
    pub fn slot(&self) -> usize {
        self.slot
    }
}

/// What one [`CoreCoroScheduler::run`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Sweep {
    /// Steps taken: each frame located and each frame read counts one.
    pub steps: usize,
    /// Probes that reached their leaves.
    pub finished: usize,
    /// Probes that handed a read to the ring and parked.
    pub parked: usize,
}

/// A probe the backend refused mid-step. Its slot is free again: the failed step issued no read.
#[derive(Debug)]
pub struct ProbeFailure {
    pub ticket: ProbeTicket,
    pub error: LimboError,
}

/// What a ring completion did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Completion {
    /// The waiting probe is ready again, to look its page up anew.
    Resumed,
    /// The read belonged to a cancelled probe: its slot is free again.
    Drained,
}

/// What a failed ring completion did.
#[derive(Debug)]
pub enum FailedIo {
    /// The probe waiting on the read ended with the ring's error; its slot is free again.
    Failed(ProbeFailure),
    /// The read belonged to a cancelled probe: its slot is free again.
    Drained,
}

/// The slot a read is outstanding in, under the token the ring reports it by.
enum Outstanding<R> {
    /// A probe waits on the read to look page `page_id`, at level `level`, up again.
    Waiting {
        slot: usize,
        request: R,
        page_id: u64,
        level: u8,
    },
    /// The read's probe was cancelled; the slot drains until the read ends.
    Draining { slot: usize },
}

/// What cancelling a probe left behind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cancelled {
    /// The probe held no read: its slot is free again.
    Freed,
    /// The probe's read is still in the ring: the slot takes no probe until
    /// [`CoreCoroScheduler::complete_io`] or [`CoreCoroScheduler::fail_io`] drains `ring_token`.
    Draining { ring_token: u32 },
}

impl Cancelled {
    /// The refusal the statement that waited on the probe answers with: SQLite's
    /// `SQLITE_INTERRUPT`, and PostgreSQL's `57014` (`query_canceled`), which a cancel request and
    /// an expired `statement_timeout` both raise.
    #[must_use]
    pub fn refusal(self) -> LimboError {
        LimboError::Interrupt
    }
}

/// How a turn treats a resident frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Turn {
    /// The only runnable probe: read the frame at once.
    Direct,
    /// One of several runnable probes: ask for the frame's line and yield to the next one.
    Interleaved,
}

/// The slots a scheduler of `R` requests gets on `profile`: as many as fit in a core's L2 cache
/// (`MachineProfile::l2_bytes`), or in a slab allocation unit where the system doesn't state its
/// L2, at least 1 and at most one per bit of a `u64` mask.
#[must_use]
pub fn slot_capacity<R>(profile: &MachineProfile) -> usize {
    let footprint = profile
        .l2_bytes
        .map_or_else(|| profile.slab_align_bytes(), NonZeroUsize::get);
    let most = usize::try_from(MASK_BITS).unwrap_or(usize::MAX);
    footprint
        .checked_div(std::mem::size_of::<ProbeSlot<R>>())
        .unwrap_or(0)
        .clamp(1, most)
}

/// One core's cooperative multiplexer of B-link probes: no locks, no reference counts, no thread
/// switches, and no allocation after [`CoreCoroScheduler::new`] but the message of a refusal.
///
/// Each mask holds one bit per slot, derived from the slot's state by `place`, the one function
/// that changes a slot's state.
#[derive(Debug)]
pub struct CoreCoroScheduler<R> {
    slots: Box<[ProbeSlot<R>]>,
    /// Slots whose probes can step: `Descend` or `Prefetched`.
    ready_mask: u64,
    /// Slots whose probes wait on a read: `WaitingIo`.
    waiting_mask: u64,
    /// Slots of cancelled probes whose reads are still in the ring.
    draining_mask: u64,
    free_mask: u64,
    /// The slot the next interleaved pick starts from, so a yielded probe steps after its peers.
    cursor: u32,
    /// Advanced by every read issued; a ring token carries its low bits above the slot's index.
    io_seq: u32,
    direct_bypass_count: u64,
    dispatch_count: u64,
}

impl<R: Copy> CoreCoroScheduler<R> {
    /// A scheduler with [`slot_capacity`] slots for `profile`, all free.
    pub fn new(profile: &MachineProfile) -> Result<Self> {
        let capacity = slot_capacity::<R>(profile);
        let mut slots = Vec::new();
        slots.try_reserve_exact(capacity)?;
        slots.resize(
            capacity,
            ProbeSlot {
                generation: 0,
                state: SlotState::Free,
            },
        );
        let unused = MASK_BITS
            .checked_sub(u32::try_from(capacity).map_err(|_| LimboError::IntegerOverflow)?)
            .ok_or(LimboError::IntegerOverflow)?;
        Ok(Self {
            slots: slots.into_boxed_slice(),
            ready_mask: 0,
            waiting_mask: 0,
            draining_mask: 0,
            free_mask: u64::MAX.checked_shr(unused).unwrap_or(0),
            cursor: 0,
            io_seq: 0,
            direct_bypass_count: 0,
            dispatch_count: 0,
        })
    }

    /// The slots this scheduler holds.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    /// The probes in flight on this core: ready to step or waiting on a read.
    #[must_use]
    pub fn active_k(&self) -> usize {
        bits(self.ready_mask | self.waiting_mask)
    }

    /// Probes ready to step.
    #[must_use]
    pub fn ready(&self) -> usize {
        bits(self.ready_mask)
    }

    /// Probes parked on a read.
    #[must_use]
    pub fn waiting(&self) -> usize {
        bits(self.waiting_mask)
    }

    /// Slots held by cancelled probes' reads still in the ring.
    #[must_use]
    pub fn draining(&self) -> usize {
        bits(self.draining_mask)
    }

    /// Slots free to take a probe.
    #[must_use]
    pub fn vacant(&self) -> usize {
        bits(self.free_mask)
    }

    /// Turns run straight through because their probe was the only runnable one.
    #[must_use]
    pub fn direct_bypass_count(&self) -> u64 {
        self.direct_bypass_count
    }

    /// Turns the multiplexer dispatched among two or more runnable probes.
    #[must_use]
    pub fn dispatch_count(&self) -> u64 {
        self.dispatch_count
    }

    /// Starts a probe for `request` at page `root_page`, level `root_level`, in a free slot:
    /// [`LimboError::Busy`] when every slot holds a probe or drains a cancelled one's read.
    pub fn submit(&mut self, request: R, root_page: u64, root_level: u8) -> Result<ProbeTicket> {
        if self.free_mask == 0 {
            return Err(LimboError::Busy);
        }
        let slot = index(self.free_mask.trailing_zeros())?;
        let generation = self
            .slots
            .get(slot)
            .map(|held| held.generation)
            .ok_or_else(|| no_slot(slot))?;
        self.place(
            slot,
            SlotState::Probing {
                request,
                step: ProbeStep::Descend {
                    page_id: root_page,
                    level: root_level,
                },
            },
        )?;
        Ok(ProbeTicket { slot, generation })
    }

    /// Where `ticket`'s probe stands; a ticket whose probe was taken or cancelled is refused.
    pub fn step(&self, ticket: ProbeTicket) -> Result<ProbeStep> {
        self.probing(ticket).map(|(_, step)| step)
    }

    /// `ticket`'s answer once its probe is done (`Some(found)`, freeing its slot), `None` while it
    /// runs; a ticket whose probe was taken or cancelled is refused.
    pub fn take(&mut self, ticket: ProbeTicket) -> Result<Option<bool>> {
        match self.probing(ticket)? {
            (_, ProbeStep::Done { found }) => {
                self.release(ticket.slot)?;
                Ok(Some(found))
            }
            (
                _,
                ProbeStep::Descend { .. }
                | ProbeStep::Prefetched { .. }
                | ProbeStep::WaitingIo { .. },
            ) => Ok(None),
        }
    }

    /// Ends `ticket`'s probe at once, whatever it was doing. A probe parked on a read leaves its
    /// slot draining until the read's completion arrives; any other frees its slot now.
    pub fn cancel(&mut self, ticket: ProbeTicket) -> Result<Cancelled> {
        match self.probing(ticket)? {
            (_, ProbeStep::WaitingIo { ring_token, .. }) => {
                self.place(ticket.slot, SlotState::DrainingCancelled { ring_token })?;
                Ok(Cancelled::Draining { ring_token })
            }
            (
                _,
                ProbeStep::Descend { .. } | ProbeStep::Prefetched { .. } | ProbeStep::Done { .. },
            ) => {
                self.release(ticket.slot)?;
                Ok(Cancelled::Freed)
            }
        }
    }

    /// The ring reports the read issued under `ring_token` complete. A token no read is
    /// outstanding under (never issued, or reported already) is refused and changes nothing.
    pub fn complete_io(&mut self, ring_token: u32) -> Result<Completion> {
        match self.outstanding(ring_token)? {
            Outstanding::Waiting {
                slot,
                request,
                page_id,
                level,
            } => {
                self.place(
                    slot,
                    SlotState::Probing {
                        request,
                        step: ProbeStep::Descend { page_id, level },
                    },
                )?;
                Ok(Completion::Resumed)
            }
            Outstanding::Draining { slot } => {
                self.release(slot)?;
                Ok(Completion::Drained)
            }
        }
    }

    /// The ring reports the read issued under `ring_token` failed with `error` (a completion
    /// carrying an I/O error, or a ring lost with the read in it). The probe waiting on it ends
    /// with `error` and its slot is freed, as a probe the backend refuses mid-step is; a cancelled
    /// probe's draining slot is freed. A token no read is outstanding under (never issued, or
    /// reported already) is refused and changes nothing.
    pub fn fail_io(&mut self, ring_token: u32, error: LimboError) -> Result<FailedIo> {
        match self.outstanding(ring_token)? {
            Outstanding::Waiting { slot, .. } => Ok(FailedIo::Failed(self.fail(slot, error))),
            Outstanding::Draining { slot } => {
                self.release(slot)?;
                Ok(FailedIo::Drained)
            }
        }
    }

    /// Where the read issued under `ring_token` is outstanding: its slot's index is the token's
    /// low bits, and the slot must still hold that very token.
    fn outstanding(&self, ring_token: u32) -> Result<Outstanding<R>> {
        let slot = index(ring_token.checked_rem(MASK_BITS).unwrap_or(MASK_BITS))?;
        match self.slots.get(slot).map(|held| held.state) {
            Some(SlotState::Probing {
                request,
                step:
                    ProbeStep::WaitingIo {
                        ring_token: waited,
                        page_id,
                        level,
                    },
            }) if waited == ring_token => Ok(Outstanding::Waiting {
                slot,
                request,
                page_id,
                level,
            }),
            Some(SlotState::DrainingCancelled { ring_token: waited }) if waited == ring_token => {
                Ok(Outstanding::Draining { slot })
            }
            Some(
                SlotState::Free | SlotState::Probing { .. } | SlotState::DrainingCancelled { .. },
            )
            | None => Err(LimboError::InvalidArgument(format!(
                "coroutine scheduler: no read is outstanding under ring token {ring_token}"
            ))),
        }
    }

    /// Steps the ready probes until none is ready or `budget` steps are taken. Several ready
    /// probes are interleaved round-robin, each yielding after it asks for a frame's line; a lone
    /// ready probe runs straight through. A probe the backend refuses ends the sweep with its
    /// ticket and the refusal; the other probes keep their places.
    pub fn run<B>(
        &mut self,
        backend: &mut B,
        budget: usize,
    ) -> std::result::Result<Sweep, ProbeFailure>
    where
        B: CoroProbeBackend<Request = R>,
    {
        let mut sweep = Sweep::default();
        while sweep.steps < budget {
            let Some(slot) = self.next_ready() else {
                break;
            };
            let turn = if self.ready_mask.count_ones() == 1 {
                self.direct_bypass_count = self.direct_bypass_count.saturating_add(1);
                Turn::Direct
            } else {
                self.dispatch_count = self.dispatch_count.saturating_add(1);
                Turn::Interleaved
            };
            match self.turn(slot, backend, turn, budget, &mut sweep.steps) {
                Ok(StepOutcome::Finished) => sweep.finished = sweep.finished.saturating_add(1),
                Ok(StepOutcome::ParkedOnIo) => sweep.parked = sweep.parked.saturating_add(1),
                Ok(StepOutcome::YieldPrefetch | StepOutcome::Spent) => {}
                Err(error) => return Err(self.fail(slot, error)),
            }
            self.cursor = u32::try_from(slot)
                .ok()
                .and_then(|slot| slot.checked_add(1))
                .and_then(|next| next.checked_rem(MASK_BITS))
                .unwrap_or(0);
        }
        Ok(sweep)
    }

    /// The first ready slot at or after the cursor, wrapping.
    fn next_ready(&self) -> Option<usize> {
        let offset = self.ready_mask.rotate_right(self.cursor).trailing_zeros();
        let slot = self
            .cursor
            .checked_add(offset)?
            .checked_rem(MASK_BITS)
            .filter(|_| offset < MASK_BITS)?;
        usize::try_from(slot)
            .ok()
            .filter(|&slot| slot < self.slots.len())
    }

    /// Steps the probe in `slot` until it yields, parks, finishes or the budget is spent.
    fn turn<B>(
        &mut self,
        slot: usize,
        backend: &mut B,
        turn: Turn,
        budget: usize,
        steps: &mut usize,
    ) -> Result<StepOutcome>
    where
        B: CoroProbeBackend<Request = R>,
    {
        loop {
            if *steps >= budget {
                return Ok(StepOutcome::Spent);
            }
            *steps = steps.saturating_add(1);
            let Some(SlotState::Probing { request, step }) =
                self.slots.get(slot).map(|held| held.state)
            else {
                return Err(not_ready(slot));
            };
            match step {
                ProbeStep::Descend { page_id, level } => match backend.locate(page_id)? {
                    Frame::Resident { frame_idx, line } => {
                        self.place(
                            slot,
                            SlotState::Probing {
                                request,
                                step: ProbeStep::Prefetched {
                                    frame_idx,
                                    page_id,
                                    level,
                                },
                            },
                        )?;
                        if turn == Turn::Interleaved {
                            prefetch_read(line);
                            return Ok(StepOutcome::YieldPrefetch);
                        }
                    }
                    Frame::Missing => {
                        let ring_token = self.mint_token(slot)?;
                        backend.submit_read(page_id, ring_token)?;
                        self.place(
                            slot,
                            SlotState::Probing {
                                request,
                                step: ProbeStep::WaitingIo {
                                    ring_token,
                                    page_id,
                                    level,
                                },
                            },
                        )?;
                        return Ok(StepOutcome::ParkedOnIo);
                    }
                },
                ProbeStep::Prefetched {
                    frame_idx,
                    page_id,
                    level,
                } => match backend.inspect(&request, frame_idx, page_id, level)? {
                    Inspected::Descend { page_id, level } => self.place(
                        slot,
                        SlotState::Probing {
                            request,
                            step: ProbeStep::Descend { page_id, level },
                        },
                    )?,
                    Inspected::Done { found } => {
                        self.place(
                            slot,
                            SlotState::Probing {
                                request,
                                step: ProbeStep::Done { found },
                            },
                        )?;
                        return Ok(StepOutcome::Finished);
                    }
                },
                ProbeStep::WaitingIo { .. } | ProbeStep::Done { .. } => {
                    return Err(not_ready(slot));
                }
            }
        }
    }

    /// The ticket and refusal of the probe in `slot`, its slot freed: the failing step issued no
    /// read, so nothing the ring will report is left behind.
    fn fail(&mut self, slot: usize, error: LimboError) -> ProbeFailure {
        let ticket = ProbeTicket {
            slot,
            generation: self.slots.get(slot).map_or(0, |held| held.generation),
        };
        match self.release(slot) {
            Ok(()) => ProbeFailure { ticket, error },
            Err(freeing) => ProbeFailure {
                ticket,
                error: LimboError::InternalError(format!(
                    "coroutine scheduler: {error}, and freeing slot {slot} after it: {freeing}"
                )),
            },
        }
    }

    /// The request and step of `ticket`'s probe, if it still holds its slot.
    fn probing(&self, ticket: ProbeTicket) -> Result<(R, ProbeStep)> {
        match self.slots.get(ticket.slot) {
            Some(ProbeSlot {
                generation,
                state: SlotState::Probing { request, step },
            }) if *generation == ticket.generation => Ok((*request, *step)),
            Some(_) | None => Err(LimboError::InvalidArgument(format!(
                "coroutine scheduler: the probe of ticket {ticket:?} was taken or cancelled"
            ))),
        }
    }

    /// A token for a read the probe in `slot` issues: the slot's index in the low bits, so its
    /// completion finds the slot at once, and the read sequence above, so a completion reported
    /// twice doesn't resume a later read of the same slot.
    fn mint_token(&mut self, slot: usize) -> Result<u32> {
        let slot = u32::try_from(slot).map_err(|_| LimboError::IntegerOverflow)?;
        let seq = self.io_seq;
        // Wraps by design: a token has only to differ from the slot's earlier tokens.
        self.io_seq = self.io_seq.wrapping_add(1);
        Ok(seq.checked_shl(SLOT_BITS).unwrap_or(0) | slot)
    }

    /// Frees `slot` for a new probe, retiring the tickets of the probe that held it.
    fn release(&mut self, slot: usize) -> Result<()> {
        let held = self.slots.get_mut(slot).ok_or_else(|| no_slot(slot))?;
        // Wraps by design: a ticket held across 2^64 probes of one slot is out of reach.
        held.generation = held.generation.wrapping_add(1);
        self.place(slot, SlotState::Free)
    }

    /// Sets `slot`'s state and its bit in every mask to match.
    fn place(&mut self, slot: usize, state: SlotState<R>) -> Result<()> {
        let held = self.slots.get_mut(slot).ok_or_else(|| no_slot(slot))?;
        held.state = state;
        let bit = u32::try_from(slot)
            .ok()
            .and_then(|slot| 1u64.checked_shl(slot))
            .ok_or_else(|| no_slot(slot))?;
        let (free, ready, waiting, draining) = match state {
            SlotState::Free => (true, false, false, false),
            SlotState::Probing {
                step: ProbeStep::Descend { .. } | ProbeStep::Prefetched { .. },
                ..
            } => (false, true, false, false),
            SlotState::Probing {
                step: ProbeStep::WaitingIo { .. },
                ..
            } => (false, false, true, false),
            SlotState::Probing {
                step: ProbeStep::Done { .. },
                ..
            } => (false, false, false, false),
            SlotState::DrainingCancelled { .. } => (false, false, false, true),
        };
        self.free_mask = with_bit(self.free_mask, bit, free);
        self.ready_mask = with_bit(self.ready_mask, bit, ready);
        self.waiting_mask = with_bit(self.waiting_mask, bit, waiting);
        self.draining_mask = with_bit(self.draining_mask, bit, draining);
        Ok(())
    }
}

fn with_bit(mask: u64, bit: u64, on: bool) -> u64 {
    if on {
        mask | bit
    } else {
        mask & !bit
    }
}

fn bits(mask: u64) -> usize {
    usize::try_from(mask.count_ones()).unwrap_or(usize::MAX)
}

fn index(bit: u32) -> Result<usize> {
    usize::try_from(bit).map_err(|_| LimboError::IntegerOverflow)
}

fn no_slot(slot: usize) -> LimboError {
    LimboError::InternalError(format!("coroutine scheduler: no slot {slot}"))
}

fn not_ready(slot: usize) -> LimboError {
    LimboError::InternalError(format!(
        "coroutine scheduler: slot {slot} was dispatched without a ready probe"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::machine_profile::DurabilityKind;

    /// One core with a 64 KiB L2: room for every slot a mask holds.
    fn machine() -> MachineProfile {
        MachineProfile {
            cores: 1,
            os_page_bytes: 4096,
            memory_limit_bytes: 1 << 30,
            l1d_bytes: NonZeroUsize::new(64 * 1024),
            l2_bytes: NonZeroUsize::new(64 * 1024),
            large_page_bytes: None,
            durability_kind: DurabilityKind::PosixFdatasync,
        }
    }

    /// Every page is out of memory: each probe's first step hands a read to the ring.
    #[derive(Default)]
    struct ColdRing {
        issued: Vec<(u64, u32)>,
    }

    impl CoroProbeBackend for ColdRing {
        type Request = u64;

        fn locate(&mut self, _page_id: u64) -> Result<Frame> {
            Ok(Frame::Missing)
        }

        fn inspect(&mut self, _: &u64, _: u32, _: u64, _: u8) -> Result<Inspected> {
            Ok(Inspected::Done { found: false })
        }

        fn submit_read(&mut self, page_id: u64, ring_token: u32) -> Result<()> {
            self.issued.push((page_id, ring_token));
            Ok(())
        }
    }

    /// Parks one probe for `key` on the read of root page 7; its ticket and ring token.
    fn parked(
        sched: &mut CoreCoroScheduler<u64>,
        ring: &mut ColdRing,
        key: u64,
    ) -> (ProbeTicket, u32) {
        let ticket = sched.submit(key, 7, 0).unwrap();
        let sweep = sched.run(ring, 8).unwrap();
        assert_eq!(sweep.parked, 1);
        let &(page, token) = ring.issued.last().unwrap();
        assert_eq!(page, 7);
        assert_eq!(
            sched.step(ticket).unwrap(),
            ProbeStep::WaitingIo {
                ring_token: token,
                page_id: 7,
                level: 0
            }
        );
        (ticket, token)
    }

    /// P2-6.1 review carryover (Phase 6 Item 6.1): a failed CQE ends its probe without leaking
    /// its slot. Do: park a probe on a read, then report that read failed with an I/O error.
    /// Expect: the probe's own ticket comes back with that error, every slot is vacant again and
    /// the ticket is retired; the same token reported again, done or failed, is refused.
    #[test]
    fn fail_io_ends_the_waiting_probe_with_the_rings_error_and_frees_its_slot() {
        let mut sched = CoreCoroScheduler::<u64>::new(&machine()).unwrap();
        let mut ring = ColdRing::default();
        let capacity = sched.capacity();
        let (ticket, token) = parked(&mut sched, &mut ring, 42);
        assert_eq!((sched.waiting(), sched.vacant()), (1, capacity - 1));

        let outcome = sched
            .fail_io(
                token,
                LimboError::CompletionError(crate::CompletionError::IOError(
                    std::io::ErrorKind::Other,
                    "pread",
                )),
            )
            .unwrap();
        let FailedIo::Failed(ProbeFailure {
            ticket: failed,
            error,
        }) = outcome
        else {
            panic!("a waiting probe's failed read drained instead of failing it: {outcome:?}");
        };
        assert_eq!(failed, ticket);
        assert!(matches!(
            error,
            LimboError::CompletionError(crate::CompletionError::IOError(
                std::io::ErrorKind::Other,
                "pread"
            ))
        ));
        assert_eq!(sched.vacant(), capacity);
        assert_eq!(
            (sched.active_k(), sched.waiting(), sched.draining()),
            (0, 0, 0)
        );
        assert!(matches!(
            sched.step(ticket),
            Err(LimboError::InvalidArgument(_))
        ));
        assert!(matches!(
            sched.take(ticket),
            Err(LimboError::InvalidArgument(_))
        ));
        assert!(matches!(
            sched.complete_io(token),
            Err(LimboError::InvalidArgument(_))
        ));
        assert!(matches!(
            sched.fail_io(token, LimboError::Busy),
            Err(LimboError::InvalidArgument(_))
        ));
        assert_eq!(sched.vacant(), capacity);
    }

    /// Do: cancel a probe parked on a read, then report the read failed. Expect: the draining
    /// slot is freed (`Drained`), not left holding the cancelled probe's read forever.
    #[test]
    fn fail_io_frees_a_cancelled_probes_draining_slot() {
        let mut sched = CoreCoroScheduler::<u64>::new(&machine()).unwrap();
        let mut ring = ColdRing::default();
        let capacity = sched.capacity();
        let (ticket, token) = parked(&mut sched, &mut ring, 5);
        assert_eq!(
            sched.cancel(ticket).unwrap(),
            Cancelled::Draining { ring_token: token }
        );
        assert_eq!((sched.draining(), sched.vacant()), (1, capacity - 1));

        let outcome = sched.fail_io(token, LimboError::Busy).unwrap();
        assert!(matches!(outcome, FailedIo::Drained), "{outcome:?}");
        assert_eq!((sched.draining(), sched.vacant()), (0, capacity));
    }

    /// Do: report a failure under a token no read was issued under, while one probe waits.
    /// Expect: refused, and the waiting probe still waits on its own read, which then resumes it.
    #[test]
    fn fail_io_refuses_a_token_no_read_is_outstanding_under() {
        let mut sched = CoreCoroScheduler::<u64>::new(&machine()).unwrap();
        let mut ring = ColdRing::default();
        let (ticket, token) = parked(&mut sched, &mut ring, 9);
        let stranger = token.wrapping_add(1 << SLOT_BITS);

        assert!(matches!(
            sched.fail_io(stranger, LimboError::Busy),
            Err(LimboError::InvalidArgument(_))
        ));
        assert_eq!(sched.waiting(), 1);
        assert_eq!(sched.complete_io(token).unwrap(), Completion::Resumed);
        assert_eq!(
            sched.step(ticket).unwrap(),
            ProbeStep::Descend {
                page_id: 7,
                level: 0
            }
        );
    }

    /// Do: fail a probe's read, start a new probe (it takes the freed slot) and park it, then
    /// report the failed read's token done. Expect: refused; the new probe still waits on its own
    /// read and only its own token resumes it.
    #[test]
    fn a_failed_reads_token_never_resumes_the_probe_that_reuses_its_slot() {
        let mut sched = CoreCoroScheduler::<u64>::new(&machine()).unwrap();
        let mut ring = ColdRing::default();
        let (first, old_token) = parked(&mut sched, &mut ring, 1);
        assert!(matches!(
            sched.fail_io(old_token, LimboError::Busy).unwrap(),
            FailedIo::Failed(_)
        ));

        let (second, new_token) = parked(&mut sched, &mut ring, 2);
        assert_eq!(second.slot(), first.slot());
        assert_ne!(new_token, old_token);
        assert!(matches!(
            sched.complete_io(old_token),
            Err(LimboError::InvalidArgument(_))
        ));
        assert_eq!(sched.waiting(), 1);
        assert_eq!(sched.complete_io(new_token).unwrap(), Completion::Resumed);
    }
}
