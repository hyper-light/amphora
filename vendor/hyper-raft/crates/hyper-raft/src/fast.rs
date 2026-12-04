//! The fast track (Fast Raft: Castiglia, Goldberg and Patterson, ICDCS
//! 2020; 27 §4).
//!
//! A proposer sends its entry for an index to every voter and not to the
//! leader. A voter that holds nothing at the index holds the entry there,
//! **approved by itself**, and once that is durable tells the leader what it
//! holds: its vote. The leader decides each index in order. With the votes
//! of a classic quorum in, it takes the entry most voted for into its log;
//! with a fast quorum holding that entry, the index is committed without
//! another round.
//!
//! What a member approved by itself is kept here, beside the log and never
//! in it: the log holds what a leader approved and nothing else, so the
//! log is the classic one and elections compare it as they always did. A
//! member keeps what it holds after its log reaches the index, until it
//! knows the index committed by a classic quorum: an election counts what
//! members hold, and a log that reached the index can be cut back short of
//! it ([`crate::track`], `docs/raft.md` §3.5). Because elections compare
//! logs, what a member holds counts for a fast commit only once its log
//! holds an entry of the committing leader's term: the log must then say
//! the member took that leader's word.
//!
//! A leader stamps what it takes with its own term. The term a proposer
//! gave says nothing of the entry, for two proposers of one term propose
//! different entries for one index, and an index and a term name one entry
//! of the log only while one member alone writes each term.
use crate::proto::MessageType;
use crate::{
    NodeId,
    error::{Error, Result},
    log::copy_entry,
    proto::Entry,
};

/// A proposal, from a proposer to every voter. It bears no term: what is
/// held may come from anyone.
pub const FAST_PROPOSE: MessageType = MessageType::MsgFastPropose;
/// What a voter holds at an index, to the leader.
pub const FAST_VOTE: MessageType = MessageType::MsgFastVote;

/// Whether two entries state the same. Their index is where they are held,
/// and their term who stamped them; neither is what they state.
pub fn same(left: &Entry, right: &Entry) -> bool {
    left.entry_type == right.entry_type && left.data == right.data && left.context == right.context
}
fn bytes(entry: &Entry) -> usize {
    entry
        .data
        .capacity()
        .saturating_add(entry.context.capacity())
        .saturating_add(std::mem::size_of::<Entry>())
}

#[derive(Clone, Debug)]
struct Held {
    entry: Entry,
    /// Storage holds it: it may be voted with.
    durable: bool,
    /// Non-zero when issued by an in-place `Ready` of this number.
    issued_at: u64,
    /// Proposed here: its proposer is told what became of it.
    own: bool,
}

/// What this member approved by itself: at most one entry an index, taken
/// above its log and kept until a classic commit covers it, and no more than
/// the bounds admit. What is refused for room is not held and not voted for,
/// and its proposer proposes it again.
#[derive(Clone, Debug)]
pub struct Proposals {
    /// Issued (or durable at open) entries, in order of index.
    held: Vec<Held>,
    /// Unissued entries, in order of index, borrowed directly by `ToPersist::proposals`.
    unissued: Vec<Entry>,
    /// Whether each entry in `unissued` was proposed here (`own`), parallel to `unissued`.
    unissued_own: Vec<bool>,
    bytes: usize,
    max_entries: usize,
    max_bytes: usize,
}
impl Proposals {
    /// Nothing held, and room for at most `max_entries` entries of
    /// `max_bytes` together.
    pub fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            held: Vec::new(),
            unissued: Vec::new(),
            unissued_own: Vec::new(),
            bytes: 0,
            max_entries,
            max_bytes,
        }
    }
    fn find_held(&self, index: u64) -> std::result::Result<usize, usize> {
        self.held
            .binary_search_by_key(&index, |held| held.entry.index)
    }
    fn find_unissued(&self, index: u64) -> std::result::Result<usize, usize> {
        self.unissued
            .binary_search_by_key(&index, |entry| entry.index)
    }
    /// How many entries are held.
    pub fn len(&self) -> usize {
        self.held.len().saturating_add(self.unissued.len())
    }
    /// Whether nothing is held.
    pub fn is_empty(&self) -> bool {
        self.held.is_empty() && self.unissued.is_empty()
    }
    /// What is held at `index`.
    pub fn get(&self, index: u64) -> Option<&Entry> {
        if let Ok(position) = self.find_held(index) {
            return self.held.get(position).map(|held| &held.entry);
        }
        let position = self.find_unissued(index).ok()?;
        self.unissued.get(position)
    }
    /// The highest index held.
    pub fn last_index(&self) -> u64 {
        let issued = self.held.last().map_or(0, |held| held.entry.index);
        let unissued = self.unissued.last().map_or(0, |entry| entry.index);
        issued.max(unissued)
    }
    /// Checks room and reserves backing slots for `entry` before anything else is sent; returns
    /// `Ok(false)` when `entry.index` is already held.
    pub(crate) fn can_hold(&mut self, entry: &Entry) -> Result<bool> {
        if self.find_held(entry.index).is_ok() || self.find_unissued(entry.index).is_ok() {
            return Ok(false);
        }
        let size = bytes(entry);
        if self.len() >= self.max_entries || self.bytes.saturating_add(size) > self.max_bytes {
            return Err(Error::Capacity("entries approved by this member"));
        }
        // Keep `held` sized for every `unissued` entry too so `issue_at` cannot fail later.
        self.held
            .try_reserve(self.unissued.len().saturating_add(1))
            .map_err(|_| Error::Capacity("entries approved by this member"))?;
        self.unissued
            .try_reserve(1)
            .map_err(|_| Error::Capacity("entries approved by this member"))?;
        self.unissued_own
            .try_reserve(1)
            .map_err(|_| Error::Capacity("entries approved by this member"))?;
        Ok(true)
    }
    /// Holds `entry` at its index if nothing is held there. False when
    /// something is.
    pub fn hold(&mut self, entry: Entry, durable: bool, own: bool) -> Result<bool> {
        if !self.can_hold(&entry)? {
            return Ok(false);
        }
        let size = bytes(&entry);
        self.bytes = self.bytes.saturating_add(size);
        if durable {
            let Err(position) = self.find_held(entry.index) else {
                return Ok(false);
            };
            self.held.insert(
                position,
                Held {
                    entry,
                    durable: true,
                    issued_at: 0,
                    own,
                },
            );
        } else {
            let Err(position) = self.find_unissued(entry.index) else {
                return Ok(false);
            };
            self.unissued.insert(position, entry);
            self.unissued_own.insert(position, own);
        }
        Ok(true)
    }
    /// What storage does not hold yet and no write was issued for, in index order as a slice.
    pub(crate) fn unissued_slice(&self) -> &[Entry] {
        &self.unissued
    }
    /// What storage does not hold yet and no write was issued for.
    pub fn unissued(&self) -> impl Iterator<Item = &Entry> + Clone {
        self.unissued.iter()
    }
    /// Whether anything held is neither durable nor issued.
    pub fn has_unissued(&self) -> bool {
        !self.unissued.is_empty()
    }
    /// A write of everything held was issued at `Ready` `number` (or 0 when copied out).
    pub(crate) fn issue_at(&mut self, number: u64) {
        let Self {
            held,
            unissued,
            unissued_own,
            ..
        } = self;
        for (entry, own) in unissued.drain(..).zip(unissued_own.drain(..)) {
            let item = Held {
                entry,
                durable: false,
                issued_at: number,
                own,
            };
            if held
                .last()
                .is_none_or(|last| last.entry.index < item.entry.index)
            {
                held.push(item);
            } else if let Err(position) =
                held.binary_search_by_key(&item.entry.index, |h| h.entry.index)
            {
                held.insert(position, item);
            }
        }
    }
    /// A write of everything held was issued.
    #[cfg(test)]
    pub(crate) fn issue(&mut self) {
        self.issue_at(0);
    }
    /// Storage holds what is held at `index`, if it is `entry`. True when
    /// it became durable by this.
    pub fn persisted(&mut self, entry: &Entry) -> bool {
        let Ok(position) = self.find_held(entry.index) else {
            return false;
        };
        match self.held.get_mut(position) {
            Some(held) if !held.durable && same(&held.entry, entry) => {
                held.durable = true;
                true
            }
            _ => false,
        }
    }
    /// Entries issued by an in-place `Ready` at `number` that are not yet durable.
    pub(crate) fn issued_for(&self, number: u64) -> impl Iterator<Item = &Entry> + '_ {
        self.held
            .iter()
            .filter(move |held| held.issued_at == number && !held.durable)
            .map(|held| &held.entry)
    }
    /// Marks every entry issued at or before `number` durable and yields its index into `out`.
    pub(crate) fn persist_through(&mut self, number: u64, out: &mut Vec<u64>) -> Result<()> {
        out.clear();
        for held in &mut self.held {
            if held.issued_at != 0 && held.issued_at <= number && !held.durable {
                held.durable = true;
                out.try_reserve(1).map_err(|_| Error::Memory)?;
                out.push(held.entry.index);
            }
        }
        Ok(())
    }
    /// What is durable, in order of index.
    pub fn durable(&self) -> impl Iterator<Item = &Entry> {
        self.held
            .iter()
            .filter(|held| held.durable)
            .map(|held| &held.entry)
    }
    /// Everything held, in order of index.
    pub fn iter(&self) -> impl Iterator<Item = &Entry> + Clone {
        MergedEntries {
            issued: self.held.as_slice(),
            unissued: self.unissued.as_slice(),
        }
    }
    /// A classic quorum committed through `index`: what was held at or below
    /// it is held no more. `taken` says whether the log holds the entry that
    /// was held; what was proposed here and not taken is given to
    /// `displaced`.
    pub fn release(
        &mut self,
        index: u64,
        mut taken: impl FnMut(&Entry) -> bool,
        displaced: &mut Vec<Entry>,
    ) -> Result<()> {
        let issued_count = self
            .held
            .iter()
            .take_while(|held| held.entry.index <= index)
            .count();
        let unissued_count = self
            .unissued
            .iter()
            .take_while(|entry| entry.index <= index)
            .count();
        let own = self
            .held
            .iter()
            .take(issued_count)
            .filter(|held| held.own)
            .count()
            .saturating_add(
                self.unissued_own
                    .iter()
                    .take(unissued_count)
                    .filter(|own| **own)
                    .count(),
            );
        displaced.try_reserve(own).map_err(|_| Error::Memory)?;
        let mut issued_drain = self.held.drain(..issued_count).peekable();
        let mut unissued_drain = self
            .unissued
            .drain(..unissued_count)
            .zip(self.unissued_own.drain(..unissued_count))
            .peekable();
        while issued_drain.peek().is_some() || unissued_drain.peek().is_some() {
            let take_issued = match (issued_drain.peek(), unissued_drain.peek()) {
                (Some(h), Some((u, _))) => h.entry.index <= u.index,
                (Some(_), None) => true,
                (None, _) => false,
            };
            let (entry, own) = if take_issued {
                let held = issued_drain.next();
                match held {
                    Some(held) => (held.entry, held.own),
                    None => continue,
                }
            } else {
                match unissued_drain.next() {
                    Some(pair) => pair,
                    None => continue,
                }
            };
            self.bytes = self.bytes.saturating_sub(bytes(&entry));
            if own && !taken(&entry) {
                displaced.push(entry);
            }
        }
        Ok(())
    }
    /// Shrinks unused backing storage when requested by memory trimming ([`Raft::trim`]).
    pub(crate) fn trim(&mut self) {
        self.held.shrink_to_fit();
        self.unissued.shrink_to_fit();
        self.unissued_own.shrink_to_fit();
    }
    /// The bytes held: the entries as counted, and their slots by
    /// capacity.
    pub fn resident_bytes(&self) -> usize {
        self.bytes
            .saturating_add(
                self.held
                    .capacity()
                    .saturating_mul(std::mem::size_of::<Held>()),
            )
            .saturating_add(
                self.unissued
                    .capacity()
                    .saturating_mul(std::mem::size_of::<Entry>()),
            )
            .saturating_add(
                self.unissued_own
                    .capacity()
                    .saturating_mul(std::mem::size_of::<bool>()),
            )
    }
    /// The bytes of what is held, as counted.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }
    /// Whether the counter says what a walk of what is held says.
    pub(crate) fn check(&self) -> Result<()> {
        let issued = self.held.iter().fold(0usize, |total, held| {
            total.saturating_add(bytes(&held.entry))
        });
        let unissued = self
            .unissued
            .iter()
            .fold(0usize, |total, entry| total.saturating_add(bytes(entry)));
        if issued.saturating_add(unissued) != self.bytes {
            return Err(Error::Invariant(
                "what is approved by this member is not what its counter says",
            ));
        }
        Ok(())
    }
}

#[derive(Clone)]
struct MergedEntries<'a> {
    issued: &'a [Held],
    unissued: &'a [Entry],
}

impl<'a> Iterator for MergedEntries<'a> {
    type Item = &'a Entry;

    fn next(&mut self) -> Option<Self::Item> {
        let take_issued = match (self.issued.first(), self.unissued.first()) {
            (Some(h), Some(u)) => h.entry.index <= u.index,
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => return None,
        };
        if take_issued {
            let (head, tail) = self.issued.split_first()?;
            self.issued = tail;
            Some(&head.entry)
        } else {
            let (head, tail) = self.unissued.split_first()?;
            self.unissued = tail;
            Some(head)
        }
    }
}

#[derive(Clone, Debug)]
struct Choice {
    entry: Entry,
    /// Who holds it, in order.
    voters: Vec<NodeId>,
}
#[derive(Clone, Debug)]
struct Slot {
    index: u64,
    /// In the order first voted for.
    choices: Vec<Choice>,
}
impl Slot {
    fn voted(&self, member: NodeId) -> bool {
        self.choices
            .iter()
            .any(|choice| choice.voters.binary_search(&member).is_ok())
    }
}

/// What a leader, or one that asks to lead, was told the voters hold at the
/// indexes above its log. A voter holds one entry an index, so it has one
/// vote an index.
#[derive(Clone, Debug)]
pub struct Votes {
    /// In order of index.
    slots: Vec<Slot>,
    /// Cleared `Slot` containers kept for reuse across steady-state commits, bounded by `max_slots`
    /// and reclaimed on [`Votes::trim`].
    spare_slots: Vec<Slot>,
    /// Cleared `Choice.voters` vectors kept for reuse, bounded by `max_slots * members` and
    /// reclaimed on [`Votes::trim`].
    spare_voters: Vec<Vec<NodeId>>,
    bytes: usize,
    max_slots: usize,
    max_bytes: usize,
    /// The most members a configuration names: an entry is chosen by one
    /// member at the least.
    members: usize,
}
impl Votes {
    /// No votes, and room for at most `max_slots` indexes of `max_bytes`
    /// together, from at most `members` members.
    pub fn new(max_slots: usize, max_bytes: usize, members: usize) -> Self {
        Self {
            slots: Vec::new(),
            spare_slots: Vec::new(),
            spare_voters: Vec::new(),
            bytes: 0,
            max_slots,
            max_bytes,
            members,
        }
    }
    /// Raises the most members that vote an index ([`crate::Raft::grow_members`]). The votes'
    /// bytes stay what the core was opened with: a vote past them is dropped, and the leader
    /// decides by fewer votes and commits by the classic track.
    pub fn grow_members(&mut self, members: usize) {
        self.members = self.members.max(members);
    }
    /// Whether no vote is held.
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }
    fn max_voter_spares(&self) -> usize {
        self.max_slots.saturating_mul(self.members)
    }
    fn recycle_voters(&mut self, mut voters: Vec<NodeId>) {
        if voters.capacity() == 0 || self.spare_voters.len() >= self.max_voter_spares() {
            return;
        }
        if self.spare_voters.len() == self.spare_voters.capacity()
            && self.spare_voters.try_reserve(1).is_err()
        {
            return;
        }
        voters.clear();
        self.spare_voters.push(voters);
    }
    fn recycle_slot(&mut self, mut slot: Slot) {
        let mut drained = Vec::new();
        std::mem::swap(&mut drained, &mut slot.choices);
        for choice in drained.drain(..) {
            self.bytes = self.bytes.saturating_sub(bytes(&choice.entry));
            self.recycle_voters(choice.voters);
        }
        slot.choices = drained;
        if slot.choices.capacity() > 0 && self.spare_slots.len() < self.max_slots {
            if self.spare_slots.len() == self.spare_slots.capacity()
                && self.spare_slots.try_reserve(1).is_err()
            {
                return;
            }
            self.spare_slots.push(slot);
        }
    }
    fn take_slot(&mut self, index: u64) -> Slot {
        match self.spare_slots.pop() {
            Some(mut slot) => {
                slot.index = index;
                slot.choices.clear();
                slot
            }
            None => Slot {
                index,
                choices: Vec::new(),
            },
        }
    }
    fn take_voters(&mut self) -> Vec<NodeId> {
        self.spare_voters.pop().unwrap_or_default()
    }
    /// Drops every vote, keeping container capacity for reuse until [`Votes::trim`].
    pub fn clear(&mut self) {
        let mut slots = std::mem::take(&mut self.slots);
        for slot in slots.drain(..) {
            self.recycle_slot(slot);
        }
        self.slots = slots;
        self.bytes = 0;
    }
    /// Reclaims spare slot and voter container capacity when requested by memory trimming.
    pub(crate) fn trim(&mut self) {
        self.spare_slots = Vec::new();
        self.spare_voters = Vec::new();
        self.slots.shrink_to_fit();
    }
    fn find(&self, index: u64) -> std::result::Result<usize, usize> {
        self.slots.binary_search_by_key(&index, |slot| slot.index)
    }
    /// The highest index voted at.
    pub fn last_index(&self) -> u64 {
        self.slots.last().map_or(0, |slot| slot.index)
    }
    fn prepare_choice(&mut self, member: NodeId, entry: &Entry) -> Result<(Choice, usize)> {
        let min_size = std::mem::size_of::<Entry>()
            .saturating_add(entry.data.len())
            .saturating_add(entry.context.len());
        if self.bytes.saturating_add(min_size) > self.max_bytes {
            return Err(Error::Capacity("entries voted for"));
        }
        let mut voters = self.take_voters();
        if voters.try_reserve(1).is_err() {
            self.recycle_voters(voters);
            return Err(Error::Capacity("voters of an entry"));
        }
        let Ok(copied) = copy_entry(entry) else {
            self.recycle_voters(voters);
            return Err(Error::Capacity("entries voted for"));
        };
        let size = bytes(&copied);
        if self.bytes.saturating_add(size) > self.max_bytes {
            self.recycle_voters(voters);
            return Err(Error::Capacity("entries voted for"));
        }
        voters.push(member);
        Ok((
            Choice {
                entry: copied,
                voters,
            },
            size,
        ))
    }
    fn record_known_vote(slot: &mut Slot, member: NodeId, known: usize) -> Result<()> {
        let Some(choice) = slot.choices.get_mut(known) else {
            return Err(Error::Invariant("a vote lost its entry"));
        };
        if let Err(at) = choice.voters.binary_search(&member) {
            choice
                .voters
                .try_reserve(1)
                .map_err(|_| Error::Capacity("voters of an entry"))?;
            choice.voters.insert(at, member);
        }
        Ok(())
    }
    fn add_slot(&mut self, position: usize, member: NodeId, entry: &Entry) -> Result<()> {
        if self.slots.len() >= self.max_slots {
            return Err(Error::Capacity("indexes voted at"));
        }
        if self.members == 0 {
            return Err(Error::Capacity("entries voted for"));
        }
        self.slots
            .try_reserve(1)
            .map_err(|_| Error::Capacity("indexes voted at"))?;
        let mut slot = self.take_slot(entry.index);
        if slot.choices.try_reserve(1).is_err() {
            self.recycle_slot(slot);
            return Err(Error::Capacity("entries voted for"));
        }
        let (choice, size) = match self.prepare_choice(member, entry) {
            Ok(prepared) => prepared,
            Err(err) => {
                self.recycle_slot(slot);
                return Err(err);
            }
        };
        slot.choices.push(choice);
        self.bytes = self.bytes.saturating_add(size);
        self.slots.insert(position, slot);
        Ok(())
    }
    fn add_vote(&mut self, position: usize, member: NodeId, entry: &Entry) -> Result<()> {
        let (voted, known, choices_len) = match self.slots.get(position) {
            Some(slot) => (
                slot.voted(member),
                slot.choices
                    .iter()
                    .position(|choice| same(&choice.entry, entry)),
                slot.choices.len(),
            ),
            None => return Err(Error::Invariant("a vote lost its index")),
        };
        if voted {
            return Ok(());
        }
        if let Some(known) = known {
            let Some(slot) = self.slots.get_mut(position) else {
                return Err(Error::Invariant("a vote lost its index"));
            };
            return Self::record_known_vote(slot, member, known);
        }
        if choices_len >= self.members {
            return Err(Error::Capacity("entries voted for"));
        }
        let Some(slot) = self.slots.get_mut(position) else {
            return Err(Error::Invariant("a vote lost its index"));
        };
        slot.choices
            .try_reserve(1)
            .map_err(|_| Error::Capacity("entries voted for"))?;
        let (choice, size) = self.prepare_choice(member, entry)?;
        let Some(slot) = self.slots.get_mut(position) else {
            return Err(Error::Invariant("a vote lost its index"));
        };
        slot.choices.push(choice);
        self.bytes = self.bytes.saturating_add(size);
        Ok(())
    }
    /// `member` holds `entry` at its index. A vote there is no room for is
    /// an error, and whether it may be dropped is the caller's to say: a
    /// leader may, for it then decides by fewer votes and commits by the
    /// classic track; one that asks to lead may not.
    pub fn vote(&mut self, member: NodeId, entry: &Entry) -> Result<()> {
        match self.find(entry.index) {
            Ok(position) => self.add_vote(position, member, entry),
            Err(position) => self.add_slot(position, member, entry),
        }
    }
    /// Who voted at `index`, for whatever entry, in order.
    pub fn voters(&self, index: u64, into: &mut Vec<NodeId>) -> Result<()> {
        into.clear();
        let Ok(position) = self.find(index) else {
            return Ok(());
        };
        let Some(slot) = self.slots.get(position) else {
            return Ok(());
        };
        for choice in &slot.choices {
            into.try_reserve(choice.voters.len())
                .map_err(|_| Error::Memory)?;
            into.extend_from_slice(&choice.voters);
        }
        into.sort_unstable();
        Ok(())
    }
    /// The entry most voted for at `index` and who holds it. Of two voted
    /// for alike, the one first voted for.
    pub fn most(&self, index: u64) -> Option<(&Entry, &[NodeId])> {
        let position = self.find(index).ok()?;
        let mut most: Option<&Choice> = None;
        for choice in &self.slots.get(position)?.choices {
            if most.is_none_or(|most| choice.voters.len() > most.voters.len()) {
                most = Some(choice);
            }
        }
        most.map(|choice| (&choice.entry, choice.voters.as_slice()))
    }
    /// Removes `index` and returns the entry most voted for and who holds it by move, recycling
    /// the remaining slot and voter buffers.
    pub fn take_most(&mut self, index: u64) -> Option<(Entry, Vec<NodeId>)> {
        let position = self.find(index).ok()?;
        let mut slot = self.slots.remove(position);
        let mut best: Option<(usize, usize)> = None;
        for (i, choice) in slot.choices.iter().enumerate() {
            if best.is_none_or(|(_, len)| choice.voters.len() > len) {
                best = Some((i, choice.voters.len()));
            }
        }
        let (best_idx, _) = best?;
        let most = slot.choices.swap_remove(best_idx);
        self.bytes = self.bytes.saturating_sub(bytes(&most.entry));
        self.recycle_slot(slot);
        Some((most.entry, most.voters))
    }
    /// The log reaches `index`: what was voted at or below it is decided.
    pub fn release(&mut self, index: u64) {
        let count = self
            .slots
            .iter()
            .take_while(|slot| slot.index <= index)
            .count();
        let mut slots = std::mem::take(&mut self.slots);
        for slot in slots.drain(..count) {
            self.recycle_slot(slot);
        }
        self.slots = slots;
    }
    /// The bytes the votes hold: the entries as counted, and the slots,
    /// choices, voters and spare containers by capacity.
    pub fn resident_bytes(&self) -> usize {
        let slot_bytes = |slot: &Slot| {
            let choices = slot
                .choices
                .capacity()
                .saturating_mul(std::mem::size_of::<Choice>());
            slot.choices.iter().fold(choices, |acc, choice| {
                acc.saturating_add(
                    choice
                        .voters
                        .capacity()
                        .saturating_mul(std::mem::size_of::<NodeId>()),
                )
            })
        };
        let slots = self
            .slots
            .capacity()
            .saturating_add(self.spare_slots.capacity())
            .saturating_mul(std::mem::size_of::<Slot>());
        let voters = self
            .spare_voters
            .capacity()
            .saturating_mul(std::mem::size_of::<Vec<NodeId>>());
        let total = self.bytes.saturating_add(slots).saturating_add(voters);
        let total = self
            .slots
            .iter()
            .chain(self.spare_slots.iter())
            .fold(total, |acc, slot| acc.saturating_add(slot_bytes(slot)));
        self.spare_voters.iter().fold(total, |acc, v| {
            acc.saturating_add(v.capacity().saturating_mul(std::mem::size_of::<NodeId>()))
        })
    }
    /// Whether the counter says what a walk of the votes says.
    pub(crate) fn check(&self) -> Result<()> {
        let voted = self.slots.iter().fold(0usize, |total, slot| {
            slot.choices.iter().fold(total, |total, choice| {
                total.saturating_add(bytes(&choice.entry))
            })
        });
        if voted != self.bytes {
            return Err(Error::Invariant(
                "what the voters hold is not what its counter says",
            ));
        }
        Ok(())
    }
}

/// For each index the leader decided and has not committed, who holds the
/// entry it took, in order of index.
#[derive(Clone, Debug, Default)]
pub struct Decided {
    indexes: Vec<(u64, Vec<NodeId>)>,
    /// Cleared `Vec<NodeId>` holder lists kept for reuse across commits, bounded by `max_spares`
    /// and reclaimed on [`Decided::trim`].
    spare_holders: Vec<Vec<NodeId>>,
    max_spares: usize,
}
impl Decided {
    fn recycle_holders(&mut self, mut holders: Vec<NodeId>) {
        if holders.capacity() == 0 || self.spare_holders.len() >= self.max_spares {
            return;
        }
        if self.spare_holders.len() == self.spare_holders.capacity()
            && self.spare_holders.try_reserve(1).is_err()
        {
            return;
        }
        holders.clear();
        self.spare_holders.push(holders);
    }
    /// Forgets every decided index, keeping container capacity until [`Decided::trim`].
    pub fn clear(&mut self) {
        let mut indexes = std::mem::take(&mut self.indexes);
        for (_, holders) in indexes.drain(..) {
            self.recycle_holders(holders);
        }
        self.indexes = indexes;
    }
    /// Reclaims spare holder and index container capacity when requested by memory trimming.
    pub(crate) fn trim(&mut self) {
        self.spare_holders = Vec::new();
        self.indexes.shrink_to_fit();
    }
    /// Whether no index waits to be committed.
    pub fn is_empty(&self) -> bool {
        self.indexes.is_empty()
    }
    /// How many decided indexes wait to be committed.
    pub(crate) fn len(&self) -> usize {
        self.indexes.len()
    }
    fn find(&self, index: u64) -> std::result::Result<usize, usize> {
        self.indexes
            .binary_search_by_key(&index, |(index, _)| *index)
    }
    /// The leader took an entry at `index`, which `holders` hold; an index
    /// decided already keeps its holders. At most `limit` indexes wait.
    pub fn decide(&mut self, index: u64, holders: &[NodeId], limit: usize) -> Result<()> {
        self.max_spares = self.max_spares.max(limit);
        let Err(position) = self.find(index) else {
            return Ok(());
        };
        if self.indexes.len() >= limit {
            return Err(Error::Capacity("indexes decided and not committed"));
        }
        let mut held = self.spare_holders.pop().unwrap_or_default();
        if held.capacity() < holders.len() {
            held.try_reserve_exact(holders.len())
                .map_err(|_| Error::Memory)?;
        }
        held.extend_from_slice(holders);
        self.indexes.try_reserve(1).map_err(|_| Error::Memory)?;
        self.indexes.insert(position, (index, held));
        Ok(())
    }
    /// Like [`Decided::decide`], taking ownership of `holders` directly without copying.
    pub(crate) fn decide_owned(
        &mut self,
        index: u64,
        holders: Vec<NodeId>,
        limit: usize,
    ) -> Result<()> {
        self.max_spares = self.max_spares.max(limit);
        let Err(position) = self.find(index) else {
            self.recycle_holders(holders);
            return Ok(());
        };
        if self.indexes.len() >= limit {
            return Err(Error::Capacity("indexes decided and not committed"));
        }
        self.indexes.try_reserve(1).map_err(|_| Error::Memory)?;
        self.indexes.insert(position, (index, holders));
        Ok(())
    }
    /// Whether `index` was decided and is not committed.
    pub fn knows(&self, index: u64) -> bool {
        self.find(index).is_ok()
    }
    /// `member` holds what was taken at `index`, of at most `members` that
    /// a configuration names.
    pub fn holds(&mut self, index: u64, member: NodeId, members: usize) -> Result<()> {
        let Ok(position) = self.find(index) else {
            return Ok(());
        };
        let Some((_, holders)) = self.indexes.get_mut(position) else {
            return Ok(());
        };
        if let Err(at) = holders.binary_search(&member) {
            if holders.len() >= members {
                return Err(Error::Capacity("holders of an entry"));
            }
            holders.try_reserve(1).map_err(|_| Error::Memory)?;
            holders.insert(at, member);
        }
        Ok(())
    }
    /// Who holds what was taken at `index`, in order; none for an index
    /// not decided.
    pub fn holders(&self, index: u64) -> &[NodeId] {
        self.find(index)
            .ok()
            .and_then(|position| self.indexes.get(position))
            .map_or(&[], |(_, holders)| holders.as_slice())
    }
    /// What is committed through `index` is decided no more.
    pub fn release(&mut self, index: u64) {
        let count = self
            .indexes
            .iter()
            .take_while(|(decided, _)| *decided <= index)
            .count();
        let mut indexes = std::mem::take(&mut self.indexes);
        for (_, holders) in indexes.drain(..count) {
            self.recycle_holders(holders);
        }
        self.indexes = indexes;
    }
    /// What the log no longer holds from `index` on was never decided.
    pub fn truncate(&mut self, index: u64) {
        let mut idx = 0usize;
        while idx < self.indexes.len() {
            if self.indexes.get(idx).is_some_and(|(d, _)| *d >= index) {
                let (_, holders) = self.indexes.remove(idx);
                self.recycle_holders(holders);
            } else {
                idx = idx.saturating_add(1);
            }
        }
    }
    /// The bytes the decided indexes hold, by capacity.
    pub fn resident_bytes(&self) -> usize {
        let base = self
            .indexes
            .capacity()
            .saturating_mul(std::mem::size_of::<(u64, Vec<NodeId>)>())
            .saturating_add(
                self.spare_holders
                    .capacity()
                    .saturating_mul(std::mem::size_of::<Vec<NodeId>>()),
            );
        let active = self.indexes.iter().fold(base, |bytes, (_, holders)| {
            bytes.saturating_add(
                holders
                    .capacity()
                    .saturating_mul(std::mem::size_of::<NodeId>()),
            )
        });
        self.spare_holders.iter().fold(active, |bytes, holders| {
            bytes.saturating_add(
                holders
                    .capacity()
                    .saturating_mul(std::mem::size_of::<NodeId>()),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(index: u64, data: &[u8]) -> Entry {
        Entry {
            index,
            term: 1,
            data: data.to_vec(),
            ..Entry::default()
        }
    }
    #[test]
    fn a_member_holds_one_entry_an_index_and_no_more_than_it_may() {
        let mut held = Proposals::new(3, 4096);
        assert!(held.hold(entry(7, b"a"), false, true).unwrap());
        assert!(!held.hold(entry(7, b"b"), false, false).unwrap());
        assert_eq!(held.get(7).unwrap().data, b"a");
        assert!(held.hold(entry(5, b"c"), true, false).unwrap());
        assert!(held.hold(entry(9, b"d"), false, true).unwrap());
        assert_eq!(
            held.hold(entry(8, b"e"), false, false),
            Err(Error::Capacity("entries approved by this member"))
        );
        assert_eq!(held.last_index(), 9);
        assert_eq!(
            held.iter().map(|entry| entry.index).collect::<Vec<_>>(),
            vec![5, 7, 9]
        );
        assert_eq!(
            held.unissued().map(|entry| entry.index).collect::<Vec<_>>(),
            vec![7, 9]
        );
        // A write of them is out: no later `Ready` gives them again, and
        // they are durable only once it is.
        held.issue();
        assert!(!held.has_unissued());
        // Storage holds what was given, and only that.
        assert!(!held.persisted(&entry(7, b"b")));
        assert!(held.persisted(&entry(7, b"a")));
        assert!(!held.persisted(&entry(7, b"a")));
        assert!(!held.persisted(&entry(6, b"a")));
        assert_eq!(
            held.durable().map(|entry| entry.index).collect::<Vec<_>>(),
            vec![5, 7]
        );
        let bytes = held.resident_bytes();
        // The log took "a" at 7 and another entry at 5.
        let mut displaced = Vec::new();
        held.release(7, |entry| entry.data == b"a", &mut displaced)
            .unwrap();
        assert!(displaced.is_empty());
        assert_eq!(held.len(), 1);
        assert!(held.resident_bytes() < bytes);
        held.release(9, |_| false, &mut displaced).unwrap();
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].data, b"d");
        assert!(held.is_empty() && !held.has_unissued());
        assert!(held.resident_bytes() > 0);
        held.trim();
        assert_eq!(held.resident_bytes(), 0);
        // By its bytes as well.
        let mut held = Proposals::new(8, 2 * bytes_of(64));
        assert!(held.hold(entry(1, &[0; 64]), false, false).unwrap());
        assert!(held.hold(entry(2, &[0; 64]), false, false).unwrap());
        assert!(held.hold(entry(3, &[0; 64]), false, false).is_err());
    }
    fn bytes_of(data: usize) -> usize {
        bytes(&entry(1, &vec![0; data]))
    }
    #[test]
    fn a_voter_has_one_vote_an_index_and_the_most_voted_is_taken() {
        let mut votes = Votes::new(4, 1 << 20, 3);
        votes.vote(1, &entry(5, b"e")).unwrap();
        votes.vote(2, &entry(5, b"f")).unwrap();
        votes.vote(3, &entry(5, b"f")).unwrap();
        // What it holds it holds: a second vote says nothing.
        votes.vote(3, &entry(5, b"e")).unwrap();
        votes.vote(2, &entry(6, b"g")).unwrap();
        let mut voters = Vec::new();
        votes.voters(5, &mut voters).unwrap();
        assert_eq!(voters, vec![1, 2, 3]);
        let (most, holders) = votes.most(5).unwrap();
        assert_eq!(
            (most.data.as_slice(), holders),
            (b"f".as_slice(), [2, 3].as_slice())
        );
        // Voted for alike, the first.
        votes.vote(4, &entry(5, b"e")).unwrap();
        let (most, holders) = votes.most(5).unwrap();
        assert_eq!(
            (most.data.as_slice(), holders),
            (b"e".as_slice(), [1, 4].as_slice())
        );
        votes.voters(9, &mut voters).unwrap();
        assert!(voters.is_empty() && votes.most(9).is_none());
        assert_eq!(votes.last_index(), 6);
        // The term a proposer gave is no part of what an entry states.
        let mut later = entry(6, b"g");
        later.term = 9;
        votes.vote(5, &later).unwrap();
        assert_eq!(votes.most(6).unwrap().1, [2, 5]);
        let bytes = votes.resident_bytes();
        votes.release(5);
        assert!(votes.most(5).is_none());
        // Capacity is kept across steady-state releases until `trim()`.
        assert!(votes.resident_bytes() > 0);
        let (moved, moved_holders) = votes.take_most(6).unwrap();
        assert_eq!(moved.data, b"g");
        assert_eq!(moved_holders, [2, 5]);
        assert!(votes.is_empty() && votes.resident_bytes() > 0);
        votes.trim();
        assert_eq!(votes.resident_bytes(), 0);
        assert!(votes.resident_bytes() < bytes);
        for index in 7..=10 {
            votes.vote(1, &entry(index, b"h")).unwrap();
        }
        assert_eq!(
            votes.vote(1, &entry(11, b"h")),
            Err(Error::Capacity("indexes voted at"))
        );
        let mut votes = Votes::new(4, bytes_of(8), 3);
        votes.vote(1, &entry(1, &[1; 8])).unwrap();
        votes.vote(2, &entry(1, &[1; 8])).unwrap();
        assert_eq!(
            votes.vote(3, &entry(1, &[2; 8])),
            Err(Error::Capacity("entries voted for"))
        );
        votes.clear();
        assert!(votes.is_empty());
        assert!(votes.resident_bytes() > 0);
        votes.trim();
        assert_eq!(votes.resident_bytes(), 0);
    }
    #[test]
    fn rejected_vote_rolls_back_atomically_with_no_phantom_slot_or_choice() {
        let mut votes = Votes::new(4, bytes_of(8), 2);
        // Oversized entry at an unseen index must leave Votes completely empty and bytes == 0.
        assert_eq!(
            votes.vote(1, &entry(1, &[9; 16])),
            Err(Error::Capacity("entries voted for"))
        );
        assert!(votes.is_empty());
        assert_eq!(votes.last_index(), 0);
        assert_eq!(votes.bytes, 0);
        votes.check().unwrap();

        // Populate index 1 with member 1 (room left < bytes_of(8)), then reject member 2.
        let one = entry(1, &[1; 6]);
        votes.vote(1, &one).unwrap();
        let bytes_before = votes.bytes;
        assert_eq!(
            votes.vote(2, &entry(1, &[2; 6])),
            Err(Error::Capacity("entries voted for"))
        );
        assert_eq!(votes.bytes, bytes_before);
        let mut recorded = Vec::new();
        votes.voters(1, &mut recorded).unwrap();
        assert_eq!(recorded, vec![1]);
        votes.check().unwrap();

        // Distinct choices exceeding `members` at an existing index also roll back cleanly.
        let mut capped = Votes::new(4, bytes_of(64), 1);
        capped.vote(1, &entry(2, b"a")).unwrap();
        let capped_before = capped.bytes;
        assert_eq!(
            capped.vote(2, &entry(2, b"b")),
            Err(Error::Capacity("entries voted for"))
        );
        assert_eq!(capped.bytes, capped_before);
        capped.voters(2, &mut recorded).unwrap();
        assert_eq!(recorded, vec![1]);
        capped.check().unwrap();
    }
    #[test]
    fn slack_input_entry_keeps_exact_vote_byte_accounting() {
        let mut data = Vec::with_capacity(64);
        data.extend_from_slice(b"eightbyt");
        let mut context = Vec::with_capacity(32);
        context.extend_from_slice(b"ctx");
        let slack_entry = Entry {
            index: 1,
            term: 1,
            data,
            context,
            ..Entry::default()
        };
        let mut votes = Votes::new(4, bytes_of(64), 3);
        votes.vote(1, &slack_entry).unwrap();
        votes.check().unwrap();
        let _ = votes.take_most(1).unwrap();
        assert_eq!(votes.bytes, 0);
        votes.check().unwrap();
    }
    #[test]
    fn who_holds_what_was_taken_is_known_until_it_is_committed() {
        let mut decided = Decided::default();
        decided.decide(5, &[1, 3], 2).unwrap();
        decided.decide(6, &[2], 2).unwrap();
        assert!(decided.decide(7, &[2], 2).is_err());
        decided.decide(5, &[9], 2).unwrap();
        assert_eq!(decided.holders(5), [1, 3]);
        decided.holds(5, 2, 3).unwrap();
        decided.holds(5, 2, 3).unwrap();
        decided.holds(8, 2, 3).unwrap();
        assert_eq!(decided.holders(5), [1, 2, 3]);
        assert!(decided.holders(8).is_empty() && !decided.knows(8));
        assert!(decided.resident_bytes() > 0);
        decided.release(5);
        assert!(!decided.knows(5) && decided.knows(6));
        decided.truncate(6);
        assert!(decided.is_empty());
        assert!(decided.resident_bytes() > 0);
        decided.trim();
        assert_eq!(decided.resident_bytes(), 0);
    }
}
