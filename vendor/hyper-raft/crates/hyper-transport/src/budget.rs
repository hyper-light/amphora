//! The bytes a node may hold for the transport, reserved through a trait each project implements
//! over its own accountant (mantle note 32 §3.1, "Budgets by trait"): focal's `MemoryBudget`,
//! slates' `mem::budget`, mantle's admission authorities. A reservation is a value its holder gives
//! back; nothing is reference counted.

use crate::Refusal;

/// What a reservation is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lane<K> {
    /// A connection's receive window: the bytes QUIC may buffer for the peer before the
    /// application reads them (quinn: "upper bound proportional to receive_window", node.md §3.3);
    /// and the connections' own state beside it (docs/transport.md §4x). Accounting only;
    /// such a reservation carries no buffer.
    Window,
    /// A message of this class: its head, a piece of its body, or a lane's frame.
    Class(K),
}

/// Bytes the node may hold for the transport, implemented over each project's accountant.
pub trait Budget<K> {
    /// `bytes` for `lane`, or the refusal the accountant gives.
    fn reserve(&mut self, bytes: u64, lane: Lane<K>) -> Result<Reservation, Refusal>;
    /// A reservation given back, its bytes free again.
    fn release(&mut self, reservation: Reservation);
    /// Accounting-only reservation for `bytes` on `lane`, without allocating or taking a backing
    /// buffer from a pool.
    ///
    /// Direct-send paths take an accounting grant first and return it through
    /// [`Budget::release_grant`] when QUIC absorbs the whole write immediately; only partial or
    /// queued writes call [`Budget::materialize_buffer`] to obtain a buffer for the remaining
    /// bytes.
    fn reserve_grant(&mut self, bytes: u64, lane: Lane<K>) -> Result<Reservation, Refusal> {
        self.reserve(bytes, lane)
    }
    /// Returns an accounting-only grant obtained from [`Budget::reserve_grant`].
    fn release_grant(&mut self, reservation: Reservation) {
        self.release(reservation);
    }
    /// Materializes a backing buffer holding at least `needed_len` bytes for a `reservation`
    /// obtained from [`Budget::reserve_grant`].
    ///
    /// On failure (including `needed_len > reservation.granted()` or allocation failure), returns
    /// the grant's bytes via [`Budget::release_grant`] when no backing capacity is attached (or
    /// [`Budget::release`] otherwise) and fails with [`Refusal::Budget`].
    fn materialize_buffer(
        &mut self,
        mut reservation: Reservation,
        needed_len: usize,
    ) -> Result<Reservation, Refusal> {
        let within_grant = u64::try_from(needed_len)
            .ok()
            .is_some_and(|need| need <= reservation.granted());
        let fits = within_grant && {
            reservation.clear();
            reservation.buffer.capacity() >= needed_len
                || reservation.buffer.try_reserve_exact(needed_len).is_ok()
        };
        if !fits {
            if reservation.buffer.capacity() == 0 {
                self.release_grant(reservation);
            } else {
                self.release(reservation);
            }
            return Err(Refusal::Budget);
        }
        Ok(reservation)
    }
}

/// Bytes granted by a [`Budget`], with the buffer they are read into when they hold data.
#[derive(Debug, Default)]
pub struct Reservation {
    granted: u64,
    buffer: Vec<u8>,
    /// The accountant's own mark, given back with the reservation: what it needs to release the
    /// bytes where it took them (focal funds the most urgent class from a reserve apart from the
    /// rest). The endpoint never reads it.
    tag: u8,
}

impl Reservation {
    /// `granted` bytes, read into `buffer` (cleared here); an accountant that recycles buffers
    /// hands back one whose capacity already holds `granted`, so that reading into it allocates
    /// nothing.
    pub fn new(granted: u64, mut buffer: Vec<u8>) -> Self {
        buffer.clear();
        Self {
            granted,
            buffer,
            tag: 0,
        }
    }
    /// [`Reservation::new`], marked with the accountant's `tag` ([`Reservation::tag`]).
    pub fn tagged(granted: u64, buffer: Vec<u8>, tag: u8) -> Self {
        Self {
            tag,
            ..Self::new(granted, buffer)
        }
    }
    /// The accountant's mark: zero unless it was made [`Reservation::tagged`].
    pub fn tag(&self) -> u8 {
        self.tag
    }
    /// The bytes granted.
    pub fn granted(&self) -> u64 {
        self.granted
    }
    /// The bytes read into the reservation so far.
    pub fn bytes(&self) -> &[u8] {
        &self.buffer
    }
    /// How many more bytes the reservation takes.
    pub fn room(&self) -> u64 {
        let filled = u64::try_from(self.buffer.len()).unwrap_or(u64::MAX);
        self.granted.saturating_sub(filled)
    }
    /// Empty the reservation, keeping its grant, to read into it again.
    pub fn clear(&mut self) {
        self.buffer.clear();
    }
    /// `other`'s grant taken into this one, to be given back with it: how an owner that charges a
    /// sum as one reservation (an endpoint's connections' state, docs/transport.md §4x) grows it.
    /// Both must be of one accountant's mark and hold no buffer (accounting only); one that is not
    /// so, or whose grant the sum cannot hold, is handed back as it was.
    pub fn absorb(&mut self, other: Reservation) -> Result<(), Reservation> {
        if other.tag != self.tag || other.buffer.capacity() > 0 || self.buffer.capacity() > 0 {
            return Err(other);
        }
        match self.granted.checked_add(other.granted) {
            Some(granted) => {
                self.granted = granted;
                Ok(())
            }
            None => Err(other),
        }
    }
    /// `bytes` of this grant split off as a reservation of their own, of the same mark, to be given
    /// back apart; none past the grant, or of a reservation holding a buffer. An accountant gives
    /// back what each release carries, so a reservation split and absorbed gives back, in all, what
    /// was granted.
    pub fn split(&mut self, bytes: u64) -> Option<Reservation> {
        if self.buffer.capacity() > 0 {
            return None;
        }
        self.granted = self.granted.checked_sub(bytes)?;
        Some(Self {
            granted: bytes,
            buffer: Vec::new(),
            tag: self.tag,
        })
    }
    /// The buffer, for an accountant that recycles it.
    pub fn into_buffer(self) -> Vec<u8> {
        self.buffer
    }
    pub(crate) fn fill(&mut self, bytes: &[u8]) {
        self.buffer.extend_from_slice(bytes);
    }
}

/// A budget of a fixed number of bytes, recycling the buffers it hands out: the accountant the
/// tests, the benchmarks and a single process use. Reservations past `capacity` are refused.
#[derive(Debug)]
pub struct Fixed {
    capacity: u64,
    used: u64,
    spare: Vec<Vec<u8>>,
    max_spare: usize,
    refused: u64,
}

impl Fixed {
    /// A budget of `capacity` bytes that keeps at most `max_spare` buffers for reuse.
    pub fn new(capacity: u64, max_spare: usize) -> Self {
        Self {
            capacity,
            used: 0,
            spare: Vec::with_capacity(max_spare),
            max_spare,
            refused: 0,
        }
    }
    /// The bytes reserved and not yet given back.
    pub fn used(&self) -> u64 {
        self.used
    }
    /// The reservations refused so far.
    pub fn refused(&self) -> u64 {
        self.refused
    }
    /// Takes the smallest spare buffer holding at least `wanted` bytes, or else the largest spare
    /// so a buffer that already fits is never reallocated.
    fn take_spare(&mut self, wanted: usize) -> Vec<u8> {
        let fits = self
            .spare
            .iter()
            .enumerate()
            .filter(|(_, spare)| spare.capacity() >= wanted)
            .min_by_key(|(_, spare)| spare.capacity())
            .map(|(at, _)| at);
        let at = fits.or_else(|| {
            self.spare
                .iter()
                .enumerate()
                .max_by_key(|(_, spare)| spare.capacity())
                .map(|(at, _)| at)
        });
        let mut buffer = at
            .map(|idx| self.spare.swap_remove(idx))
            .unwrap_or_default();
        buffer.clear();
        buffer
    }
    fn push_spare(&mut self, buffer: Vec<u8>) {
        if buffer.capacity() > 0 && self.spare.len() < self.max_spare {
            self.spare.push(buffer);
        }
    }
    fn reserve_accounting(&mut self, bytes: u64) -> Result<(Reservation, usize), Refusal> {
        let used = self
            .used
            .checked_add(bytes)
            .filter(|used| *used <= self.capacity);
        let wanted = usize::try_from(bytes).ok();
        let (Some(used), Some(wanted)) = (used, wanted) else {
            self.refused = self.refused.saturating_add(1);
            return Err(Refusal::Budget);
        };
        self.used = used;
        Ok((Reservation::new(bytes, Vec::new()), wanted))
    }
}

impl<K> Budget<K> for Fixed {
    fn reserve(&mut self, bytes: u64, lane: Lane<K>) -> Result<Reservation, Refusal> {
        let is_window = matches!(lane, Lane::Window);
        let (grant, wanted) = self.reserve_accounting(bytes)?;
        if is_window {
            return Ok(grant);
        }
        <Self as Budget<K>>::materialize_buffer(self, grant, wanted)
    }

    fn release(&mut self, reservation: Reservation) {
        self.used = self.used.saturating_sub(reservation.granted);
        self.push_spare(reservation.into_buffer());
    }

    fn reserve_grant(&mut self, bytes: u64, _lane: Lane<K>) -> Result<Reservation, Refusal> {
        self.reserve_accounting(bytes).map(|(grant, _)| grant)
    }

    fn release_grant(&mut self, reservation: Reservation) {
        self.used = self.used.saturating_sub(reservation.granted);
    }

    fn materialize_buffer(
        &mut self,
        mut reservation: Reservation,
        needed_len: usize,
    ) -> Result<Reservation, Refusal> {
        let within_grant = u64::try_from(needed_len)
            .ok()
            .is_some_and(|need| need <= reservation.granted);
        if !within_grant {
            self.used = self.used.saturating_sub(reservation.granted);
            self.refused = self.refused.saturating_add(1);
            return Err(Refusal::Budget);
        }
        if needed_len == 0 {
            reservation.clear();
            return Ok(reservation);
        }
        let mut buffer = if reservation.buffer.capacity() >= needed_len {
            let mut existing = std::mem::take(&mut reservation.buffer);
            existing.clear();
            existing
        } else {
            self.take_spare(needed_len)
        };
        if buffer.capacity() < needed_len && buffer.try_reserve_exact(needed_len).is_err() {
            self.push_spare(buffer);
            self.used = self.used.saturating_sub(reservation.granted);
            self.refused = self.refused.saturating_add(1);
            return Err(Refusal::Budget);
        }
        reservation.buffer = buffer;
        Ok(reservation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fixed_budget_refuses_past_its_capacity_and_recycles_buffers() {
        let mut budget = Fixed::new(100, 1);
        let first = Budget::<()>::reserve(&mut budget, 60, Lane::Class(())).unwrap();
        assert_eq!(
            Budget::<()>::reserve(&mut budget, 41, Lane::Class(())).err(),
            Some(Refusal::Budget)
        );
        assert_eq!((budget.used(), budget.refused()), (60, 1));
        let pointer = first.bytes().as_ptr();
        Budget::<()>::release(&mut budget, first);
        assert_eq!(budget.used(), 0);
        let second = Budget::<()>::reserve(&mut budget, 40, Lane::Class(())).unwrap();
        assert_eq!(second.bytes().as_ptr(), pointer, "the buffer was reused");
        let window = Budget::<()>::reserve(&mut budget, 60, Lane::Window).unwrap();
        assert_eq!((window.granted(), window.room()), (60, 60));
    }

    #[test]
    fn a_tag_comes_back_with_its_reservation_and_survives_the_fill() {
        let mut tagged = Reservation::tagged(8, vec![9; 4], 3);
        assert_eq!(
            (tagged.tag(), tagged.granted(), tagged.bytes()),
            (3, 8, &[][..])
        );
        tagged.fill(&[1, 2]);
        tagged.clear();
        assert_eq!((tagged.tag(), tagged.room()), (3, 8));
        assert_eq!(Reservation::new(8, Vec::new()).tag(), 0);
    }

    #[test]
    fn reserve_grant_and_release_grant_avoid_allocations_and_spare_churn() {
        let mut budget = Fixed::new(1_000, 2);
        let seeded = Budget::<()>::reserve(&mut budget, 256, Lane::Class(())).unwrap();
        let spare_ptr = seeded.bytes().as_ptr();
        Budget::<()>::release(&mut budget, seeded);
        assert_eq!(budget.used(), 0);

        // Accounting-only grant must not touch `spare` or allocate a buffer.
        let grant = budget.reserve_grant(128, Lane::Class(())).unwrap();
        assert_eq!(
            (budget.used(), grant.granted(), grant.room()),
            (128, 128, 128)
        );
        Budget::<()>::release_grant(&mut budget, grant);
        assert_eq!(budget.used(), 0);

        // Over-capacity grant is refused and counted cleanly.
        assert_eq!(
            budget.reserve_grant(1_001, Lane::Class(())).err(),
            Some(Refusal::Budget)
        );
        assert_eq!((budget.used(), budget.refused()), (0, 1));

        // The spare buffer was untouched across reserve_grant / release_grant.
        let reused = Budget::<()>::reserve(&mut budget, 256, Lane::Class(())).unwrap();
        assert_eq!(reused.bytes().as_ptr(), spare_ptr);
        Budget::<()>::release(&mut budget, reused);
    }

    #[test]
    fn materialize_buffer_uses_spare_or_exact_tail_and_releases_grant_on_failure() {
        let mut budget = Fixed::new(1_000, 2);
        let seeded = Budget::<()>::reserve(&mut budget, 256, Lane::Class(())).unwrap();
        let spare_ptr = seeded.bytes().as_ptr();
        Budget::<()>::release(&mut budget, seeded);

        // Materializing a smaller tail reuses the spare buffer without reallocating.
        let grant = budget.reserve_grant(200, Lane::Class(())).unwrap();
        let mat = Budget::<()>::materialize_buffer(&mut budget, grant, 120).unwrap();
        assert_eq!(mat.bytes().as_ptr(), spare_ptr);
        assert_eq!((mat.granted(), budget.used()), (200, 200));
        Budget::<()>::release(&mut budget, mat);
        assert_eq!(budget.used(), 0);

        // Without spares, materialize_buffer allocates only `needed_len` bytes cleanly.
        let mut no_spare = Fixed::new(1_000, 0);
        let grant = no_spare.reserve_grant(200, Lane::Class(())).unwrap();
        let mat = Budget::<()>::materialize_buffer(&mut no_spare, grant, 48).unwrap();
        assert_eq!(mat.granted(), 200);
        assert_eq!(mat.into_buffer().capacity(), 48);
        no_spare.used = 0;

        // Materializing past the grant releases the grant cleanly and refuses Budget.
        let over = budget.reserve_grant(64, Lane::Class(())).unwrap();
        assert_eq!(
            Budget::<()>::materialize_buffer(&mut budget, over, 65).err(),
            Some(Refusal::Budget)
        );
        assert_eq!((budget.used(), budget.refused()), (0, 1));
    }

    #[test]
    fn default_budget_trait_methods_delegate_cleanly() {
        struct Legacy {
            used: u64,
        }
        impl Budget<()> for Legacy {
            fn reserve(&mut self, bytes: u64, lane: Lane<()>) -> Result<Reservation, Refusal> {
                self.used += bytes;
                let buf = match lane {
                    Lane::Window => Vec::new(),
                    Lane::Class(()) => {
                        Vec::with_capacity(usize::try_from(bytes).map_err(|_| Refusal::Budget)?)
                    }
                };
                Ok(Reservation::tagged(bytes, buf, 9))
            }
            fn release(&mut self, reservation: Reservation) {
                assert_eq!(reservation.tag(), 9);
                self.used -= reservation.granted();
            }
        }
        let mut legacy = Legacy { used: 0 };
        let grant = legacy.reserve_grant(32, Lane::Class(())).unwrap();
        assert_eq!(legacy.used, 32);
        legacy.release_grant(grant);
        assert_eq!(legacy.used, 0);

        let grant2 = legacy.reserve_grant(64, Lane::Class(())).unwrap();
        let mat = legacy.materialize_buffer(grant2, 32).unwrap();
        assert_eq!(mat.tag(), 9);
        legacy.release(mat);
        assert_eq!(legacy.used, 0);

        // Requesting past the grant refunds via release/release_grant cleanly.
        let over = legacy.reserve_grant(32, Lane::Class(())).unwrap();
        assert_eq!(
            legacy.materialize_buffer(over, 33).err(),
            Some(Refusal::Budget)
        );
        assert_eq!(legacy.used, 0);

        let unattached = Reservation::tagged(32, Vec::new(), 9);
        legacy.used += 32;
        assert_eq!(
            legacy.materialize_buffer(unattached, 33).err(),
            Some(Refusal::Budget)
        );
        assert_eq!(legacy.used, 0);
    }
}
