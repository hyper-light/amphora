//! Deterministic O(1) Bounded-Load Maglev consistent hashing (Eisenbud et al., USENIX NSDI 2016;
//! Mirrokni, Thorup & Zadimoghaddam, SODA 2018) with atomic membership view swaps
//! (`docs/design/DISTRIBUTED.md`, Phase 15 Item 15.2: `S15.2.2`, `S15.2.3`).

use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use sha2::{Digest, Sha256};

use super::{CacheBlockKey, CacheError};
use crate::reshard::NodeId;

/// Default prime Maglev lookup table size evaluated in Eisenbud et al., USENIX NSDI 2016 §3.4
/// (`1.25 MiB` of `u16` indices; keeps 1-of-100 host add/remove disruption at ~`1.14% <= 1.5%`).
pub const MAGLEV_TABLE_SIZE: usize = 655_373;

/// Compact Fermat-prime ($2^{16}+1$) Maglev lookup table size evaluated in Eisenbud et al.,
/// USENIX NSDI 2016 §3.4 (`128 KiB` of `u16` indices for smaller cells or fast rebuilds).
pub const MAGLEV_COMPACT_TABLE_SIZE: usize = 65_537;

/// Mirrokni, Thorup & Zadimoghaddam (SODA 2018) bounded-load factor numerator (`c = 1.25 = 5/4`).
pub const BOUNDED_LOAD_NUMERATOR: u64 = 5;

/// Mirrokni, Thorup & Zadimoghaddam (SODA 2018) bounded-load factor denominator (`c = 1.25 = 5/4`).
pub const BOUNDED_LOAD_DENOMINATOR: u64 = 4;

/// Domain separation label for Maglev per-node `(offset, skip)` permutation hashing.
const MAGLEV_HASH_LABEL: &[u8] = b"amphora.chunk_cache.maglev.v1";

/// Sentinel in the `u16` lookup table while populating slots; reserves `u16::MAX` as unfilled.
const EMPTY_SLOT: u16 = u16::MAX;

/// Inline stack-bitset words covering up to `256` cache nodes without heap allocation on spill.
const INLINE_SEEN_WORDS: usize = 4;

/// Exact rational bounded-load factor `c = numerator / denominator >= 1` (Mirrokni et al.,
/// SODA 2018).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BoundedLoadFactor {
    numerator: NonZeroU64,
    denominator: NonZeroU64,
}

impl BoundedLoadFactor {
    /// Mirrokni et al. (SODA 2018) `1.25x` (`5 / 4`) bounded-load factor.
    #[must_use]
    pub const fn mirrokni_default() -> Self {
        Self {
            numerator: NonZeroU64::MIN.saturating_add(BOUNDED_LOAD_NUMERATOR.saturating_sub(1)),
            denominator: NonZeroU64::MIN.saturating_add(BOUNDED_LOAD_DENOMINATOR.saturating_sub(1)),
        }
    }

    /// Validates and constructs an exact rational bounded-load factor `numerator / denominator >= 1`.
    ///
    /// # Errors
    /// [`CacheError::InvalidBoundedLoadFactor`] when `denominator == 0` or `numerator < denominator`.
    pub fn new(numerator: u64, denominator: u64) -> Result<Self, CacheError> {
        let Some(den) = NonZeroU64::new(denominator) else {
            return Err(CacheError::InvalidBoundedLoadFactor {
                numerator,
                denominator,
            });
        };
        let Some(num) = NonZeroU64::new(numerator) else {
            return Err(CacheError::InvalidBoundedLoadFactor {
                numerator,
                denominator,
            });
        };
        if num.get() < den.get() {
            return Err(CacheError::InvalidBoundedLoadFactor {
                numerator,
                denominator,
            });
        }
        Ok(Self {
            numerator: num,
            denominator: den,
        })
    }

    #[must_use]
    pub const fn numerator(self) -> u64 {
        self.numerator.get()
    }

    #[must_use]
    pub const fn denominator(self) -> u64 {
        self.denominator.get()
    }

    /// Computes exact $\lceil c \cdot m / n \rceil$ for `total_load = m` across `healthy_nodes = n`.
    ///
    /// # Errors
    /// [`CacheError::NoHealthyCacheNodes`] when `healthy_nodes == 0`, or [`CacheError::Overflow`].
    pub fn load_cap(self, total_load: u64, healthy_nodes: usize) -> Result<u64, CacheError> {
        if healthy_nodes == 0 {
            return Err(CacheError::NoHealthyCacheNodes);
        }
        let n_u128 = u128::try_from(healthy_nodes).map_err(|_| CacheError::Overflow {
            what: "healthy node count",
        })?;
        let num = u128::from(self.numerator.get())
            .checked_mul(u128::from(total_load))
            .ok_or(CacheError::Overflow {
                what: "bounded-load numerator",
            })?;
        let den = u128::from(self.denominator.get())
            .checked_mul(n_u128)
            .ok_or(CacheError::Overflow {
                what: "bounded-load denominator",
            })?;
        let q = num.checked_div(den).ok_or(CacheError::Overflow {
            what: "bounded-load quotient",
        })?;
        let r = num.checked_rem(den).ok_or(CacheError::Overflow {
            what: "bounded-load remainder",
        })?;
        let ceil = if r > 0 {
            q.checked_add(1).ok_or(CacheError::Overflow {
                what: "bounded-load ceiling",
            })?
        } else {
            q
        };
        u64::try_from(ceil).map_err(|_| CacheError::Overflow {
            what: "bounded-load cap",
        })
    }
}

impl Default for BoundedLoadFactor {
    fn default() -> Self {
        Self::mirrokni_default()
    }
}

/// Which position in the Maglev probe order served a routed request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteRole {
    /// Primary Maglev owner (`table[hash(key) % M]`).
    Primary,
    /// First distinct deterministic Maglev successor after the primary.
    Secondary,
    /// Further deterministic Maglev ring spill (`rank >= 2`) under bounded-load or failover.
    Spill { rank: usize },
    /// Direct upstream fallback when no cache host was reachable.
    UpstreamFallback,
}

/// Cache-line padded per-node health and active-load state (128-byte aligned to avoid false
/// sharing on both Apple Silicon 128 B lines and x86_64 64 B spatial prefetcher pairs).
#[repr(align(128))]
struct NodeSlot {
    node_id: NodeId,
    alive: AtomicBool,
    active_load: AtomicU64,
}

impl NodeSlot {
    fn new(node_id: NodeId) -> Self {
        Self {
            node_id,
            alive: AtomicBool::new(true),
            active_load: AtomicU64::new(0),
        }
    }
}

/// Cache-line padded total active-load counter across the ring.
#[repr(align(128))]
struct PaddedCounter(AtomicU64);

/// Precomputed prime Maglev consistent-hashing ring with per-node liveness and Mirrokni et al.
/// bounded-load admission.
pub struct MaglevRing {
    table: Box<[u16]>,
    nodes: Box<[NodeSlot]>,
    healthy_count: AtomicUsize,
    total_load: PaddedCounter,
    factor: BoundedLoadFactor,
}

impl std::fmt::Debug for MaglevRing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MaglevRing")
            .field("table_len", &self.table.len())
            .field("nodes", &self.nodes.len())
            .field("healthy_count", &self.healthy_count.load(Ordering::Relaxed))
            .field("total_load", &self.total_load.0.load(Ordering::Relaxed))
            .field("factor", &self.factor)
            .finish()
    }
}

/// Deterministic primality test (trial division in `6k +/- 1` form; O(sqrt(n))).
#[must_use]
pub fn is_prime(n: usize) -> bool {
    if n < 2 {
        return false;
    }
    if n == 2 || n == 3 {
        return true;
    }
    if n.checked_rem(2) == Some(0) || n.checked_rem(3) == Some(0) {
        return false;
    }
    let mut i: usize = 5;
    loop {
        let Some(sq) = i.checked_mul(i) else {
            return true;
        };
        if sq > n {
            return true;
        }
        if n.checked_rem(i) == Some(0) {
            return false;
        }
        let Some(i_plus_2) = i.checked_add(2) else {
            return true;
        };
        if n.checked_rem(i_plus_2) == Some(0) {
            return false;
        }
        let Some(next) = i.checked_add(6) else {
            return true;
        };
        i = next;
    }
}

/// Returns the smallest prime `>= min.max(2)`.
///
/// # Errors
/// [`CacheError::Overflow`] if no prime fits below `usize::MAX`.
pub fn next_prime(min: usize) -> Result<usize, CacheError> {
    let mut candidate = min.max(2);
    loop {
        if is_prime(candidate) {
            return Ok(candidate);
        }
        candidate = candidate.checked_add(1).ok_or(CacheError::Overflow {
            what: "prime table size",
        })?;
    }
}

/// Computes `(offset, skip)` for one cache node in `[0, table_size)` and `[1, table_size)`
/// respectively using SHA-256 over the node's canonical identity.
fn node_permutation(node: NodeId, table_size: usize) -> Result<(usize, usize), CacheError> {
    let m = u64::try_from(table_size).map_err(|_| CacheError::Overflow {
        what: "table size u64",
    })?;
    let m_minus_1 = m.checked_sub(1).ok_or(CacheError::InvalidTableSize {
        size: table_size,
        min_nodes: 1,
    })?;
    if m_minus_1 == 0 {
        return Err(CacheError::InvalidTableSize {
            size: table_size,
            min_nodes: 1,
        });
    }
    let mut hasher = Sha256::new();
    hasher.update(MAGLEV_HASH_LABEL);
    hasher.update(node.0.to_le_bytes());
    let digest: [u8; 32] = hasher.finalize().into();
    let h1 = u64::from_le_bytes([
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
    ]);
    let h2 = u64::from_le_bytes([
        digest[8], digest[9], digest[10], digest[11], digest[12], digest[13], digest[14],
        digest[15],
    ]);
    let offset_u64 = h1.checked_rem(m).ok_or(CacheError::Overflow {
        what: "maglev offset",
    })?;
    let skip_rem = h2.checked_rem(m_minus_1).ok_or(CacheError::Overflow {
        what: "maglev skip",
    })?;
    let skip_u64 = skip_rem.checked_add(1).ok_or(CacheError::Overflow {
        what: "maglev skip",
    })?;
    let offset = usize::try_from(offset_u64).map_err(|_| CacheError::Overflow {
        what: "maglev offset usize",
    })?;
    let skip = usize::try_from(skip_u64).map_err(|_| CacheError::Overflow {
        what: "maglev skip usize",
    })?;
    Ok((offset, skip))
}

#[inline]
fn advance_mod(pos: usize, skip: usize, table_size: usize) -> Result<usize, CacheError> {
    let sum = pos.checked_add(skip).ok_or(CacheError::Overflow {
        what: "maglev cursor",
    })?;
    if sum >= table_size {
        sum.checked_sub(table_size).ok_or(CacheError::Overflow {
            what: "maglev cursor wrap",
        })
    } else {
        Ok(sum)
    }
}

impl MaglevRing {
    /// Builds a Maglev ring using [`MAGLEV_TABLE_SIZE`] (`655_373`) and Mirrokni et al.'s
    /// `1.25x` bounded-load factor.
    ///
    /// # Errors
    /// Returns [`CacheError::EmptyNodeSet`], [`CacheError::DuplicateNode`], or
    /// [`CacheError::TooManyNodes`].
    pub fn new(nodes: &[NodeId]) -> Result<Self, CacheError> {
        Self::with_table_size_and_factor(nodes, MAGLEV_TABLE_SIZE, BoundedLoadFactor::default())
    }

    /// Builds a Maglev ring with an explicit validated prime `table_size` and default `1.25x`
    /// bounded-load factor.
    ///
    /// # Errors
    /// Returns [`CacheError::EmptyNodeSet`], [`CacheError::DuplicateNode`],
    /// [`CacheError::TooManyNodes`], or [`CacheError::InvalidTableSize`].
    pub fn with_table_size(nodes: &[NodeId], table_size: usize) -> Result<Self, CacheError> {
        Self::with_table_size_and_factor(nodes, table_size, BoundedLoadFactor::default())
    }

    /// Builds a Maglev ring with explicit prime `table_size` and [`BoundedLoadFactor`].
    ///
    /// # Errors
    /// Validates non-empty unique nodes, `< u16::MAX` count, and prime `table_size >= nodes.len()`.
    pub fn with_table_size_and_factor(
        nodes: &[NodeId],
        table_size: usize,
        factor: BoundedLoadFactor,
    ) -> Result<Self, CacheError> {
        if nodes.is_empty() {
            return Err(CacheError::EmptyNodeSet);
        }
        let max_nodes = usize::from(EMPTY_SLOT);
        if nodes.len() >= max_nodes {
            return Err(CacheError::TooManyNodes {
                count: nodes.len(),
                max: max_nodes.saturating_sub(1),
            });
        }
        if table_size < nodes.len().max(2) || !is_prime(table_size) {
            return Err(CacheError::InvalidTableSize {
                size: table_size,
                min_nodes: nodes.len().max(2),
            });
        }

        let mut sorted = nodes.to_vec();
        sorted.sort_unstable();
        for pair in sorted.windows(2) {
            if let (Some(a), Some(b)) = (pair.first(), pair.get(1))
                && a == b
            {
                return Err(CacheError::DuplicateNode { node: *a });
            }
        }

        let node_count = sorted.len();
        let mut cursor = Vec::with_capacity(node_count);
        let mut skips = Vec::with_capacity(node_count);
        for &nid in &sorted {
            let (offset, skip) = node_permutation(nid, table_size)?;
            cursor.push(offset);
            skips.push(skip);
        }

        let mut table = vec![EMPTY_SLOT; table_size];
        let mut filled: usize = 0;

        while filled < table_size {
            for idx in 0..node_count {
                let Some(mut c) = cursor.get(idx).copied() else {
                    return Err(CacheError::Overflow {
                        what: "maglev cursor index",
                    });
                };
                let Some(skip) = skips.get(idx).copied() else {
                    return Err(CacheError::Overflow {
                        what: "maglev skip index",
                    });
                };

                let mut probed: usize = 0;
                while probed < table_size {
                    let Some(slot) = table.get(c).copied() else {
                        return Err(CacheError::Overflow {
                            what: "maglev slot index",
                        });
                    };
                    if slot == EMPTY_SLOT {
                        break;
                    }
                    c = advance_mod(c, skip, table_size)?;
                    probed = probed.checked_add(1).ok_or(CacheError::Overflow {
                        what: "maglev probe count",
                    })?;
                }

                let entry_val = u16::try_from(idx).map_err(|_| CacheError::TooManyNodes {
                    count: node_count,
                    max: max_nodes.saturating_sub(1),
                })?;
                let slot_mut = table.get_mut(c).ok_or(CacheError::Overflow {
                    what: "maglev write slot",
                })?;
                if *slot_mut != EMPTY_SLOT {
                    return Err(CacheError::Overflow {
                        what: "maglev slot already occupied",
                    });
                }
                *slot_mut = entry_val;

                let next_c = advance_mod(c, skip, table_size)?;
                let cur_mut = cursor.get_mut(idx).ok_or(CacheError::Overflow {
                    what: "maglev cursor update",
                })?;
                *cur_mut = next_c;

                filled = filled.checked_add(1).ok_or(CacheError::Overflow {
                    what: "maglev filled count",
                })?;
                if filled == table_size {
                    break;
                }
            }
        }

        let node_slots: Box<[NodeSlot]> = sorted.into_iter().map(NodeSlot::new).collect();
        Ok(Self {
            table: table.into_boxed_slice(),
            nodes: node_slots,
            healthy_count: AtomicUsize::new(node_count),
            total_load: PaddedCounter(AtomicU64::new(0)),
            factor,
        })
    }

    #[must_use]
    pub fn table_size(&self) -> usize {
        self.table.len()
    }

    #[must_use]
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    #[must_use]
    pub fn healthy_count(&self) -> usize {
        self.healthy_count.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn total_load(&self) -> u64 {
        self.total_load.0.load(Ordering::Acquire)
    }

    #[must_use]
    pub const fn bounded_load_factor(&self) -> BoundedLoadFactor {
        self.factor
    }

    /// Returns the canonical sorted node IDs owned by this ring.
    #[must_use]
    pub fn node_ids(&self) -> Vec<NodeId> {
        self.nodes.iter().map(|slot| slot.node_id).collect()
    }

    /// Returns the sorted node index of `node`, if present in this ring.
    #[must_use]
    pub fn index_of(&self, node: NodeId) -> Option<usize> {
        self.nodes
            .binary_search_by_key(&node, |slot| slot.node_id)
            .ok()
    }

    /// Returns the current active in-flight load of `node`, if present in this ring.
    #[must_use]
    pub fn node_load(&self, node: NodeId) -> Option<u64> {
        let idx = self.index_of(node)?;
        self.nodes
            .get(idx)
            .map(|slot| slot.active_load.load(Ordering::Acquire))
    }

    /// Returns whether `node` is currently marked alive in this ring.
    #[must_use]
    pub fn is_alive(&self, node: NodeId) -> bool {
        let Some(idx) = self.index_of(node) else {
            return false;
        };
        self.nodes
            .get(idx)
            .is_some_and(|slot| slot.alive.load(Ordering::Acquire))
    }

    /// Marks `node` dead idempotently; returns `true` if its state transitioned from alive to dead.
    pub fn mark_dead(&self, node: NodeId) -> bool {
        let Some(idx) = self.index_of(node) else {
            return false;
        };
        let Some(slot) = self.nodes.get(idx) else {
            return false;
        };
        if slot
            .alive
            .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.healthy_count.fetch_sub(1, Ordering::AcqRel);
            true
        } else {
            false
        }
    }

    /// Marks `node` alive idempotently; returns `true` if its state transitioned from dead to alive.
    pub fn mark_alive(&self, node: NodeId) -> bool {
        let Some(idx) = self.index_of(node) else {
            return false;
        };
        let Some(slot) = self.nodes.get(idx) else {
            return false;
        };
        if slot
            .alive
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.healthy_count.fetch_add(1, Ordering::AcqRel);
            true
        } else {
            false
        }
    }

    /// Maps `key` to its primary slot index in `[0, table.len())`.
    #[inline]
    fn slot_index(&self, key: CacheBlockKey) -> Option<usize> {
        let len_u64 = u64::try_from(self.table.len()).ok()?;
        let rem = key.mix_hash().checked_rem(len_u64)?;
        usize::try_from(rem).ok()
    }

    /// Deterministic O(1) lookup returning `(primary_node_id, secondary_node_id)` over all ring
    /// members regardless of liveness (returns `(p1, p1)` in O(1) for a 1-node ring).
    #[inline]
    #[must_use]
    pub fn route_pair(&self, key: CacheBlockKey) -> Option<(NodeId, NodeId)> {
        let len = self.table.len();
        if len == 0 || self.nodes.is_empty() {
            return None;
        }
        if self.nodes.len() == 1 {
            let only = self.nodes.first()?.node_id;
            return Some((only, only));
        }
        let idx1 = self.slot_index(key)?;
        let n1 = usize::from(*self.table.get(idx1)?);
        let p1 = self.nodes.get(n1)?.node_id;
        let mut step: usize = 1;
        while step < len {
            let idx2 = idx1.checked_add(step)?.checked_rem(len)?;
            let n2 = usize::from(*self.table.get(idx2)?);
            if n2 != n1 {
                let p2 = self.nodes.get(n2)?.node_id;
                return Some((p1, p2));
            }
            step = step.checked_add(1)?;
        }
        Some((p1, p1))
    }

    /// Deterministic lookup returning `(primary_alive, secondary_alive)` skipping dead nodes.
    /// Returns `None` if zero nodes are alive, or `(p1, p1)` without scanning the Maglev table
    /// when only one node exists or is alive.
    #[must_use]
    pub fn route_live_pair(&self, key: CacheBlockKey) -> Option<(NodeId, NodeId)> {
        let len = self.table.len();
        let healthy = self.healthy_count();
        if len == 0 || self.nodes.is_empty() || healthy == 0 {
            return None;
        }
        if self.nodes.len() == 1 {
            let slot = self.nodes.first()?;
            if slot.alive.load(Ordering::Acquire) {
                return Some((slot.node_id, slot.node_id));
            }
            return None;
        }
        if healthy == 1 {
            let alive = self
                .nodes
                .iter()
                .find(|slot| slot.alive.load(Ordering::Acquire))?;
            return Some((alive.node_id, alive.node_id));
        }
        let idx0 = self.slot_index(key)?;
        let mut first: Option<(usize, NodeId)> = None;
        let mut step: usize = 0;
        while step < len {
            let idx = idx0.checked_add(step)?.checked_rem(len)?;
            let n = usize::from(*self.table.get(idx)?);
            let slot = self.nodes.get(n)?;
            if slot.alive.load(Ordering::Acquire) {
                match first {
                    None => {
                        first = Some((n, slot.node_id));
                        if self.healthy_count() <= 1 {
                            return Some((slot.node_id, slot.node_id));
                        }
                    }
                    Some((n1, p1)) if n != n1 => return Some((p1, slot.node_id)),
                    Some(_) => {}
                }
            }
            step = step.checked_add(1)?;
        }
        first.map(|(_, p1)| (p1, p1))
    }

    /// Acquires a Mirrokni et al. bounded-load lease for `key` on the first alive cache host in
    /// deterministic Maglev ring order whose active load is strictly below `ceil(c * m / n)`.
    ///
    /// Borrows `&self` so steady-state acquisitions incur zero `Arc` refcount bouncing.
    ///
    /// # Errors
    /// [`CacheError::NoHealthyCacheNodes`] when no alive node exists, or [`CacheError::Overflow`].
    pub fn acquire_bounded(&self, key: CacheBlockKey) -> Result<BoundedLease<'_>, CacheError> {
        self.acquire_bounded_excluding(key, &[])
    }

    /// Acquires a bounded-load lease for `key`, skipping any node in `excluded` (used during
    /// mid-read failover after a node returns unavailable).
    ///
    /// # Errors
    /// [`CacheError::NoHealthyCacheNodes`] when no eligible alive node remains.
    pub fn acquire_bounded_excluding(
        &self,
        key: CacheBlockKey,
        excluded: &[NodeId],
    ) -> Result<BoundedLease<'_>, CacheError> {
        let table_len = self.table.len();
        let node_count = self.nodes.len();
        if table_len == 0 || node_count == 0 {
            return Err(CacheError::NoHealthyCacheNodes);
        }
        let idx0 = self
            .slot_index(key)
            .ok_or(CacheError::NoHealthyCacheNodes)?;

        // Reserve one unit of total load up front so the pigeonhole bound accounts for this caller
        // before probing; the rollback guard releases it on any error path.
        let prev_total = self.total_load.0.fetch_add(1, Ordering::AcqRel);
        let Some(initial_m) = prev_total.checked_add(1) else {
            self.total_load.0.fetch_sub(1, Ordering::AcqRel);
            return Err(CacheError::Overflow {
                what: "total active load",
            });
        };
        let mut rollback = TotalLoadRollback {
            counter: &self.total_load.0,
            armed: true,
        };

        let mut seen = SeenNodes::new(node_count);
        let max_passes = node_count.max(1);

        for pass in 0..max_passes {
            let healthy = self.healthy_count();
            let effective_healthy = if excluded.is_empty() {
                healthy
            } else {
                let mut excluded_alive: usize = 0;
                seen.clear();
                for &ex in excluded {
                    if let Some(ex_idx) = self.index_of(ex)
                        && seen.mark(ex_idx)
                        && self
                            .nodes
                            .get(ex_idx)
                            .is_some_and(|slot| slot.alive.load(Ordering::Acquire))
                    {
                        excluded_alive = excluded_alive.saturating_add(1);
                    }
                }
                healthy.saturating_sub(excluded_alive)
            };
            if effective_healthy == 0 {
                return Err(CacheError::NoHealthyCacheNodes);
            }
            let current_m = if pass == 0 {
                initial_m
            } else {
                self.total_load.0.load(Ordering::Acquire).max(1)
            };
            let cap = self.factor.load_cap(current_m, effective_healthy)?;

            seen.clear();
            let mut distinct_seen: usize = 0;
            let mut eligible_alive: usize = 0;
            let mut step: usize = 0;
            let mut least_loaded: Option<(usize, u64, usize)> = None;

            while step < table_len && distinct_seen < node_count {
                let pos = idx0
                    .checked_add(step)
                    .and_then(|s| s.checked_rem(table_len))
                    .ok_or(CacheError::Overflow {
                        what: "maglev probe offset",
                    })?;
                let node_idx = usize::from(*self.table.get(pos).ok_or(CacheError::Overflow {
                    what: "maglev table slot",
                })?);
                step = step.checked_add(1).ok_or(CacheError::Overflow {
                    what: "maglev probe step",
                })?;

                if !seen.mark(node_idx) {
                    continue;
                }
                let rank = distinct_seen;
                distinct_seen = distinct_seen.checked_add(1).ok_or(CacheError::Overflow {
                    what: "distinct node count",
                })?;

                let slot = self.nodes.get(node_idx).ok_or(CacheError::Overflow {
                    what: "maglev node index",
                })?;
                if !slot.alive.load(Ordering::Acquire) || excluded.contains(&slot.node_id) {
                    continue;
                }
                eligible_alive = eligible_alive.checked_add(1).ok_or(CacheError::Overflow {
                    what: "eligible alive count",
                })?;

                let claimed =
                    slot.active_load
                        .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                            if cur < cap { cur.checked_add(1) } else { None }
                        });
                if claimed.is_ok() {
                    rollback.disarm();
                    return Ok(BoundedLease {
                        ring: self,
                        node_idx,
                        node_id: slot.node_id,
                        role: rank_to_role(rank),
                    });
                }

                let cur_load = slot.active_load.load(Ordering::Acquire);
                let replace_best = match least_loaded {
                    None => true,
                    Some((_, best_load, _)) => cur_load < best_load,
                };
                if replace_best {
                    least_loaded = Some((node_idx, cur_load, rank));
                }
            }

            if eligible_alive == 0 {
                return Err(CacheError::NoHealthyCacheNodes);
            }

            // Final bounded pass under extreme CAS contention: assign to the least-loaded alive
            // host seen in deterministic Maglev order so we never spin past the loop budget.
            if pass.checked_add(1) == Some(max_passes)
                && let Some((best_idx, _, rank)) = least_loaded
                && let Some(slot) = self.nodes.get(best_idx)
                && slot.alive.load(Ordering::Acquire)
            {
                slot.active_load.fetch_add(1, Ordering::AcqRel);
                rollback.disarm();
                return Ok(BoundedLease {
                    ring: self,
                    node_idx: best_idx,
                    node_id: slot.node_id,
                    role: rank_to_role(rank),
                });
            }
        }

        Err(CacheError::NoHealthyCacheNodes)
    }
}

#[inline]
const fn rank_to_role(rank: usize) -> RouteRole {
    match rank {
        0 => RouteRole::Primary,
        1 => RouteRole::Secondary,
        other => RouteRole::Spill { rank: other },
    }
}

/// Decrements `total_load` on error return if no node slot was claimed.
struct TotalLoadRollback<'a> {
    counter: &'a AtomicU64,
    armed: bool,
}

impl TotalLoadRollback<'_> {
    #[inline]
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TotalLoadRollback<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.counter.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

/// Stack-inline bitset for `<= 256` nodes, falling back to a heap `Vec<u64>` for larger cells.
enum SeenNodes {
    Inline([u64; INLINE_SEEN_WORDS]),
    Heap(Vec<u64>),
}

impl SeenNodes {
    fn new(node_count: usize) -> Self {
        let words = node_count.div_ceil(64);
        if words <= INLINE_SEEN_WORDS {
            Self::Inline([0u64; INLINE_SEEN_WORDS])
        } else {
            Self::Heap(vec![0u64; words])
        }
    }

    fn clear(&mut self) {
        match self {
            Self::Inline(arr) => arr.fill(0),
            Self::Heap(vec) => vec.fill(0),
        }
    }

    /// Marks `idx` seen; returns `true` if `idx` was not previously marked.
    fn mark(&mut self, idx: usize) -> bool {
        let word_idx = idx >> 6;
        let bit = 1u64 << (idx & 63);
        let slice: &mut [u64] = match self {
            Self::Inline(arr) => arr.as_mut_slice(),
            Self::Heap(vec) => vec.as_mut_slice(),
        };
        let Some(word) = slice.get_mut(word_idx) else {
            return false;
        };
        if (*word & bit) != 0 {
            return false;
        }
        *word |= bit;
        true
    }
}

/// RAII active-load lease acquired from [`MaglevRing::acquire_bounded`]; decrements the node and
/// ring load counters automatically on drop.
pub struct BoundedLease<'a> {
    ring: &'a MaglevRing,
    node_idx: usize,
    node_id: NodeId,
    role: RouteRole,
}

impl BoundedLease<'_> {
    #[must_use]
    pub const fn node_idx(&self) -> usize {
        self.node_idx
    }

    #[must_use]
    pub const fn node_id(&self) -> NodeId {
        self.node_id
    }

    #[must_use]
    pub const fn role(&self) -> RouteRole {
        self.role
    }
}

impl Drop for BoundedLease<'_> {
    fn drop(&mut self) {
        if let Some(slot) = self.ring.nodes.get(self.node_idx) {
            slot.active_load.fetch_sub(1, Ordering::AcqRel);
        }
        self.ring.total_load.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Atomically swappable Maglev membership view.
///
/// Rebuilding a ring on membership changes executes completely outside the view lock, and the swap
/// replaces the active `Arc<MaglevRing>` in a single pointer write paired with a monotonic epoch
/// increment so in-flight lookups never observe a torn view or fail with transient errors.
pub struct MaglevView {
    epoch: AtomicU64,
    table_size: usize,
    factor: BoundedLoadFactor,
    current: RwLock<Arc<MaglevRing>>,
}

impl MaglevView {
    /// Creates a new membership view at epoch `1` with [`MAGLEV_TABLE_SIZE`] and `1.25x` bounded
    /// load.
    ///
    /// # Errors
    /// Propagates [`MaglevRing::new`] validation errors.
    pub fn new(nodes: &[NodeId]) -> Result<Self, CacheError> {
        Self::with_table_size_and_factor(nodes, MAGLEV_TABLE_SIZE, BoundedLoadFactor::default())
    }

    /// Creates a new membership view with explicit prime `table_size` and [`BoundedLoadFactor`].
    ///
    /// # Errors
    /// Propagates [`MaglevRing::with_table_size_and_factor`] validation errors.
    pub fn with_table_size_and_factor(
        nodes: &[NodeId],
        table_size: usize,
        factor: BoundedLoadFactor,
    ) -> Result<Self, CacheError> {
        let ring = MaglevRing::with_table_size_and_factor(nodes, table_size, factor)?;
        Ok(Self {
            epoch: AtomicU64::new(1),
            table_size,
            factor,
            current: RwLock::new(Arc::new(ring)),
        })
    }

    /// Current monotonic membership view epoch.
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    /// Builds a fresh [`MaglevRing`] off-lock and swaps it in atomically, returning the new epoch.
    ///
    /// # Errors
    /// Propagates ring construction validation errors or [`CacheError::LockPoisoned`].
    pub fn update(&self, nodes: &[NodeId]) -> Result<u64, CacheError> {
        let next_ring = Arc::new(MaglevRing::with_table_size_and_factor(
            nodes,
            self.table_size,
            self.factor,
        )?);
        let mut guard = self.current.write().map_err(|_| CacheError::LockPoisoned {
            what: "maglev view write",
        })?;
        *guard = next_ring;
        let prev = self.epoch.fetch_add(1, Ordering::AcqRel);
        let next_epoch = prev.checked_add(1).ok_or(CacheError::Overflow {
            what: "maglev view epoch",
        })?;
        drop(guard);
        Ok(next_epoch)
    }

    /// Returns a cloned snapshot of the active [`MaglevRing`].
    ///
    /// # Errors
    /// [`CacheError::LockPoisoned`] if the internal lock is poisoned.
    pub fn snapshot(&self) -> Result<Arc<MaglevRing>, CacheError> {
        let guard = self.current.read().map_err(|_| CacheError::LockPoisoned {
            what: "maglev view read",
        })?;
        Ok(Arc::clone(&guard))
    }

    /// Routes `key` against the current ring without cloning the ring's `Arc`.
    ///
    /// # Errors
    /// [`CacheError::LockPoisoned`] if the internal lock is poisoned.
    pub fn route_pair(&self, key: CacheBlockKey) -> Result<Option<(NodeId, NodeId)>, CacheError> {
        let guard = self.current.read().map_err(|_| CacheError::LockPoisoned {
            what: "maglev view read",
        })?;
        Ok(guard.route_pair(key))
    }

    /// Creates a lock-free-steady-state [`MaglevHandle`] pinned to this view.
    ///
    /// # Errors
    /// [`CacheError::LockPoisoned`] if the internal lock is poisoned.
    pub fn handle(self: &Arc<Self>) -> Result<MaglevHandle, CacheError> {
        let epoch = self.epoch();
        let ring = self.snapshot()?;
        Ok(MaglevHandle {
            view: Arc::clone(self),
            cached_epoch: epoch,
            cached_ring: ring,
        })
    }
}

/// Per-worker handle over a [`MaglevView`] that serves steady-state lookups with one `Acquire`
/// epoch load, zero locks, and zero `Arc` clones, refreshing only when membership swaps.
pub struct MaglevHandle {
    view: Arc<MaglevView>,
    cached_epoch: u64,
    cached_ring: Arc<MaglevRing>,
}

impl MaglevHandle {
    /// Returns a borrowed reference to the up-to-date [`MaglevRing`], refreshing only if the
    /// view epoch has advanced.
    ///
    /// # Errors
    /// [`CacheError::LockPoisoned`] if the underlying view lock is poisoned during refresh.
    pub fn ring(&mut self) -> Result<&MaglevRing, CacheError> {
        let latest = self.view.epoch();
        if latest != self.cached_epoch {
            self.cached_ring = self.view.snapshot()?;
            self.cached_epoch = latest;
        }
        Ok(&self.cached_ring)
    }

    /// O(1) deterministic primary/secondary lookup using the handle's cached ring.
    ///
    /// # Errors
    /// [`CacheError::LockPoisoned`] if refreshing on a view swap encounters a poisoned lock.
    pub fn route_pair(
        &mut self,
        key: CacheBlockKey,
    ) -> Result<Option<(NodeId, NodeId)>, CacheError> {
        Ok(self.ring()?.route_pair(key))
    }

    #[must_use]
    pub const fn cached_epoch(&self) -> u64 {
        self.cached_epoch
    }
}
