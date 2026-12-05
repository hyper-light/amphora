//! Local Reconstruction Codes (Huang, Simitci, Xu, Ogus, Calder, Gopalan, Li and Yekhanin, "Erasure
//! Coding in Windows Azure Storage", USENIX ATC 2012).
//!
//! A stripe is `k` data shards in `l` local groups, one XOR parity per group, then `r` global
//! parities. Shard order: data `0..k` (group `g` holds `g·k/l..(g+1)·k/l`), local parities `k..k+l`,
//! global parities `k+l..k+l+r`. Global parity `i` is `Σ_j c_j^(i+1) · d_j`.
//!
//! The coefficients make the code maximally recoverable: it rebuilds every loss pattern that any
//! code of this layout can (Huang et al.'s maximally recoverable property). With local parities all ones, the
//! determinants of the decoding systems of `LRC(12,2,2)` (2 data lost in each group; 2 in one and 1
//! in the other) are nonzero exactly when the `c_j` are distinct and nonzero and no sum of two
//! coefficients of one group equals a coefficient or a sum of two coefficients of the other. Group 0
//! takes `c_j = j + 1` (low nibble only) and group 1 `c_j = (j + 1) << 4` (distinct high nibbles,
//! low nibble zero), so every sum within group 0 has a zero high nibble and every coefficient and
//! sum within group 1 a nonzero one. The exhaustive tests check the outcome on every pattern.

use crate::gf256::{self, Coefficients, linear_combine};
use crate::integrity::ShardDigests;
use crate::matrix::Matrix;
use crate::{ErasureError, ShardMask, check_mask, split_shards, stripe_length};

/// The stripe layouts Amphora writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LrcProfile {
    /// 12 data shards in 2 groups of 6, 2 local and 2 global parities: 16 shards, 1.33x.
    Lrc12_2_2,
    /// 4 data shards in 2 groups of 2, 2 local and 1 global parity: 7 shards, 1.75x.
    Lrc4_2_1,
}

impl LrcProfile {
    /// Most storage-efficient first.
    const BY_EFFICIENCY: [Self; 2] = [Self::Lrc12_2_2, Self::Lrc4_2_1];

    #[must_use]
    pub const fn data_shards(self) -> usize {
        match self {
            Self::Lrc12_2_2 => 12,
            Self::Lrc4_2_1 => 4,
        }
    }

    #[must_use]
    pub const fn local_groups(self) -> usize {
        match self {
            Self::Lrc12_2_2 | Self::Lrc4_2_1 => 2,
        }
    }

    #[must_use]
    pub const fn global_parities(self) -> usize {
        match self {
            Self::Lrc12_2_2 => 2,
            Self::Lrc4_2_1 => 1,
        }
    }

    #[must_use]
    pub const fn group_size(self) -> usize {
        match self {
            Self::Lrc12_2_2 => 6,
            Self::Lrc4_2_1 => 2,
        }
    }

    #[must_use]
    pub const fn total_shards(self) -> usize {
        match self {
            Self::Lrc12_2_2 => 16,
            Self::Lrc4_2_1 => 7,
        }
    }

    #[must_use]
    pub const fn parity_shards(self) -> usize {
        match self {
            Self::Lrc12_2_2 => 4,
            Self::Lrc4_2_1 => 3,
        }
    }

    /// The most storage-efficient stripe whose shards each get a host of their own among `hosts`
    /// fault-disjoint hosts, so a host failure costs a stripe at most one shard; fewer hosts than the
    /// smallest stripe's shards is refused, and such a cluster replicates instead.
    pub fn for_host_count(hosts: usize) -> Result<Self, ErasureError> {
        Self::BY_EFFICIENCY
            .into_iter()
            .find(|profile| profile.total_shards() <= hosts)
            .ok_or(ErasureError::InsufficientHosts {
                hosts,
                needed: Self::Lrc4_2_1.total_shards(),
            })
    }

    /// The group of data shard `data`.
    fn group(self, data: usize) -> usize {
        data.checked_div(self.group_size()).unwrap_or(0)
    }

    /// Global coefficient `c_j` of data shard `data` (module docs).
    fn global_coefficient(self, data: usize) -> u8 {
        let position = data.checked_rem(self.group_size()).unwrap_or(0);
        let base = u8::try_from(position.saturating_add(1)).unwrap_or(0);
        match self.group(data) {
            0 => base,
            _ => base.wrapping_shl(4),
        }
    }

    /// The coefficient of data shard `data` in parity `parity` (0-based among the parities).
    fn coefficient(self, parity: usize, data: usize) -> u8 {
        let locals = self.local_groups();
        if parity < locals {
            u8::from(self.group(data) == parity)
        } else {
            let power = parity.saturating_sub(locals).saturating_add(1);
            gf256::pow(self.global_coefficient(data), power)
        }
    }
}

/// An LRC codec of one profile.
#[derive(Clone, Debug)]
pub struct Lrc {
    profile: LrcProfile,
    /// The parity rows of the generator: `parity × data`.
    generator: Matrix,
    encoder: Coefficients,
}

/// What a reconstruction reads and how it rebuilds the lost shards.
#[derive(Clone, Debug)]
pub struct RepairPlan {
    lost: ShardMask,
    reads: ShardMask,
    /// Lost data rebuilt from the chosen parities and the surviving data they cover.
    data: Option<Step>,
    /// Lost parities recomputed from the (now complete) data.
    parity: Option<Step>,
}

#[derive(Clone, Debug)]
struct Step {
    outputs: ShardMask,
    inputs: ShardMask,
    coefficients: Coefficients,
}

impl RepairPlan {
    #[must_use]
    pub fn lost(&self) -> ShardMask {
        self.lost
    }

    /// The surviving shards whose bytes the reconstruction reads.
    #[must_use]
    pub fn reads(&self) -> ShardMask {
        self.reads
    }
}

/// What [`Lrc::heal_shard`] found and did.
#[derive(Clone, Debug)]
pub struct Healing {
    /// The shards found damaged and rebuilt (empty when the shard was sound).
    pub rebuilt: ShardMask,
    /// The peer shards read to rebuild them.
    pub reads: ShardMask,
}

impl Lrc {
    #[must_use]
    pub fn new(profile: LrcProfile) -> Self {
        let parities = profile.parity_shards();
        let data = profile.data_shards();
        let generator = Matrix::from_fn(parities, data, |parity, column| {
            profile.coefficient(parity, column)
        });
        let encoder = Coefficients::from_fn(parities, data, |parity, column| {
            generator.get(parity, column)
        });
        Self {
            profile,
            generator,
            encoder,
        }
    }

    #[must_use]
    pub fn profile(&self) -> LrcProfile {
        self.profile
    }

    /// Computes every parity shard from the data shards.
    pub fn encode(&self, shards: &mut [&mut [u8]]) -> Result<(), ErasureError> {
        let profile = self.profile;
        stripe_length(shards, profile.total_shards())?;
        let parity = ShardMask::from_indices(profile.data_shards()..profile.total_shards())?;
        let data = ShardMask::from_indices(0..profile.data_shards())?;
        let (mut outputs, inputs) = split_shards(shards, parity, data);
        linear_combine(&mut outputs, &inputs, &self.encoder)
    }

    /// The reconstruction of `lost` that reads the fewest surviving shards: a single lost data
    /// shard or local parity is rebuilt from the other members of its local group.
    pub fn plan(&self, lost: ShardMask) -> Result<RepairPlan, ErasureError> {
        let profile = self.profile;
        let total = profile.total_shards();
        let data_count = profile.data_shards();
        check_mask(lost, total)?;
        if lost.count() > profile.parity_shards() {
            return Err(ErasureError::InsufficientShards {
                lost: lost.count(),
                tolerable: profile.parity_shards(),
            });
        }
        let lost_data: Vec<usize> = lost.iter().filter(|&shard| shard < data_count).collect();
        let lost_parity: Vec<usize> = lost.iter().filter(|&shard| shard >= data_count).collect();

        let mut reads = ShardMask::EMPTY;
        let data = if lost_data.is_empty() {
            None
        } else {
            let step = self.data_step(lost, &lost_data)?;
            reads = reads.union(step.inputs);
            Some(step)
        };
        let parity = if lost_parity.is_empty() {
            None
        } else {
            let step = self.parity_step(&lost_parity)?;
            let read_data =
                ShardMask::from_indices(step.inputs.iter().filter(|&shard| !lost.contains(shard)))?;
            reads = reads.union(read_data);
            Some(step)
        };
        Ok(RepairPlan {
            lost,
            reads,
            data,
            parity,
        })
    }

    /// Rebuilds the `lost` shards in place from the others; returns the plan it followed. The
    /// bytes of shards outside the plan's reads are never looked at.
    pub fn reconstruct(
        &self,
        shards: &mut [&mut [u8]],
        lost: ShardMask,
    ) -> Result<RepairPlan, ErasureError> {
        stripe_length(shards, self.profile.total_shards())?;
        let plan = self.plan(lost)?;
        self.reconstruct_with(shards, &plan)?;
        Ok(plan)
    }

    /// Rebuilds `plan`'s lost shards in place: `plan` is one this codec made, and `shards` a
    /// stripe its callers have checked.
    fn reconstruct_with(
        &self,
        shards: &mut [&mut [u8]],
        plan: &RepairPlan,
    ) -> Result<(), ErasureError> {
        for step in [&plan.data, &plan.parity].into_iter().flatten() {
            let (mut outputs, inputs) = split_shards(shards, step.outputs, step.inputs);
            linear_combine(&mut outputs, &inputs, &step.coefficients)?;
        }
        Ok(())
    }

    /// Reads shard `shard` as a reader would: checks it against its digest and, when damaged,
    /// rebuilds it from peers that are themselves checked first, widening the rebuild to any peer
    /// found damaged too, at most once per shard of the stripe. Digests of a stripe of another
    /// shard count are refused before any shard is judged by them.
    pub fn heal_shard(
        &self,
        shards: &mut [&mut [u8]],
        shard: usize,
        digests: &ShardDigests,
    ) -> Result<Healing, ErasureError> {
        let total = self.profile.total_shards();
        stripe_length(shards, total)?;
        if digests.len() != total {
            return Err(ErasureError::WrongShardCount {
                expected: total,
                actual: digests.len(),
            });
        }
        let wanted = shards
            .get(shard)
            .ok_or(ErasureError::ShardIndexOutOfRange {
                index: shard,
                shards: total,
            })?;
        match digests.verify(shard, wanted) {
            Ok(()) => {
                return Ok(Healing {
                    rebuilt: ShardMask::EMPTY,
                    reads: ShardMask::EMPTY,
                });
            }
            Err(ErasureError::CorruptedShard { .. }) => {}
            Err(other) => return Err(other),
        }
        let mut lost = ShardMask::EMPTY.with(shard)?;
        for _ in 0..total {
            let plan = self.plan(lost)?;
            let mut damaged = ShardMask::EMPTY;
            for peer in plan.reads().iter() {
                let bytes = shards.get(peer).ok_or(ErasureError::ShardIndexOutOfRange {
                    index: peer,
                    shards: total,
                })?;
                match digests.verify(peer, bytes) {
                    Ok(()) => {}
                    Err(ErasureError::CorruptedShard { .. }) => damaged = damaged.with(peer)?,
                    Err(other) => return Err(other),
                }
            }
            if !damaged.is_empty() {
                lost = lost.union(damaged);
                continue;
            }
            self.reconstruct_with(shards, &plan)?;
            for rebuilt in lost.iter() {
                let bytes = shards
                    .get(rebuilt)
                    .ok_or(ErasureError::ShardIndexOutOfRange {
                        index: rebuilt,
                        shards: total,
                    })?;
                digests.verify(rebuilt, bytes)?;
            }
            return Ok(Healing {
                rebuilt: lost,
                reads: plan.reads(),
            });
        }
        Err(ErasureError::UnrecoverablePattern { lost })
    }

    /// Lost data rebuilt from `|lost_data|` surviving parities: of the choices whose system is
    /// solvable, the one reading the fewest shards.
    fn data_step(&self, lost: ShardMask, lost_data: &[usize]) -> Result<Step, ErasureError> {
        let profile = self.profile;
        let data_count = profile.data_shards();
        let parities = profile.parity_shards();
        let surviving_parities: Vec<usize> = (0..parities)
            .filter(|&parity| !lost.contains(data_count.saturating_add(parity)))
            .collect();
        let unknowns = lost_data.len();
        let mut best: Option<(usize, Vec<usize>, Matrix, ShardMask)> = None;
        for choice in subsets(&surviving_parities, unknowns) {
            let system = Matrix::from_fn(unknowns, unknowns, |row, col| {
                let parity = choice.get(row).copied().unwrap_or(usize::MAX);
                let data = lost_data.get(col).copied().unwrap_or(usize::MAX);
                self.generator.get(parity, data)
            });
            let Some(inverse) = system.inverse() else {
                continue;
            };
            let mut inputs = ShardMask::EMPTY;
            for &parity in &choice {
                inputs = inputs.with(data_count.saturating_add(parity))?;
                for data in (0..data_count)
                    .filter(|&data| !lost.contains(data) && self.generator.get(parity, data) != 0)
                {
                    inputs = inputs.with(data)?;
                }
            }
            let cost = inputs.count();
            if best
                .as_ref()
                .is_none_or(|(best_cost, ..)| cost < *best_cost)
            {
                best = Some((cost, choice, inverse, inputs));
            }
        }
        let (_, choice, inverse, inputs) =
            best.ok_or(ErasureError::UnrecoverablePattern { lost })?;
        // lost_i = Σ_r inv[i][r] · (parity_r + Σ_{j surviving} G[r][j] · d_j), inputs ascending.
        let input_list: Vec<usize> = inputs.iter().collect();
        let coefficients = Coefficients::from_fn(unknowns, input_list.len(), |row, column| {
            let shard = input_list.get(column).copied().unwrap_or(usize::MAX);
            choice.iter().enumerate().fold(0, |sum, (r, &parity)| {
                let weight = if shard >= data_count {
                    u8::from(shard == data_count.saturating_add(parity))
                } else {
                    self.generator.get(parity, shard)
                };
                sum ^ gf256::mul(inverse.get(row, r), weight)
            })
        });
        Ok(Step {
            outputs: ShardMask::from_indices(lost_data.iter().copied())?,
            inputs,
            coefficients,
        })
    }

    /// Lost parities recomputed from the data shards each covers.
    fn parity_step(&self, lost_parity: &[usize]) -> Result<Step, ErasureError> {
        let data_count = self.profile.data_shards();
        let rows: Vec<usize> = lost_parity
            .iter()
            .map(|&shard| shard.saturating_sub(data_count))
            .collect();
        let inputs = ShardMask::from_indices((0..data_count).filter(|&data| {
            rows.iter()
                .any(|&parity| self.generator.get(parity, data) != 0)
        }))?;
        let input_list: Vec<usize> = inputs.iter().collect();
        let coefficients = Coefficients::from_fn(rows.len(), input_list.len(), |row, column| {
            let parity = rows.get(row).copied().unwrap_or(usize::MAX);
            let data = input_list.get(column).copied().unwrap_or(usize::MAX);
            self.generator.get(parity, data)
        });
        Ok(Step {
            outputs: ShardMask::from_indices(lost_parity.iter().copied())?,
            inputs,
            coefficients,
        })
    }
}

/// Every `size`-element subset of `items`, in lexicographic order of positions.
fn subsets(items: &[usize], size: usize) -> Vec<Vec<usize>> {
    let count = items.len();
    let Ok(width) = u32::try_from(count) else {
        return Vec::new();
    };
    let Some(limit) = 1usize.checked_shl(width) else {
        return Vec::new();
    };
    (0..limit)
        .filter(|mask| usize::try_from(mask.count_ones()).is_ok_and(|ones| ones == size))
        .map(|mask| {
            items
                .iter()
                .enumerate()
                .filter(|&(position, _)| {
                    u32::try_from(position)
                        .ok()
                        .and_then(|shift| 1usize.checked_shl(shift))
                        .is_some_and(|bit| mask & bit != 0)
                })
                .map(|(_, &item)| item)
                .collect()
        })
        .collect()
}
