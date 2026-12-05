//! Clay codes (Vajha, Ramkumar, Puranik, Kini, Lobo, Sasidharan, Kumar, Barros, Sharma, Krishnan and
//! Kumar, "Clay Codes: Moulding MDS Codes to Yield an MSR Code", USENIX FAST 2018).
//!
//! With `n = k + m` shards and every other shard a repair helper (`d = n - 1`), `q = d - k + 1 = m`.
//! Shards sit on a `q × t` grid (`t = ceil(n/q)`), node `(x, y)` at grid index `y·q + x`; when `q`
//! does not divide `n`, the `ν = q·t - n` grid nodes after the data are shortened: data fixed at
//! zero that nobody stores. Each shard is `α = q^t` sub-chunks, sub-chunk `z` read as the digits
//! `(z_0, .., z_{t-1})` base `q`. In every layer `z`, the uncoupled symbols `U` form a codeword of a
//! `[q·t, q·t - m]` MDS code; the stored, coupled symbols `C` pair vertex `(x, y, z)` with
//! `(z_y, y, z with z_y := x)` whenever `z_y ≠ x`:
//!
//! `C(p) = U(p) + γ·U(p*)`, `C(p*) = U(p*) + γ·U(p)`,
//!
//! so any two of a pair's four symbols give the other two (`γ ∉ {0, 1}`), and a vertex with
//! `z_y = x` keeps `C = U`. Decoding takes layers in increasing order of how many lost nodes are
//! unpaired in them, so a lost partner's `U` is always from a layer already decoded; encoding
//! is decoding the parity nodes. Repairing node `(x0, y0)` reads only the layers with `z_{y0} = x0`:
//! `1/q` of every helper, `(n - 1)/q` shards in all, 3.25 for `Clay(14,10)`.
//!
//! The base code's parity check is `H[r][g] = a_g^r` with `a_g = 2^g`: any `m` of its columns form
//! a Vandermonde matrix of distinct points, so it is MDS (MacWilliams and Sloane, "The Theory of
//! Error-Correcting Codes", ch. 10).

use crate::gf256::{self, Coefficients, MulTable, linear_combine, mul_add_slice};
use crate::matrix::Matrix;
use crate::{ErasureError, ShardMask, check_mask, reserved, scratch, stripe_length};

/// The coupling coefficient: the pair transform `[[1, γ], [γ, 1]]` and its 2×2 minors are nonzero
/// exactly when `γ ∉ {0, 1}` in characteristic 2 (Vajha et al.); 2 is the smallest such element.
const GAMMA: u8 = 2;

/// Distinct powers of 2: the base code's evaluation points are `2^g` for grid nodes `g` below it.
const GROUP_ORDER: usize = 255;

/// Coefficient tables of the pair transform.
#[derive(Clone, Debug)]
struct PairTables {
    gamma: MulTable,
    /// `1/(1+γ²)`: `U(p)` from `C(p)` when the partner's `C` is known too.
    own: MulTable,
    /// `γ/(1+γ²)`: the partner's `C` in the same.
    partner: MulTable,
    /// `1+γ²`: `C(p)` from `U(p)` when the partner's `C` is known.
    coupled: MulTable,
    /// `γ^-1` and `γ^-1 + γ`: a repaired node's `C` in a layer no helper sent.
    inverse_gamma: MulTable,
    inverse_gamma_plus_gamma: MulTable,
}

/// What a layer step of a decode reads: the stored shards by grid node (`None` for lost and
/// shortened nodes), each lost node's slot, and the lost nodes' `U` decoded so far.
#[derive(Clone, Copy)]
struct DecodeState<'a> {
    coupled: &'a [Option<&'a [u8]>],
    erased_slot: &'a [Option<usize>],
    uncoupled_erased: &'a [Vec<u8>],
}

/// A Clay code with every surviving shard a repair helper.
#[derive(Clone, Debug)]
pub struct Clay {
    data_shards: usize,
    parity_shards: usize,
    /// Grid nodes `q·t`, shortened ones included.
    nodes: usize,
    virtual_nodes: usize,
    alpha: usize,
    /// `q^y` for each grid column `y`.
    powers: Vec<usize>,
    /// The base code's parity check, `m × nodes`.
    parity_check: Matrix,
    pair: PairTables,
}

/// Sub-chunk `index` of `bytes`, sub-chunks being `sub` bytes.
fn sub_chunk(bytes: &[u8], index: usize, sub: usize) -> Result<&[u8], ErasureError> {
    let range = index
        .checked_mul(sub)
        .and_then(|start| Some(start..start.checked_add(sub)?));
    let actual = bytes.len();
    range
        .and_then(|range| bytes.get(range))
        .ok_or(ErasureError::InvalidShardLength {
            expected: index.saturating_add(1).saturating_mul(sub),
            actual,
        })
}

fn sub_chunk_mut(bytes: &mut [u8], index: usize, sub: usize) -> Result<&mut [u8], ErasureError> {
    let range = index
        .checked_mul(sub)
        .and_then(|start| Some(start..start.checked_add(sub)?));
    let actual = bytes.len();
    range
        .and_then(|range| bytes.get_mut(range))
        .ok_or(ErasureError::InvalidShardLength {
            expected: index.saturating_add(1).saturating_mul(sub),
            actual,
        })
}

fn copy(dst: &mut [u8], src: &[u8]) {
    for (dst, &src) in dst.iter_mut().zip(src) {
        *dst = src;
    }
}

impl Clay {
    /// The Clay code with `data_shards` data and `parity_shards` parity shards.
    pub fn new(data_shards: usize, parity_shards: usize) -> Result<Self, ErasureError> {
        let invalid = ErasureError::InvalidGeometry {
            data_shards,
            parity_shards,
        };
        if data_shards == 0 || parity_shards == 0 {
            return Err(invalid);
        }
        let total = data_shards.checked_add(parity_shards).ok_or(invalid)?;
        if total > ShardMask::CAPACITY {
            return Err(invalid);
        }
        let q = parity_shards;
        let columns = total.div_ceil(q);
        let nodes = q.checked_mul(columns).ok_or(invalid)?;
        if nodes > GROUP_ORDER {
            return Err(invalid);
        }
        let virtual_nodes = nodes.checked_sub(total).ok_or(invalid)?;
        let alpha = q
            .checked_pow(u32::try_from(columns).map_err(|_| invalid)?)
            .ok_or(invalid)?;
        let powers = (0..columns)
            .map(|y| {
                u32::try_from(y)
                    .ok()
                    .and_then(|y| q.checked_pow(y))
                    .ok_or(invalid)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let parity_check =
            Matrix::from_fn(q, nodes, |row, node| gf256::pow(gf256::pow(2, node), row));
        let gamma_squared = gf256::mul(GAMMA, GAMMA);
        let one_plus = 1 ^ gamma_squared;
        let inverse_one_plus = gf256::inv(one_plus).ok_or(invalid)?;
        let inverse_gamma = gf256::inv(GAMMA).ok_or(invalid)?;
        let pair = PairTables {
            gamma: MulTable::new(GAMMA),
            own: MulTable::new(inverse_one_plus),
            partner: MulTable::new(gf256::mul(GAMMA, inverse_one_plus)),
            coupled: MulTable::new(one_plus),
            inverse_gamma: MulTable::new(inverse_gamma),
            inverse_gamma_plus_gamma: MulTable::new(inverse_gamma ^ GAMMA),
        };
        Ok(Self {
            data_shards,
            parity_shards,
            nodes,
            virtual_nodes,
            alpha,
            powers,
            parity_check,
            pair,
        })
    }

    #[must_use]
    pub fn data_shards(&self) -> usize {
        self.data_shards
    }

    #[must_use]
    pub fn parity_shards(&self) -> usize {
        self.parity_shards
    }

    #[must_use]
    pub fn total_shards(&self) -> usize {
        self.data_shards.saturating_add(self.parity_shards)
    }

    /// Sub-chunks per shard: a shard's length is a multiple of it.
    #[must_use]
    pub fn sub_packetization(&self) -> usize {
        self.alpha
    }

    fn geometry_error(&self) -> ErasureError {
        ErasureError::InvalidGeometry {
            data_shards: self.data_shards,
            parity_shards: self.parity_shards,
        }
    }

    /// The grid node of shard `shard`: data first, then the shortened nodes, then the parities.
    fn grid_node(&self, shard: usize) -> Result<usize, ErasureError> {
        let total = self.total_shards();
        if shard >= total {
            return Err(ErasureError::ShardIndexOutOfRange {
                index: shard,
                shards: total,
            });
        }
        if shard < self.data_shards {
            Ok(shard)
        } else {
            shard
                .checked_add(self.virtual_nodes)
                .ok_or(self.geometry_error())
        }
    }

    /// `(x, y)` of grid node `node`.
    fn position(&self, node: usize) -> Result<(usize, usize), ErasureError> {
        let q = self.parity_shards;
        node.checked_rem(q)
            .zip(node.checked_div(q))
            .ok_or(self.geometry_error())
    }

    fn node(&self, x: usize, y: usize) -> Result<usize, ErasureError> {
        y.checked_mul(self.parity_shards)
            .and_then(|start| start.checked_add(x))
            .ok_or(self.geometry_error())
    }

    /// Digit `y` of layer `z`.
    fn digit(&self, z: usize, y: usize) -> Result<usize, ErasureError> {
        self.powers
            .get(y)
            .and_then(|&power| z.checked_div(power))
            .and_then(|high| high.checked_rem(self.parity_shards))
            .ok_or(self.geometry_error())
    }

    /// Layer `z` with digit `y` set to `x`: where the partner of `(x, y, z)` lives.
    fn partner_layer(&self, z: usize, y: usize, x: usize) -> Result<usize, ErasureError> {
        let power = self.powers.get(y).copied().ok_or(self.geometry_error())?;
        let digit = self.digit(z, y)?;
        digit
            .checked_mul(power)
            .and_then(|old| z.checked_sub(old))
            .and_then(|cleared| x.checked_mul(power)?.checked_add(cleared))
            .ok_or(self.geometry_error())
    }

    /// Bytes per sub-chunk of a shard of `length` bytes; a length that is not a whole number of
    /// sub-chunks is refused naming the multiple of α above it, or the one below when none above
    /// fits in a `usize`.
    fn sub_chunk_bytes(&self, length: usize) -> Result<usize, ErasureError> {
        let remainder = length
            .checked_rem(self.alpha)
            .ok_or(self.geometry_error())?;
        if remainder == 0 {
            return length.checked_div(self.alpha).ok_or(self.geometry_error());
        }
        let expected = length
            .checked_next_multiple_of(self.alpha)
            .or_else(|| length.checked_sub(remainder))
            .ok_or(self.geometry_error())?;
        Err(ErasureError::InvalidShardLength {
            expected,
            actual: length,
        })
    }

    /// Computes the parity shards from the data shards; every shard's length is a multiple of
    /// [`Clay::sub_packetization`].
    pub fn encode(&self, shards: &mut [&mut [u8]]) -> Result<(), ErasureError> {
        let parity = ShardMask::from_indices(self.data_shards..self.total_shards())?;
        self.reconstruct(shards, parity)
    }

    /// Rebuilds the `lost` shards in place from all the others.
    pub fn reconstruct(
        &self,
        shards: &mut [&mut [u8]],
        lost: ShardMask,
    ) -> Result<(), ErasureError> {
        let total = self.total_shards();
        let length = stripe_length(shards, total)?;
        check_mask(lost, total)?;
        if lost.count() > self.parity_shards {
            return Err(ErasureError::InsufficientShards {
                lost: lost.count(),
                tolerable: self.parity_shards,
            });
        }
        let sub = self.sub_chunk_bytes(length)?;
        if lost.is_empty() {
            return Ok(());
        }
        let mut coupled: Vec<Option<&[u8]>> = vec![None; self.nodes];
        let mut outputs: Vec<(usize, &mut [u8])> = Vec::with_capacity(lost.count());
        for (shard, bytes) in shards.iter_mut().enumerate() {
            let node = self.grid_node(shard)?;
            if lost.contains(shard) {
                outputs.push((node, &mut **bytes));
            } else if let Some(slot) = coupled.get_mut(node) {
                *slot = Some(&**bytes);
            }
        }
        self.decode(&coupled, lost, sub, &mut outputs)
    }

    /// The MDS solve of one layer: the `U` of `erased` nodes from the `U` of `known` nodes.
    fn mds(
        &self,
        erased: &[usize],
        known: &[usize],
        lost: ShardMask,
    ) -> Result<Coefficients, ErasureError> {
        let unknowns = erased.len();
        let column = |list: &[usize], col: usize| list.get(col).copied().unwrap_or(usize::MAX);
        let system = Matrix::from_fn(unknowns, unknowns, |row, col| {
            self.parity_check.get(row, column(erased, col))
        });
        let inverse = system
            .inverse()
            .ok_or(ErasureError::UnrecoverablePattern { lost })?;
        let known_columns = Matrix::from_fn(unknowns, known.len(), |row, col| {
            self.parity_check.get(row, column(known, col))
        });
        let solve = inverse
            .product(&known_columns)
            .ok_or(self.geometry_error())?;
        Ok(Coefficients::from_fn(unknowns, known.len(), |row, col| {
            solve.get(row, col)
        }))
    }

    /// Layer indices, those with fewer lost nodes unpaired (`z_y = x`) first, ascending within a
    /// score.
    fn layers_by_score(&self, erased: &[usize]) -> Result<Vec<usize>, ErasureError> {
        let positions = erased
            .iter()
            .map(|&node| self.position(node))
            .collect::<Result<Vec<_>, _>>()?;
        let mut scores = reserved(self.alpha)?;
        for z in 0..self.alpha {
            let mut score = 0usize;
            for &(x, y) in &positions {
                if self.digit(z, y)? == x {
                    score = score.saturating_add(1);
                }
            }
            scores.push(score);
        }
        let mut order = reserved(self.alpha)?;
        for score in 0..=erased.len() {
            order.extend(
                scores
                    .iter()
                    .enumerate()
                    .filter(|&(_, &layer_score)| layer_score == score)
                    .map(|(z, _)| z),
            );
        }
        Ok(order)
    }

    fn decode(
        &self,
        coupled: &[Option<&[u8]>],
        lost: ShardMask,
        sub: usize,
        outputs: &mut [(usize, &mut [u8])],
    ) -> Result<(), ErasureError> {
        let length = sub.checked_mul(self.alpha).ok_or(self.geometry_error())?;
        let erased: Vec<usize> = outputs.iter().map(|(node, _)| *node).collect();
        let mut erased_slot: Vec<Option<usize>> = vec![None; self.nodes];
        for (slot, &node) in erased.iter().enumerate() {
            *erased_slot.get_mut(node).ok_or(self.geometry_error())? = Some(slot);
        }
        let known: Vec<usize> = (0..self.nodes)
            .filter(|&node| erased_slot.get(node).is_some_and(Option::is_none))
            .collect();
        let mds = self.mds(&erased, &known, lost)?;
        let mut uncoupled_erased = erased
            .iter()
            .map(|_| scratch(length))
            .collect::<Result<Vec<_>, _>>()?;
        let mut layer = known
            .iter()
            .map(|_| scratch(sub))
            .collect::<Result<Vec<_>, _>>()?;
        for z in self.layers_by_score(&erased)? {
            let state = DecodeState {
                coupled,
                erased_slot: &erased_slot,
                uncoupled_erased: &uncoupled_erased,
            };
            for (buffer, &node) in layer.iter_mut().zip(&known) {
                self.uncoupled_known(node, z, sub, &state, buffer)?;
            }
            let mut targets = uncoupled_erased
                .iter_mut()
                .map(|uncoupled| sub_chunk_mut(uncoupled, z, sub))
                .collect::<Result<Vec<_>, _>>()?;
            linear_combine(&mut targets, &layer, &mds)?;
        }
        for ((node, out), own) in outputs.iter_mut().zip(&uncoupled_erased) {
            let (x, y) = self.position(*node)?;
            for z in 0..self.alpha {
                let target = sub_chunk_mut(out, z, sub)?;
                let uncoupled = sub_chunk(own, z, sub)?;
                let zy = self.digit(z, y)?;
                if zy == x {
                    copy(target, uncoupled);
                    continue;
                }
                let partner = self.node(zy, y)?;
                let partner_layer = self.partner_layer(z, y, x)?;
                match erased_slot.get(partner).copied().flatten() {
                    Some(slot) => {
                        copy(target, uncoupled);
                        let partner_uncoupled =
                            uncoupled_erased.get(slot).ok_or(self.geometry_error())?;
                        mul_add_slice(
                            target,
                            sub_chunk(partner_uncoupled, partner_layer, sub)?,
                            &self.pair.gamma,
                        )?;
                    }
                    None => {
                        target.fill(0);
                        mul_add_slice(target, uncoupled, &self.pair.coupled)?;
                        if let Some(partner_coupled) = coupled.get(partner).copied().flatten() {
                            mul_add_slice(
                                target,
                                sub_chunk(partner_coupled, partner_layer, sub)?,
                                &self.pair.gamma,
                            )?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// `U` of known node `node` in layer `z` into `buffer`.
    fn uncoupled_known(
        &self,
        node: usize,
        z: usize,
        sub: usize,
        state: &DecodeState<'_>,
        buffer: &mut [u8],
    ) -> Result<(), ErasureError> {
        let DecodeState {
            coupled,
            erased_slot,
            uncoupled_erased,
        } = *state;
        let (x, y) = self.position(node)?;
        let zy = self.digit(z, y)?;
        let own = coupled
            .get(node)
            .copied()
            .flatten()
            .map(|bytes| sub_chunk(bytes, z, sub))
            .transpose()?;
        buffer.fill(0);
        if zy == x {
            if let Some(own) = own {
                copy(buffer, own);
            }
            return Ok(());
        }
        let partner = self.node(zy, y)?;
        let partner_layer = self.partner_layer(z, y, x)?;
        match erased_slot.get(partner).copied().flatten() {
            Some(slot) => {
                if let Some(own) = own {
                    copy(buffer, own);
                }
                let partner_uncoupled = uncoupled_erased.get(slot).ok_or(self.geometry_error())?;
                mul_add_slice(
                    buffer,
                    sub_chunk(partner_uncoupled, partner_layer, sub)?,
                    &self.pair.gamma,
                )?;
            }
            None => {
                if let Some(own) = own {
                    mul_add_slice(buffer, own, &self.pair.own)?;
                }
                if let Some(partner_coupled) = coupled.get(partner).copied().flatten() {
                    mul_add_slice(
                        buffer,
                        sub_chunk(partner_coupled, partner_layer, sub)?,
                        &self.pair.partner,
                    )?;
                }
            }
        }
        Ok(())
    }

    /// The sub-chunks every helper sends to repair shard `lost`, ascending: the `α/q` layers in
    /// which the lost node is unpaired.
    pub fn repair_layers(&self, lost: usize) -> Result<Vec<usize>, ErasureError> {
        let (x, y) = self.position(self.grid_node(lost)?)?;
        let mut layers = reserved(
            self.alpha
                .checked_div(self.parity_shards)
                .ok_or(self.geometry_error())?,
        )?;
        for z in 0..self.alpha {
            if self.digit(z, y)? == x {
                layers.push(z);
            }
        }
        Ok(layers)
    }

    /// Rebuilds shard `lost` into `out` from `helpers`: every other shard in ascending order, each
    /// only its [`Clay::repair_layers`] sub-chunks, concatenated.
    pub fn repair(
        &self,
        lost: usize,
        helpers: &[&[u8]],
        out: &mut [u8],
    ) -> Result<(), ErasureError> {
        let total = self.total_shards();
        let failed = self.grid_node(lost)?;
        let helper_count = total.saturating_sub(1);
        if helpers.len() != helper_count {
            return Err(ErasureError::WrongShardCount {
                expected: helper_count,
                actual: helpers.len(),
            });
        }
        let sub = self.sub_chunk_bytes(out.len())?;
        let layers = self.repair_layers(lost)?;
        let sent_bytes = layers.len().checked_mul(sub).ok_or(self.geometry_error())?;
        if let Some(helper) = helpers.iter().find(|helper| helper.len() != sent_bytes) {
            return Err(ErasureError::InvalidShardLength {
                expected: sent_bytes,
                actual: helper.len(),
            });
        }
        let mut rank = reserved(self.alpha)?;
        rank.resize(self.alpha, None);
        for (position, &z) in layers.iter().enumerate() {
            *rank.get_mut(z).ok_or(self.geometry_error())? = Some(position);
        }
        let mut sent: Vec<Option<&[u8]>> = vec![None; self.nodes];
        for (position, &bytes) in helpers.iter().enumerate() {
            let shard = if position < lost {
                position
            } else {
                position.checked_add(1).ok_or(self.geometry_error())?
            };
            *sent
                .get_mut(self.grid_node(shard)?)
                .ok_or(self.geometry_error())? = Some(bytes);
        }
        let sent_sub_chunk = |node: usize, z: usize| -> Result<Option<&[u8]>, ErasureError> {
            match (
                sent.get(node).copied().flatten(),
                rank.get(z).copied().flatten(),
            ) {
                (Some(bytes), Some(position)) => sub_chunk(bytes, position, sub).map(Some),
                (None, _) => Ok(None),
                (Some(_), None) => Err(self.geometry_error()),
            }
        };
        let (x0, y0) = self.position(failed)?;
        let column = (0..self.parity_shards)
            .map(|x| self.node(x, y0))
            .collect::<Result<Vec<_>, _>>()?;
        let mut known = Vec::with_capacity(self.nodes);
        for node in 0..self.nodes {
            if self.position(node)?.1 != y0 {
                known.push(node);
            }
        }
        let lost_mask = ShardMask::EMPTY.with(lost)?;
        let mds = self.mds(&column, &known, lost_mask)?;
        let mut layer = known
            .iter()
            .map(|_| scratch(sub))
            .collect::<Result<Vec<_>, _>>()?;
        let mut column_uncoupled = column
            .iter()
            .map(|_| scratch(sub))
            .collect::<Result<Vec<_>, _>>()?;
        for &z in &layers {
            for (buffer, &node) in layer.iter_mut().zip(&known) {
                let (x, y) = self.position(node)?;
                let zy = self.digit(z, y)?;
                buffer.fill(0);
                let own = sent_sub_chunk(node, z)?;
                if zy == x {
                    if let Some(own) = own {
                        copy(buffer, own);
                    }
                    continue;
                }
                let partner = self.node(zy, y)?;
                let partner_layer = self.partner_layer(z, y, x)?;
                if let Some(own) = own {
                    mul_add_slice(buffer, own, &self.pair.own)?;
                }
                if let Some(partner_coupled) = sent_sub_chunk(partner, partner_layer)? {
                    mul_add_slice(buffer, partner_coupled, &self.pair.partner)?;
                }
            }
            linear_combine(&mut column_uncoupled, &layer, &mds)?;
            for (x, uncoupled) in column_uncoupled.iter().enumerate() {
                if x == x0 {
                    copy(sub_chunk_mut(out, z, sub)?, uncoupled);
                    continue;
                }
                let node = column.get(x).copied().ok_or(self.geometry_error())?;
                let target = sub_chunk_mut(out, self.partner_layer(z, y0, x)?, sub)?;
                target.fill(0);
                if let Some(coupled) = sent_sub_chunk(node, z)? {
                    mul_add_slice(target, coupled, &self.pair.inverse_gamma)?;
                }
                mul_add_slice(target, uncoupled, &self.pair.inverse_gamma_plus_gamma)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // REV-P14-4A-ERASURE P4: a shard length is refused naming the nearest whole number of
    // sub-chunks: the multiple of α above it, or the one below when none above fits in a usize.
    #[test]
    fn a_ragged_length_names_the_nearest_whole_sub_chunk_length() {
        let clay = Clay::new(10, 4).unwrap();
        assert_eq!(clay.sub_chunk_bytes(512), Ok(2));
        assert_eq!(
            clay.sub_chunk_bytes(513),
            Err(ErasureError::InvalidShardLength {
                expected: 768,
                actual: 513
            })
        );
        assert_eq!(
            clay.sub_chunk_bytes(usize::MAX),
            Err(ErasureError::InvalidShardLength {
                expected: usize::MAX - 255,
                actual: usize::MAX
            })
        );
    }
}
