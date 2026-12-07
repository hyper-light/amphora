//! Amphora: GROUP BY's groups in a flat arena-backed hash table (`docs/design/executor.md`, decision 4).
//!
//! Each group's non-aggregate values and accumulators live in contiguous flat arenas rather than
//! two per-group heap `Vec`s, indexed by a power-of-two open-addressing slot table. When `sort` is
//! given an empty `key_info` slice (no output order required), draining skips sorting entirely.

use crate::alloc::TryClone;
use crate::translate::collate::CollationSeq;
use crate::types::{compare_immutable, KeyInfo, Value, ValueRef};
use crate::vdbe::hash_table::{hash_join_key, keys_equal_distinct};
use crate::vdbe::Register;
use crate::{LimboError, Result};
use smallvec::SmallVec;
use std::cmp::Ordering;

/// Empty open-addressing hash slot sentinel.
const EMPTY_SLOT: u32 = u32::MAX;

/// Cache-line-sized initial open-addressing slot count (`64 / size_of::<HashSlot>() == 4`).
const INITIAL_SLOTS: usize = 64 / std::mem::size_of::<HashSlot>();

/// Open-addressing hash slot storing the 64-bit key hash beside the group index so probe
/// collisions reject without touching the value arena.
#[derive(Clone, Copy, Debug)]
struct HashSlot {
    hash: u64,
    group: u32,
}

/// Offset/length spans of one group inside the flat value and accumulator arenas.
#[derive(Clone, Copy, Debug)]
struct GroupSpan {
    value_start: u32,
    value_len: u32,
    acc_start: u32,
    acc_len: u32,
}

/// Bytes a group costs beyond its values and accumulators: its span header plus two open-addressing
/// hash slots at <= 50-70% load factor (eliminates the two per-group heap `Vec` allocations).
const GROUP_OVERHEAD: usize =
    std::mem::size_of::<GroupSpan>() + 2 * std::mem::size_of::<HashSlot>();

fn value_bytes(v: &Value) -> usize {
    let held = match v.as_ref() {
        ValueRef::Text(t) => t.as_str().len(),
        ValueRef::Blob(b) => b.len(),
        ValueRef::Null | ValueRef::Numeric(_) => 0,
    };
    held.saturating_add(std::mem::size_of::<Value>())
}

/// The groups of `num_values` values that are neither text nor blob and `num_accs` accumulators a
/// table of `budget` bytes holds, as `find_or_insert` charges them (`docs/design/planner.md`
/// decision 7).
pub fn groups_in_budget(num_values: usize, num_accs: usize, budget: usize) -> usize {
    let per_group = num_values
        .saturating_mul(std::mem::size_of::<Value>())
        .saturating_add(num_accs.saturating_mul(std::mem::size_of::<Register>()))
        .saturating_add(GROUP_OVERHEAD);
    budget.checked_div(per_group).unwrap_or(0)
}

fn missing(what: &str) -> LimboError {
    LimboError::InternalError(format!("group table: {what}"))
}

fn span_range(start: u32, len: u32) -> Result<std::ops::Range<usize>> {
    let start = usize::try_from(start).map_err(|_| LimboError::IntegerOverflow)?;
    let len = usize::try_from(len).map_err(|_| LimboError::IntegerOverflow)?;
    let end = start.checked_add(len).ok_or(LimboError::IntegerOverflow)?;
    Ok(start..end)
}

/// One GROUP BY's groups stored in flat contiguous value and accumulator arenas.
pub struct GroupTable {
    /// Leading values that are the group's keys.
    num_keys: usize,
    collations: Vec<CollationSeq>,
    spans: Vec<GroupSpan>,
    values_arena: Vec<Value>,
    accs_arena: Vec<Register>,
    slots: Vec<HashSlot>,
    bytes: usize,
    budget: usize,
    /// The group the last `find_or_insert` loaded, for `current_accumulators`.
    current: Option<u32>,
    /// Sorted group indices populated only when `sort` receives a non-empty `key_info`.
    order: Vec<u32>,
    sorted: bool,
    next: usize,
}

impl GroupTable {
    pub fn new(num_keys: usize, collations: Vec<CollationSeq>, budget: usize) -> Self {
        Self {
            num_keys,
            collations,
            spans: Vec::new(),
            values_arena: Vec::new(),
            accs_arena: Vec::new(),
            slots: Vec::new(),
            bytes: 0,
            budget,
            current: None,
            order: Vec::new(),
            sorted: false,
            next: 0,
        }
    }

    fn slot_index(hash: u64, mask: usize) -> usize {
        let low =
            usize::try_from(hash & u64::try_from(usize::MAX).unwrap_or(u64::MAX)).unwrap_or(0);
        low & mask
    }

    fn grow_slots(&mut self) -> Result<()> {
        let new_cap = if self.slots.is_empty() {
            INITIAL_SLOTS.max(4)
        } else {
            self.slots
                .len()
                .checked_mul(2)
                .ok_or(LimboError::IntegerOverflow)?
        };
        let mask = new_cap.checked_sub(1).ok_or(LimboError::IntegerOverflow)?;
        let mut new_slots = Vec::new();
        new_slots.try_reserve_exact(new_cap)?;
        new_slots.resize(
            new_cap,
            HashSlot {
                hash: 0,
                group: EMPTY_SLOT,
            },
        );
        for slot in &self.slots {
            if slot.group == EMPTY_SLOT {
                continue;
            }
            let mut idx = Self::slot_index(slot.hash, mask);
            loop {
                let dst = new_slots
                    .get_mut(idx)
                    .ok_or_else(|| missing("hash slot out of bounds during rehash"))?;
                if dst.group == EMPTY_SLOT {
                    *dst = *slot;
                    break;
                }
                idx = idx.wrapping_add(1) & mask;
            }
        }
        self.slots = new_slots;
        Ok(())
    }

    fn insert_slot(&mut self, hash: u64, group: u32) -> Result<()> {
        let next_count = self.spans.len();
        let need_grow = self.slots.is_empty()
            || next_count.saturating_mul(10) > self.slots.len().saturating_mul(7);
        if need_grow {
            self.grow_slots()?;
        }
        let mask = self
            .slots
            .len()
            .checked_sub(1)
            .ok_or_else(|| missing("empty hash table after grow"))?;
        let mut idx = Self::slot_index(hash, mask);
        loop {
            let slot = self
                .slots
                .get_mut(idx)
                .ok_or_else(|| missing("hash slot out of bounds"))?;
            if slot.group == EMPTY_SLOT {
                *slot = HashSlot { hash, group };
                return Ok(());
            }
            idx = idx.wrapping_add(1) & mask;
        }
    }

    /// The group whose keys are the first `num_keys` of `values`, made from copies of them with
    /// `num_accs` empty accumulators if there is none; None if there is none and making it would
    /// pass the budget. The group found becomes the current one.
    pub fn find_or_insert(&mut self, values: &[&Value], num_accs: usize) -> Result<Option<u32>> {
        let keys: SmallVec<[ValueRef; 4]> = values
            .get(..self.num_keys)
            .ok_or_else(|| missing("fewer values than keys"))?
            .iter()
            .map(|v| v.as_ref())
            .collect();
        let hash = hash_join_key(&keys, &self.collations);
        if !self.slots.is_empty() {
            let mask = self
                .slots
                .len()
                .checked_sub(1)
                .ok_or_else(|| missing("empty hash slots"))?;
            let mut idx = Self::slot_index(hash, mask);
            loop {
                let slot = *self
                    .slots
                    .get(idx)
                    .ok_or_else(|| missing("hash slot out of bounds"))?;
                if slot.group == EMPTY_SLOT {
                    break;
                }
                if slot.hash == hash {
                    let g_idx = usize::try_from(slot.group)
                        .map_err(|_| missing("group index overflows usize"))?;
                    let span = *self
                        .spans
                        .get(g_idx)
                        .ok_or_else(|| missing("an indexed group is gone"))?;
                    let range = span_range(span.value_start, span.value_len)?;
                    let held = self
                        .values_arena
                        .get(range)
                        .and_then(|vals| vals.get(..self.num_keys))
                        .ok_or_else(|| missing("a group with fewer values than keys"))?;
                    if keys_equal_distinct(held, &keys, &self.collations) {
                        self.current = Some(slot.group);
                        return Ok(Some(slot.group));
                    }
                }
                idx = idx.wrapping_add(1) & mask;
            }
        }
        let size = values
            .iter()
            .map(|v| value_bytes(v))
            .fold(GROUP_OVERHEAD, usize::saturating_add)
            .saturating_add(num_accs.saturating_mul(std::mem::size_of::<Register>()));
        if self.bytes.saturating_add(size) > self.budget {
            self.current = None;
            return Ok(None);
        }
        let g = u32::try_from(self.spans.len()).map_err(|_| LimboError::IntegerOverflow)?;
        if g == EMPTY_SLOT {
            return Err(LimboError::IntegerOverflow);
        }
        let value_start =
            u32::try_from(self.values_arena.len()).map_err(|_| LimboError::IntegerOverflow)?;
        let value_len = u32::try_from(values.len()).map_err(|_| LimboError::IntegerOverflow)?;
        let acc_start =
            u32::try_from(self.accs_arena.len()).map_err(|_| LimboError::IntegerOverflow)?;
        let acc_len = u32::try_from(num_accs).map_err(|_| LimboError::IntegerOverflow)?;

        self.values_arena.try_reserve(values.len())?;
        self.accs_arena.try_reserve(num_accs)?;
        self.spans.try_reserve(1)?;

        let prev_vals = self.values_arena.len();
        for v in values {
            match v.try_clone() {
                Ok(cloned) => self.values_arena.push(cloned),
                Err(err) => {
                    self.values_arena.truncate(prev_vals);
                    return Err(err.into());
                }
            }
        }
        let prev_accs = self.accs_arena.len();
        self.accs_arena
            .resize_with(prev_accs.saturating_add(num_accs), || {
                Register::Value(Value::Null)
            });
        self.spans.push(GroupSpan {
            value_start,
            value_len,
            acc_start,
            acc_len,
        });
        if let Err(err) = self.insert_slot(hash, g) {
            self.spans.pop();
            self.values_arena.truncate(prev_vals);
            self.accs_arena.truncate(prev_accs);
            return Err(err);
        }
        self.bytes = self.bytes.saturating_add(size);
        self.current = Some(g);
        Ok(Some(g))
    }

    /// The current group's accumulators.
    pub fn current_accumulators(&mut self) -> Result<&mut [Register]> {
        let g = self.current.ok_or_else(|| missing("no current group"))?;
        let g_idx = usize::try_from(g).map_err(|_| missing("current group index overflow"))?;
        let span = *self
            .spans
            .get(g_idx)
            .ok_or_else(|| missing("the current group is gone"))?;
        let range = span_range(span.acc_start, span.acc_len)?;
        self.accs_arena
            .get_mut(range)
            .ok_or_else(|| missing("current group accumulators out of bounds"))
    }

    /// Puts the groups in the order `key_info` gives their keys, a sorter's order, to be drained.
    /// When `key_info` is empty (no output order required), skips sorting entirely and drains in
    /// arena order without allocating an index vector.
    pub fn sort(&mut self, key_info: &[KeyInfo]) -> Result<()> {
        self.next = 0;
        self.order.clear();
        if key_info.is_empty() {
            self.sorted = false;
            return Ok(());
        }
        let n = u32::try_from(self.spans.len()).map_err(|_| LimboError::IntegerOverflow)?;
        self.order.try_reserve_exact(self.spans.len())?;
        self.order.extend(0..n);
        let (spans, values_arena, num_keys) = (&self.spans, &self.values_arena, self.num_keys);
        let keys = |g: u32| -> &[Value] {
            usize::try_from(g)
                .ok()
                .and_then(|i| spans.get(i))
                .and_then(|span| {
                    let start = usize::try_from(span.value_start).ok()?;
                    let len = usize::try_from(span.value_len).ok()?;
                    let end = start.checked_add(len)?;
                    values_arena.get(start..end)?.get(..num_keys)
                })
                .unwrap_or_default()
        };
        self.order.sort_by(|&a, &b| {
            let (ka, kb) = (keys(a), keys(b));
            if ka.len() < key_info.len() || kb.len() < key_info.len() {
                return Ordering::Equal;
            }
            compare_immutable(ka.iter(), kb.iter(), key_info)
        });
        self.sorted = true;
        Ok(())
    }

    /// The next group in drain order whose keys order before `bound` (any, with no bound): its
    /// values and its accumulators, moved out of the table (each group is drained once).
    pub fn drain_next(
        &mut self,
        bound: Option<&[ValueRef]>,
        key_info: &[KeyInfo],
    ) -> Result<Option<(Vec<Value>, Vec<Register>)>> {
        let g = if self.sorted {
            let Some(&g) = self.order.get(self.next) else {
                return Ok(None);
            };
            g
        } else {
            if self.next >= self.spans.len() {
                return Ok(None);
            }
            u32::try_from(self.next).map_err(|_| LimboError::IntegerOverflow)?
        };
        let g_idx = usize::try_from(g).map_err(|_| missing("drained group index overflow"))?;
        let span = *self
            .spans
            .get(g_idx)
            .ok_or_else(|| missing("a sorted group is gone"))?;
        let val_range = span_range(span.value_start, span.value_len)?;
        let acc_range = span_range(span.acc_start, span.acc_len)?;
        if let Some(bound) = bound {
            let keys = self
                .values_arena
                .get(val_range.clone())
                .and_then(|vals| vals.get(..self.num_keys))
                .ok_or_else(|| missing("a group with fewer values than keys"))?;
            if keys.len() < key_info.len() || bound.len() < key_info.len() {
                return Err(missing("fewer keys than the order compares"));
            }
            if compare_immutable(keys.iter(), bound.iter(), key_info) != Ordering::Less {
                return Ok(None);
            }
        }
        self.next = self.next.saturating_add(1);
        let val_slice = self
            .values_arena
            .get_mut(val_range)
            .ok_or_else(|| missing("group values out of bounds"))?;
        let mut values = Vec::new();
        values.try_reserve_exact(val_slice.len())?;
        for slot in val_slice.iter_mut() {
            values.push(std::mem::replace(slot, Value::Null));
        }
        let acc_slice = self
            .accs_arena
            .get_mut(acc_range)
            .ok_or_else(|| missing("group accumulators out of bounds"))?;
        let mut accs = Vec::new();
        accs.try_reserve_exact(acc_slice.len())?;
        for slot in acc_slice.iter_mut() {
            accs.push(std::mem::replace(slot, Register::Value(Value::Null)));
        }
        Ok(Some((values, accs)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use amphora_engine_parser::ast::SortOrder;

    fn int(i: i64) -> Value {
        Value::from_i64(i)
    }

    fn asc() -> Vec<KeyInfo> {
        vec![KeyInfo {
            sort_order: SortOrder::Asc,
            collation: CollationSeq::Binary,
            nulls_order: None,
        }]
    }

    fn drain_keys(t: &mut GroupTable, bound: Option<&Value>, key_info: &[KeyInfo]) -> Vec<Value> {
        let bound: Option<Vec<ValueRef>> = bound.map(|b| vec![b.as_ref()]);
        let mut out = Vec::new();
        while let Some((values, _)) = t.drain_next(bound.as_deref(), key_info).unwrap() {
            out.push(values[0].clone());
        }
        out
    }

    /// Do: find groups for keys 3, 1, 3, 2, 1.0 and NULL twice, then sort and drain before 2,
    /// then the rest. Expect: one group per distinct key (1 and 1.0 one group, the NULLs one, as
    /// GROUP BY groups them), each found again for its later rows; drained NULL and 1 before 2,
    /// then 2 and 3.
    #[test]
    fn rows_find_their_groups_and_groups_drain_in_key_order() {
        let mut t = GroupTable::new(1, vec![CollationSeq::Binary], usize::MAX);
        let keys = [
            int(3),
            int(1),
            int(3),
            int(2),
            Value::from_f64(1.0),
            Value::Null,
            Value::Null,
        ];
        let found: Vec<u32> = keys
            .iter()
            .map(|k| t.find_or_insert(&[k], 1).unwrap().unwrap())
            .collect();
        assert_eq!(found, vec![0, 1, 0, 2, 1, 3, 3]);
        assert_eq!(t.spans.len(), 4);
        assert_eq!(t.values_arena.len(), 4);
        assert_eq!(t.accs_arena.len(), 4);
        t.sort(&asc()).unwrap();
        assert_eq!(
            drain_keys(&mut t, Some(&int(2)), &asc()),
            vec![Value::Null, int(1)]
        );
        assert_eq!(drain_keys(&mut t, None, &asc()), vec![int(2), int(3)]);
    }

    /// Do: call `sort(&[])` (no output order required). Expect: skips sorting and drains groups
    /// directly from the flat arena in insertion order with zero `order` vector allocation.
    #[test]
    fn empty_key_info_skips_sort_and_drains_directly() {
        let mut t = GroupTable::new(1, vec![CollationSeq::Binary], usize::MAX);
        for k in [int(30), int(10), int(20), int(10)] {
            t.find_or_insert(&[&k], 1).unwrap().unwrap();
        }
        t.sort(&[]).unwrap();
        assert!(!t.sorted);
        assert!(t.order.is_empty());
        assert_eq!(
            drain_keys(&mut t, None, &[]),
            vec![int(30), int(10), int(20)]
        );
    }

    /// Do: a budget for about two groups; find three keys, then the first again. Expect: the third
    /// refused (None), the first still found: past the budget only new groups are refused.
    #[test]
    fn past_its_budget_the_table_refuses_only_new_groups() {
        let one = GROUP_OVERHEAD + std::mem::size_of::<Value>() + std::mem::size_of::<Register>();
        let mut t = GroupTable::new(1, vec![CollationSeq::Binary], one * 2);
        assert_eq!(t.find_or_insert(&[&int(1)], 1).unwrap(), Some(0));
        assert_eq!(t.find_or_insert(&[&int(2)], 1).unwrap(), Some(1));
        assert_eq!(t.find_or_insert(&[&int(3)], 1).unwrap(), None);
        assert_eq!(t.find_or_insert(&[&int(1)], 1).unwrap(), Some(0));
    }
}
