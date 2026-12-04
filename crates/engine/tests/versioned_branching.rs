//! Behavioral tests for Part 2 Item 10.1 (`docs/CONCURRENCY_DESIGN_PT2.md`): copy-on-write
//! speculative branches (S10.1.1), merge conflicts named key by key (S10.1.2), §13.1 Risk #4's
//! depth, budget, lease and spill defenses (S10.1.3), crash recovery of branch frames (S10.1.4),
//! and history-independent prolly digests with their diff (the branch diff T-T1.8.1's reconnect
//! sync rides on).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use std::collections::BTreeMap;

use amphora_engine::storage::versioned::branching::{
    prolly_diff, recover_frames, BranchId, BranchJournal, BranchKey, BranchRegistry,
    BranchSpillSink, BranchState, ForkSpec, MemorySpillSink, MergeOutcome, ProllyConfig,
    ProllyTree, SpillRef, MAX_BRANCH_DEPTH,
};
use amphora_engine::storage::versioned::commit_envelope::{EnvelopeOp, EnvelopeSlabPool};
use amphora_engine::storage::versioned::txn_policy::ValidationMode;
use amphora_engine::LimboError;
use rand::seq::SliceRandom;
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;

const TREE: u64 = 7;
const SCHEMA: u64 = 1;
const KIB: u64 = 1024;
const MIB: u64 = 1024 * 1024;

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

/// Writes in commit order: a key and its value, `None` deleting it.
type WriteLog = Vec<(Vec<u8>, Option<Vec<u8>>)>;

fn spec(name: &str, lease_expires_at: u64, overlay_budget: u64) -> ForkSpec<'_> {
    ForkSpec {
        name,
        lease_expires_at,
        overlay_budget,
    }
}

fn key(i: u32) -> Vec<u8> {
    format!("k{i:06}").into_bytes()
}

fn envelope_pool() -> EnvelopeSlabPool {
    EnvelopeSlabPool::new(4 * 1024 * 1024, 2).unwrap()
}

fn view(reg: &BranchRegistry, id: BranchId, k: &[u8]) -> Option<Vec<u8>> {
    reg.get(id, TREE, k).unwrap().map(<[u8]>::to_vec)
}

fn apply(model: &mut Model, k: &[u8], v: Option<&[u8]>) {
    match v {
        Some(v) => {
            model.insert(k.to_vec(), v.to_vec());
        }
        None => {
            model.remove(k);
        }
    }
}

fn is_budget(err: &LimboError) -> bool {
    matches!(err, LimboError::MemoryBudget(_))
}

fn is_refusal(err: &LimboError) -> bool {
    matches!(err, LimboError::InvalidArgument(_))
}

/// S10.1.1: fork 100 branches off `main` (no base bytes copied, each fork <= 1 KiB), 500 writes
/// each (half on keys every branch and `main` share, half disjoint, every 25th a delete) plus
/// schema-catalog rows (one per branch, one every branch writes), then expect every branch to
/// see only `main`'s base plus its own writes, the 99 dropped losers to
/// give back exactly their charge, and the merged winner to leave `main` holding exactly the
/// bytes of the same final map written straight onto a fresh `main`.
#[test]
fn s10_1_1_hundred_agent_branches_isolate_then_one_merges_and_nothing_leaks() {
    let mut reg = BranchRegistry::new(512 * MIB).unwrap();
    let main = reg.main();
    let mut base = Model::new();
    for i in 0..200 {
        let v = format!("base-{i}").into_bytes();
        reg.put(main, TREE, &key(i), &v).unwrap();
        apply(&mut base, &key(i), Some(&v));
    }
    let base_held = reg.budget().held();

    let mut branches = Vec::new();
    for b in 0..100u32 {
        let before = reg.budget().held();
        let id = reg
            .fork(main, spec(&format!("agent-{b}"), u64::MAX, 8 * MIB))
            .unwrap();
        let forked = reg.budget().held() - before;
        assert!(forked <= KIB, "fork {b} took {forked} bytes, over 1 KiB");
        assert_eq!(reg.charged(id).unwrap(), forked);
        assert_eq!(reg.overlay(id).unwrap().bytes(), 0, "a fork copies no data");
        branches.push(id);
    }
    assert_eq!(
        reg.budget().held(),
        base_held
            + branches
                .iter()
                .map(|id| reg.charged(*id).unwrap())
                .sum::<u64>()
    );

    let mut models = Vec::new();
    let mut writes: Vec<WriteLog> = Vec::new();
    for (b, id) in branches.iter().enumerate() {
        let mut model = base.clone();
        let mut log = Vec::new();
        for w in 0..500u32 {
            let k = if w % 2 == 0 {
                key(w / 2)
            } else {
                key(100_000 + b as u32 * 1_000 + w)
            };
            let v = (w % 25 != 0).then(|| format!("agent-{b}-write-{w}").into_bytes());
            match &v {
                Some(v) => reg.put(*id, TREE, &k, v).unwrap(),
                None => reg.remove(*id, TREE, &k).unwrap(),
            };
            apply(&mut model, &k, v.as_deref());
            log.push((k, v));
        }
        let catalog = format!("CREATE TABLE agent_{b} (id INTEGER PRIMARY KEY)").into_bytes();
        reg.put(*id, SCHEMA, format!("table/agent_{b}").as_bytes(), &catalog)
            .unwrap();
        reg.put(*id, SCHEMA, b"table/shared", &catalog).unwrap();
        models.push(model);
        writes.push(log);
    }
    for (b, id) in branches.iter().enumerate() {
        let own = format!("CREATE TABLE agent_{b} (id INTEGER PRIMARY KEY)").into_bytes();
        let shared = reg.get(*id, SCHEMA, b"table/shared").unwrap();
        assert_eq!(shared, Some(&own[..]), "branch {b} sees another's schema");
        let other = format!("table/agent_{}", (b + 1) % branches.len());
        assert_eq!(reg.get(*id, SCHEMA, other.as_bytes()).unwrap(), None);
    }
    assert_eq!(reg.get(main, SCHEMA, b"table/shared").unwrap(), None);

    for (b, id) in branches.iter().enumerate() {
        let neighbour = (b + 1) % branches.len();
        let mut probe: Vec<Vec<u8>> = models[b].keys().cloned().collect();
        probe.extend(writes[neighbour].iter().map(|(k, _)| k.clone()));
        for k in &probe {
            assert_eq!(view(&reg, *id, k), models[b].get(k).cloned(), "branch {b}");
        }
    }
    for (k, v) in &base {
        assert_eq!(view(&reg, main, k).as_ref(), Some(v), "main changed");
    }
    assert_eq!(view(&reg, main, &key(100_001)), None);

    let winner = branches[42];
    for (b, id) in branches.iter().enumerate() {
        if b == 42 {
            continue;
        }
        let charged = reg.charged(*id).unwrap();
        let before = reg.budget().held();
        assert_eq!(reg.drop_branch(*id).unwrap(), charged);
        assert_eq!(reg.budget().held(), before - charged, "drop {b} kept bytes");
        assert!(is_refusal(&reg.get(*id, TREE, &key(0)).unwrap_err()));
    }
    assert_eq!(reg.live_branches(), 2);
    assert_eq!(
        reg.budget().held(),
        base_held + reg.charged(winner).unwrap(),
        "dropped losers left bytes behind"
    );

    let mut pool = envelope_pool();
    let outcome = reg
        .merge(winner, ValidationMode::ResolverRange, &mut pool)
        .unwrap();
    let MergeOutcome::Committed { new_parent_ts, .. } = outcome else {
        panic!("a lone winner conflicted: {outcome:?}");
    };
    assert_eq!(new_parent_ts, reg.clock());
    assert_eq!(reg.live_branches(), 1);
    assert!(is_refusal(&reg.get(winner, TREE, &key(0)).unwrap_err()));
    let mut every: Vec<Vec<u8>> = models[42].keys().cloned().collect();
    every.extend(writes[42].iter().map(|(k, _)| k.clone()));
    for k in &every {
        assert_eq!(view(&reg, main, k), models[42].get(k).cloned());
    }
    let winner_schema = b"CREATE TABLE agent_42 (id INTEGER PRIMARY KEY)";
    assert_eq!(
        reg.get(main, SCHEMA, b"table/shared").unwrap(),
        Some(&winner_schema[..])
    );
    assert_eq!(
        reg.get(main, SCHEMA, b"table/agent_42").unwrap(),
        Some(&winner_schema[..])
    );
    assert_eq!(reg.get(main, SCHEMA, b"table/agent_41").unwrap(), None);

    let mut fresh = BranchRegistry::new(512 * MIB).unwrap();
    let fresh_main = fresh.main();
    for (k, v) in &base {
        fresh.put(fresh_main, TREE, k, v).unwrap();
    }
    let mut last: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
    for (k, v) in &writes[42] {
        last.insert(k.clone(), v.clone());
    }
    for (k, v) in &last {
        match v {
            Some(v) => fresh.put(fresh_main, TREE, k, v).unwrap(),
            None => fresh.remove(fresh_main, TREE, k).unwrap(),
        };
    }
    fresh
        .put(fresh_main, SCHEMA, b"table/agent_42", winner_schema)
        .unwrap();
    fresh
        .put(fresh_main, SCHEMA, b"table/shared", winner_schema)
        .unwrap();
    assert_eq!(
        reg.budget().held(),
        fresh.budget().held(),
        "the merged main holds bytes the same map written directly doesn't"
    );
}

/// S10.1.2: fork `B` at T0; `B` updates X; `main` updates X at T1 > T0; expect the merge to
/// return `Conflicts` naming exactly X with `main` and `B` unchanged, a key `main` changed but `B`
/// only kept seeing to stay pinned at its fork-time value, and a read-only collision to conflict
/// under range validation but commit under snapshot validation.
#[test]
fn s10_1_2_merge_names_the_colliding_key_and_leaves_main_untouched() {
    let mut reg = BranchRegistry::new(64 * MIB).unwrap();
    let main = reg.main();
    reg.put(main, TREE, b"X", b"x0").unwrap();
    reg.put(main, TREE, b"Q", b"q0").unwrap();
    let b = reg.fork(main, spec("B", u64::MAX, MIB)).unwrap();
    let fork_ts = reg.descriptor(b).unwrap().fork_ts;
    reg.put(b, TREE, b"X", b"x-from-B").unwrap();
    reg.put(b, TREE, b"Y", b"y-from-B").unwrap();
    let b_before_pin = reg.charged(b).unwrap();
    let t1 = reg.put(main, TREE, b"X", b"x1").unwrap();
    reg.put(main, TREE, b"Q", b"q1").unwrap();
    assert!(t1 > fork_ts);
    assert_eq!(
        view(&reg, b, b"Q"),
        Some(b"q0".to_vec()),
        "B lost its fork-time Q"
    );
    assert!(
        reg.charged(b).unwrap() > b_before_pin,
        "B's pinned Q is charged to B"
    );

    let held = reg.budget().held();
    let main_charged = reg.charged(main).unwrap();
    let mut pool = envelope_pool();
    let outcome = reg
        .merge(b, ValidationMode::ResolverRange, &mut pool)
        .unwrap();
    assert_eq!(
        outcome,
        MergeOutcome::Conflicts {
            colliding_keys: vec![BranchKey {
                tree: TREE,
                key: Box::from(&b"X"[..]),
            }],
        }
    );
    assert_eq!(view(&reg, main, b"X"), Some(b"x1".to_vec()));
    assert_eq!(view(&reg, main, b"Y"), None);
    assert_eq!(view(&reg, main, b"Q"), Some(b"q1".to_vec()));
    assert_eq!(view(&reg, b, b"X"), Some(b"x-from-B".to_vec()));
    assert_eq!(reg.budget().held(), held);
    assert_eq!(reg.charged(main).unwrap(), main_charged);
    assert_eq!(
        pool.live_slabs(),
        0,
        "a conflicting merge encoded an envelope"
    );

    let r = reg.fork(main, spec("reader", u64::MAX, MIB)).unwrap();
    assert_eq!(reg.read(r, TREE, b"Z").unwrap(), None);
    reg.put(r, TREE, b"W", b"w").unwrap();
    reg.put(main, TREE, b"Z", b"z1").unwrap();
    let outcome = reg
        .merge(r, ValidationMode::ResolverRange, &mut pool)
        .unwrap();
    assert_eq!(
        outcome,
        MergeOutcome::Conflicts {
            colliding_keys: vec![BranchKey {
                tree: TREE,
                key: Box::from(&b"Z"[..]),
            }],
        }
    );
    assert_eq!(view(&reg, main, b"W"), None);
    let outcome = reg
        .merge(r, ValidationMode::SnapshotOnly, &mut pool)
        .unwrap();
    assert!(matches!(outcome, MergeOutcome::Committed { .. }));
    assert_eq!(view(&reg, main, b"W"), Some(b"w".to_vec()));
    assert_eq!(view(&reg, main, b"Z"), Some(b"z1".to_vec()));
}

/// S10.1.3 (depth): nest branches to `MAX_BRANCH_DEPTH`, expect the next fork refused with no
/// bytes taken, and reads at the bottom to see writes made anywhere up the chain before the fork.
#[test]
fn s10_1_3_nesting_past_the_depth_bound_is_refused() {
    let mut reg = BranchRegistry::new(64 * MIB).unwrap();
    let main = reg.main();
    reg.put(main, TREE, b"root", b"main").unwrap();
    let mut chain = vec![main];
    for depth in 1..=MAX_BRANCH_DEPTH {
        let parent = *chain.last().unwrap();
        if depth == 100 {
            reg.put(parent, TREE, b"mid", b"depth-99").unwrap();
        }
        let id = reg
            .fork(parent, spec(&format!("d{depth}"), u64::MAX, MIB))
            .unwrap();
        assert_eq!(reg.descriptor(id).unwrap().depth, depth);
        chain.push(id);
    }
    let deepest = *chain.last().unwrap();
    let held = reg.budget().held();
    let err = reg
        .fork(deepest, spec("too-deep", u64::MAX, MIB))
        .unwrap_err();
    assert!(is_refusal(&err), "{err:?}");
    assert_eq!(reg.budget().held(), held);
    assert_eq!(view(&reg, deepest, b"root"), Some(b"main".to_vec()));
    assert_eq!(view(&reg, deepest, b"mid"), Some(b"depth-99".to_vec()));
    assert!(
        is_refusal(&reg.drop_branch(chain[1]).unwrap_err()),
        "dropped a parent"
    );
}

/// S10.1.3 (budget): a branch writing past its own cap, and a registry past its shared budget,
/// are refused with `MemoryBudget`; expect the refused write to take no bytes and the parent and
/// sibling to keep their data and keep writing.
#[test]
fn s10_1_3_a_runaway_branch_is_refused_and_its_kin_are_unaffected() {
    let mut reg = BranchRegistry::new(64 * MIB).unwrap();
    let main = reg.main();
    reg.put(main, TREE, b"shared", b"base").unwrap();
    let runaway = reg.fork(main, spec("runaway", u64::MAX, 16 * KIB)).unwrap();
    let sibling = reg.fork(main, spec("sibling", u64::MAX, MIB)).unwrap();
    reg.put(sibling, TREE, b"s", b"sibling-value").unwrap();
    let mut written = 0u32;
    let err = loop {
        match reg.put(runaway, TREE, &key(written), &[0xAB; 512]) {
            Ok(_) => written += 1,
            Err(err) => break err,
        }
    };
    assert!(is_budget(&err), "{err:?}");
    assert!(written > 0);
    let held = reg.budget().held();
    let charged = reg.charged(runaway).unwrap();
    assert!(charged <= 16 * KIB);
    assert!(is_budget(
        &reg.put(runaway, TREE, &key(written), &[1; 512])
            .unwrap_err()
    ));
    assert_eq!(reg.budget().held(), held);
    assert_eq!(reg.charged(runaway).unwrap(), charged);
    for i in 0..written {
        assert_eq!(view(&reg, runaway, &key(i)), Some(vec![0xAB; 512]));
    }
    assert_eq!(view(&reg, runaway, &key(written)), None);
    assert_eq!(view(&reg, sibling, b"s"), Some(b"sibling-value".to_vec()));
    reg.put(sibling, TREE, b"t", b"still-writes").unwrap();
    reg.put(main, TREE, b"m", b"still-writes").unwrap();
    assert_eq!(view(&reg, main, b"shared"), Some(b"base".to_vec()));
    assert_eq!(view(&reg, main, &key(0)), None);

    let mut small = BranchRegistry::new(32 * KIB).unwrap();
    let small_main = small.main();
    let a = small.fork(small_main, spec("a", u64::MAX, MIB)).unwrap();
    let b = small.fork(small_main, spec("b", u64::MAX, MIB)).unwrap();
    small.put(b, TREE, b"kept", b"b-value").unwrap();
    let err = loop {
        let n = small.clock();
        if let Err(err) = small.put(a, TREE, &n.to_be_bytes(), &[7; 256]) {
            break err;
        }
    };
    assert!(is_budget(&err), "{err:?}");
    assert!(small.budget().held() <= small.budget().limit());
    assert_eq!(view(&small, b, b"kept"), Some(b"b-value".to_vec()));
    let freed = small.drop_branch(a).unwrap();
    assert!(freed > 0);
    small.put(b, TREE, b"after", b"room-again").unwrap();
}

/// S10.1.3 (lease): branches past their lease are reclaimed with every branch forked from them;
/// expect a renewed lease to survive, the reclaimed bytes to equal what was charged, a rerun to
/// reclaim nothing more, and `main` to hold no lease.
#[test]
fn s10_1_3_expired_leases_reclaim_branches_and_their_children() {
    let mut reg = BranchRegistry::new(64 * MIB).unwrap();
    let main = reg.main();
    reg.put(main, TREE, b"base", b"v").unwrap();
    let baseline = reg.budget().held();
    let stale = reg.fork(main, spec("stale", 100, MIB)).unwrap();
    reg.put(stale, TREE, b"a", b"1").unwrap();
    let child = reg.fork(stale, spec("child", 1_000, MIB)).unwrap();
    reg.put(child, TREE, b"c", b"2").unwrap();
    let renewed = reg.fork(main, spec("renewed", 120, MIB)).unwrap();
    reg.renew_lease(renewed, 500).unwrap();
    let doomed_bytes = reg.charged(stale).unwrap() + reg.charged(child).unwrap();

    let report = reg.expire_stale_branches(150).unwrap();
    assert_eq!(report.expired, 2);
    assert_eq!(report.bytes_released, doomed_bytes);
    assert!(is_refusal(&reg.get(stale, TREE, b"a").unwrap_err()));
    assert!(is_refusal(&reg.get(child, TREE, b"c").unwrap_err()));
    assert_eq!(view(&reg, renewed, b"base"), Some(b"v".to_vec()));
    assert_eq!(
        reg.budget().held(),
        baseline + reg.charged(renewed).unwrap()
    );
    assert_eq!(reg.expire_stale_branches(150).unwrap().expired, 0);

    assert_eq!(reg.expire_stale_branches(500).unwrap().expired, 1);
    assert_eq!(reg.budget().held(), baseline);
    assert_eq!(reg.live_branches(), 1);
    assert!(is_refusal(&reg.renew_lease(main, 1).unwrap_err()));
    assert_eq!(view(&reg, main, b"base"), Some(b"v".to_vec()));
}

/// S10.1.3 (spill): a cold branch spills its writes, pinned snapshot and reads to the graveyard;
/// expect its bytes back out of the budget, reads refused until reload, `main`'s own charge never
/// holding the branch's pinned versions, and after reload the exact fork-time view, including keys
/// `main` changed while it was spilled.
#[test]
fn s10_1_3_a_cold_branch_spills_and_reloads_its_exact_view() {
    let mut reg = BranchRegistry::new(64 * MIB).unwrap();
    let main = reg.main();
    for i in 0..50 {
        reg.put(main, TREE, &key(i), format!("main-{i}").as_bytes())
            .unwrap();
    }
    let b = reg.fork(main, spec("cold", u64::MAX, 4 * MIB)).unwrap();
    for i in 0..10 {
        reg.put(b, TREE, &key(i), format!("cold-{i}").as_bytes())
            .unwrap();
    }
    reg.remove(b, TREE, &key(10)).unwrap();
    assert_eq!(reg.read(b, TREE, &key(20)).unwrap(), Some(&b"main-20"[..]));
    reg.put(main, TREE, &key(30), b"main-30-new").unwrap();
    let main_charged = reg.charged(main).unwrap();
    let overlay_bytes = reg.overlay(b).unwrap().bytes();
    let held = reg.budget().held();

    let mut journal = BranchJournal::new(EnvelopeSlabPool::new(64 * 1024, 1).unwrap());
    let mut sink = MemorySpillSink::new(MIB);
    assert_eq!(
        reg.spill(b, &mut journal, &mut sink).unwrap(),
        overlay_bytes
    );
    assert_eq!(reg.budget().held(), held - overlay_bytes);
    assert_eq!(reg.charged(main).unwrap(), main_charged);
    assert!(matches!(
        reg.descriptor(b).unwrap().state,
        BranchState::Spilled(_)
    ));
    assert!(is_refusal(&reg.get(b, TREE, &key(0)).unwrap_err()));
    assert!(is_refusal(&reg.put(b, TREE, b"x", b"y").unwrap_err()));
    assert!(!sink.as_bytes().is_empty());

    reg.put(main, TREE, &key(40), b"main-40-new").unwrap();
    reg.put(main, TREE, &key(5), b"main-5-new").unwrap();
    reg.reload(b, &sink).unwrap();
    assert_eq!(reg.descriptor(b).unwrap().state, BranchState::Active);
    for i in 0..50 {
        let expected = match i {
            0..=9 => Some(format!("cold-{i}").into_bytes()),
            10 => None,
            _ => Some(format!("main-{i}").into_bytes()),
        };
        assert_eq!(view(&reg, b, &key(i)), expected, "key {i}");
    }
    assert_eq!(view(&reg, main, &key(40)), Some(b"main-40-new".to_vec()));
    reg.put(main, TREE, &key(20), b"main-20-new").unwrap();
    let mut pool = envelope_pool();
    let outcome = reg
        .merge(b, ValidationMode::ResolverRange, &mut pool)
        .unwrap();
    assert_eq!(
        outcome,
        MergeOutcome::Conflicts {
            colliding_keys: vec![
                BranchKey {
                    tree: TREE,
                    key: key(5).into_boxed_slice(),
                },
                BranchKey {
                    tree: TREE,
                    key: key(20).into_boxed_slice(),
                },
            ],
        },
        "the reload lost B's write set or read set"
    );
}

/// S10.1.3 (budget, merge): a merge whose commit would pin more than the shared budget holds
/// is refused with `MemoryBudget`; expect the parent, the branch and its sibling unchanged, the
/// bytes held unchanged, and the same merge to commit once the sibling is gone.
#[test]
fn s10_1_3_a_merge_the_budget_cannot_hold_changes_nothing() {
    let mut reg = BranchRegistry::new(64 * KIB).unwrap();
    let main = reg.main();
    reg.put(main, TREE, b"base", b"v").unwrap();
    let b = reg.fork(main, spec("b", u64::MAX, 64 * KIB)).unwrap();
    let sibling = reg.fork(main, spec("sibling", u64::MAX, 64 * KIB)).unwrap();
    let mut written = 0u32;
    let full = loop {
        match reg.put(b, TREE, &key(written), &[9; 64]) {
            Ok(_) => written += 1,
            Err(err) => break err,
        }
    };
    assert!(is_budget(&full), "{full:?}");
    assert!(written > 0);
    let held = reg.budget().held();
    let b_charged = reg.charged(b).unwrap();
    let sibling_charged = reg.charged(sibling).unwrap();
    let main_charged = reg.charged(main).unwrap();
    let mut pool = envelope_pool();
    let err = reg
        .merge(b, ValidationMode::ResolverRange, &mut pool)
        .unwrap_err();
    assert!(is_budget(&err), "{err:?}");
    assert_eq!(reg.budget().held(), held);
    assert_eq!(reg.charged(b).unwrap(), b_charged);
    assert_eq!(reg.charged(sibling).unwrap(), sibling_charged);
    assert_eq!(reg.charged(main).unwrap(), main_charged);
    for i in 0..written {
        assert_eq!(view(&reg, b, &key(i)), Some(vec![9; 64]));
        assert_eq!(view(&reg, main, &key(i)), None);
        assert_eq!(view(&reg, sibling, &key(i)), None);
    }

    reg.drop_branch(sibling).unwrap();
    let outcome = reg
        .merge(b, ValidationMode::ResolverRange, &mut pool)
        .unwrap();
    assert!(
        matches!(outcome, MergeOutcome::Committed { .. }),
        "{outcome:?}"
    );
    for i in 0..written {
        assert_eq!(view(&reg, main, &key(i)), Some(vec![9; 64]));
    }
}

/// A sink that hands back all but the last byte it stored: a torn graveyard read.
struct TornSink(MemorySpillSink);

impl BranchSpillSink for TornSink {
    fn append(&mut self, bytes: &[u8]) -> amphora_engine::Result<SpillRef> {
        self.0.append(bytes)
    }

    fn read(&self, at: SpillRef) -> amphora_engine::Result<&[u8]> {
        let bytes = self.0.read(at)?;
        Ok(&bytes[..bytes.len() - 1])
    }
}

/// S10.1.3 (spill): reloading a spilled payload that comes back torn is refused as `Corrupt`;
/// expect the branch to stay spilled with its charge unchanged, and a whole payload to reload.
#[test]
fn s10_1_3_a_torn_spill_payload_fails_reload_closed() {
    let mut reg = BranchRegistry::new(MIB).unwrap();
    let main = reg.main();
    let b = reg.fork(main, spec("cold", u64::MAX, MIB)).unwrap();
    reg.put(b, TREE, b"a", b"1").unwrap();
    reg.put(b, TREE, b"b", b"2").unwrap();
    let mut journal = BranchJournal::new(EnvelopeSlabPool::new(4 * 1024, 1).unwrap());
    let mut torn = TornSink(MemorySpillSink::new(MIB));
    reg.spill(b, &mut journal, &mut torn).unwrap();
    let held = reg.budget().held();
    let charged = reg.charged(b).unwrap();
    let err = reg.reload(b, &torn).unwrap_err();
    assert!(matches!(err, LimboError::Corrupt(_)), "{err:?}");
    assert!(matches!(
        reg.descriptor(b).unwrap().state,
        BranchState::Spilled(_)
    ));
    assert_eq!(reg.budget().held(), held);
    assert_eq!(reg.charged(b).unwrap(), charged);
    reg.reload(b, &torn.0).unwrap();
    assert_eq!(view(&reg, b, b"a"), Some(b"1".to_vec()));
    assert_eq!(view(&reg, b, b"b"), Some(b"2".to_vec()));
}

/// S10.1.4: journal a branch's writes as checksummed envelope frames, cut the log at a seeded
/// byte (half the seeds with junk after the cut), and reopen; across 1,000 seeds expect exactly
/// the frames wholly before the cut to recover, the branch to hold exactly their writes, and
/// `main` to hold exactly what it held.
#[test]
fn s10_1_4_branch_frames_recover_their_committed_prefix_across_1000_cuts() {
    let mut cuts_inside_frames = 0u32;
    for seed in 0..1_000u64 {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let mut main_model = Model::new();
        let open = |main_model: &mut Model| {
            let mut reg = BranchRegistry::new(64 * MIB).unwrap();
            let main = reg.main();
            for i in 0..20 {
                let v = format!("main-{i}").into_bytes();
                reg.put(main, TREE, &key(i), &v).unwrap();
                apply(main_model, &key(i), Some(&v));
            }
            let b = reg.fork(main, spec("durable", u64::MAX, 16 * MIB)).unwrap();
            (reg, b)
        };
        let (_, b) = open(&mut main_model);
        let mut journal = BranchJournal::new(EnvelopeSlabPool::new(64 * 1024, 1).unwrap());
        let mut sink = MemorySpillSink::new(MIB);
        let mut ends = Vec::new();
        let mut frames: Vec<WriteLog> = Vec::new();
        for ts in 1..=rng.random_range(1..12u64) {
            let mut writes = Vec::new();
            for _ in 0..rng.random_range(1..4) {
                let k = key(rng.random_range(0..30));
                let v = rng.random_bool(0.8).then(|| {
                    let len = rng.random_range(0..40);
                    (0..len).map(|_| rng.random()).collect::<Vec<u8>>()
                });
                writes.push((k, v));
            }
            let ops: Vec<EnvelopeOp<'_>> = writes
                .iter()
                .map(|(k, v)| match v {
                    Some(v) => EnvelopeOp::Put {
                        tree: TREE,
                        key: k,
                        value: v,
                    },
                    None => EnvelopeOp::Remove { tree: TREE, key: k },
                })
                .collect();
            journal.append(b, ts, &ops, &mut sink).unwrap();
            ends.push(sink.as_bytes().len());
            frames.push(writes);
        }
        let log = sink.as_bytes();
        let cut = rng.random_range(0..=log.len());
        let mut torn = log[..cut].to_vec();
        if seed % 2 == 1 {
            torn.extend((0..rng.random_range(1..96)).map(|_| rng.random::<u8>()));
        }
        let committed = ends.iter().filter(|end| **end <= cut).count();
        if !ends.contains(&cut) && cut != 0 {
            cuts_inside_frames += 1;
        }

        let recovered = recover_frames(&torn).unwrap();
        assert_eq!(recovered.frames.len(), committed, "seed {seed}");
        let expected_len = if committed == 0 {
            0
        } else {
            ends[committed - 1]
        };
        assert_eq!(recovered.valid_len, expected_len, "seed {seed}");

        let mut reopened_main = Model::new();
        let (mut reopened, b2) = open(&mut reopened_main);
        let mut branch_model = main_model.clone();
        for (frame, writes) in recovered.frames.iter().zip(&frames) {
            reopened.apply_frame(b2, frame).unwrap();
            for (k, v) in writes {
                apply(&mut branch_model, k, v.as_deref());
            }
        }
        let main = reopened.main();
        for i in 0..30 {
            let k = key(i);
            assert_eq!(
                view(&reopened, b2, &k),
                branch_model.get(&k).cloned(),
                "seed {seed}"
            );
            assert_eq!(
                view(&reopened, main, &k),
                main_model.get(&k).cloned(),
                "seed {seed}"
            );
        }
    }
    assert!(
        cuts_inside_frames > 500,
        "too few cuts landed inside a frame"
    );
}

fn kv(i: u32) -> (Box<[u8]>, Box<[u8]>) {
    (
        key(i).into_boxed_slice(),
        format!("value-{i}").into_bytes().into_boxed_slice(),
    )
}

/// Prolly digests: the same 10,000-entry map built forward, reversed and shuffled gives one
/// root; changing 5 keys (3 values, 1 delete, 1 insert) gives a diff of exactly those keys
/// while visiting under 10% of the two trees' chunks.
#[test]
fn prolly_roots_are_history_independent_and_diffs_visit_only_changed_chunks() {
    let config = ProllyConfig::new(8).unwrap();
    let forward: Vec<_> = (0..10_000).map(kv).collect();
    let reverse: Vec<_> = (0..10_000).rev().map(kv).collect();
    let mut shuffled: Vec<_> = (0..10_000).map(kv).collect();
    shuffled.shuffle(&mut ChaCha8Rng::seed_from_u64(0x5EED));
    let a = ProllyTree::build(forward, config).unwrap();
    let r = ProllyTree::build(reverse, config).unwrap();
    let s = ProllyTree::build(shuffled, config).unwrap();
    assert_eq!(a.root(), r.root());
    assert_eq!(a.root(), s.root());
    assert_eq!(a.chunk_count(), s.chunk_count());
    assert!(
        a.chunk_count() > 1_000,
        "chunks too coarse to test skipping"
    );
    let same = prolly_diff(&a, &s).unwrap();
    assert!(same.keys.is_empty());

    let mut changed: BTreeMap<Vec<u8>, Option<Vec<u8>>> = (0..10_000)
        .map(|i| (key(i), Some(format!("value-{i}").into_bytes())))
        .collect();
    changed.insert(key(17), Some(b"changed".to_vec()));
    changed.insert(key(4_242), Some(b"changed".to_vec()));
    changed.insert(key(9_998), Some(b"changed".to_vec()));
    changed.insert(key(6_000), None);
    changed.insert(key(50_000), Some(b"new".to_vec()));
    let m = ProllyTree::build(
        changed
            .into_iter()
            .filter_map(|(k, v)| v.map(|v| (k.into_boxed_slice(), v.into_boxed_slice())))
            .collect(),
        config,
    )
    .unwrap();
    assert_ne!(a.root(), m.root());
    let expected: Vec<Box<[u8]>> = [17, 4_242, 6_000, 9_998, 50_000]
        .into_iter()
        .map(|i| key(i).into_boxed_slice())
        .collect();
    let diff = prolly_diff(&a, &m).unwrap();
    assert_eq!(diff.keys, expected);
    assert_eq!(prolly_diff(&m, &a).unwrap().keys, expected);
    let total = a.chunk_count() + m.chunk_count();
    assert!(
        diff.visited_chunks * 10 < total,
        "visited {} of {total} chunks",
        diff.visited_chunks
    );
    // A change moves at most the chunk holding it and the one after (a cut appearing or going)
    // on each side, at each level.
    let height = a.height().max(m.height());
    assert!(
        diff.visited_chunks <= 2 * 2 * expected.len() * height,
        "visited {} chunks for {} changes over {height} levels",
        diff.visited_chunks,
        expected.len()
    );

    assert!(is_refusal(&ProllyConfig::new(3).unwrap_err()));
    assert!(is_refusal(&ProllyConfig::new(1).unwrap_err()));
    let twice = vec![kv(1), kv(2), kv(1)];
    assert!(is_refusal(&ProllyTree::build(twice, config).err().unwrap()));
    let empty = ProllyTree::build(Vec::new(), config).unwrap();
    let one = ProllyTree::build(vec![kv(3)], config).unwrap();
    assert_eq!(
        prolly_diff(&empty, &one).unwrap().keys,
        vec![key(3).into_boxed_slice()]
    );
}
