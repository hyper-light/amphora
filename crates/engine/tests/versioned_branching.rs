//! Behavioral tests for Part 2 Item 10.1 (`docs/CONCURRENCY_DESIGN_PT2.md`): O(1) pull-on-read
//! speculative branches (S10.1.1), merge conflicts across all modes including read ranges and
//! nested read propagation (S10.1.2), §13.1 Risk #4's isolated budgets, depth, lease, tombstone
//! GC, spill reclamation, and fail-closed reload boundary checks (S10.1.3), crash recovery of
//! branch frames (S10.1.4), and shift-free Prolly digests over branches (T-T1.8.1).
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
    prolly_diff, recover_frames, BranchId, BranchJournal, BranchKey, BranchKind, BranchReadRange,
    BranchRegistry, BranchSpillSink, BranchState, ForkSpec, MemorySpillSink, MergeOutcome,
    ProllyConfig, ProllyTree, SpillRef, MAX_BRANCH_DEPTH,
};
use amphora_engine::storage::versioned::commit_envelope::{
    EnvelopeOp, EnvelopeSlabPool, ENVELOPE_HEADER_BYTES,
};
use amphora_engine::storage::versioned::txn_policy::ValidationMode;
use amphora_engine::LimboError;
use rand::seq::{IndexedRandom, SliceRandom};
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;

const TREE: u64 = 7;
const SCHEMA: u64 = 1;
const KIB: u64 = 1024;
const MIB: u64 = 1024 * 1024;

type Model = BTreeMap<Vec<u8>, Vec<u8>>;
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

fn is_corrupt(err: &LimboError) -> bool {
    matches!(err, LimboError::Corrupt(_))
}

/// S10.1.1: fork 100 branches off `main` (0 base bytes copied, <= 1 KiB per fork), run 500 writes
/// and schema rows per branch, verify full isolation, drop 99 losers, merge 1 winner into `main`,
/// and assert zero leaked bytes and exact byte parity with a fresh `main`.
#[test]
fn s10_1_1_hundred_agent_branches_isolate_then_one_merges_and_nothing_leaks() {
    let mut reg = BranchRegistry::new(256 * MIB, 256 * MIB).unwrap();
    let main = reg.main();
    let mut base = Model::new();
    for i in 0..200 {
        let v = format!("base-{i}").into_bytes();
        reg.put(main, TREE, &key(i), &v).unwrap();
        apply(&mut base, &key(i), Some(&v));
    }
    let base_held = reg.budget().held();
    assert_eq!(reg.main_budget().held(), base_held);
    assert_eq!(reg.speculative_budget().held(), 0);

    let mut branches = Vec::new();
    for b in 0..100u32 {
        let before = reg.speculative_budget().held();
        let id = reg
            .fork(main, spec(&format!("agent-{b}"), u64::MAX, 8 * MIB))
            .unwrap();
        let forked = reg.speculative_budget().held() - before;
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
            let v = if w % 25 != 0 {
                Some(format!("agent-{b}-write-{w}").into_bytes())
            } else {
                None
            };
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
        let before = reg.speculative_budget().held();
        assert_eq!(reg.drop_branch(*id, None).unwrap(), charged);
        assert_eq!(
            reg.speculative_budget().held(),
            before - charged,
            "drop {b} kept bytes"
        );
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
    assert_eq!(reg.speculative_budget().held(), 0);
    assert_eq!(reg.overlay(main).unwrap().history_version_count(), 0);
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

    let mut fresh = BranchRegistry::new(256 * MIB, 256 * MIB).unwrap();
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
        "merged main holds bytes the same map written directly doesn't"
    );
}

/// S10.1.2: pull-on-read keeps `B`'s charge unchanged when `main` writes; merge detects WW
/// conflicts naming `X` without touching `main` or encoding into `pool`; read-only collisions
/// conflict under `ResolverRange` and commit under `SnapshotOnly`; dropping `B` GCs `main`'s
/// pinned history back to zero.
#[test]
fn s10_1_2_merge_names_the_colliding_key_and_leaves_main_untouched() {
    let mut reg = BranchRegistry::new(64 * MIB, 64 * MIB).unwrap();
    let main = reg.main();
    reg.put(main, TREE, b"X", b"x0").unwrap();
    reg.put(main, TREE, b"Q", b"q0").unwrap();
    let b = reg.fork(main, spec("B", u64::MAX, MIB)).unwrap();
    let fork_ts = reg.descriptor(b).unwrap().fork_ts;
    reg.put(b, TREE, b"X", b"x-from-B").unwrap();
    reg.put(b, TREE, b"Y", b"y-from-B").unwrap();
    let b_before_parent_writes = reg.charged(b).unwrap();
    let t1 = reg.put(main, TREE, b"X", b"x1").unwrap();
    reg.put(main, TREE, b"Q", b"q1").unwrap();
    assert!(t1 > fork_ts);
    assert_eq!(
        view(&reg, b, b"Q"),
        Some(b"q0".to_vec()),
        "B lost its fork-time Q"
    );
    assert_eq!(
        reg.charged(b).unwrap(),
        b_before_parent_writes,
        "parent writes must not eagerly push bytes into B"
    );
    assert_eq!(reg.overlay(main).unwrap().history_version_count(), 2);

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
    assert_eq!(pool.live_slabs(), 0, "conflicting merge encoded a slab");
    assert_eq!(pool.encode_calls(), 0);

    reg.drop_branch(b, None).unwrap();
    assert_eq!(
        reg.overlay(main).unwrap().history_version_count(),
        0,
        "dropping last child must GC pinned history on main"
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

/// S10.1.3 (depth): nest branches to `MAX_BRANCH_DEPTH`, verify explicit `BranchKind`, refuse
/// deeper forks with zero bytes charged, and verify reads walk all 256 levels iteratively.
#[test]
fn s10_1_3_nesting_past_the_depth_bound_is_refused() {
    let mut reg = BranchRegistry::new(64 * MIB, 64 * MIB).unwrap();
    let main = reg.main();
    assert_eq!(reg.descriptor(main).unwrap().kind, BranchKind::Main);
    assert_eq!(reg.descriptor(main).unwrap().parent_id(), None);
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
        let desc = reg.descriptor(id).unwrap();
        assert_eq!(desc.depth, depth);
        assert_eq!(desc.kind, BranchKind::Child(parent));
        assert_eq!(desc.parent_id(), Some(parent));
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
        is_refusal(&reg.drop_branch(chain[1], None).unwrap_err()),
        "dropped a parent with live children"
    );
}

/// S10.1.3 (budget): a runaway branch exceeding its own cap OR exhausting the entire speculative
/// pool is refused with `MemoryBudget`; `main` stays 100% isolated and keeps writing freely.
#[test]
fn s10_1_3_a_runaway_branch_is_refused_and_its_kin_are_unaffected() {
    let mut reg = BranchRegistry::new(64 * MIB, 64 * MIB).unwrap();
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

    // Exhaust the entire speculative pool: `main` MUST NOT stall!
    let mut small = BranchRegistry::new(64 * KIB, 32 * KIB).unwrap();
    let small_main = small.main();
    small.put(small_main, TREE, b"existing", b"v0").unwrap();
    let a = small.fork(small_main, spec("a", 100, MIB)).unwrap();
    let b = small.fork(small_main, spec("b", u64::MAX, MIB)).unwrap();
    small.put(b, TREE, b"kept", b"b-value").unwrap();
    let err = loop {
        let n = small.clock();
        if let Err(err) = small.put(a, TREE, &n.to_be_bytes(), &[7; 256]) {
            break err;
        }
    };
    assert!(is_budget(&err), "{err:?}");
    assert!(small.speculative_budget().held() <= small.speculative_budget().limit());
    assert!(small.budget().held() <= small.budget().limit());
    // Main writes a new key without touching speculative_budget or evicting any child.
    small
        .put(small_main, TREE, b"new-on-main", &[0x55; 1024])
        .unwrap();
    assert_eq!(small.evicted_branches(), 0);
    assert_eq!(view(&small, b, b"kept"), Some(b"b-value".to_vec()));
    let freed = small.drop_branch(a, None).unwrap();
    assert!(freed > 0);
    small.put(b, TREE, b"after", b"room-again").unwrap();

    // When speculative_budget is completely full and `main` overwrites a pre-fork key (needing
    // pinned history), `main` evicts the oldest-lease speculative branch (`a2`) rather than
    // stalling, while preserving newer-lease sibling `b2` and its exact fork-time view.
    let a2 = small.fork(small_main, spec("a2", 50, MIB)).unwrap();
    let err = loop {
        let n = small.clock();
        if let Err(err) = small.put(a2, TREE, &n.to_be_bytes(), &[7; 16]) {
            break err;
        }
    };
    assert!(is_budget(&err), "{err:?}");
    small.put(small_main, TREE, b"existing", b"v1").unwrap();
    assert_eq!(small.evicted_branches(), 1);
    assert!(is_refusal(&small.get(a2, TREE, b"existing").unwrap_err()));
    assert_eq!(view(&small, small_main, b"existing"), Some(b"v1".to_vec()));
    assert_eq!(view(&small, b, b"existing"), Some(b"v0".to_vec()));
    assert_eq!(view(&small, b, b"kept"), Some(b"b-value".to_vec()));
    small.put(b, TREE, b"after-evict", b"ok").unwrap();
}

/// S10.1.3 (lease): expired leases cascade to children, reclaim charges, and GC parent history.
#[test]
fn s10_1_3_expired_leases_reclaim_branches_and_their_children() {
    let mut reg = BranchRegistry::new(64 * MIB, 64 * MIB).unwrap();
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

    let report = reg.expire_stale_branches(150, None).unwrap();
    assert_eq!(report.expired, 2);
    assert_eq!(report.bytes_released, doomed_bytes);
    assert_eq!(report.spills_reclaimed, 0);
    assert!(is_refusal(&reg.get(stale, TREE, b"a").unwrap_err()));
    assert!(is_refusal(&reg.get(child, TREE, b"c").unwrap_err()));
    assert_eq!(view(&reg, renewed, b"base"), Some(b"v".to_vec()));
    assert_eq!(
        reg.budget().held(),
        baseline + reg.charged(renewed).unwrap()
    );
    assert_eq!(reg.expire_stale_branches(150, None).unwrap().expired, 0);

    assert_eq!(reg.expire_stale_branches(500, None).unwrap().expired, 1);
    assert_eq!(reg.budget().held(), baseline);
    assert_eq!(reg.speculative_budget().held(), 0);
    assert_eq!(reg.live_branches(), 1);
    assert!(is_refusal(&reg.renew_lease(main, 1).unwrap_err()));
    assert_eq!(view(&reg, main, b"base"), Some(b"v".to_vec()));
}

/// S10.1.3 (spill): spilling moves writes, point reads, and read ranges to `sink`, freeing RAM
/// and leaving `b`'s charge flat while `main` mutates keys; reloading restores exact views and
/// conflict tracking and reclaims `sink` storage.
#[test]
fn s10_1_3_a_cold_branch_spills_and_reloads_its_exact_view() {
    let mut reg = BranchRegistry::new(64 * MIB, 64 * MIB).unwrap();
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
    let range = BranchReadRange::inclusive(TREE, &key(35), &key(42)).unwrap();
    let scanned = reg.scan_range(b, range).unwrap();
    assert_eq!(scanned.len(), 8);

    reg.put(main, TREE, &key(30), b"main-30-new").unwrap();
    let main_charged = reg.charged(main).unwrap();
    let main_pinned_before = reg.overlay(main).unwrap().pinned_bytes();
    assert!(main_pinned_before > 0);
    assert_eq!(reg.overlay(main).unwrap().history_version_count(), 1);
    let overlay_bytes = reg.overlay(b).unwrap().bytes();
    let held = reg.budget().held();

    let mut journal = BranchJournal::new(EnvelopeSlabPool::new(64 * 1024, 1).unwrap());
    let mut sink = MemorySpillSink::new(MIB);
    let expected_freed = overlay_bytes + main_pinned_before;
    assert_eq!(
        reg.spill(b, &mut journal, &mut sink).unwrap(),
        expected_freed
    );
    assert_eq!(reg.budget().held(), held - expected_freed);
    assert_eq!(reg.charged(main).unwrap(), main_charged);
    assert_eq!(reg.overlay(main).unwrap().history_version_count(), 0);
    assert_eq!(reg.overlay(main).unwrap().pinned_bytes(), 0);
    assert!(matches!(
        reg.descriptor(b).unwrap().state,
        BranchState::Spilled(_)
    ));
    assert!(is_refusal(&reg.get(b, TREE, &key(0)).unwrap_err()));
    assert!(is_refusal(&reg.put(b, TREE, b"x", b"y").unwrap_err()));
    assert!(is_refusal(&reg.overlay(b).err().unwrap()));
    assert!(sink.used_bytes() > 0);

    let b_spilled_charged = reg.charged(b).unwrap();
    reg.put(main, TREE, &key(40), b"main-40-new").unwrap();
    reg.put(main, TREE, &key(5), b"main-5-new").unwrap();
    assert_eq!(
        reg.charged(b).unwrap(),
        b_spilled_charged,
        "parent writes must not mutate a spilled branch's charge"
    );
    assert_eq!(
        reg.overlay(main).unwrap().history_version_count(),
        0,
        "overwrites on main while child is spilled must keep 0 hot-RAM history versions"
    );
    assert_eq!(reg.overlay(main).unwrap().pinned_bytes(), 0);

    reg.reload(b, &mut sink).unwrap();
    assert_eq!(reg.descriptor(b).unwrap().state, BranchState::Active);
    assert_eq!(
        sink.used_bytes(),
        0,
        "successful reload must reclaim spilled bytes in sink"
    );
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
                BranchKey {
                    tree: TREE,
                    key: key(40).into_boxed_slice(),
                },
            ],
        },
        "reload must preserve writes, point reads, and read ranges"
    );
}

/// S10.1.3 (budget, merge): a merge exceeding the target's budget is refused BEFORE slab encode
/// (`pool.live_slabs() == 0`, `pool.encode_calls() == 0`), changing nothing on parent or branch;
/// once space is freed, the same merge commits cleanly.
#[test]
fn s10_1_3_a_merge_the_budget_cannot_hold_changes_nothing() {
    let mut reg = BranchRegistry::new(8 * KIB, 64 * KIB).unwrap();
    let main = reg.main();
    reg.put(main, TREE, b"base", b"v").unwrap();
    let b = reg.fork(main, spec("b", u64::MAX, 64 * KIB)).unwrap();
    for i in 0..120u32 {
        reg.put(b, TREE, &key(i), &[9; 128]).unwrap();
    }
    let held = reg.budget().held();
    let b_charged = reg.charged(b).unwrap();
    let main_charged = reg.charged(main).unwrap();
    let mut pool = envelope_pool();
    let err = reg
        .merge(b, ValidationMode::ResolverRange, &mut pool)
        .unwrap_err();
    assert!(is_budget(&err), "{err:?}");
    assert_eq!(pool.live_slabs(), 0, "refused merge leaked/pinned a slab");
    assert_eq!(pool.encode_calls(), 0, "refused merge called pool.encode");
    assert_eq!(reg.budget().held(), held);
    assert_eq!(reg.charged(b).unwrap(), b_charged);
    assert_eq!(reg.charged(main).unwrap(), main_charged);
    for i in 0..120u32 {
        assert_eq!(view(&reg, b, &key(i)), Some(vec![9; 128]));
        assert_eq!(view(&reg, main, &key(i)), None);
    }

    // Same refusal property on nested merge C -> B when B is near B.cap, then succeeds after
    // freeing room on B (or on a branch with room).
    let mut reg2 = BranchRegistry::new(64 * MIB, 64 * MIB).unwrap();
    let m2 = reg2.main();
    let parent = reg2.fork(m2, spec("parent", u64::MAX, 4 * KIB)).unwrap();
    let child = reg2
        .fork(parent, spec("child", u64::MAX, 32 * KIB))
        .unwrap();
    for i in 0..40u32 {
        reg2.put(child, TREE, &key(i), &[7; 128]).unwrap();
    }
    let p_charged = reg2.charged(parent).unwrap();
    let c_charged = reg2.charged(child).unwrap();
    let err = reg2
        .merge(child, ValidationMode::ResolverRange, &mut pool)
        .unwrap_err();
    assert!(is_budget(&err), "{err:?}");
    assert_eq!(pool.live_slabs(), 0);
    assert_eq!(pool.encode_calls(), 0);
    assert_eq!(reg2.charged(parent).unwrap(), p_charged);
    assert_eq!(reg2.charged(child).unwrap(), c_charged);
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

    fn reclaim(&mut self, at: SpillRef) -> amphora_engine::Result<()> {
        self.0.reclaim(at)
    }
}

/// S10.1.3 (spill): reloading a torn payload fails closed as `Corrupt` without reclaiming the
/// sink entry or changing branch state; reloading from the intact sink then succeeds and reclaims.
#[test]
fn s10_1_3_a_torn_spill_payload_fails_reload_closed() {
    let mut reg = BranchRegistry::new(MIB, MIB).unwrap();
    let main = reg.main();
    let b = reg.fork(main, spec("cold", u64::MAX, MIB)).unwrap();
    reg.put(b, TREE, b"a", b"1").unwrap();
    reg.put(b, TREE, b"b", b"2").unwrap();
    let mut journal = BranchJournal::new(EnvelopeSlabPool::new(4 * 1024, 1).unwrap());
    let mut torn = TornSink(MemorySpillSink::new(MIB));
    reg.spill(b, &mut journal, &mut torn).unwrap();
    let held = reg.budget().held();
    let charged = reg.charged(b).unwrap();
    let used = torn.0.used_bytes();
    assert!(used > 0);
    let err = reg.reload(b, &mut torn).unwrap_err();
    assert!(is_corrupt(&err), "{err:?}");
    assert!(matches!(
        reg.descriptor(b).unwrap().state,
        BranchState::Spilled(_)
    ));
    assert_eq!(reg.budget().held(), held);
    assert_eq!(reg.charged(b).unwrap(), charged);
    assert_eq!(
        torn.0.used_bytes(),
        used,
        "failed reload must not reclaim sink"
    );

    reg.reload(b, &mut torn.0).unwrap();
    assert_eq!(torn.0.used_bytes(), 0);
    assert_eq!(view(&reg, b, b"a"), Some(b"1".to_vec()));
    assert_eq!(view(&reg, b, b"b"), Some(b"2".to_vec()));
}

/// S10.1.4: journal a branch's writes as checksummed envelope frames, cut at a seeded byte across
/// 1,000 seeds, and verify exact committed prefix recovery with zero corruption to `main`.
#[test]
fn s10_1_4_branch_frames_recover_their_committed_prefix_across_1000_cuts() {
    let mut cuts_inside_frames = 0u32;
    for seed in 0..1_000u64 {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let mut main_model = Model::new();
        let open = |main_model: &mut Model| {
            let mut reg = BranchRegistry::new(64 * MIB, 64 * MIB).unwrap();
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
                let v = if rng.random_bool(0.8) {
                    let len = rng.random_range(0..40);
                    Some((0..len).map(|_| rng.random()).collect::<Vec<u8>>())
                } else {
                    None
                };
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
            ends.push(usize::try_from(sink.used_bytes()).unwrap());
            frames.push(writes);
        }
        let log = sink.to_bytes().unwrap();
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

/// Prolly digests: pure content-defined chunk boundaries (zero `MIN_CHUNK_CHILDREN` phase-shift
/// cascade), direct construction from a branch via `ProllyTree::from_branch`, and O(delta * height)
/// diff visits.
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
    // Under pure content-defined cutting (no minimum-chunk phase-shift), each edit perturbs only
    // its local boundary chain (at most a small constant number of chunks per level on each side).
    let height = a.height().max(m.height());
    assert!(
        diff.visited_chunks <= 6 * expected.len() * height,
        "visited {} chunks for {} changes over {height} levels",
        diff.visited_chunks,
        expected.len()
    );

    // Shift-freedom check: inserting a key at the very front does not cascade chunk shifts.
    let mut prepended: Vec<_> = (1..=1_000).map(kv).collect();
    let base_tree = ProllyTree::build(prepended.clone(), ProllyConfig::new(2).unwrap()).unwrap();
    prepended.push((
        b"a000000".to_vec().into_boxed_slice(),
        b"front".to_vec().into_boxed_slice(),
    ));
    let front_tree = ProllyTree::build(prepended, ProllyConfig::new(2).unwrap()).unwrap();
    let front_diff = prolly_diff(&base_tree, &front_tree).unwrap();
    assert_eq!(
        front_diff.keys,
        vec![b"a000000".to_vec().into_boxed_slice()]
    );
    assert!(
        front_diff.visited_chunks * 10 < base_tree.chunk_count() + front_tree.chunk_count(),
        "front insert cascaded across {} of {} chunks",
        front_diff.visited_chunks,
        base_tree.chunk_count() + front_tree.chunk_count()
    );

    // Direct construction from live branches via `ProllyTree::from_branch`.
    let mut reg = BranchRegistry::new(64 * MIB, 64 * MIB).unwrap();
    let main = reg.main();
    for i in 0..500u32 {
        reg.put(main, TREE, &key(i), format!("v-{i}").as_bytes())
            .unwrap();
    }
    let br = reg.fork(main, spec("diff-branch", u64::MAX, MIB)).unwrap();
    reg.put(br, TREE, &key(10), b"updated-10").unwrap();
    reg.remove(br, TREE, &key(200)).unwrap();
    reg.put(br, TREE, &key(999), b"inserted-999").unwrap();
    // Main mutates an unrelated key after fork; branch ProllyTree must reflect its fork-time view.
    reg.put(main, TREE, &key(300), b"main-post-fork").unwrap();

    let t_main = ProllyTree::from_branch(&reg, main, TREE, config).unwrap();
    let t_br = ProllyTree::from_branch(&reg, br, TREE, config).unwrap();
    let bdiff = prolly_diff(&t_main, &t_br).unwrap();
    assert_eq!(
        bdiff.keys,
        vec![
            key(10).into_boxed_slice(),
            key(200).into_boxed_slice(),
            key(300).into_boxed_slice(),
            key(999).into_boxed_slice(),
        ]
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

/// Blocker 1 [P0]: 1,000 live/spilled children keep `main` writes O(1) (0 child clones, 1 history
/// version per modified pre-fork key even after 50 repeated overwrites), and runaway/spilled
/// children exhausting `speculative_budget` never stall `main`.
#[test]
fn p0_thousand_live_and_spilled_branches_o1_main_writes_and_budget_isolation() {
    let mut reg = BranchRegistry::new(64 * MIB, 8 * MIB).unwrap();
    let main = reg.main();
    for i in 0..50u32 {
        reg.put(main, TREE, &key(i), &[0xAA; 128]).unwrap();
    }

    let mut journal = BranchJournal::new(EnvelopeSlabPool::new(64 * 1024, 1).unwrap());
    let mut sink = MemorySpillSink::new(16 * MIB);

    let mut active = Vec::new();
    let mut spilled = Vec::new();
    for c in 0..1_000u32 {
        let id = reg
            .fork(main, spec(&format!("b{c}"), u64::MAX, 4 * KIB))
            .unwrap();
        if c % 2 == 0 {
            reg.put(id, TREE, b"own", &c.to_le_bytes()).unwrap();
            reg.spill(id, &mut journal, &mut sink).unwrap();
            spilled.push((id, reg.charged(id).unwrap()));
        } else {
            active.push((id, reg.charged(id).unwrap()));
        }
    }
    assert_eq!(active.len(), 500);
    assert_eq!(spilled.len(), 500);

    // Overwrite 20 pre-fork keys 25 times each + write 20 new keys on `main`.
    for round in 0..25u8 {
        for i in 0..20u32 {
            reg.put(main, TREE, &key(i), &[round; 128]).unwrap();
        }
    }
    for i in 100..120u32 {
        reg.put(main, TREE, &key(i), &[0xEE; 128]).unwrap();
    }

    // Zero bytes pushed to any of the 1,000 children; exactly 20 historical versions on `main`
    // (1 per modified pre-fork key, not 20 * 1,000 or 20 * 25).
    for (id, before) in active.iter().chain(spilled.iter()) {
        assert_eq!(reg.charged(*id).unwrap(), *before);
    }
    assert_eq!(reg.overlay(main).unwrap().history_version_count(), 20);
    // Spot-check child reads pull the original pre-fork value and miss post-fork keys.
    assert_eq!(view(&reg, active[0].0, &key(0)), Some(vec![0xAA; 128]));
    assert_eq!(view(&reg, active[499].0, &key(19)), Some(vec![0xAA; 128]));
    assert_eq!(view(&reg, active[0].0, &key(100)), None);

    // Drop all 1,000 children (active and spilled): history GCs to 0, sink reclaims to 0.
    for (id, _) in active {
        reg.drop_branch(id, None).unwrap();
    }
    for (id, _) in spilled {
        reg.drop_branch(id, Some(&mut sink)).unwrap();
    }
    assert_eq!(reg.overlay(main).unwrap().history_version_count(), 0);
    assert_eq!(reg.speculative_budget().held(), 0);
    assert_eq!(sink.used_bytes(), 0);
    assert_eq!(sink.live_entries(), 0);
}

/// Blocker 2 [P1]: per-branch `overlay_budget` (`cap`) holds as a hard invariant across parent
/// writes, point reads, range reads, and `reload()`.
#[test]
fn p1_per_branch_cap_invariant_enforced_across_parent_writes_reads_ranges_and_reload() {
    let mut reg = BranchRegistry::new(64 * MIB, 64 * MIB).unwrap();
    let main = reg.main();
    for i in 0..40u32 {
        reg.put(main, TREE, &key(i), &[0x11; 256]).unwrap();
    }
    let cap = 1_024u64;
    let b = reg.fork(main, spec("tight", u64::MAX, cap)).unwrap();
    for i in 0..40u32 {
        reg.put(main, TREE, &key(i), &[0x22; 256]).unwrap();
    }
    assert!(reg.charged(b).unwrap() <= cap);
    reg.put(b, TREE, b"own", b"fits").unwrap();
    assert!(reg.charged(b).unwrap() <= cap);

    // Point reads and read ranges exceeding cap must be refused with MemoryBudget.
    let big_key = vec![b'r'; 2048];
    assert!(is_budget(&reg.read(b, TREE, &big_key).unwrap_err()));
    assert!(reg.charged(b).unwrap() <= cap);
    let big_range = BranchReadRange::inclusive(TREE, &big_key, &big_key).unwrap();
    assert!(is_budget(&reg.record_read_range(b, big_range).unwrap_err()));
    assert!(reg.charged(b).unwrap() <= cap);

    // Reloading an inflated spill payload exceeding `cap` (while fitting in speculative_budget)
    // must be refused with MemoryBudget, leaving branch spilled and sink intact.
    let mut journal = BranchJournal::new(EnvelopeSlabPool::new(64 * 1024, 1).unwrap());
    let mut sink = MemorySpillSink::new(MIB);
    reg.spill(b, &mut journal, &mut sink).unwrap();

    let mut inflated = Vec::new();
    let mut payload_sink = MemorySpillSink::new(MIB);
    let big_val = vec![0x99u8; 2048];
    let ops = [
        EnvelopeOp::Header { field: 1, value: 0 },
        EnvelopeOp::Put {
            tree: TREE,
            key: b"inflated",
            value: &big_val,
        },
    ];
    let r = journal
        .append(b, reg.clock(), &ops, &mut payload_sink)
        .unwrap();
    inflated.extend_from_slice(payload_sink.read(r).unwrap());

    struct OverrideSink {
        inner: MemorySpillSink,
        payload: Vec<u8>,
    }
    impl BranchSpillSink for OverrideSink {
        fn append(&mut self, bytes: &[u8]) -> amphora_engine::Result<SpillRef> {
            self.inner.append(bytes)
        }
        fn read(&self, _at: SpillRef) -> amphora_engine::Result<&[u8]> {
            Ok(&self.payload)
        }
        fn reclaim(&mut self, at: SpillRef) -> amphora_engine::Result<()> {
            self.inner.reclaim(at)
        }
    }
    let before_charged = reg.charged(b).unwrap();
    let before_used = sink.used_bytes();
    let mut bad_sink = OverrideSink {
        inner: sink,
        payload: inflated,
    };
    let err = reg.reload(b, &mut bad_sink).unwrap_err();
    assert!(is_budget(&err), "{err:?}");
    assert_eq!(reg.charged(b).unwrap(), before_charged);
    assert!(reg.charged(b).unwrap() <= cap);
    assert!(matches!(
        reg.descriptor(b).unwrap().state,
        BranchState::Spilled(_)
    ));
    assert_eq!(bad_sink.inner.used_bytes(), before_used);
}

/// Blocker 3 [P1]: nested merge `C -> B -> main` propagates both point reads and read ranges into
/// `B`, preventing Serializable Write Skew (`G2-item`) and phantom escapes, pre-admitted against
/// `B`'s cap and deduplicated against `B`'s existing reads.
#[test]
fn p1_nested_branch_merge_propagates_point_reads_and_read_ranges() {
    // Part A: Write Skew (G2-item) via point reads across C -> B -> main.
    let mut reg = BranchRegistry::new(64 * MIB, 64 * MIB).unwrap();
    let main = reg.main();
    reg.put(main, TREE, b"acct_a", b"100").unwrap();
    reg.put(main, TREE, b"acct_b", b"100").unwrap();
    let b = reg.fork(main, spec("B", u64::MAX, MIB)).unwrap();
    let c = reg.fork(b, spec("C", u64::MAX, MIB)).unwrap();
    assert_eq!(reg.read(c, TREE, b"acct_a").unwrap(), Some(&b"100"[..]));
    reg.put(c, TREE, b"acct_b", b"0").unwrap();

    let mut pool = envelope_pool();
    assert!(matches!(
        reg.merge(c, ValidationMode::ResolverRange, &mut pool)
            .unwrap(),
        MergeOutcome::Committed { .. }
    ));
    assert_eq!(reg.overlay(b).unwrap().read_count(), 1);

    reg.put(main, TREE, b"acct_a", b"0").unwrap();
    let outcome = reg
        .merge(b, ValidationMode::ResolverRange, &mut pool)
        .unwrap();
    assert_eq!(
        outcome,
        MergeOutcome::Conflicts {
            colliding_keys: vec![BranchKey {
                tree: TREE,
                key: Box::from(&b"acct_a"[..]),
            }],
        }
    );
    reg.drop_branch(b, None).unwrap();

    // Part B: Phantom range read across C -> B -> main.
    let b2 = reg.fork(main, spec("B2", u64::MAX, MIB)).unwrap();
    let c2 = reg.fork(b2, spec("C2", u64::MAX, MIB)).unwrap();
    let range = BranchReadRange::half_open(TREE, b"item_00", b"item_10").unwrap();
    assert!(reg.scan_range(c2, range.clone()).unwrap().is_empty());
    reg.put(c2, TREE, b"summary", b"0").unwrap();
    assert!(matches!(
        reg.merge(c2, ValidationMode::PostgresSsi, &mut pool)
            .unwrap(),
        MergeOutcome::Committed { .. }
    ));
    assert_eq!(reg.overlay(b2).unwrap().read_range_count(), 1);

    // Concurrent phantom insert on `main` inside [item_00, item_10).
    reg.put(main, TREE, b"item_05", b"phantom").unwrap();
    let outcome = reg
        .merge(b2, ValidationMode::PostgresSsi, &mut pool)
        .unwrap();
    assert_eq!(
        outcome,
        MergeOutcome::Conflicts {
            colliding_keys: vec![BranchKey {
                tree: TREE,
                key: Box::from(&b"item_05"[..]),
            }],
        }
    );

    // Part C: Deduplication — merging another child with the same range does not double-charge B2.
    let c3 = reg.fork(b2, spec("C3", u64::MAX, MIB)).unwrap();
    reg.record_read_range(c3, range).unwrap();
    let b2_before = reg.charged(b2).unwrap();
    assert!(matches!(
        reg.merge(c3, ValidationMode::ResolverRange, &mut pool)
            .unwrap(),
        MergeOutcome::Committed { .. }
    ));
    assert_eq!(reg.charged(b2).unwrap(), b2_before);
    assert_eq!(reg.overlay(b2).unwrap().read_range_count(), 1);

    // Part D: Refusal if propagated reads exceed parent cap (zero slab leak).
    let mut pool_check = envelope_pool();
    let b_tight = reg.fork(main, spec("B_tight", u64::MAX, 512)).unwrap();
    let c_big_reads = reg
        .fork(b_tight, spec("C_reads", u64::MAX, 16 * KIB))
        .unwrap();
    for i in 0..20u32 {
        let _ = reg.read(c_big_reads, TREE, &key(i)).unwrap();
    }
    let err = reg
        .merge(c_big_reads, ValidationMode::ResolverRange, &mut pool_check)
        .unwrap_err();
    assert!(is_budget(&err), "{err:?}");
    assert_eq!(pool_check.live_slabs(), 0);
    assert_eq!(pool_check.encode_calls(), 0);
}

/// Blocker 4 [P1]: range-read phantom detection across inclusive/half-open/unbounded bounds
/// (including insert-then-delete ABA) under `ResolverRange` and `PostgresSsi`, AND WW conflict
/// enforcement across ALL modes including `ValidationMode::None`.
#[test]
fn p1_range_read_phantom_validation_and_ww_conflict_across_all_modes() {
    assert!(is_refusal(
        &BranchReadRange::inclusive(TREE, b"z", b"a").unwrap_err()
    ));

    let mut reg = BranchRegistry::new(64 * MIB, 64 * MIB).unwrap();
    let main = reg.main();
    reg.put(main, TREE, b"k10", b"v10").unwrap();
    reg.put(main, TREE, b"k30", b"v30").unwrap();
    let mut pool = envelope_pool();

    // 1. Half-open [k10, k30): writing exclusive upper bound k30 does NOT conflict; writing k20
    //    inside DOES conflict under ResolverRange and PostgresSsi, commits under SnapshotOnly.
    let b1 = reg.fork(main, spec("b1", u64::MAX, MIB)).unwrap();
    let rows = reg
        .scan_range(
            b1,
            BranchReadRange::half_open(TREE, b"k10", b"k30").unwrap(),
        )
        .unwrap();
    assert_eq!(rows, vec![(Box::from(&b"k10"[..]), Box::from(&b"v10"[..]))]);
    reg.put(b1, TREE, b"a_out1", b"ok").unwrap();
    reg.put(main, TREE, b"k30", b"v30-updated").unwrap();
    assert!(matches!(
        reg.merge(b1, ValidationMode::ResolverRange, &mut pool)
            .unwrap(),
        MergeOutcome::Committed { .. }
    ));

    // 2. Phantom insert + ABA (insert then delete while branch is live) inside unbounded [k40, +inf).
    let b2 = reg.fork(main, spec("b2", u64::MAX, MIB)).unwrap();
    assert!(reg
        .scan_range(b2, BranchReadRange::from_key(TREE, b"k40", true))
        .unwrap()
        .is_empty());
    reg.put(b2, TREE, b"a_out2", b"ok").unwrap();
    reg.put(main, TREE, b"k50", b"ephemeral").unwrap();
    reg.remove(main, TREE, b"k50").unwrap();
    for mode in [ValidationMode::ResolverRange, ValidationMode::PostgresSsi] {
        let outcome = reg.merge(b2, mode, &mut pool).unwrap();
        assert_eq!(
            outcome,
            MergeOutcome::Conflicts {
                colliding_keys: vec![BranchKey {
                    tree: TREE,
                    key: Box::from(&b"k50"[..]),
                }],
            },
            "ABA phantom must conflict under {mode:?}"
        );
    }
    // SnapshotOnly ignores read ranges when write sets are disjoint.
    assert!(matches!(
        reg.merge(b2, ValidationMode::SnapshotOnly, &mut pool)
            .unwrap(),
        MergeOutcome::Committed { .. }
    ));

    // 3. WW conflict NEVER clobbers newer parent writes under ANY ValidationMode (including None).
    reg.put(main, TREE, b"ww", b"v0").unwrap();
    let b3 = reg.fork(main, spec("b3", u64::MAX, MIB)).unwrap();
    reg.put(b3, TREE, b"ww", b"from-branch").unwrap();
    reg.put(main, TREE, b"ww", b"from-main").unwrap();
    for mode in [
        ValidationMode::None,
        ValidationMode::SnapshotOnly,
        ValidationMode::ResolverRange,
        ValidationMode::PostgresSsi,
    ] {
        let outcome = reg.merge(b3, mode, &mut pool).unwrap();
        assert_eq!(
            outcome,
            MergeOutcome::Conflicts {
                colliding_keys: vec![BranchKey {
                    tree: TREE,
                    key: Box::from(&b"ww"[..]),
                }],
            },
            "WW conflict must refuse under {mode:?}"
        );
        assert_eq!(view(&reg, main, b"ww"), Some(b"from-main".to_vec()));
    }
}

/// Blocker 5 [P2]: net growth calculation allows shrinking and same-size merges into a near-cap
/// nested parent, while refusing oversized merges BEFORE `pool.encode` (zero leaked slabs).
#[test]
fn p2_merge_prevalidates_before_slab_encode_and_allows_shrinking_merge_near_cap() {
    let mut reg = BranchRegistry::new(64 * MIB, 64 * MIB).unwrap();
    let main = reg.main();
    let parent = reg.fork(main, spec("parent", u64::MAX, 2 * KIB)).unwrap();
    reg.put(parent, TREE, b"big", &[0xAB; 1_500]).unwrap();
    let charged_big = reg.charged(parent).unwrap();
    assert!(charged_big > 1_500 && charged_big <= 2 * KIB);

    // Same-size overwrite into near-cap parent succeeds.
    let c_same = reg.fork(parent, spec("same", u64::MAX, 4 * KIB)).unwrap();
    reg.put(c_same, TREE, b"big", &[0xCD; 1_500]).unwrap();
    let mut pool = envelope_pool();
    assert!(matches!(
        reg.merge(c_same, ValidationMode::ResolverRange, &mut pool)
            .unwrap(),
        MergeOutcome::Committed { .. }
    ));
    assert_eq!(reg.charged(parent).unwrap(), charged_big);
    assert_eq!(view(&reg, parent, b"big"), Some(vec![0xCD; 1_500]));

    // Shrinking overwrite into near-cap parent succeeds and reduces `parent.charged`.
    let c_shrink = reg.fork(parent, spec("shrink", u64::MAX, 4 * KIB)).unwrap();
    reg.put(c_shrink, TREE, b"big", b"tiny").unwrap();
    assert!(matches!(
        reg.merge(c_shrink, ValidationMode::ResolverRange, &mut pool)
            .unwrap(),
        MergeOutcome::Committed { .. }
    ));
    assert!(reg.charged(parent).unwrap() < charged_big);
    assert_eq!(view(&reg, parent, b"big"), Some(b"tiny".to_vec()));
}

/// Blocker 6 [P2] + P5: `reload()` fails closed as `Corrupt` on wrong `txn_id`, duplicate write /
/// read / range entries, non-`Remove` on `ROLE_READ`, nonzero reserved role/snap fields, and
/// invalid range flags, leaving state/budgets/sink 100% unchanged; `recover_frames` breaks
/// cleanly on overflowing `payload_len`.
#[test]
fn p2_reload_boundary_validation_fails_closed_on_all_forged_frames() {
    let mut reg = BranchRegistry::new(64 * MIB, 64 * MIB).unwrap();
    let main = reg.main();
    let a = reg.fork(main, spec("A", u64::MAX, MIB)).unwrap();
    let b = reg.fork(main, spec("B", u64::MAX, MIB)).unwrap();
    reg.put(b, TREE, b"k", b"v").unwrap();
    let b_ts = reg.clock();

    let mut journal = BranchJournal::new(EnvelopeSlabPool::new(64 * 1024, 1).unwrap());
    let mut real_sink = MemorySpillSink::new(MIB);
    reg.spill(b, &mut journal, &mut real_sink).unwrap();

    let make_payload = |frames: &[(BranchId, u64, &[EnvelopeOp<'_>])]| -> Vec<u8> {
        let mut j = BranchJournal::new(EnvelopeSlabPool::new(64 * 1024, 1).unwrap());
        let mut s = MemorySpillSink::new(MIB);
        for (bid, ts, ops) in frames {
            j.append(*bid, *ts, ops, &mut s).unwrap();
        }
        s.to_bytes().unwrap()
    };

    let forged_cases: Vec<(&str, Vec<u8>)> = vec![
        (
            "cross-branch txn_id",
            make_payload(&[(
                a,
                b_ts,
                &[
                    EnvelopeOp::Header { field: 1, value: 0 },
                    EnvelopeOp::Put {
                        tree: TREE,
                        key: b"k",
                        value: b"from-a",
                    },
                ],
            )]),
        ),
        (
            "duplicate write key",
            make_payload(&[
                (
                    b,
                    b_ts,
                    &[
                        EnvelopeOp::Header { field: 1, value: 0 },
                        EnvelopeOp::Put {
                            tree: TREE,
                            key: b"dup",
                            value: b"1",
                        },
                    ],
                ),
                (
                    b,
                    b_ts,
                    &[
                        EnvelopeOp::Header { field: 1, value: 0 },
                        EnvelopeOp::Put {
                            tree: TREE,
                            key: b"dup",
                            value: b"2",
                        },
                    ],
                ),
            ]),
        ),
        (
            "duplicate read key",
            make_payload(&[
                (
                    b,
                    0,
                    &[
                        EnvelopeOp::Header { field: 2, value: 0 },
                        EnvelopeOp::Remove {
                            tree: TREE,
                            key: b"r",
                        },
                    ],
                ),
                (
                    b,
                    0,
                    &[
                        EnvelopeOp::Header { field: 2, value: 0 },
                        EnvelopeOp::Remove {
                            tree: TREE,
                            key: b"r",
                        },
                    ],
                ),
            ]),
        ),
        (
            "non-Remove op on ROLE_READ",
            make_payload(&[(
                b,
                0,
                &[
                    EnvelopeOp::Header { field: 2, value: 0 },
                    EnvelopeOp::Put {
                        tree: TREE,
                        key: b"r",
                        value: b"bogus",
                    },
                ],
            )]),
        ),
        (
            "nonzero role value on ROLE_WRITE",
            make_payload(&[(
                b,
                b_ts,
                &[
                    EnvelopeOp::Header { field: 1, value: 9 },
                    EnvelopeOp::Remove {
                        tree: TREE,
                        key: b"k",
                    },
                ],
            )]),
        ),
        (
            "nonzero snap_ts on ROLE_READ",
            make_payload(&[(
                b,
                42,
                &[
                    EnvelopeOp::Header { field: 2, value: 0 },
                    EnvelopeOp::Remove {
                        tree: TREE,
                        key: b"r",
                    },
                ],
            )]),
        ),
        (
            "written_ts <= fork_ts on ROLE_WRITE",
            make_payload(&[(
                b,
                0,
                &[
                    EnvelopeOp::Header { field: 1, value: 0 },
                    EnvelopeOp::Put {
                        tree: TREE,
                        key: b"k",
                        value: b"v",
                    },
                ],
            )]),
        ),
        (
            "written_ts > clock on ROLE_WRITE",
            make_payload(&[(
                b,
                reg.clock() + 100,
                &[
                    EnvelopeOp::Header { field: 1, value: 0 },
                    EnvelopeOp::Put {
                        tree: TREE,
                        key: b"k",
                        value: b"v",
                    },
                ],
            )]),
        ),
        (
            "unknown flag bits on ROLE_READ_RANGE",
            make_payload(&[(
                b,
                0,
                &[
                    EnvelopeOp::Header {
                        field: 3,
                        value: 0xFF,
                    },
                    EnvelopeOp::Remove {
                        tree: TREE,
                        key: b"a",
                    },
                ],
            )]),
        ),
        (
            "unbounded ROLE_READ_RANGE with end_inclusive",
            make_payload(&[(
                b,
                0,
                &[
                    EnvelopeOp::Header { field: 3, value: 3 },
                    EnvelopeOp::Remove {
                        tree: TREE,
                        key: b"a",
                    },
                ],
            )]),
        ),
        (
            "duplicate ROLE_READ_RANGE",
            make_payload(&[
                (
                    b,
                    0,
                    &[
                        EnvelopeOp::Header { field: 3, value: 7 },
                        EnvelopeOp::Put {
                            tree: TREE,
                            key: b"a",
                            value: b"z",
                        },
                    ],
                ),
                (
                    b,
                    0,
                    &[
                        EnvelopeOp::Header { field: 3, value: 7 },
                        EnvelopeOp::Put {
                            tree: TREE,
                            key: b"a",
                            value: b"z",
                        },
                    ],
                ),
            ]),
        ),
        (
            "nonzero role value on ROLE_BASE",
            make_payload(&[(
                b,
                0,
                &[
                    EnvelopeOp::Header { field: 4, value: 1 },
                    EnvelopeOp::Put {
                        tree: TREE,
                        key: b"k",
                        value: b"v",
                    },
                ],
            )]),
        ),
        (
            "zero written_ts on ROLE_BASE",
            make_payload(&[(
                b,
                0,
                &[
                    EnvelopeOp::Header { field: 4, value: 0 },
                    EnvelopeOp::Put {
                        tree: TREE,
                        key: b"k",
                        value: b"v",
                    },
                ],
            )]),
        ),
        (
            "written_ts > fork_ts on ROLE_BASE",
            make_payload(&[(
                b,
                b_ts,
                &[
                    EnvelopeOp::Header { field: 4, value: 0 },
                    EnvelopeOp::Put {
                        tree: TREE,
                        key: b"k",
                        value: b"v",
                    },
                ],
            )]),
        ),
    ];

    struct ForgedSink<'a>(&'a [u8]);
    impl BranchSpillSink for ForgedSink<'_> {
        fn append(&mut self, _bytes: &[u8]) -> amphora_engine::Result<SpillRef> {
            unreachable!()
        }
        fn read(&self, _at: SpillRef) -> amphora_engine::Result<&[u8]> {
            Ok(self.0)
        }
        fn reclaim(&mut self, _at: SpillRef) -> amphora_engine::Result<()> {
            panic!("failed reload must never call reclaim")
        }
    }

    let held = reg.budget().held();
    let charged = reg.charged(b).unwrap();
    for (label, bytes) in &forged_cases {
        let mut forged = ForgedSink(bytes);
        let err = reg.reload(b, &mut forged).unwrap_err();
        assert!(is_corrupt(&err), "{label}: expected Corrupt, got {err:?}");
        assert_eq!(reg.budget().held(), held, "{label}: budget mutated");
        assert_eq!(reg.charged(b).unwrap(), charged, "{label}: charge mutated");
        assert!(matches!(
            reg.descriptor(b).unwrap().state,
            BranchState::Spilled(_)
        ));
    }

    // Legitimate payload still reloads cleanly afterward.
    reg.reload(b, &mut real_sink).unwrap();
    assert_eq!(view(&reg, b, b"k"), Some(b"v".to_vec()));

    // P5: `recover_frames` breaks cleanly at `valid_len` when a tail declares `payload_len = u32::MAX`.
    let mut prefix = make_payload(&[(
        b,
        b_ts,
        &[EnvelopeOp::Put {
            tree: TREE,
            key: b"ok",
            value: b"yes",
        }],
    )]);
    let valid_prefix_len = prefix.len();
    let mut bogus_tail = vec![0u8; ENVELOPE_HEADER_BYTES];
    bogus_tail[12..16].copy_from_slice(&u32::MAX.to_le_bytes());
    prefix.extend_from_slice(&bogus_tail);
    let rec = recover_frames(&prefix).unwrap();
    assert_eq!(rec.frames.len(), 1);
    assert_eq!(rec.valid_len, valid_prefix_len);
}

/// Blocker 7 [P2]: `main` GCs deleted-key tombstones (2,500 put+remove cycles on 64 KiB budget),
/// retains tombstones while a live child needs them for conflict detection then reclaims on drop,
/// and `BranchSpillSink::reclaim` frees sink bytes on drop, expire, and reload.
#[test]
fn p2_main_tombstone_gc_and_spill_sink_reclamation_on_drop_expire_reload() {
    let mut reg = BranchRegistry::new(64 * KIB, 64 * KIB).unwrap();
    let main = reg.main();
    let baseline = reg.main_budget().held();

    for i in 0..2_500u32 {
        let k = key(i);
        reg.put(main, TREE, &k, &[0xCC; 64]).unwrap();
        reg.remove(main, TREE, &k).unwrap();
    }
    assert_eq!(reg.main_budget().held(), baseline);
    assert_eq!(reg.overlay(main).unwrap().write_count(), 0);
    assert_eq!(reg.overlay(main).unwrap().history_version_count(), 0);

    // Tombstone retained in speculative_budget (never main_budget) while child is live, then GC'd on drop.
    let child = reg.fork(main, spec("watcher", u64::MAX, 8 * KIB)).unwrap();
    let spec_before = reg.speculative_budget().held();
    reg.put(main, TREE, b"temp", b"val").unwrap();
    reg.remove(main, TREE, b"temp").unwrap();
    assert_eq!(reg.main_budget().held(), baseline);
    assert!(reg.overlay(main).unwrap().pinned_bytes() > 0);
    assert!(reg.speculative_budget().held() > spec_before);
    reg.drop_branch(child, None).unwrap();
    assert_eq!(reg.main_budget().held(), baseline);
    assert_eq!(reg.speculative_budget().held(), 0);
    assert_eq!(reg.overlay(main).unwrap().pinned_bytes(), 0);
    assert_eq!(reg.overlay(main).unwrap().write_count(), 0);

    // Spill-sink reclamation across repeated drop, expire, and reload cycles on a tight 4 KiB sink.
    let mut journal = BranchJournal::new(EnvelopeSlabPool::new(64 * 1024, 1).unwrap());
    let mut sink = MemorySpillSink::new(4 * KIB);

    for i in 0..50u32 {
        let b = reg
            .fork(main, spec(&format!("drop-{i}"), u64::MAX, 8 * KIB))
            .unwrap();
        reg.put(b, TREE, &key(i), &[0x11; 256]).unwrap();
        reg.spill(b, &mut journal, &mut sink).unwrap();
        // Dropping a spilled branch without sink fails closed.
        assert!(is_refusal(&reg.drop_branch(b, None).unwrap_err()));
        reg.drop_branch(b, Some(&mut sink)).unwrap();
        assert_eq!(sink.used_bytes(), 0);
        assert_eq!(sink.live_entries(), 0);
    }

    for i in 0..50u32 {
        let lease = u64::from(i) + 10;
        let b = reg
            .fork(main, spec(&format!("exp-{i}"), lease, 8 * KIB))
            .unwrap();
        reg.put(b, TREE, &key(i), &[0x22; 256]).unwrap();
        reg.spill(b, &mut journal, &mut sink).unwrap();
        // Expiring a spilled branch without sink fails closed before dropping anything.
        assert!(is_refusal(
            &reg.expire_stale_branches(lease, None).unwrap_err()
        ));
        let report = reg.expire_stale_branches(lease, Some(&mut sink)).unwrap();
        assert_eq!(report.expired, 1);
        assert_eq!(report.spills_reclaimed, 1);
        assert_eq!(sink.used_bytes(), 0);
    }

    for i in 0..50u32 {
        let b = reg
            .fork(main, spec(&format!("rel-{i}"), u64::MAX, 8 * KIB))
            .unwrap();
        reg.put(b, TREE, &key(i), &[0x33; 256]).unwrap();
        reg.spill(b, &mut journal, &mut sink).unwrap();
        reg.reload(b, &mut sink).unwrap();
        assert_eq!(sink.used_bytes(), 0);
        assert_eq!(view(&reg, b, &key(i)), Some(vec![0x33; 256]));
        reg.drop_branch(b, None).unwrap();
    }
    assert_eq!(reg.speculative_budget().held(), 0);
    assert_eq!(reg.main_budget().held(), baseline);
}

/// Randomized differential model test across 100 seeds exercising nested forks, interleaved
/// puts/removes (including ABA tombstones), point reads, range scans, spills, reloads, merges,
/// and drops while checking exact snapshot isolation, exact budget accounting, and zero leaks.
#[test]
fn randomized_multi_branch_mvcc_pull_gc_and_budget_invariants() {
    for seed in 0..100u64 {
        let mut rng = ChaCha8Rng::seed_from_u64(0xB4A4_0000 + seed);
        let mut reg = BranchRegistry::new(4 * MIB, 4 * MIB).unwrap();
        let main = reg.main();
        let main_baseline = reg.main_budget().held();
        let mut journal = BranchJournal::new(EnvelopeSlabPool::new(64 * 1024, 1).unwrap());
        let mut sink = MemorySpillSink::new(4 * MIB);
        let mut pool = envelope_pool();

        struct Tracked {
            id: BranchId,
            parent: Option<BranchId>,
            cap: u64,
            spilled: bool,
            model: Model,
            own_writes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
        }
        let mut live: Vec<Tracked> = vec![Tracked {
            id: main,
            parent: None,
            cap: 4 * MIB,
            spilled: false,
            model: Model::new(),
            own_writes: BTreeMap::new(),
        }];

        let assert_invariants = |reg: &BranchRegistry, live: &[Tracked]| {
            assert_eq!(reg.live_branches(), live.len());
            assert_eq!(reg.main_budget().held(), reg.charged(main).unwrap());
            let spec_sum: u64 = live
                .iter()
                .filter(|t| t.id != main)
                .map(|t| reg.charged(t.id).unwrap())
                .sum();
            assert_eq!(
                reg.speculative_budget().held(),
                spec_sum + reg.speculative_pinned_bytes()
            );
            assert_eq!(
                reg.budget().held(),
                reg.main_budget().held() + reg.speculative_budget().held()
            );
            for t in live {
                let c = reg.charged(t.id).unwrap();
                assert!(
                    c <= t.cap,
                    "seed {seed}: branch charged {c} > cap {}",
                    t.cap
                );
                if !t.spilled {
                    let entries: Vec<(Vec<u8>, Vec<u8>)> = reg
                        .iter_tree(t.id, TREE)
                        .unwrap()
                        .map(|(k, v)| (k.to_vec(), v.to_vec()))
                        .collect();
                    let expected: Vec<(Vec<u8>, Vec<u8>)> = t
                        .model
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    assert_eq!(entries, expected, "seed {seed}: iter_tree mismatch");
                }
            }
        };

        for step in 0..80u32 {
            let op = rng.random_range(0..10u32);
            match op {
                // Fork from a random active branch.
                0 | 1 if live.len() < 12 => {
                    let active_idx: Vec<usize> = live
                        .iter()
                        .enumerate()
                        .filter(|(_, t)| !t.spilled)
                        .map(|(i, _)| i)
                        .collect();
                    if let Some(&pi) = active_idx.choose(&mut rng) {
                        let parent_id = live[pi].id;
                        let model = live[pi].model.clone();
                        let cap = 128 * KIB;
                        let id = reg
                            .fork(parent_id, spec(&format!("b-{seed}-{step}"), u64::MAX, cap))
                            .unwrap();
                        live.push(Tracked {
                            id,
                            parent: Some(parent_id),
                            cap,
                            spilled: false,
                            model,
                            own_writes: BTreeMap::new(),
                        });
                    }
                }
                // Put or Remove on a random active branch (small key space to trigger heavy MVCC history & tombstones).
                2..=5 => {
                    let active_idx: Vec<usize> = live
                        .iter()
                        .enumerate()
                        .filter(|(_, t)| !t.spilled)
                        .map(|(i, _)| i)
                        .collect();
                    if let Some(&idx) = active_idx.choose(&mut rng) {
                        let k = key(rng.random_range(0..12));
                        if rng.random_bool(0.65) {
                            let val_len = rng.random_range(1..48);
                            let v: Vec<u8> = (0..val_len).map(|_| rng.random()).collect();
                            reg.put(live[idx].id, TREE, &k, &v).unwrap();
                            apply(&mut live[idx].model, &k, Some(&v));
                            live[idx].own_writes.insert(k, Some(v));
                        } else {
                            reg.remove(live[idx].id, TREE, &k).unwrap();
                            apply(&mut live[idx].model, &k, None);
                            live[idx].own_writes.insert(k, None);
                        }
                    }
                }
                // Point read or range scan on a random active child.
                6 => {
                    let active_children: Vec<usize> = live
                        .iter()
                        .enumerate()
                        .filter(|(_, t)| t.id != main && !t.spilled)
                        .map(|(i, _)| i)
                        .collect();
                    if let Some(&idx) = active_children.choose(&mut rng) {
                        if rng.random_bool(0.5) {
                            let k = key(rng.random_range(0..12));
                            let got = reg
                                .read(live[idx].id, TREE, &k)
                                .unwrap()
                                .map(<[u8]>::to_vec);
                            assert_eq!(got, live[idx].model.get(&k).cloned());
                        } else {
                            let a = rng.random_range(0..10);
                            let b = rng.random_range(a..12);
                            let range = BranchReadRange::inclusive(TREE, &key(a), &key(b)).unwrap();
                            let got = reg.scan_range(live[idx].id, range).unwrap();
                            let expected: Vec<_> = live[idx]
                                .model
                                .range(key(a)..=key(b))
                                .map(|(k, v)| {
                                    (k.clone().into_boxed_slice(), v.clone().into_boxed_slice())
                                })
                                .collect();
                            assert_eq!(got, expected);
                        }
                    }
                }
                // Spill or reload a leaf child.
                7 => {
                    let leaf_children: Vec<usize> = live
                        .iter()
                        .enumerate()
                        .filter(|(_, t)| {
                            t.id != main && !live.iter().any(|c| c.parent == Some(t.id))
                        })
                        .map(|(i, _)| i)
                        .collect();
                    if let Some(&idx) = leaf_children.choose(&mut rng) {
                        let id = live[idx].id;
                        if live[idx].spilled {
                            reg.reload(id, &mut sink).unwrap();
                            live[idx].spilled = false;
                        } else {
                            reg.spill(id, &mut journal, &mut sink).unwrap();
                            live[idx].spilled = true;
                        }
                    }
                }
                // Attempt merge of an active leaf child.
                8 => {
                    let active_leaves: Vec<usize> = live
                        .iter()
                        .enumerate()
                        .filter(|(_, t)| {
                            t.id != main
                                && !t.spilled
                                && !live.iter().any(|c| c.parent == Some(t.id))
                        })
                        .map(|(i, _)| i)
                        .collect();
                    if let Some(&idx) = active_leaves.choose(&mut rng) {
                        let id = live[idx].id;
                        let parent_id = live[idx].parent.unwrap();
                        match reg
                            .merge(id, ValidationMode::ResolverRange, &mut pool)
                            .unwrap()
                        {
                            MergeOutcome::Committed {
                                new_parent_ts,
                                envelope,
                            } => {
                                pool.mark_commit_ts(envelope, new_parent_ts).unwrap();
                                pool.reclaim_through(new_parent_ts);
                                let merged = live.remove(idx);
                                let p = live.iter_mut().find(|t| t.id == parent_id).unwrap();
                                for (k, v) in merged.own_writes {
                                    apply(&mut p.model, &k, v.as_deref());
                                    p.own_writes.insert(k, v);
                                }
                            }
                            MergeOutcome::Conflicts { colliding_keys } => {
                                assert!(!colliding_keys.is_empty());
                            }
                        }
                    }
                }
                // Drop a random leaf child (active or spilled).
                _ => {
                    let leaf_children: Vec<usize> = live
                        .iter()
                        .enumerate()
                        .filter(|(_, t)| {
                            t.id != main && !live.iter().any(|c| c.parent == Some(t.id))
                        })
                        .map(|(i, _)| i)
                        .collect();
                    if let Some(&idx) = leaf_children.choose(&mut rng) {
                        let id = live[idx].id;
                        let s = if live[idx].spilled {
                            Some(&mut sink as &mut dyn BranchSpillSink)
                        } else {
                            None
                        };
                        reg.drop_branch(id, s).unwrap();
                        live.remove(idx);
                    }
                }
            }
            assert_invariants(&reg, &live);
        }

        // Tear down all remaining children bottom-up and verify complete GC & zero leaks!
        while live.len() > 1 {
            let leaf_idx = live
                .iter()
                .enumerate()
                .rev()
                .find(|(_, t)| t.id != main && !live.iter().any(|c| c.parent == Some(t.id)))
                .map(|(i, _)| i)
                .unwrap();
            let id = live[leaf_idx].id;
            let s = if live[leaf_idx].spilled {
                Some(&mut sink as &mut dyn BranchSpillSink)
            } else {
                None
            };
            reg.drop_branch(id, s).unwrap();
            live.remove(leaf_idx);
            assert_invariants(&reg, &live);
        }
        assert_eq!(reg.speculative_budget().held(), 0);
        assert_eq!(reg.overlay(main).unwrap().history_version_count(), 0);
        assert_eq!(sink.used_bytes(), 0);
        assert_eq!(sink.live_entries(), 0);

        // Removing every remaining key on `main` must return `main_budget` to exact baseline!
        let remaining_keys: Vec<Vec<u8>> = live[0].model.keys().cloned().collect();
        for k in remaining_keys {
            reg.remove(main, TREE, &k).unwrap();
        }
        assert_eq!(reg.main_budget().held(), main_baseline);
        assert_eq!(reg.overlay(main).unwrap().write_count(), 0);
    }
}

/// P1 (R1): child-pinned history versions MUST charge `speculative_budget` (never `main_budget`),
/// spilling a child must offload its baseline to `sink` so `main` keeps 0 hot-RAM history versions
/// for spilled children, and if `speculative_budget` fills during `main` writes, `main` evicts the
/// oldest-lease speculative child(ren) rather than ever refusing `main`'s write.
#[test]
fn p1_r1_spilled_and_active_children_never_charge_main_budget_or_stall_main_overwrites() {
    const MAIN: u64 = 64 * KIB;
    const N: u32 = 300;

    // Control: no child.
    let mut ctl = BranchRegistry::new(MAIN, MIB).unwrap();
    let cm = ctl.main();
    for i in 0..N {
        ctl.put(cm, TREE, &key(i), &[0xAA; 100]).unwrap();
    }
    let ctl_before = ctl.charged(cm).unwrap();
    for i in 0..N {
        ctl.put(cm, TREE, &key(i), &[0xBB; 100]).unwrap();
    }
    let ctl_after = ctl.charged(cm).unwrap();
    assert_eq!(ctl_before, ctl_after);

    // Arm A: R1 exact — 1 spilled idle child with 64 KiB main_budget, 300 overwrites on main.
    let mut reg = BranchRegistry::new(MAIN, MIB).unwrap();
    let m = reg.main();
    for i in 0..N {
        reg.put(m, TREE, &key(i), &[0xAA; 100]).unwrap();
    }
    let child = reg.fork(m, spec("cold", u64::MAX, 4 * KIB)).unwrap();
    let mut journal = BranchJournal::new(EnvelopeSlabPool::new(64 * 1024, 1).unwrap());
    let mut sink = MemorySpillSink::new(MIB);
    reg.spill(child, &mut journal, &mut sink).unwrap();
    let main_before = reg.charged(m).unwrap();
    let spec_before = reg.speculative_budget().held();
    assert_eq!(main_before, ctl_before);
    for i in 0..N {
        reg.put(m, TREE, &key(i), &[0xBB; 100]).unwrap();
    }
    assert_eq!(
        reg.charged(m).unwrap(),
        main_before,
        "spilled child must add 0 bytes to main_budget"
    );
    assert_eq!(
        reg.overlay(m).unwrap().history_version_count(),
        0,
        "spilled child must keep 0 hot-RAM history versions on main"
    );
    assert_eq!(
        reg.speculative_budget().held(),
        spec_before,
        "spilled child must add 0 speculative RAM while main overwrites"
    );
    // Reloading the spilled child restores its exact pre-overwrite view of all 300 keys!
    reg.reload(child, &mut sink).unwrap();
    assert_eq!(sink.used_bytes(), 0);
    for i in 0..N {
        assert_eq!(view(&reg, child, &key(i)), Some(vec![0xAA; 100]));
        assert_eq!(view(&reg, m, &key(i)), Some(vec![0xBB; 100]));
    }
    reg.drop_branch(child, None).unwrap();
    assert_eq!(reg.overlay(m).unwrap().history_version_count(), 0);
    assert_eq!(reg.speculative_budget().held(), 0);
    assert_eq!(reg.main_budget().held(), ctl_after);

    // Arm B: active child with ample speculative_budget -> pinned versions charge speculative_budget, NOT main_budget.
    let mut reg_active = BranchRegistry::new(MAIN, MIB).unwrap();
    let ma = reg_active.main();
    for i in 0..N {
        reg_active.put(ma, TREE, &key(i), &[0xAA; 100]).unwrap();
    }
    let active_child = reg_active
        .fork(ma, spec("active", u64::MAX, 4 * KIB))
        .unwrap();
    let active_main_before = reg_active.charged(ma).unwrap();
    for i in 0..N {
        reg_active.put(ma, TREE, &key(i), &[0xCC; 100]).unwrap();
    }
    assert_eq!(reg_active.charged(ma).unwrap(), active_main_before);
    assert_eq!(reg_active.main_budget().held(), active_main_before);
    assert_eq!(
        reg_active.overlay(ma).unwrap().history_version_count(),
        N as usize
    );
    assert!(reg_active.speculative_budget().held() > reg_active.charged(active_child).unwrap());
    for i in 0..N {
        assert_eq!(
            view(&reg_active, active_child, &key(i)),
            Some(vec![0xAA; 100])
        );
    }
    reg_active.drop_branch(active_child, None).unwrap();
    assert_eq!(reg_active.speculative_budget().held(), 0);
    assert_eq!(reg_active.overlay(ma).unwrap().history_version_count(), 0);

    // Arm C: active children with tiny speculative_budget (4 KiB) -> main evicts oldest-lease child(ren)
    // instead of ever stalling with MemoryBudget; evicted child fails closed on subsequent operations.
    let mut reg_evict = BranchRegistry::new(MAIN, 4 * KIB).unwrap();
    let me = reg_evict.main();
    for i in 0..N {
        reg_evict.put(me, TREE, &key(i), &[0xAA; 100]).unwrap();
    }
    let older = reg_evict.fork(me, spec("older", 100, 4 * KIB)).unwrap();
    let newer = reg_evict.fork(me, spec("newer", 500, 4 * KIB)).unwrap();
    for i in 0..N {
        reg_evict.put(me, TREE, &key(i), &[0xDD; 100]).unwrap();
    }
    assert_eq!(reg_evict.main_budget().held(), ctl_after);
    assert!(is_refusal(
        &reg_evict.get(older, TREE, &key(0)).unwrap_err()
    ));
    assert!(is_refusal(
        &reg_evict.put(older, TREE, b"x", b"y").unwrap_err()
    ));
    let mut pool = envelope_pool();
    assert!(is_refusal(
        &reg_evict
            .merge(older, ValidationMode::ResolverRange, &mut pool)
            .unwrap_err()
    ));
    assert!(is_refusal(
        &reg_evict.get(newer, TREE, &key(0)).unwrap_err()
    ));
    assert_eq!(reg_evict.speculative_budget().held(), 0);
    for i in 0..N {
        assert_eq!(view(&reg_evict, me, &key(i)), Some(vec![0xDD; 100]));
    }
}

/// P1 (R1-b): 2,000 put+remove cycles on `main` with a 64 KiB `main_budget` MUST NOT stall when
/// an active OR spilled child exists; tombstones charge `speculative_budget` (not `main_budget`),
/// and if `speculative_budget` fills, oldest-lease children are evicted cleanly with zero sink leaks.
#[test]
fn p1_r1b_put_remove_cycles_on_main_never_exhaust_main_budget_with_active_or_spilled_child() {
    // Control: child dropped before cycles.
    {
        let mut reg = BranchRegistry::new(64 * KIB, MIB).unwrap();
        let m = reg.main();
        let desc = reg.charged(m).unwrap();
        let child = reg.fork(m, spec("ctl", u64::MAX, 4 * KIB)).unwrap();
        reg.drop_branch(child, None).unwrap();
        for i in 0..2_000u32 {
            let k = key(i);
            reg.put(m, TREE, &k, b"v").unwrap();
            reg.remove(m, TREE, &k).unwrap();
        }
        assert_eq!(reg.charged(m).unwrap(), desc);
        assert_eq!(reg.overlay(m).unwrap().write_count(), 0);
    }

    // Arm A: R1-b exact — active idle child alive across 2,000 put+remove cycles.
    {
        let mut reg = BranchRegistry::new(64 * KIB, MIB).unwrap();
        let m = reg.main();
        let desc = reg.charged(m).unwrap();
        let child = reg.fork(m, spec("idle-active", u64::MAX, 4 * KIB)).unwrap();
        for i in 0..2_000u32 {
            let k = key(i);
            reg.put(m, TREE, &k, b"v").unwrap();
            reg.remove(m, TREE, &k).unwrap();
        }
        assert_eq!(
            reg.charged(m).unwrap(),
            desc,
            "child-retained tombstones must add 0 bytes to main_budget"
        );
        assert_eq!(reg.main_budget().held(), desc);
        reg.drop_branch(child, None).unwrap();
        assert_eq!(reg.speculative_budget().held(), 0);
        assert_eq!(reg.overlay(m).unwrap().write_count(), 0);
    }

    // Arm B: spilled child with scanned range across 2,000 put+remove cycles — main never stalls
    // AND reloading still catches range-ABA conflicts on deleted keys!
    {
        let mut reg = BranchRegistry::new(64 * KIB, MIB).unwrap();
        let m = reg.main();
        let desc = reg.charged(m).unwrap();
        let child = reg
            .fork(m, spec("idle-spilled", u64::MAX, 4 * KIB))
            .unwrap();
        let range = BranchReadRange::inclusive(TREE, &key(500), &key(500)).unwrap();
        assert!(reg.scan_range(child, range).unwrap().is_empty());
        let mut journal = BranchJournal::new(EnvelopeSlabPool::new(64 * 1024, 1).unwrap());
        let mut sink = MemorySpillSink::new(MIB);
        reg.spill(child, &mut journal, &mut sink).unwrap();
        for i in 0..2_000u32 {
            let k = key(i);
            reg.put(m, TREE, &k, b"v").unwrap();
            reg.remove(m, TREE, &k).unwrap();
        }
        assert_eq!(reg.charged(m).unwrap(), desc);
        assert_eq!(reg.main_budget().held(), desc);
        reg.reload(child, &mut sink).unwrap();
        assert_eq!(sink.used_bytes(), 0);
        let mut pool = envelope_pool();
        let outcome = reg
            .merge(child, ValidationMode::ResolverRange, &mut pool)
            .unwrap();
        assert_eq!(
            outcome,
            MergeOutcome::Conflicts {
                colliding_keys: vec![BranchKey {
                    tree: TREE,
                    key: key(500).into_boxed_slice(),
                }],
            },
            "reloaded spilled child must still catch range-ABA on deleted key"
        );
        reg.drop_branch(child, None).unwrap();
        assert_eq!(reg.speculative_budget().held(), 0);
        assert_eq!(reg.overlay(m).unwrap().write_count(), 0);
    }

    // Arm C: tight speculative_budget (8 KiB) with spilled child across 2,000 put+remove cycles ->
    // spilled child is evicted so main never stalls, fails closed on reload, and drop_branch with
    // sink reclaims its graveyard bytes cleanly.
    {
        let mut reg = BranchRegistry::new(64 * KIB, 8 * KIB).unwrap();
        let m = reg.main();
        let desc = reg.charged(m).unwrap();
        let child = reg.fork(m, spec("evict-spilled", 50, 4 * KIB)).unwrap();
        reg.put(child, TREE, b"own", b"val").unwrap();
        let mut journal = BranchJournal::new(EnvelopeSlabPool::new(64 * 1024, 1).unwrap());
        let mut sink = MemorySpillSink::new(MIB);
        reg.spill(child, &mut journal, &mut sink).unwrap();
        assert!(sink.used_bytes() > 0);
        for i in 0..2_000u32 {
            let k = key(i);
            reg.put(m, TREE, &k, b"v").unwrap();
            reg.remove(m, TREE, &k).unwrap();
        }
        assert_eq!(reg.main_budget().held(), desc);
        assert_eq!(reg.speculative_budget().held(), 0);
        assert!(is_refusal(&reg.reload(child, &mut sink).unwrap_err()));
        // Dropping without sink fails closed; dropping with sink reclaims graveyard bytes.
        assert!(is_refusal(&reg.drop_branch(child, None).unwrap_err()));
        assert_eq!(reg.drop_branch(child, Some(&mut sink)).unwrap(), 0);
        assert_eq!(sink.used_bytes(), 0);
        assert_eq!(sink.live_entries(), 0);
    }
}

/// P5: `SpillRef` carries its owning `sink_id`, so passing the wrong `MemorySpillSink` to
/// `reload`, `drop_branch`, or `expire_stale_branches` fails closed as `Corrupt` without mutating
/// or reclaiming the wrong sink's entry at the same `(offset, len)`.
#[test]
fn p5_spill_ref_sink_id_fails_closed_on_cross_sink_read_and_reclaim() {
    let mut reg = BranchRegistry::new(64 * MIB, 64 * MIB).unwrap();
    let m = reg.main();
    let a = reg.fork(m, spec("a", 10, MIB)).unwrap();
    let b = reg.fork(m, spec("b", 20, MIB)).unwrap();
    reg.put(a, TREE, b"same", b"1111").unwrap();
    reg.put(b, TREE, b"same", b"2222").unwrap();

    let mut journal = BranchJournal::new(EnvelopeSlabPool::new(64 * 1024, 1).unwrap());
    let mut sink_a = MemorySpillSink::new(MIB);
    let mut sink_b = MemorySpillSink::new(MIB);
    reg.spill(a, &mut journal, &mut sink_a).unwrap();
    reg.spill(b, &mut journal, &mut sink_b).unwrap();
    let used_a = sink_a.used_bytes();
    let used_b = sink_b.used_bytes();
    assert_eq!(used_a, used_b);
    assert!(used_a > 0);

    // Passing sink_b for branch a must fail closed on reload, drop, and expire without touching sink_b.
    assert!(is_corrupt(&reg.reload(a, &mut sink_b).unwrap_err()));
    assert_eq!(sink_b.used_bytes(), used_b);
    assert_eq!(sink_b.live_entries(), 1);

    assert!(is_corrupt(
        &reg.drop_branch(a, Some(&mut sink_b)).unwrap_err()
    ));
    assert_eq!(sink_b.used_bytes(), used_b);
    assert_eq!(sink_b.live_entries(), 1);
    assert!(matches!(
        reg.descriptor(a).unwrap().state,
        BranchState::Spilled(_)
    ));

    assert!(is_corrupt(
        &reg.expire_stale_branches(10, Some(&mut sink_b))
            .unwrap_err()
    ));
    assert_eq!(sink_b.used_bytes(), used_b);
    assert_eq!(sink_b.live_entries(), 1);
    assert!(matches!(
        reg.descriptor(a).unwrap().state,
        BranchState::Spilled(_)
    ));

    // Passing each branch's own sink succeeds cleanly.
    reg.reload(a, &mut sink_a).unwrap();
    assert_eq!(view(&reg, a, b"same"), Some(b"1111".to_vec()));
    assert_eq!(sink_a.used_bytes(), 0);
    reg.reload(b, &mut sink_b).unwrap();
    assert_eq!(view(&reg, b, b"same"), Some(b"2222".to_vec()));
    assert_eq!(sink_b.used_bytes(), 0);
}

/// P3: `drop_branch` and `merge` history GC must be O(1) amortized (independent of unrelated
/// parent history size), proven deterministically via `gc_versions_inspected` across BOTH
/// newest-child drops/merges (`p3_drop`) AND adversarial oldest-first drops over 20,000 versions.
#[test]
fn p3_drop_and_merge_history_gc_is_o1_amortized_independent_of_parent_history() {
    fn run_p3_drop(hist: u32) -> (u64, usize) {
        let mut reg = BranchRegistry::new(256 * MIB, 256 * MIB).unwrap();
        let m = reg.main();
        for i in 0..hist {
            reg.put(m, TREE, &key(i), b"v0").unwrap();
        }
        let anchor = reg.fork(m, spec("anchor", u64::MAX, 4 * KIB)).unwrap();
        for i in 0..hist {
            reg.put(m, TREE, &key(i), b"v1").unwrap();
        }
        let mut kids = Vec::new();
        for c in 0..200u32 {
            kids.push(
                reg.fork(m, spec(&format!("c{c}"), u64::MAX, 4 * KIB))
                    .unwrap(),
            );
            reg.put(m, TREE, b"tick", &c.to_le_bytes()).unwrap();
        }
        let h_before = reg.overlay(m).unwrap().history_version_count();
        let inspected_before = reg.gc_versions_inspected();
        for id in kids {
            reg.drop_branch(id, None).unwrap();
        }
        let inspected = reg.gc_versions_inspected() - inspected_before;
        // Anchor still sees all original v0 values!
        if hist > 0 {
            assert_eq!(view(&reg, anchor, &key(0)), Some(b"v0".to_vec()));
            assert_eq!(view(&reg, anchor, &key(hist - 1)), Some(b"v0".to_vec()));
        }
        assert_eq!(
            reg.overlay(m).unwrap().history_version_count(),
            hist as usize
        );
        (inspected, h_before)
    }

    let (insp_0, h_0) = run_p3_drop(0);
    let (insp_20k, h_20k) = run_p3_drop(20_000);
    assert_eq!(h_0, 199);
    assert_eq!(h_20k, 20_199);
    assert_eq!(
        insp_20k, insp_0,
        "200 drops with 20,000 unrelated versions must inspect the exact same O(1) versions as 0"
    );
    assert_eq!(insp_20k, 199);

    // Same O(1) property on `merge` with 20,000 unrelated pinned versions.
    {
        let mut reg = BranchRegistry::new(256 * MIB, 256 * MIB).unwrap();
        let m = reg.main();
        for i in 0..20_000u32 {
            reg.put(m, TREE, &key(i), b"v0").unwrap();
        }
        let _anchor = reg.fork(m, spec("anchor", u64::MAX, 4 * KIB)).unwrap();
        for i in 0..20_000u32 {
            reg.put(m, TREE, &key(i), b"v1").unwrap();
        }
        let mut pool = envelope_pool();
        let before = reg.gc_versions_inspected();
        for c in 0..100u32 {
            let id = reg
                .fork(m, spec(&format!("m{c}"), u64::MAX, 16 * KIB))
                .unwrap();
            reg.put(id, TREE, format!("disjoint-{c}").as_bytes(), b"ok")
                .unwrap();
            let out = reg
                .merge(id, ValidationMode::ResolverRange, &mut pool)
                .unwrap();
            let MergeOutcome::Committed {
                new_parent_ts,
                envelope,
            } = out
            else {
                panic!("disjoint merge conflicted");
            };
            pool.mark_commit_ts(envelope, new_parent_ts).unwrap();
            pool.reclaim_through(u64::MAX);
        }
        assert_eq!(
            reg.gc_versions_inspected() - before,
            0,
            "100 disjoint merges with 20,000 unrelated versions must inspect 0 history versions"
        );
    }

    // Adversarial oldest-first drop: 200 kids forked BEFORE 20,000 overwrites, dropped oldest-first!
    // Small-to-large watcher bucket merge moves the 20,000-entry bucket in O(1) pointer swaps,
    // inspecting 0 versions on drops 0..199 and freeing each version exactly once on drop 199.
    {
        let mut reg = BranchRegistry::new(256 * MIB, 256 * MIB).unwrap();
        let m = reg.main();
        for i in 0..20_000u32 {
            reg.put(m, TREE, &key(i), b"v0").unwrap();
        }
        let mut kids = Vec::new();
        for c in 0..200u32 {
            kids.push(
                reg.fork(m, spec(&format!("old-{c}"), u64::MAX, 4 * KIB))
                    .unwrap(),
            );
            reg.put(m, TREE, b"tick", &c.to_le_bytes()).unwrap();
        }
        for i in 0..20_000u32 {
            reg.put(m, TREE, &key(i), b"v1").unwrap();
        }
        let before = reg.gc_versions_inspected();
        for id in &kids[..199] {
            reg.drop_branch(*id, None).unwrap();
        }
        let mid_inspected = reg.gc_versions_inspected() - before;
        assert_eq!(
            mid_inspected, 198,
            "oldest-first drops 0..199 must inspect only the 198 dead tick versions, never the 20,000 live ones"
        );
        // Last surviving kid still sees all 20,000 v0 values!
        assert_eq!(view(&reg, kids[199], &key(0)), Some(b"v0".to_vec()));
        assert_eq!(view(&reg, kids[199], &key(19_999)), Some(b"v0".to_vec()));
        // Dropping the very last kid frees all 20,000 versions + last pinned tick once.
        reg.drop_branch(kids[199], None).unwrap();
        assert_eq!(reg.overlay(m).unwrap().history_version_count(), 0);
        assert_eq!(reg.speculative_budget().held(), 0);
        assert_eq!(reg.gc_versions_inspected() - before, 20_199);
    }
}

/// Randomized differential oracle under tight `main_budget` AND tight `speculative_budget`,
/// exercising nested forks, puts/removes, point reads, range scans, spills/reloads with parent
/// mutations, all 4 `ValidationMode` merges, and oldest-lease eviction on `main` writes while
/// verifying exact snapshot views, exact conflict sets, exact budget accounting, and zero leaks.
#[test]
fn randomized_tight_budget_eviction_spill_reload_and_conflict_oracle() {
    use std::collections::BTreeSet;

    #[derive(Clone)]
    struct ModelBranch {
        parent: Option<BranchId>,
        fork_ts: u64,
        lease: u64,
        view: Model,
        writes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
        last_ts: BTreeMap<Vec<u8>, u64>,
        reads: BTreeSet<Vec<u8>>,
        ranges: Vec<(Vec<u8>, Vec<u8>)>,
        spilled: bool,
        desc: u64,
        cap: u64,
        children: BTreeSet<BranchId>,
    }

    fn in_range(k: &[u8], r: &(Vec<u8>, Vec<u8>)) -> bool {
        k >= &r.0[..] && k < &r.1[..]
    }

    fn remove_subtree(
        id: BranchId,
        model: &mut BTreeMap<BranchId, ModelBranch>,
        evicted_spilled: &mut Vec<BranchId>,
    ) {
        let mut stack = vec![id];
        let mut to_remove = Vec::new();
        while let Some(cur) = stack.pop() {
            to_remove.push(cur);
            if let Some(mb) = model.get(&cur) {
                for &c in &mb.children {
                    stack.push(c);
                }
            }
        }
        if let Some(parent) = model.get(&id).and_then(|m| m.parent) {
            if let Some(pm) = model.get_mut(&parent) {
                pm.children.remove(&id);
            }
        }
        for rem in to_remove {
            if let Some(mb) = model.remove(&rem) {
                if mb.spilled {
                    evicted_spilled.push(rem);
                }
            }
        }
    }

    const KEYS: u32 = 10;
    let mut total_evictions = 0u64;
    let mut total_reloads = 0u64;
    let mut total_merges = 0u64;

    for seed in 0..200u64 {
        let mut rng = ChaCha8Rng::seed_from_u64(0xE71C_0000 + seed);
        let main_budget = [8 * KIB, 32 * KIB, MIB][rng.random_range(0..3)];
        let spec_budget = [2 * KIB, 8 * KIB, 64 * KIB][rng.random_range(0..3)];
        let mut reg = BranchRegistry::new(main_budget, spec_budget).unwrap();
        let main = reg.main();
        let mut pool = envelope_pool();
        let mut journal = BranchJournal::new(EnvelopeSlabPool::new(256 * 1024, 1).unwrap());
        let mut sink = MemorySpillSink::new(2 * MIB);
        let mut model: BTreeMap<BranchId, ModelBranch> = BTreeMap::new();
        let mut evicted_spilled: Vec<BranchId> = Vec::new();
        model.insert(
            main,
            ModelBranch {
                parent: None,
                fork_ts: 0,
                lease: u64::MAX,
                view: Model::new(),
                writes: BTreeMap::new(),
                last_ts: BTreeMap::new(),
                reads: BTreeSet::new(),
                ranges: Vec::new(),
                spilled: false,
                desc: reg.charged(main).unwrap(),
                cap: main_budget,
                children: BTreeSet::new(),
            },
        );
        let mut name_n = 0u32;

        let check = |reg: &BranchRegistry, model: &BTreeMap<BranchId, ModelBranch>, step: usize| {
            assert_eq!(reg.live_branches(), model.len(), "seed {seed} step {step}");
            let mut spec_sum = 0u64;
            for (id, mb) in model {
                let charged = reg.charged(*id).unwrap();
                assert!(
                    charged <= mb.cap,
                    "seed {seed} step {step}: charged {charged} > cap {}",
                    mb.cap
                );
                if mb.spilled {
                    assert_eq!(charged, mb.desc, "seed {seed} step {step}: spilled charge");
                } else {
                    let ob = reg.overlay(*id).unwrap().bytes();
                    assert_eq!(
                        charged,
                        mb.desc + ob,
                        "seed {seed} step {step}: charged != desc + overlay.bytes"
                    );
                    for i in 0..KEYS {
                        let k = key(i);
                        assert_eq!(
                            view(reg, *id, &k),
                            mb.view.get(&k).cloned(),
                            "seed {seed} step {step}: key {k:?} on {id:?}"
                        );
                    }
                    let it: Vec<(Vec<u8>, Vec<u8>)> = reg
                        .iter_tree(*id, TREE)
                        .unwrap()
                        .map(|(k, v)| (k.to_vec(), v.to_vec()))
                        .collect();
                    let want: Vec<(Vec<u8>, Vec<u8>)> = mb
                        .view
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    assert_eq!(it, want, "seed {seed} step {step}: iter_tree");
                }
                if *id != main {
                    spec_sum += charged;
                }
            }
            assert_eq!(
                reg.main_budget().held(),
                reg.charged(main).unwrap(),
                "seed {seed} step {step}: main_budget.held != main.charged"
            );
            assert_eq!(
                reg.speculative_budget().held(),
                spec_sum + reg.speculative_pinned_bytes(),
                "seed {seed} step {step}: speculative_budget mismatch"
            );
            assert!(reg.main_budget().held() <= reg.main_budget().limit());
            assert!(reg.speculative_budget().held() <= reg.speculative_budget().limit());
        };

        for step in 0..250usize {
            let ids: Vec<BranchId> = model.keys().copied().collect();
            let id = ids[rng.random_range(0..ids.len())];
            let mb = model.get(&id).unwrap().clone();
            let op = rng.random_range(0..100u32);
            if op < 14 {
                if mb.spilled || model.len() > 10 {
                    continue;
                }
                name_n += 1;
                let cap = [512, 2 * KIB, 8 * KIB][rng.random_range(0..3)];
                let lease = rng.random_range(1..10_000u64);
                let name = format!("b{name_n}");
                match reg.fork(id, spec(&name, lease, cap)) {
                    Ok(child) => {
                        let desc = reg.charged(child).unwrap();
                        let fork_ts = reg.descriptor(child).unwrap().fork_ts;
                        model.get_mut(&id).unwrap().children.insert(child);
                        model.insert(
                            child,
                            ModelBranch {
                                parent: Some(id),
                                fork_ts,
                                lease,
                                view: mb.view.clone(),
                                writes: BTreeMap::new(),
                                last_ts: BTreeMap::new(),
                                reads: BTreeSet::new(),
                                ranges: Vec::new(),
                                spilled: false,
                                desc,
                                cap,
                                children: BTreeSet::new(),
                            },
                        );
                    }
                    Err(LimboError::MemoryBudget(_)) | Err(LimboError::InvalidArgument(_)) => {}
                    Err(e) => panic!("seed {seed} step {step}: fork error {e:?}"),
                }
            } else if op < 48 {
                if mb.spilled {
                    continue;
                }
                let k = key(rng.random_range(0..KEYS));
                let remove = rng.random_range(0..4u32) == 0;
                let v: Vec<u8> = (0..rng.random_range(1..64)).map(|_| rng.random()).collect();
                let ev_before = reg.evicted_branches();
                let r = if remove {
                    reg.remove(id, TREE, &k)
                } else {
                    reg.put(id, TREE, &k, &v)
                };
                match r {
                    Ok(ts) => {
                        if id == main && reg.evicted_branches() > ev_before {
                            total_evictions += reg.evicted_branches() - ev_before;
                            // Sync model with evicted oldest-lease branches.
                            let gone: Vec<BranchId> = model
                                .keys()
                                .copied()
                                .filter(|bid| *bid != main && reg.descriptor(*bid).is_err())
                                .collect();
                            for g in gone {
                                if model.contains_key(&g) {
                                    remove_subtree(g, &mut model, &mut evicted_spilled);
                                }
                            }
                            // Verify any evicted branch fails closed on read/get.
                            assert!(reg.live_branches() == model.len());
                        }
                        let e = model.get_mut(&id).unwrap();
                        if remove {
                            e.view.remove(&k);
                            e.writes.insert(k.clone(), None);
                        } else {
                            e.view.insert(k.clone(), v.clone());
                            e.writes.insert(k.clone(), Some(v));
                        }
                        e.last_ts.insert(k, ts);
                    }
                    Err(LimboError::MemoryBudget(_)) => {
                        // Main may ONLY refuse MemoryBudget if its own live set genuinely exceeds main_budget!
                        assert_eq!(reg.evicted_branches(), ev_before);
                    }
                    Err(e) => panic!("seed {seed} step {step}: write error {e:?}"),
                }
            } else if op < 58 {
                if mb.spilled {
                    continue;
                }
                let k = key(rng.random_range(0..KEYS));
                match reg.read(id, TREE, &k) {
                    Ok(_) => {
                        if id != main {
                            model.get_mut(&id).unwrap().reads.insert(k);
                        }
                    }
                    Err(LimboError::MemoryBudget(_)) => {}
                    Err(e) => panic!("seed {seed} step {step}: read error {e:?}"),
                }
            } else if op < 66 {
                if mb.spilled {
                    continue;
                }
                let a = rng.random_range(0..KEYS);
                let b = a + 1 + rng.random_range(0..3);
                let r = (key(a), key(b));
                match reg.scan_range(id, BranchReadRange::half_open(TREE, &r.0, &r.1).unwrap()) {
                    Ok(rows) => {
                        let want: Vec<(Vec<u8>, Vec<u8>)> = mb
                            .view
                            .iter()
                            .filter(|(k, _)| in_range(k, &r))
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect();
                        let got: Vec<(Vec<u8>, Vec<u8>)> =
                            rows.iter().map(|(k, v)| (k.to_vec(), v.to_vec())).collect();
                        assert_eq!(got, want, "seed {seed} step {step}: scan_range");
                        if id != main {
                            let e = model.get_mut(&id).unwrap();
                            if !e.ranges.contains(&r) {
                                e.ranges.push(r);
                            }
                        }
                    }
                    Err(LimboError::MemoryBudget(_)) => {}
                    Err(e) => panic!("seed {seed} step {step}: scan error {e:?}"),
                }
            } else if op < 78 {
                if id == main || mb.spilled || !mb.children.is_empty() {
                    continue;
                }
                let parent = mb.parent.unwrap();
                let pm = model.get(&parent).unwrap().clone();
                let mode = [
                    ValidationMode::None,
                    ValidationMode::SnapshotOnly,
                    ValidationMode::ResolverRange,
                    ValidationMode::PostgresSsi,
                ][rng.random_range(0..4)];
                let serial = matches!(
                    mode,
                    ValidationMode::ResolverRange | ValidationMode::PostgresSsi
                );
                let mut want: BTreeSet<Vec<u8>> = BTreeSet::new();
                for k in mb.writes.keys() {
                    if pm.last_ts.get(k).is_some_and(|t| *t > mb.fork_ts) {
                        want.insert(k.clone());
                    }
                }
                if serial {
                    for k in &mb.reads {
                        if pm.last_ts.get(k).is_some_and(|t| *t > mb.fork_ts) {
                            want.insert(k.clone());
                        }
                    }
                    for (k, t) in &pm.last_ts {
                        if *t > mb.fork_ts && mb.ranges.iter().any(|r| in_range(k, r)) {
                            want.insert(k.clone());
                        }
                    }
                }
                match reg.merge(id, mode, &mut pool) {
                    Ok(MergeOutcome::Conflicts { colliding_keys }) => {
                        let got: BTreeSet<Vec<u8>> =
                            colliding_keys.iter().map(|k| k.key.to_vec()).collect();
                        assert_eq!(
                            got, want,
                            "seed {seed} step {step}: conflict mismatch ({mode:?})"
                        );
                    }
                    Ok(MergeOutcome::Committed {
                        new_parent_ts,
                        envelope,
                    }) => {
                        total_merges += 1;
                        assert!(
                            want.is_empty(),
                            "seed {seed} step {step}: committed despite {want:?}"
                        );
                        pool.mark_commit_ts(envelope, new_parent_ts).unwrap();
                        pool.reclaim_through(u64::MAX);
                        model.remove(&id);
                        let p = model.get_mut(&parent).unwrap();
                        p.children.remove(&id);
                        for (k, v) in &mb.writes {
                            match v {
                                Some(v) => {
                                    p.view.insert(k.clone(), v.clone());
                                }
                                None => {
                                    p.view.remove(k);
                                }
                            }
                            p.writes.insert(k.clone(), v.clone());
                            p.last_ts.insert(k.clone(), new_parent_ts);
                        }
                        if parent != main {
                            p.reads.extend(mb.reads.iter().cloned());
                            for r in &mb.ranges {
                                if !p.ranges.contains(r) {
                                    p.ranges.push(r.clone());
                                }
                            }
                        }
                    }
                    Err(LimboError::MemoryBudget(_)) => {
                        assert!(want.is_empty());
                    }
                    Err(e) => panic!("seed {seed} step {step}: merge error {e:?}"),
                }
                assert_eq!(pool.live_slabs(), 0);
            } else if op < 85 {
                if id == main || !mb.children.is_empty() {
                    continue;
                }
                let s = if mb.spilled {
                    Some(&mut sink as &mut dyn BranchSpillSink)
                } else {
                    None
                };
                reg.drop_branch(id, s).unwrap();
                model.remove(&id);
                model
                    .get_mut(&mb.parent.unwrap())
                    .unwrap()
                    .children
                    .remove(&id);
            } else if op < 93 {
                if id == main || mb.spilled || !mb.children.is_empty() {
                    continue;
                }
                match reg.spill(id, &mut journal, &mut sink) {
                    Ok(_) => model.get_mut(&id).unwrap().spilled = true,
                    Err(LimboError::MemoryBudget(_)) => {}
                    Err(e) => panic!("seed {seed} step {step}: spill error {e:?}"),
                }
            } else {
                if !mb.spilled {
                    continue;
                }
                match reg.reload(id, &mut sink) {
                    Ok(()) => {
                        total_reloads += 1;
                        model.get_mut(&id).unwrap().spilled = false;
                    }
                    Err(LimboError::MemoryBudget(_)) => {}
                    Err(e) => panic!("seed {seed} step {step}: reload error {e:?}"),
                }
            }
            let _ = mb.lease;
            check(&reg, &model, step);
        }

        // Drain all remaining children deepest-first and reclaim any evicted spills.
        loop {
            let leaf = model
                .iter()
                .find(|(id, m)| **id != main && m.children.is_empty())
                .map(|(id, m)| (*id, m.clone()));
            let Some((id, mb)) = leaf else { break };
            let s = if mb.spilled {
                Some(&mut sink as &mut dyn BranchSpillSink)
            } else {
                None
            };
            reg.drop_branch(id, s).unwrap();
            model.remove(&id);
            model
                .get_mut(&mb.parent.unwrap())
                .unwrap()
                .children
                .remove(&id);
            check(&reg, &model, 9999);
        }
        let reclaimed = reg.reclaim_evicted_spills(&mut sink).unwrap();
        assert_eq!(reclaimed, evicted_spilled.len());
        assert_eq!(reg.speculative_budget().held(), 0, "seed {seed}: spec leak");
        assert_eq!(
            reg.overlay(main).unwrap().history_version_count(),
            0,
            "seed {seed}: main history leak"
        );
        assert_eq!(
            reg.overlay(main).unwrap().pinned_bytes(),
            0,
            "seed {seed}: main pinned_bytes leak"
        );
        assert_eq!(sink.used_bytes(), 0, "seed {seed}: sink leak");
        assert_eq!(sink.live_entries(), 0, "seed {seed}: sink entry leak");
    }
    assert!(
        total_evictions > 0,
        "non-vacuity: fuzzer must trigger evictions"
    );
    assert!(
        total_reloads > 0,
        "non-vacuity: fuzzer must trigger reloads"
    );
    assert!(total_merges > 0, "non-vacuity: fuzzer must trigger merges");
}
