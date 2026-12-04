//! Speculative branching conformance suite (`CLAUDE.md §9`).
//!
//! Every [`BranchStore`] implementation — both [`crate::sim::SimRecords`] and live database
//! adapters — passes every case in [`cases`]. Harnesses with deterministic clock control also run
//! [`ttl_expiry`] (`BRANCH-12`) without exposing clock mutation on the product [`BranchStore`]
//! trait.

use std::time::{Duration, Instant};

use super::{Failure, Report, ensure, fine, refused, same};
use crate::branch::{
    BRANCH_NAME_MAX, BranchDiffCursor, BranchDiffEntry, BranchDiffKind, BranchDiffPage, BranchId,
    BranchStore, MAIN_BRANCH, MergeConflict, MergeOutcome, MergeStrategy,
};
use crate::{Cond, Refusal, SCAN_MAX, TX_MAX, Tx, Write};

/// One clause of the [`crate::branch::Branches`] / [`BranchStore`] contract.
pub struct BranchCase {
    pub id: &'static str,
    pub says: &'static str,
    pub check: fn(&dyn BranchStore, Instant) -> Result<(), Failure>,
}

/// Runs each branching conformance case against a fresh store of its own.
pub fn run<B: BranchStore>(
    cases: &[BranchCase],
    mut make: impl FnMut() -> Result<B, Refusal>,
    hang: Duration,
) -> Report {
    let mut report = Report::default();
    for case in cases {
        let outcome = match (make(), Instant::now().checked_add(hang)) {
            (Ok(store), Some(until)) => (case.check)(&store, until),
            (Err(e), _) => Err(format!("opening its store: {e}")),
            (_, None) => Err("its deadline is past the clock's range".into()),
        };
        match outcome {
            Ok(()) => report.passed.push(case.id),
            Err(why) => report.failed.push((case.id, why)),
        }
    }
    report
}

const F: &str = "branch_conf";

fn val(
    s: &dyn BranchStore,
    branch: &str,
    key: &[u8],
    until: Instant,
) -> Result<Option<Vec<u8>>, Failure> {
    Ok(fine("branch_get", s.branch_get(branch, F, key, until))?.map(|row| row.value))
}

fn b1_create_and_list(s: &dyn BranchStore, until: Instant) -> Result<(), Failure> {
    let initial = fine("list_branches", s.list_branches(until))?;
    same("initial branch count", initial.len(), 1)?;
    let main = initial
        .first()
        .ok_or_else(|| "list_branches missing main".to_owned())?;
    same("root id", main.id, BranchId::MAIN)?;
    same("root name", main.name.as_str(), MAIN_BRANCH)?;
    same(
        "root parent",
        main.parent.as_ref().map(|p| p.as_str()),
        None,
    )?;

    let main_rev = fine("seed main", s.branch_put(MAIN_BRANCH, F, b"k", b"v", until))?;
    let info = fine(
        "create plan-a",
        s.create_branch("plan-a", None, Some(60_000), until),
    )?;
    same("branch name", info.name.as_str(), "plan-a")?;
    same(
        "branch parent",
        info.parent.as_ref().map(|p| p.as_str()),
        Some(MAIN_BRANCH),
    )?;
    same("fork_rev", info.fork_rev, main_rev)?;
    same("fresh overlay_bytes", info.overlay_bytes, 0)?;
    same("ttl_ms", info.ttl_ms, Some(60_000))?;
    ensure(info.id != BranchId::MAIN, || {
        "child branch reused MAIN id".to_owned()
    })?;

    fine(
        "create agent/beta",
        s.create_branch("agent/beta", None, None, until),
    )?;
    let listed = fine("list_branches", s.list_branches(until))?;
    let names: Vec<&str> = listed.iter().map(|b| b.name.as_str()).collect();
    same(
        "deterministic branch order",
        names,
        vec![MAIN_BRANCH, "agent/beta", "plan-a"],
    )
}

fn b2_invalid_and_duplicate_names(s: &dyn BranchStore, until: Instant) -> Result<(), Failure> {
    let too_long = "a".repeat(BRANCH_NAME_MAX.saturating_add(1));
    let invalid_names = [
        "",
        "bad name",
        "bad!name",
        "/leading",
        "trailing/",
        "a//b",
        "a..b",
        "a\0b",
        "a\\b",
    ];
    for bad in invalid_names {
        let e = refused("bad branch name", s.create_branch(bad, None, None, until))?;
        ensure(matches!(e, Refusal::Invalid { .. }), || {
            format!("bad branch name {bad:?} refused as {e:?}, not Invalid")
        })?;
    }
    let e_long = refused(
        "oversized branch name",
        s.create_branch(&too_long, None, None, until),
    )?;
    ensure(matches!(e_long, Refusal::TooLarge { .. }), || {
        format!("oversized branch name refused as {e_long:?}, not TooLarge")
    })?;

    let e_main = refused(
        "duplicate main",
        s.create_branch(MAIN_BRANCH, None, None, until),
    )?;
    ensure(matches!(e_main, Refusal::Invalid { .. }), || {
        format!("creating main refused as {e_main:?}, not Invalid")
    })?;

    let e_ttl = refused(
        "zero ttl_ms",
        s.create_branch("zero-ttl", None, Some(0), until),
    )?;
    ensure(matches!(e_ttl, Refusal::Invalid { .. }), || {
        format!("zero ttl_ms refused as {e_ttl:?}, not Invalid")
    })?;

    let e_parent = refused(
        "unknown parent",
        s.create_branch("orphan", Some("missing"), None, until),
    )?;
    ensure(matches!(e_parent, Refusal::Invalid { .. }), || {
        format!("unknown parent refused as {e_parent:?}, not Invalid")
    })?;

    fine("create dup", s.create_branch("dup", None, None, until))?;
    let e_dup = refused(
        "duplicate branch",
        s.create_branch("dup", None, None, until),
    )?;
    ensure(matches!(e_dup, Refusal::Invalid { .. }), || {
        format!("duplicate branch refused as {e_dup:?}, not Invalid")
    })?;

    let listed = fine("list_branches", s.list_branches(until))?;
    let names: Vec<&str> = listed.iter().map(|b| b.name.as_str()).collect();
    same("only valid branch created", names, vec![MAIN_BRANCH, "dup"])
}

fn b3_isolation(s: &dyn BranchStore, until: Instant) -> Result<(), Failure> {
    fine("seed k1", s.branch_put(MAIN_BRANCH, F, b"k1", b"v0", until))?;
    fine(
        "seed k2",
        s.branch_put(MAIN_BRANCH, F, b"k2", b"keep", until),
    )?;

    fine("fork b1", s.create_branch("b1", None, None, until))?;
    fine("fork b2", s.create_branch("b2", None, None, until))?;

    fine(
        "b1 update k1",
        s.branch_put("b1", F, b"k1", b"from-b1", until),
    )?;
    fine("b1 delete k2", s.branch_delete("b1", F, b"k2", until))?;
    fine("b1 add k3", s.branch_put("b1", F, b"k3", b"only-b1", until))?;

    fine(
        "main update k1",
        s.branch_put(MAIN_BRANCH, F, b"k1", b"from-main", until),
    )?;
    fine(
        "main add k4",
        s.branch_put(MAIN_BRANCH, F, b"k4", b"post-fork", until),
    )?;

    same(
        "b1 k1",
        val(s, "b1", b"k1", until)?,
        Some(b"from-b1".to_vec()),
    )?;
    same("b1 k2", val(s, "b1", b"k2", until)?, None)?;
    same(
        "b1 k3",
        val(s, "b1", b"k3", until)?,
        Some(b"only-b1".to_vec()),
    )?;
    same("b1 k4 invisible", val(s, "b1", b"k4", until)?, None)?;

    same("b2 k1", val(s, "b2", b"k1", until)?, Some(b"v0".to_vec()))?;
    same("b2 k2", val(s, "b2", b"k2", until)?, Some(b"keep".to_vec()))?;
    same("b2 k3", val(s, "b2", b"k3", until)?, None)?;
    same("b2 k4 invisible", val(s, "b2", b"k4", until)?, None)?;

    same(
        "main k1",
        val(s, MAIN_BRANCH, b"k1", until)?,
        Some(b"from-main".to_vec()),
    )?;
    same(
        "main k2",
        val(s, MAIN_BRANCH, b"k2", until)?,
        Some(b"keep".to_vec()),
    )?;
    same("main k3", val(s, MAIN_BRANCH, b"k3", until)?, None)?;
    same(
        "main k4",
        val(s, MAIN_BRANCH, b"k4", until)?,
        Some(b"post-fork".to_vec()),
    )?;

    let branches = fine("list_branches", s.list_branches(until))?;
    let b1 = branches
        .iter()
        .find(|b| b.name == "b1")
        .ok_or_else(|| "b1 missing from list".to_owned())?;
    let b2 = branches
        .iter()
        .find(|b| b.name == "b2")
        .ok_or_else(|| "b2 missing from list".to_owned())?;
    ensure(b1.overlay_bytes > 0, || {
        "b1 overlay_bytes should be > 0 after writes".to_owned()
    })?;
    same("b2 untouched overlay_bytes", b2.overlay_bytes, 0)
}

fn b4_diff_accuracy(s: &dyn BranchStore, until: Instant) -> Result<(), Failure> {
    fine("seed a", s.branch_put(MAIN_BRANCH, F, b"a", b"1", until))?;
    fine("seed b", s.branch_put(MAIN_BRANCH, F, b"b", b"2", until))?;
    fine("seed c", s.branch_put(MAIN_BRANCH, F, b"c", b"3", until))?;

    fine("fork feat", s.create_branch("feat", None, None, until))?;
    fine("fork other", s.create_branch("other", None, None, until))?;

    fine("feat mod a", s.branch_put("feat", F, b"a", b"10", until))?;
    fine("feat del b", s.branch_delete("feat", F, b"b", until))?;
    fine("feat noop c", s.branch_put("feat", F, b"c", b"3", until))?;
    fine("feat add d", s.branch_put("feat", F, b"d", b"4", until))?;
    fine("feat add tmp", s.branch_put("feat", F, b"tmp", b"x", until))?;
    fine("feat del tmp", s.branch_delete("feat", F, b"tmp", until))?;

    fine("other add e", s.branch_put("other", F, b"e", b"5", until))?;
    fine(
        "main post-fork m",
        s.branch_put(MAIN_BRANCH, F, b"m", b"9", until),
    )?;

    let entry = |key: &[u8], kind: BranchDiffKind| BranchDiffEntry {
        family: F.to_owned(),
        key: key.to_vec(),
        kind,
    };

    let base_diff = fine(
        "diff against fork base",
        s.diff_branch("feat", None, None, 100, until),
    )?;
    same(
        "diff against fork base",
        base_diff,
        BranchDiffPage {
            entries: vec![
                entry(b"a", BranchDiffKind::Modified),
                entry(b"b", BranchDiffKind::Removed),
                entry(b"d", BranchDiffKind::Added),
            ],
            more: false,
        },
    )?;

    let page1 = fine(
        "diff with limit 2",
        s.diff_branch("feat", None, None, 2, until),
    )?;
    same(
        "limited diff page 1",
        page1.clone(),
        BranchDiffPage {
            entries: vec![
                entry(b"a", BranchDiffKind::Modified),
                entry(b"b", BranchDiffKind::Removed),
            ],
            more: true,
        },
    )?;
    let next_cur = page1
        .next_cursor()
        .ok_or_else(|| "expected next_cursor on page 1".to_owned())?;
    let page2 = fine(
        "diff page 2 after cursor",
        s.diff_branch("feat", None, Some(&next_cur), 2, until),
    )?;
    same(
        "limited diff page 2",
        page2,
        BranchDiffPage {
            entries: vec![entry(b"d", BranchDiffKind::Added)],
            more: false,
        },
    )?;

    let bad_after = BranchDiffCursor {
        family: "Not A Family!".to_owned(),
        key: b"a".to_vec(),
    };
    let bad_cur_err = refused(
        "diff with invalid after cursor",
        s.diff_branch("feat", None, Some(&bad_after), 10, until),
    )?;
    ensure(matches!(bad_cur_err, Refusal::Invalid { .. }), || {
        format!("bad cursor refused as {bad_cur_err:?}, not Invalid")
    })?;

    let zero_err = refused(
        "diff with limit 0",
        s.diff_branch("feat", None, None, 0, until),
    )?;
    ensure(matches!(zero_err, Refusal::Invalid { .. }), || {
        format!("limit 0 refused as {zero_err:?}, not Invalid")
    })?;

    let vs_other = fine(
        "diff against sibling",
        s.diff_branch("feat", Some("other"), None, 100, until),
    )?;
    same(
        "diff against sibling",
        vs_other,
        BranchDiffPage {
            entries: vec![
                entry(b"a", BranchDiffKind::Modified),
                entry(b"b", BranchDiffKind::Removed),
                entry(b"d", BranchDiffKind::Added),
                entry(b"e", BranchDiffKind::Removed),
            ],
            more: false,
        },
    )?;

    let vs_main = fine(
        "diff against current main",
        s.diff_branch("feat", Some(MAIN_BRANCH), None, 100, until),
    )?;
    same(
        "diff against current main",
        vs_main,
        BranchDiffPage {
            entries: vec![
                entry(b"a", BranchDiffKind::Modified),
                entry(b"b", BranchDiffKind::Removed),
                entry(b"d", BranchDiffKind::Added),
                entry(b"m", BranchDiffKind::Removed),
            ],
            more: false,
        },
    )
}

fn b5_clean_merge(s: &dyn BranchStore, until: Instant) -> Result<(), Failure> {
    let base_rev = fine(
        "seed base",
        s.branch_put(MAIN_BRANCH, F, b"base", b"0", until),
    )?;
    fine("fork win", s.create_branch("win", None, None, until))?;
    fine("win x", s.branch_put("win", F, b"x", b"1", until))?;
    fine("win y", s.branch_put("win", F, b"y", b"2", until))?;

    let outcome = fine(
        "merge win",
        s.merge_branch("win", MergeStrategy::FailOnConflict, until),
    )?;
    match outcome {
        MergeOutcome::Merged { rev, applied } => {
            ensure(rev > base_rev, || {
                format!("merge rev {rev} did not advance past {base_rev}")
            })?;
            same("applied writes", applied, 2)?;
        }
        other => return Err(format!("expected Merged, got {other:?}")),
    }

    same(
        "main x",
        val(s, MAIN_BRANCH, b"x", until)?,
        Some(b"1".to_vec()),
    )?;
    same(
        "main y",
        val(s, MAIN_BRANCH, b"y", until)?,
        Some(b"2".to_vec()),
    )?;
    let listed = fine("list_branches", s.list_branches(until))?;
    same("branch removed after merge", listed.len(), 1)?;

    let err_again = refused(
        "re-merge dropped branch",
        s.merge_branch("win", MergeStrategy::FailOnConflict, until),
    )?;
    ensure(matches!(err_again, Refusal::Invalid { .. }), || {
        format!("re-merge refused as {err_again:?}, not Invalid")
    })
}

fn b6_conflict_witness(s: &dyn BranchStore, until: Instant) -> Result<(), Failure> {
    fine("seed x", s.branch_put(MAIN_BRANCH, F, b"x", b"base", until))?;
    fine("seed y", s.branch_put(MAIN_BRANCH, F, b"y", b"stay", until))?;
    fine("fork c1", s.create_branch("c1", None, None, until))?;

    fine("c1 x", s.branch_put("c1", F, b"x", b"branch", until))?;
    fine("c1 del y", s.branch_delete("c1", F, b"y", until))?;
    fine("c1 z", s.branch_put("c1", F, b"z", b"only-branch", until))?;

    fine(
        "main x",
        s.branch_put(MAIN_BRANCH, F, b"x", b"target", until),
    )?;
    fine("main del y", s.branch_delete(MAIN_BRANCH, F, b"y", until))?;

    let outcome = fine(
        "conflicting merge",
        s.merge_branch("c1", MergeStrategy::FailOnConflict, until),
    )?;
    same(
        "exact three-way conflict witnesses",
        outcome,
        MergeOutcome::Conflicted {
            conflicts: vec![
                MergeConflict {
                    family: F.to_owned(),
                    key: b"x".to_vec(),
                    base_value: Some(b"base".to_vec()),
                    branch_value: Some(b"branch".to_vec()),
                    target_value: Some(b"target".to_vec()),
                },
                MergeConflict {
                    family: F.to_owned(),
                    key: b"y".to_vec(),
                    base_value: Some(b"stay".to_vec()),
                    branch_value: None,
                    target_value: None,
                },
            ],
        },
    )?;

    same(
        "main x untouched",
        val(s, MAIN_BRANCH, b"x", until)?,
        Some(b"target".to_vec()),
    )?;
    same("main z untouched", val(s, MAIN_BRANCH, b"z", until)?, None)?;
    same(
        "c1 x preserved",
        val(s, "c1", b"x", until)?,
        Some(b"branch".to_vec()),
    )?;
    same(
        "c1 z preserved",
        val(s, "c1", b"z", until)?,
        Some(b"only-branch".to_vec()),
    )
}

fn b7_resolution_strategies(s: &dyn BranchStore, until: Instant) -> Result<(), Failure> {
    fine("seed k", s.branch_put(MAIN_BRANCH, F, b"k", b"base", until))?;
    fine("fork pb", s.create_branch("pb", None, None, until))?;
    fine("pb k", s.branch_put("pb", F, b"k", b"branch", until))?;
    fine("pb extra", s.branch_put("pb", F, b"only_pb", b"1", until))?;
    fine(
        "main k",
        s.branch_put(MAIN_BRANCH, F, b"k", b"target", until),
    )?;

    let pb_out = fine(
        "merge PreferBranch",
        s.merge_branch("pb", MergeStrategy::PreferBranch, until),
    )?;
    ensure(
        matches!(pb_out, MergeOutcome::Merged { applied: 2, .. }),
        || format!("PreferBranch expected Merged {{ applied: 2 }}, got {pb_out:?}"),
    )?;
    same(
        "main k after PreferBranch",
        val(s, MAIN_BRANCH, b"k", until)?,
        Some(b"branch".to_vec()),
    )?;
    same(
        "main only_pb after PreferBranch",
        val(s, MAIN_BRANCH, b"only_pb", until)?,
        Some(b"1".to_vec()),
    )?;

    fine("seed p", s.branch_put(MAIN_BRANCH, F, b"p", b"base", until))?;
    fine("fork pt", s.create_branch("pt", None, None, until))?;
    fine("pt p", s.branch_put("pt", F, b"p", b"branch", until))?;
    fine("pt extra", s.branch_put("pt", F, b"only_pt", b"2", until))?;
    fine(
        "main p",
        s.branch_put(MAIN_BRANCH, F, b"p", b"target", until),
    )?;

    let pt_out = fine(
        "merge PreferTarget",
        s.merge_branch("pt", MergeStrategy::PreferTarget, until),
    )?;
    ensure(
        matches!(pt_out, MergeOutcome::Merged { applied: 1, .. }),
        || format!("PreferTarget expected Merged {{ applied: 1 }}, got {pt_out:?}"),
    )?;
    same(
        "main p kept target",
        val(s, MAIN_BRANCH, b"p", until)?,
        Some(b"target".to_vec()),
    )?;
    same(
        "main only_pt applied",
        val(s, MAIN_BRANCH, b"only_pt", until)?,
        Some(b"2".to_vec()),
    )?;

    fine("fork pt-all", s.create_branch("pt-all", None, None, until))?;
    fine(
        "pt-all p",
        s.branch_put("pt-all", F, b"p", b"branch2", until),
    )?;
    fine(
        "main p2",
        s.branch_put(MAIN_BRANCH, F, b"p", b"target2", until),
    )?;
    let pt_all = fine(
        "merge PreferTarget all-conflicting",
        s.merge_branch("pt-all", MergeStrategy::PreferTarget, until),
    )?;
    ensure(
        matches!(pt_all, MergeOutcome::Merged { applied: 0, .. }),
        || format!("all-conflicting PreferTarget expected applied: 0, got {pt_all:?}"),
    )?;
    same(
        "main p2 preserved",
        val(s, MAIN_BRANCH, b"p", until)?,
        Some(b"target2".to_vec()),
    )
}

fn b8_nested_drop_and_double_drop(s: &dyn BranchStore, until: Instant) -> Result<(), Failure> {
    fine("seed m", s.branch_put(MAIN_BRANCH, F, b"k", b"m0", until))?;
    fine("fork lvl1", s.create_branch("lvl1", None, None, until))?;
    fine("lvl1 k v1", s.branch_put("lvl1", F, b"k", b"l1_v1", until))?;
    fine(
        "fork lvl2",
        s.create_branch("lvl2", Some("lvl1"), None, until),
    )?;
    fine("lvl1 k v2", s.branch_put("lvl1", F, b"k", b"l1_v2", until))?;
    fine("lvl2 m", s.branch_put("lvl2", F, b"m", b"l2", until))?;

    same(
        "lvl2 pinned k",
        val(s, "lvl2", b"k", until)?,
        Some(b"l1_v1".to_vec()),
    )?;
    same(
        "lvl2 own m",
        val(s, "lvl2", b"m", until)?,
        Some(b"l2".to_vec()),
    )?;
    same(
        "lvl1 head k",
        val(s, "lvl1", b"k", until)?,
        Some(b"l1_v2".to_vec()),
    )?;
    same("lvl1 m absent", val(s, "lvl1", b"m", until)?, None)?;
    same(
        "main untouched",
        val(s, MAIN_BRANCH, b"k", until)?,
        Some(b"m0".to_vec()),
    )?;

    let drop_parent = refused("drop branch with child", s.drop_branch("lvl1", until))?;
    ensure(matches!(drop_parent, Refusal::Invalid { .. }), || {
        format!("dropping parent with child refused as {drop_parent:?}, not Invalid")
    })?;

    let merge_parent = refused(
        "merge branch with child",
        s.merge_branch("lvl1", MergeStrategy::FailOnConflict, until),
    )?;
    ensure(matches!(merge_parent, Refusal::Invalid { .. }), || {
        format!("merging parent with child refused as {merge_parent:?}, not Invalid")
    })?;

    let drop_main = refused("drop main", s.drop_branch(MAIN_BRANCH, until))?;
    ensure(matches!(drop_main, Refusal::Invalid { .. }), || {
        format!("dropping main refused as {drop_main:?}, not Invalid")
    })?;

    let merge_main = refused(
        "merge main",
        s.merge_branch(MAIN_BRANCH, MergeStrategy::FailOnConflict, until),
    )?;
    ensure(matches!(merge_main, Refusal::Invalid { .. }), || {
        format!("merging main refused as {merge_main:?}, not Invalid")
    })?;

    let nested_merge = fine(
        "merge lvl2 into lvl1",
        s.merge_branch("lvl2", MergeStrategy::FailOnConflict, until),
    )?;
    ensure(
        matches!(nested_merge, MergeOutcome::Merged { applied: 1, .. }),
        || format!("expected Merged {{ applied: 1 }}, got {nested_merge:?}"),
    )?;
    same(
        "lvl1 sees merged m",
        val(s, "lvl1", b"m", until)?,
        Some(b"l2".to_vec()),
    )?;

    fine("drop lvl1", s.drop_branch("lvl1", until))?;
    same(
        "main k unchanged",
        val(s, MAIN_BRANCH, b"k", until)?,
        Some(b"m0".to_vec()),
    )?;
    same("main m unchanged", val(s, MAIN_BRANCH, b"m", until)?, None)?;

    let double_drop = refused("double-drop lvl1", s.drop_branch("lvl1", until))?;
    ensure(matches!(double_drop, Refusal::Invalid { .. }), || {
        format!("double-drop refused as {double_drop:?}, not Invalid")
    })?;

    let unknown_drop = refused("drop unknown branch", s.drop_branch("ghost", until))?;
    ensure(matches!(unknown_drop, Refusal::Invalid { .. }), || {
        format!("unknown drop refused as {unknown_drop:?}, not Invalid")
    })
}

fn b9_cas_and_deadline(s: &dyn BranchStore, until: Instant) -> Result<(), Failure> {
    let r1 = fine("seed a", s.branch_put(MAIN_BRANCH, F, b"a", b"v1", until))?;
    fine("fork cas", s.create_branch("cas", None, None, until))?;

    let bad_absent = Tx {
        conds: vec![Cond::Absent {
            family: F.to_owned(),
            key: b"a".to_vec(),
        }],
        writes: vec![Write::Put {
            family: F.to_owned(),
            key: b"b".to_vec(),
            value: b"nope".to_vec(),
        }],
    };
    let conflict = refused(
        "branch CAS fails on inherited row",
        s.branch_commit("cas", bad_absent, until),
    )?;
    ensure(
        matches!(conflict, Refusal::Conflict { at: Some(at), .. } if at == r1),
        || format!("expected Conflict at Some({r1}), got {conflict:?}"),
    )?;
    same("b not written", val(s, "cas", b"b", until)?, None)?;

    let good_at = Tx {
        conds: vec![Cond::At {
            family: F.to_owned(),
            key: b"a".to_vec(),
            rev: r1,
        }],
        writes: vec![Write::Put {
            family: F.to_owned(),
            key: b"a".to_vec(),
            value: b"v2".to_vec(),
        }],
    };
    fine(
        "branch CAS succeeds",
        s.branch_commit("cas", good_at, until),
    )?;
    same(
        "cas a updated",
        val(s, "cas", b"a", until)?,
        Some(b"v2".to_vec()),
    )?;

    let expired = Instant::now();
    let timeout = refused(
        "expired create_branch",
        s.create_branch("late", None, None, expired),
    )?;
    ensure(matches!(timeout, Refusal::Timeout), || {
        format!("expired deadline refused as {timeout:?}, not Timeout")
    })
}

fn b10_oversized_merge_refused(s: &dyn BranchStore, until: Instant) -> Result<(), Failure> {
    fine("fork big", s.create_branch("big", None, None, until))?;
    let half = TX_MAX.checked_div(2).unwrap_or(0).saturating_add(100);
    for chunk in 0..2usize {
        let mut writes = Vec::with_capacity(half);
        for i in 0..half {
            writes.push(Write::Put {
                family: F.to_owned(),
                key: format!("k{chunk}-{i:04}").into_bytes(),
                value: b"v".to_vec(),
            });
        }
        fine(
            "branch_commit chunk",
            s.branch_commit(
                "big",
                Tx {
                    conds: Vec::new(),
                    writes,
                },
                until,
            ),
        )?;
    }

    let err = refused(
        "merge > TX_MAX net writes into main",
        s.merge_branch("big", MergeStrategy::FailOnConflict, until),
    )?;
    ensure(
        matches!(err, Refusal::TooLarge { limit, .. } if limit == TX_MAX),
        || format!("oversized merge refused as {err:?}, not TooLarge {{ limit: {TX_MAX} }}"),
    )?;

    same(
        "main untouched after refused merge",
        val(s, MAIN_BRANCH, b"k0-0000", until)?,
        None,
    )?;
    same(
        "branch preserved after refused merge",
        val(s, "big", b"k0-0000", until)?,
        Some(b"v".to_vec()),
    )?;
    let listed = fine("list_branches", s.list_branches(until))?;
    ensure(listed.iter().any(|b| b.name == "big"), || {
        "branch dropped despite refused merge".to_owned()
    })
}

fn b11_diff_pagination_past_scan_max(s: &dyn BranchStore, until: Instant) -> Result<(), Failure> {
    fine("fork wide", s.create_branch("wide", None, None, until))?;
    let f2 = "branch_conf_b";
    let per_family = SCAN_MAX.checked_div(2).unwrap_or(0).saturating_add(100);
    let total_expected = per_family.saturating_mul(2);
    for fam in [F, f2] {
        let mut writes = Vec::with_capacity(per_family);
        for i in 0..per_family {
            writes.push(Write::Put {
                family: fam.to_owned(),
                key: format!("k-{i:04}").into_bytes(),
                value: b"v".to_vec(),
            });
        }
        fine(
            "branch_commit wide chunk",
            s.branch_commit(
                "wide",
                Tx {
                    conds: Vec::new(),
                    writes,
                },
                until,
            ),
        )?;
    }

    for against in [None, Some(MAIN_BRANCH)] {
        let mut collected: Vec<BranchDiffEntry> = Vec::with_capacity(total_expected);
        let mut cursor: Option<BranchDiffCursor> = None;
        let mut pages = 0usize;
        loop {
            let page = fine(
                "paginated diff_branch",
                s.diff_branch("wide", against, cursor.as_ref(), usize::MAX, until),
            )?;
            pages = pages.saturating_add(1);
            if pages == 1 {
                same("page 1 capped at SCAN_MAX", page.entries.len(), SCAN_MAX)?;
                same("page 1 signals more", page.more, true)?;
            }
            let next = page.next_cursor();
            collected.extend(page.entries);
            if !page.more {
                same("final page next_cursor is None", next, None)?;
                break;
            }
            cursor = next;
            ensure(pages <= 4, || {
                format!("diff pagination exceeded expected page count ({pages})")
            })?;
        }
        same(
            "total paginated diff entries",
            collected.len(),
            total_expected,
        )?;
        for pair in collected.windows(2) {
            if let [a, b] = pair {
                ensure((&a.family, &a.key) < (&b.family, &b.key), || {
                    format!(
                        "diff entries not strictly ordered: ({}, {:?}) >= ({}, {:?})",
                        a.family, a.key, b.family, b.key
                    )
                })?;
            }
        }
    }
    Ok(())
}

/// Verifies `BRANCH-12`: `ttl_ms` expires branches and descendants once
/// `now_ms >= created_at_ms + ttl_ms`, omitting them from `list_branches`, refusing every
/// operation `Invalid`, and freeing their names and overlay slots for reuse.
///
/// The test harness supplies `advance_clock_ms` (for example
/// [`crate::sim::SimRecords::advance_clock_ms`]) so production [`BranchStore`] backends never
/// expose a store-wide lease-clock mutator on the product trait.
pub fn ttl_expiry(
    s: &dyn BranchStore,
    mut advance_clock_ms: impl FnMut(u64) -> Result<u64, Refusal>,
    until: Instant,
) -> Result<(), Failure> {
    fine(
        "create short",
        s.create_branch("short", None, Some(50), until),
    )?;
    fine(
        "create long",
        s.create_branch("long", None, Some(500), until),
    )?;
    fine(
        "create eternal",
        s.create_branch("eternal", None, None, until),
    )?;
    fine(
        "create parent_exp",
        s.create_branch("parent_exp", None, Some(20), until),
    )?;
    fine(
        "create child_dep",
        s.create_branch("child_dep", Some("parent_exp"), None, until),
    )?;
    fine(
        "write short",
        s.branch_put("short", F, b"k", b"payload", until),
    )?;
    fine(
        "write child_dep",
        s.branch_put("child_dep", F, b"c", b"nested", until),
    )?;

    fine("advance 19ms", advance_clock_ms(19))?;
    let listed19 = fine("list at 19ms", s.list_branches(until))?;
    ensure(
        listed19.iter().any(|b| b.name == "parent_exp")
            && listed19.iter().any(|b| b.name == "child_dep")
            && listed19.iter().any(|b| b.name == "short"),
        || "branches expired early before ttl_ms".to_owned(),
    )?;

    fine("advance 1ms to 20ms", advance_clock_ms(1))?;
    let listed20 = fine("list at 20ms", s.list_branches(until))?;
    ensure(
        !listed20.iter().any(|b| b.name == "parent_exp")
            && !listed20.iter().any(|b| b.name == "child_dep"),
        || "expired parent or orphaned child still listed".to_owned(),
    )?;
    ensure(listed20.iter().any(|b| b.name == "short"), || {
        "short expired prematurely at 20ms".to_owned()
    })?;
    let child_get = refused(
        "get orphaned child",
        s.branch_get("child_dep", F, b"c", until),
    )?;
    ensure(matches!(child_get, Refusal::Invalid { .. }), || {
        format!("orphaned child get refused as {child_get:?}, not Invalid")
    })?;

    fine("advance 29ms to 49ms", advance_clock_ms(29))?;
    same(
        "short readable at 49ms",
        val(s, "short", b"k", until)?,
        Some(b"payload".to_vec()),
    )?;

    fine("advance 1ms to 50ms", advance_clock_ms(1))?;
    let listed50 = fine("list at 50ms", s.list_branches(until))?;
    let names50: Vec<&str> = listed50.iter().map(|b| b.name.as_str()).collect();
    same(
        "only unexpired branches remain",
        names50,
        vec![MAIN_BRANCH, "eternal", "long"],
    )?;

    let e_get = refused("get expired branch", s.branch_get("short", F, b"k", until))?;
    let e_put = refused(
        "put expired branch",
        s.branch_put("short", F, b"k2", b"v", until),
    )?;
    let e_commit = refused(
        "commit expired branch",
        s.branch_commit(
            "short",
            Tx {
                conds: Vec::new(),
                writes: vec![Write::Put {
                    family: F.to_owned(),
                    key: b"k3".to_vec(),
                    value: b"v".to_vec(),
                }],
            },
            until,
        ),
    )?;
    let e_diff = refused(
        "diff expired branch",
        s.diff_branch("short", None, None, 10, until),
    )?;
    let e_merge = refused(
        "merge expired branch",
        s.merge_branch("short", MergeStrategy::PreferBranch, until),
    )?;
    let e_drop = refused("drop expired branch", s.drop_branch("short", until))?;
    for (op, err) in [
        ("branch_get", e_get),
        ("branch_put", e_put),
        ("branch_commit", e_commit),
        ("diff_branch", e_diff),
        ("merge_branch", e_merge),
        ("drop_branch", e_drop),
    ] {
        ensure(matches!(err, Refusal::Invalid { .. }), || {
            format!("{op} on expired branch refused as {err:?}, not Invalid")
        })?;
    }

    let recreated = fine(
        "recreate short after expiry",
        s.create_branch("short", None, None, until),
    )?;
    same("recreated overlay_bytes", recreated.overlay_bytes, 0)
}

/// Complete reusable clock-independent conformance suite for [`crate::branch::Branches`] /
/// [`BranchStore`] (`BRANCH-1`..`BRANCH-11`). See [`ttl_expiry`] for `BRANCH-12`.
pub fn cases() -> Vec<BranchCase> {
    vec![
        BranchCase {
            id: "BRANCH-1",
            says: "creating a branch records parent, fork_rev, zero overlay_bytes, ttl_ms, and deterministic listing order",
            check: b1_create_and_list,
        },
        BranchCase {
            id: "BRANCH-2",
            says: "invalid, oversized, reserved, or duplicate branch names, unknown parents, and zero TTL are refused typed",
            check: b2_invalid_and_duplicate_names,
        },
        BranchCase {
            id: "BRANCH-3",
            says: "writes and deletes on a branch are isolated from parent and sibling branches; post-fork parent writes stay invisible",
            check: b3_isolation,
        },
        BranchCase {
            id: "BRANCH-4",
            says: "diff_branch reports paginated Added/Modified/Removed entries in key order, elides net no-ops, respects after/limit/against, and validates cursors",
            check: b4_diff_accuracy,
        },
        BranchCase {
            id: "BRANCH-5",
            says: "a non-conflicting merge atomically commits writes into parent, drops the branch, and refuses re-merge",
            check: b5_clean_merge,
        },
        BranchCase {
            id: "BRANCH-6",
            says: "FailOnConflict returns exact three-way conflict witnesses (base, branch, target) without mutating either branch",
            check: b6_conflict_witness,
        },
        BranchCase {
            id: "BRANCH-7",
            says: "PreferBranch and PreferTarget resolve concurrent conflicts deterministically while preserving non-conflicting writes",
            check: b7_resolution_strategies,
        },
        BranchCase {
            id: "BRANCH-8",
            says: "nested forks preserve ancestor snapshots, block parent drop/merge while children exist, and refuse double-drop",
            check: b8_nested_drop_and_double_drop,
        },
        BranchCase {
            id: "BRANCH-9",
            says: "branch commits enforce CAS conditions atomically against inherited state and refuse elapsed deadlines",
            check: b9_cas_and_deadline,
        },
        BranchCase {
            id: "BRANCH-10",
            says: "merging > TX_MAX net writes into main is refused TooLarge leaving both main and branch untouched",
            check: b10_oversized_merge_refused,
        },
        BranchCase {
            id: "BRANCH-11",
            says: "diff_branch paginates cleanly past SCAN_MAX differences across families with accurate more flag and zero drops",
            check: b11_diff_pagination_past_scan_max,
        },
    ]
}
