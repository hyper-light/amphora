//! Streaming DBSP reactive view conformance suite (`CLAUDE.md §9`).
//!
//! Every [`ReactiveViewDriver`] implementation — both [`crate::sim::SimRecords`] and live database
//! adapters — passes every case in [`cases`].

use std::sync::Barrier;
use std::time::{Duration, Instant};

use super::{Failure, Report, ensure, fine, refused, same};
use crate::views::{
    ReactiveViewDriver, VIEW_NAME_MAX, ViewCursor, ViewDeltaRow, ViewName, ViewSubscription,
};
use crate::{Refusal, Value};

/// One clause of the [`crate::views::ReactiveViews`] / [`ReactiveViewDriver`] contract.
pub struct ViewCase {
    pub id: &'static str,
    pub says: &'static str,
    pub check: fn(&dyn ReactiveViewDriver, Instant) -> Result<(), Failure>,
}

/// Runs each reactive view conformance case against a fresh store of its own.
pub fn run<V: ReactiveViewDriver>(
    cases: &[ViewCase],
    mut make: impl FnMut() -> Result<V, Refusal>,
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

fn delta(key: &str, val: i64, weight: i64) -> ViewDeltaRow {
    ViewDeltaRow {
        key: key.as_bytes().to_vec(),
        values: vec![Value::Integer(val)],
        weight,
    }
}

fn v1_register_and_list(v: &dyn ReactiveViewDriver, until: Instant) -> Result<(), Failure> {
    same(
        "initially empty views",
        fine("list_views", v.list_views(until))?,
        Vec::<String>::new(),
    )?;

    let too_long = "v".repeat(VIEW_NAME_MAX.saturating_add(1));
    for bad in ["", "bad view", "a/b", "bad!name", "a\0b"] {
        let err = refused("invalid view name", v.register_view(bad, until))?;
        ensure(matches!(err, Refusal::Invalid { .. }), || {
            format!("invalid view name {bad:?} refused as {err:?}, not Invalid")
        })?;
    }
    let long_err = refused("oversized view name", v.register_view(&too_long, until))?;
    ensure(matches!(long_err, Refusal::TooLarge { .. }), || {
        format!("oversized view name refused as {long_err:?}, not TooLarge")
    })?;

    fine("register zeta", v.register_view("zeta", until))?;
    fine("register alpha", v.register_view("alpha", until))?;
    let dup = refused("duplicate view", v.register_view("alpha", until))?;
    ensure(matches!(dup, Refusal::Invalid { .. }), || {
        format!("duplicate view refused as {dup:?}, not Invalid")
    })?;

    same(
        "sorted list_views",
        fine("list_views", v.list_views(until))?,
        vec!["alpha".to_owned(), "zeta".to_owned()],
    )
}

fn v2_ordering_and_cursor_monotonicity(
    v: &dyn ReactiveViewDriver,
    until: Instant,
) -> Result<(), Failure> {
    fine(
        "register ready_tasks",
        v.register_view("ready_tasks", until),
    )?;

    let (empty_batches, cur0) = fine(
        "poll empty view",
        v.poll_view_deltas("ready_tasks", ViewCursor::start(), 10, until),
    )?;
    same("empty batches", empty_batches.len(), 0)?;
    ensure(cur0.generation > 0, || {
        format!("empty poll cursor must carry active generation >= 1, got {cur0:?}")
    })?;
    same("empty cursor epoch/seq", (cur0.epoch, cur0.seq), (0, 0))?;
    let (empty_again, cur0_again) = fine(
        "second poll empty view",
        v.poll_view_deltas("ready_tasks", cur0, 10, until),
    )?;
    same("second empty batches", empty_again.len(), 0)?;
    same("cursor unchanged on repeated empty poll", cur0_again, cur0)?;

    let e0 = fine(
        "publish empty delta",
        v.publish_view_deltas("ready_tasks", Vec::new(), until),
    )?;
    same("empty publish does not advance epoch", e0, 0)?;

    let e1 = fine(
        "publish epoch 1",
        v.publish_view_deltas(
            "ready_tasks",
            vec![delta("t1", 10, 1), delta("t2", 20, 1)],
            until,
        ),
    )?;
    let e2 = fine(
        "publish epoch 2",
        v.publish_view_deltas(
            "ready_tasks",
            vec![delta("t1", 10, -1), delta("t3", 30, 1)],
            until,
        ),
    )?;
    ensure(e1 > 0 && e2 > e1, || {
        format!("epochs must strictly rise: e1={e1}, e2={e2}")
    })?;

    let (batches, cur1) = fine(
        "poll all deltas",
        v.poll_view_deltas("ready_tasks", ViewCursor::START, 10, until),
    )?;
    same("two epoch batches", batches.len(), 2)?;
    let b1 = batches
        .first()
        .ok_or_else(|| "missing batch 1".to_owned())?;
    let b2 = batches.get(1).ok_or_else(|| "missing batch 2".to_owned())?;
    same("batch 1 view", b1.view.as_str(), "ready_tasks")?;
    same("batch 1 epoch", b1.epoch, e1)?;
    same(
        "batch 1 rows",
        b1.rows.clone(),
        vec![delta("t1", 10, 1), delta("t2", 20, 1)],
    )?;
    same("batch 2 epoch", b2.epoch, e2)?;
    same(
        "batch 2 rows",
        b2.rows.clone(),
        vec![delta("t1", 10, -1), delta("t3", 30, 1)],
    )?;
    ensure(cur1 > cur0 && cur1.generation == cur0.generation, || {
        format!("cursor did not advance within same generation: {cur0:?} -> {cur1:?}")
    })?;

    let (none_left, cur2) = fine(
        "poll after catch-up",
        v.poll_view_deltas("ready_tasks", cur1, 10, until),
    )?;
    same("no duplicate batches", none_left.len(), 0)?;
    same("cursor stable after catch-up", cur2, cur1)
}

fn v3_max_rows_pagination(v: &dyn ReactiveViewDriver, until: Instant) -> Result<(), Failure> {
    fine("register paged", v.register_view("paged", until))?;
    let e1 = fine(
        "publish e1",
        v.publish_view_deltas(
            "paged",
            vec![delta("a", 1, 1), delta("b", 2, 1), delta("c", 3, 1)],
            until,
        ),
    )?;
    let e2 = fine(
        "publish e2",
        v.publish_view_deltas("paged", vec![delta("d", 4, 1), delta("e", 5, -1)], until),
    )?;
    let e3 = fine(
        "publish e3",
        v.publish_view_deltas("paged", vec![delta("f", 6, 1)], until),
    )?;

    let zero = refused(
        "poll max_rows=0",
        v.poll_view_deltas("paged", ViewCursor::START, 0, until),
    )?;
    ensure(matches!(zero, Refusal::Invalid { .. }), || {
        format!("max_rows=0 refused as {zero:?}, not Invalid")
    })?;

    let name = fine("parse ViewName", ViewName::parse("paged"))?;
    let mut sub = ViewSubscription::new(v, name, ViewCursor::START);
    let mut collected: Vec<(u64, ViewDeltaRow)> = Vec::new();
    let mut prev_cursor = sub.cursor();

    for step in 0..3usize {
        let batches = fine("paginated poll", sub.poll(2, until))?;
        let row_total: usize = batches.iter().map(|b| b.rows.len()).sum();
        same("exact page row count", row_total, 2)?;
        ensure(sub.cursor() > prev_cursor, || {
            format!(
                "step {step} cursor did not advance: {:?} -> {:?}",
                prev_cursor,
                sub.cursor()
            )
        })?;
        prev_cursor = sub.cursor();
        for batch in batches {
            for row in batch.rows {
                collected.push((batch.epoch, row));
            }
        }
    }

    let tail = fine("tail poll", sub.poll(2, until))?;
    same("tail empty after full drain", tail.len(), 0)?;
    same(
        "exact ordered delta stream across pages",
        collected,
        vec![
            (e1, delta("a", 1, 1)),
            (e1, delta("b", 2, 1)),
            (e1, delta("c", 3, 1)),
            (e2, delta("d", 4, 1)),
            (e2, delta("e", 5, -1)),
            (e3, delta("f", 6, 1)),
        ],
    )
}

fn v4_event_driven_wait(v: &dyn ReactiveViewDriver, until: Instant) -> Result<(), Failure> {
    fine("register events", v.register_view("events", until))?;
    let e1 = fine(
        "publish e1",
        v.publish_view_deltas("events", vec![delta("first", 1, 1)], until),
    )?;

    let (ready, c1) = fine(
        "wait with delta already present",
        v.wait_view_deltas("events", ViewCursor::START, 16, until),
    )?;
    same("immediate batch count", ready.len(), 1)?;
    same("immediate epoch", ready.first().map(|b| b.epoch), Some(e1))?;

    let barrier = Barrier::new(2);
    let (waited, published) = std::thread::scope(|s| {
        let waiter = s.spawn(|| {
            barrier.wait();
            v.wait_view_deltas("events", c1, 16, until)
        });
        barrier.wait();
        let published = v.publish_view_deltas(
            "events",
            vec![delta("second", 2, 1), delta("third", 3, -1)],
            until,
        );
        (waiter.join(), published)
    });
    let e2 = fine("producer publish e2", published)?;
    let (batches, c2) = fine(
        "waiter woken by producer",
        waited.map_err(|_| "waiter thread panicked".to_owned())?,
    )?;
    same("woken batch count", batches.len(), 1)?;
    let b = batches
        .first()
        .ok_or_else(|| "missing woken batch".to_owned())?;
    same("woken epoch", b.epoch, e2)?;
    same(
        "woken rows",
        b.rows.clone(),
        vec![delta("second", 2, 1), delta("third", 3, -1)],
    )?;
    ensure(c2 > c1, || {
        format!("woken cursor {c2:?} did not exceed {c1:?}")
    })
}

fn v5_unknown_drop_ahead_and_timeout(
    v: &dyn ReactiveViewDriver,
    until: Instant,
) -> Result<(), Failure> {
    let missing_poll = refused(
        "poll unknown view",
        v.poll_view_deltas("missing", ViewCursor::START, 8, until),
    )?;
    ensure(matches!(missing_poll, Refusal::Invalid { .. }), || {
        format!("unknown poll refused as {missing_poll:?}, not Invalid")
    })?;

    let missing_wait = refused(
        "wait unknown view",
        v.wait_view_deltas("missing", ViewCursor::START, 8, until),
    )?;
    ensure(matches!(missing_wait, Refusal::Invalid { .. }), || {
        format!("unknown wait refused as {missing_wait:?}, not Invalid")
    })?;

    fine("register live", v.register_view("live", until))?;

    let zero_weight = refused(
        "publish zero weight",
        v.publish_view_deltas("live", vec![delta("bad", 1, 0)], until),
    )?;
    ensure(matches!(zero_weight, Refusal::Invalid { .. }), || {
        format!("zero weight refused as {zero_weight:?}, not Invalid")
    })?;

    let (_, live_cur) = fine(
        "poll live generation",
        v.poll_view_deltas("live", ViewCursor::START, 8, until),
    )?;
    let ahead_cur = fine(
        "construct ahead cursor",
        ViewCursor::new(live_cur.generation, 9, 0),
    )?;
    let ahead = refused(
        "cursor ahead of latest epoch",
        v.poll_view_deltas("live", ahead_cur, 8, until),
    )?;
    ensure(
        matches!(ahead, Refusal::Ahead { asked: 9, head: 0 }),
        || format!("ahead cursor refused as {ahead:?}, not Ahead"),
    )?;

    let short = Instant::now()
        .checked_add(Duration::from_millis(5))
        .ok_or_else(|| "clock overflow".to_owned())?;
    let timed_out = refused(
        "wait timeout on idle view",
        v.wait_view_deltas("live", ViewCursor::START, 8, short),
    )?;
    ensure(matches!(timed_out, Refusal::Timeout), || {
        format!("wait timeout refused as {timed_out:?}, not Timeout")
    })?;

    let barrier = Barrier::new(2);
    let (dropped_wait, dropped) = std::thread::scope(|s| {
        let waiter = s.spawn(|| {
            barrier.wait();
            v.wait_view_deltas("live", ViewCursor::START, 8, until)
        });
        barrier.wait();
        let dropped = v.drop_view("live", until);
        (waiter.join(), dropped)
    });
    fine("drop_view", dropped)?;
    let drop_res = dropped_wait.map_err(|_| "drop waiter thread panicked".to_owned())?;
    let drop_err = refused("waiter woken on drop_view", drop_res)?;
    ensure(matches!(drop_err, Refusal::Invalid { .. }), || {
        format!("drop_view wake refused as {drop_err:?}, not Invalid")
    })
}

fn v6_stale_generation_cursor_rejected(
    v: &dyn ReactiveViewDriver,
    until: Instant,
) -> Result<(), Failure> {
    fine("register gen1", v.register_view("v", until))?;
    fine(
        "publish gen1 e1",
        v.publish_view_deltas("v", vec![delta("a", 1, 1), delta("b", 2, 1)], until),
    )?;
    fine(
        "publish gen1 e2",
        v.publish_view_deltas("v", vec![delta("c", 3, 1), delta("d", 4, 1)], until),
    )?;

    let name = fine("parse ViewName", ViewName::parse("v"))?;
    let mut sub = ViewSubscription::new(v, name, ViewCursor::start());
    let first_batches = fine("poll gen1 via subscription", sub.poll(100, until))?;
    same("gen1 batch count", first_batches.len(), 2)?;
    let stale_cursor = sub.cursor();
    ensure(stale_cursor.generation > 0, || {
        format!("gen1 cursor missing generation: {stale_cursor:?}")
    })?;

    fine("drop gen1", v.drop_view("v", until))?;
    fine("register gen2", v.register_view("v", until))?;
    fine(
        "publish gen2 e1",
        v.publish_view_deltas("v", vec![delta("x1", 10, 1), delta("x2", 11, 1)], until),
    )?;
    fine(
        "publish gen2 e2",
        v.publish_view_deltas("v", vec![delta("y1", 12, 1), delta("y2", 13, 1)], until),
    )?;
    fine(
        "publish gen2 e3",
        v.publish_view_deltas("v", vec![delta("z1", 14, 1)], until),
    )?;

    let poll_err = refused(
        "poll gen2 with gen1 cursor",
        v.poll_view_deltas("v", stale_cursor, 100, until),
    )?;
    ensure(matches!(poll_err, Refusal::Invalid { .. }), || {
        format!("stale cursor poll refused as {poll_err:?}, not Invalid")
    })?;

    let wait_err = refused(
        "wait gen2 with gen1 cursor",
        v.wait_view_deltas("v", stale_cursor, 100, until),
    )?;
    ensure(matches!(wait_err, Refusal::Invalid { .. }), || {
        format!("stale cursor wait refused as {wait_err:?}, not Invalid")
    })?;

    let sub_err = refused("subscription poll after re-register", sub.poll(100, until))?;
    ensure(matches!(sub_err, Refusal::Invalid { .. }), || {
        format!("stale subscription poll refused as {sub_err:?}, not Invalid")
    })?;

    let forged_zero_gen = ViewCursor {
        generation: 0,
        epoch: stale_cursor.epoch,
        seq: stale_cursor.seq,
    };
    let forged_poll = refused(
        "poll with generation-0 non-start cursor",
        v.poll_view_deltas("v", forged_zero_gen, 100, until),
    )?;
    ensure(matches!(forged_poll, Refusal::Invalid { .. }), || {
        format!("generation-0 non-start poll refused as {forged_poll:?}, not Invalid")
    })?;
    let forged_wait = refused(
        "wait with generation-0 non-start cursor",
        v.wait_view_deltas("v", forged_zero_gen, 100, until),
    )?;
    ensure(matches!(forged_wait, Refusal::Invalid { .. }), || {
        format!("generation-0 non-start wait refused as {forged_wait:?}, not Invalid")
    })?;

    let (fresh_batches, fresh_cursor) = fine(
        "poll gen2 from ViewCursor::start()",
        v.poll_view_deltas("v", ViewCursor::start(), 100, until),
    )?;
    let keys: Vec<Vec<u8>> = fresh_batches
        .into_iter()
        .flat_map(|b| b.rows.into_iter().map(|r| r.key))
        .collect();
    same(
        "all gen2 rows delivered from start",
        keys,
        vec![
            b"x1".to_vec(),
            b"x2".to_vec(),
            b"y1".to_vec(),
            b"y2".to_vec(),
            b"z1".to_vec(),
        ],
    )?;
    ensure(fresh_cursor.generation > stale_cursor.generation, || {
        format!(
            "re-registered view generation did not increase: {} -> {}",
            stale_cursor.generation, fresh_cursor.generation
        )
    })
}

/// Complete reusable conformance suite for [`crate::views::ReactiveViews`] /
/// [`ReactiveViewDriver`].
pub fn cases() -> Vec<ViewCase> {
    vec![
        ViewCase {
            id: "VIEW-1",
            says: "register_view validates names, rejects duplicates, and list_views returns sorted view names",
            check: v1_register_and_list,
        },
        ViewCase {
            id: "VIEW-2",
            says: "deltas preserve exact epoch and row order, empty publishes do not advance epoch, and cursors advance monotonically",
            check: v2_ordering_and_cursor_monotonicity,
        },
        ViewCase {
            id: "VIEW-3",
            says: "max_rows paginates within and across epochs with zero skips or duplicates and refuses max_rows == 0",
            check: v3_max_rows_pagination,
        },
        ViewCase {
            id: "VIEW-4",
            says: "wait_view_deltas returns immediately when caught up deltas exist and wakes event-driven on producer publish",
            check: v4_event_driven_wait,
        },
        ViewCase {
            id: "VIEW-5",
            says: "unknown views, zero weights, ahead cursors, dropped views, and elapsed deadlines return exact typed refusals",
            check: v5_unknown_drop_ahead_and_timeout,
        },
        ViewCase {
            id: "VIEW-6",
            says: "re-registering a view assigns a higher generation and refuses stale-generation cursors from prior incarnations",
            check: v6_stale_generation_cursor_rejected,
        },
    ]
}
