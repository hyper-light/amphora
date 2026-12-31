//! Escrow classification, column domains and the drop-ordering refusal
//! (`docs/CONCURRENCY_DESIGN.md` Phase 2 Item 2.3, `AC-NS.2.1`, `AC-NS.2.5`).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use amphora_engine::storage::versioned::{
    blink::{Comparator, Descender},
    disk::{Disk, File, Simulated},
    durable::Database,
    escrow_bamboo::{
        classify_escrow_update, patch_record_int_column, EscrowDelta, EscrowSlot, EscrowTable,
        Guard, IntDomain,
    },
    memory::{Capped, Source},
    overflow,
    pool::Pool,
    version::{EscrowAddOutcome, Rules, Validation, Versioned},
};
use amphora_engine::types::{ImmutableRecord, Value};
use amphora_engine::LimboError;
use amphora_engine_parser::ast::{Cmd, Expr, Stmt};
use amphora_engine_parser::parser::Parser;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};

struct Counting;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static COUNT: Cell<u64> = const { Cell::new(0) };
}

// SAFETY: Every call delegates directly to `System`; the thread-local counters are const-initialized
// with no destructor, so touching them never allocates.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = COUNT.try_with(|n| n.set(n.get() + 1));
            }
        });
        // SAFETY: Same contract as `GlobalAlloc::alloc`.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` was allocated by `System.alloc` with `layout`.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = COUNT.try_with(|n| n.set(n.get() + 1));
            }
        });
        // SAFETY: Same contract as `GlobalAlloc::realloc`.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn allocations_in(work: impl FnOnce()) -> u64 {
    COUNT.with(|n| n.set(0));
    COUNTING.with(|on| on.set(true));
    work();
    COUNTING.with(|on| on.set(false));
    COUNT.with(Cell::get)
}

fn cmp() -> Comparator {
    Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
}

fn parse_update(sql: &str) -> (Expr, Option<Expr>) {
    let cmd = Parser::new(sql.as_bytes()).next().unwrap().unwrap();
    let Cmd::Stmt(Stmt::Update(update)) = cmd else {
        panic!("not an UPDATE: {sql}");
    };
    (
        (*update.sets[0].expr).clone(),
        update.where_clause.as_deref().cloned(),
    )
}

fn parse_predicate(sql: &str) -> Expr {
    parse_update(sql).1.unwrap()
}

fn params(values: &[i64]) -> impl Fn(NonZeroU32) -> Option<i64> + '_ {
    move |index| values.get(usize::try_from(index.get()).ok()? - 1).copied()
}

/// pgbench's `tpcb-like` branch update: `UPDATE pgbench_branches SET bbalance = bbalance + $1
/// WHERE bid = $2`. Expect it classified with no bounds: one key equality in the `WHERE`.
#[test]
fn the_tpcb_branch_update_is_an_escrow_delta() {
    let (value, predicate) =
        parse_update("UPDATE pgbench_branches SET bbalance = bbalance + ? WHERE bid = ?");
    let predicate = predicate.unwrap();
    assert_eq!(
        classify_escrow_update(
            "bbalance",
            "bid",
            &value,
            &[Guard::Where(&predicate)],
            &params(&[-4321, 7])
        ),
        Some(EscrowDelta {
            delta: -4321,
            min_bound: None,
            max_bound: None,
            where_min: None,
            where_max: None,
        })
    );
}

/// `CHECK (status = 1)` constrains the row, not its key: expect the update refused as an escrow
/// delta (it runs as a read-modify-write that tests the `CHECK`).
#[test]
fn an_equality_in_a_check_is_never_a_key() {
    let (value, where_clause) =
        parse_update("UPDATE pgbench_branches SET bbalance = bbalance + 5 WHERE bid = 1");
    let where_clause = where_clause.unwrap();
    let check = parse_predicate("UPDATE t SET x = 1 WHERE status = 1");
    assert_eq!(
        classify_escrow_update(
            "bbalance",
            "bid",
            &value,
            &[Guard::Where(&where_clause), Guard::Check(&check)],
            &params(&[])
        ),
        None
    );
    let bounded_check = parse_predicate("UPDATE t SET x = 1 WHERE bbalance >= 0 AND status = 1");
    assert_eq!(
        classify_escrow_update(
            "bbalance",
            "bid",
            &value,
            &[Guard::Where(&where_clause), Guard::Check(&bounded_check)],
            &params(&[])
        ),
        None
    );
}

/// `WHERE bid = $1 AND status = 1`: one equality is the key lookup, the other a predicate the
/// delta would never test. Expect refusal, in either order, and for a repeated key equality.
#[test]
fn a_second_equality_in_the_where_is_refused() {
    for sql in [
        "UPDATE pgbench_branches SET bbalance = bbalance + 1 WHERE bid = ? AND status = 1",
        "UPDATE pgbench_branches SET bbalance = bbalance + 1 WHERE status = 1 AND bid = ?",
        "UPDATE pgbench_branches SET bbalance = bbalance + 1 WHERE bid = ? AND bid = 2",
    ] {
        let (value, predicate) = parse_update(sql);
        let predicate = predicate.unwrap();
        assert_eq!(
            classify_escrow_update(
                "bbalance",
                "bid",
                &value,
                &[Guard::Where(&predicate)],
                &params(&[3])
            ),
            None,
            "{sql}"
        );
    }
}

/// The row is looked up by its primary key `bid`: an equality on any other column (`status`, or
/// the updated column itself) is a predicate the delta would never test. Expect each refused, and
/// the key's own equality, either side, admitted.
#[test]
fn only_the_primary_keys_equality_is_a_key() {
    for sql in [
        "UPDATE pgbench_branches SET bbalance = bbalance + 1 WHERE status = 1",
        "UPDATE pgbench_branches SET bbalance = bbalance + 1 WHERE tid = ?",
        "UPDATE pgbench_branches SET bbalance = bbalance + 1 WHERE 1 = filler",
    ] {
        let (value, predicate) = parse_update(sql);
        let predicate = predicate.unwrap();
        assert_eq!(
            classify_escrow_update(
                "bbalance",
                "bid",
                &value,
                &[Guard::Where(&predicate)],
                &params(&[3])
            ),
            None,
            "{sql}"
        );
    }
    for sql in [
        "UPDATE pgbench_branches SET bbalance = bbalance + 1 WHERE bid = ?",
        "UPDATE pgbench_branches SET bbalance = bbalance + 1 WHERE ? = BID",
    ] {
        let (value, predicate) = parse_update(sql);
        let predicate = predicate.unwrap();
        assert_eq!(
            classify_escrow_update(
                "bbalance",
                "bid",
                &value,
                &[Guard::Where(&predicate)],
                &params(&[3])
            ),
            Some(EscrowDelta {
                delta: 1,
                min_bound: None,
                max_bound: None,
                where_min: None,
                where_max: None,
            }),
            "{sql}"
        );
    }
    let (value, predicate) =
        parse_update("UPDATE pgbench_branches SET bid = bid + 1 WHERE bid = 1");
    let predicate = predicate.unwrap();
    assert_eq!(
        classify_escrow_update(
            "bid",
            "bid",
            &value,
            &[Guard::Where(&predicate)],
            &params(&[])
        ),
        None,
        "an update of the key moves the row"
    );
}

/// `AC-NS.2.1`: bounds no value meets (`CHECK (b >= 10 AND b <= 5)`, or a `CHECK` against a
/// `WHERE`) match no row, so the update runs as a read-modify-write that updates none. Expect no
/// escrow delta; bounds that meet in one value still classify.
#[test]
fn bounds_no_value_meets_are_not_an_escrow_delta() {
    let classify = |sql: &str, check: Option<&str>| {
        let (value, where_clause) = parse_update(sql);
        let where_clause = where_clause.unwrap();
        let check = check.map(parse_predicate);
        let mut guards = vec![Guard::Where(&where_clause)];
        if let Some(check) = &check {
            guards.push(Guard::Check(check));
        }
        classify_escrow_update("b", "id", &value, &guards, &params(&[]))
    };
    assert_eq!(
        classify(
            "UPDATE t SET b = b - 1 WHERE id = 1",
            Some("UPDATE t SET b = 0 WHERE b >= 10 AND b <= 5")
        ),
        None
    );
    assert_eq!(
        classify(
            "UPDATE t SET b = b - 1 WHERE id = 1 AND b >= 10",
            Some("UPDATE t SET b = 0 WHERE b <= 5")
        ),
        None
    );
    assert_eq!(
        classify(
            "UPDATE t SET b = b - 5 WHERE id = 1 AND b >= 10",
            Some("UPDATE t SET b = 0 WHERE b <= 5")
        ),
        Some(EscrowDelta {
            delta: -5,
            min_bound: None,
            max_bound: Some(5),
            where_min: Some(5),
            where_max: None,
        })
    );
}

/// `AC-NS.2.1`: `b + 100 >= 0` computes `b + 100` in the column's type before it compares, an
/// overflow (SQLSTATE `22003`) near the type's top that a bound on the outcome never raises.
/// Expect a guard sum other than the update's own outcome refused as an escrow delta, in the
/// `WHERE` and in a `CHECK`; the outcome itself (`WHERE b + 5 <= 100` for `b = b + 5`) and a bare
/// column still classify.
#[test]
fn a_guard_sum_that_can_overflow_is_not_an_escrow_delta() {
    let classify = |sql: &str, check: Option<&str>| {
        let (value, where_clause) = parse_update(sql);
        let where_clause = where_clause.unwrap();
        let check = check.map(parse_predicate);
        let mut guards = vec![Guard::Where(&where_clause)];
        if let Some(check) = &check {
            guards.push(Guard::Check(check));
        }
        classify_escrow_update("b", "id", &value, &guards, &params(&[]))
    };
    assert_eq!(
        classify("UPDATE t SET b = b + 5 WHERE id = 1 AND b + 100 >= 0", None),
        None
    );
    assert_eq!(
        classify(
            "UPDATE t SET b = b + 5 WHERE id = 1",
            Some("UPDATE t SET b = 0 WHERE b + 100 >= 0")
        ),
        None
    );
    assert_eq!(
        classify(
            "UPDATE t SET b = b + 5 WHERE id = 1 AND b + 5 <= 100",
            Some("UPDATE t SET b = 0 WHERE b >= 0")
        ),
        Some(EscrowDelta {
            delta: 5,
            min_bound: Some(0),
            max_bound: Some(100),
            where_min: None,
            where_max: None,
        })
    );
    assert_eq!(
        classify("UPDATE t SET b = b - 5 WHERE id = 1 AND b >= 5", None),
        Some(EscrowDelta {
            delta: -5,
            min_bound: None,
            max_bound: None,
            where_min: Some(0),
            where_max: None,
        })
    );
}

fn classify_b(sql: &str, check: Option<&str>) -> Option<EscrowDelta> {
    let (value, where_clause) = parse_update(sql);
    let where_clause = where_clause.unwrap();
    let check = check.map(parse_predicate);
    let mut guards = vec![Guard::Where(&where_clause)];
    if let Some(check) = &check {
        guards.push(Guard::Check(check));
    }
    classify_escrow_update("b", "id", &value, &guards, &params(&[]))
}

/// `AC-NS.2.1`: a reservation moves only the edge its delta moves and reads the other as it
/// stands, sound for a bound every reservation shares (a `CHECK`) but not for two statements'
/// opposite `WHERE` predicates: `b + 10 WHERE b >= 50` beside `b - 10 WHERE b <= 50` would both
/// pass on `b = 50` and leave `b` matching neither (G2 write skew). Expect a `WHERE` bound
/// against the delta's direction, or on a zero delta, not classified; a `CHECK` bound either way
/// still classified.
#[test]
fn a_where_bound_against_the_deltas_direction_is_not_an_escrow_delta() {
    for sql in [
        "UPDATE t SET b = b + 10 WHERE id = 1 AND b >= 50",
        "UPDATE t SET b = b - 10 WHERE id = 1 AND b <= 50",
        "UPDATE t SET b = b + 10 WHERE id = 1 AND b + 10 > 60",
        "UPDATE t SET b = b + 0 WHERE id = 1 AND b >= 5",
        "UPDATE t SET b = b + 0 WHERE id = 1 AND b <= 5",
    ] {
        assert_eq!(classify_b(sql, None), None, "{sql}");
    }
    assert_eq!(
        classify_b(
            "UPDATE t SET b = b + 10 WHERE id = 1",
            Some("UPDATE t SET b = 0 WHERE b >= 0 AND b <= 100")
        ),
        Some(EscrowDelta {
            delta: 10,
            min_bound: Some(0),
            max_bound: Some(100),
            where_min: None,
            where_max: None,
        })
    );
}

/// `AC-NS.2.1`: [`EscrowSlot::reserve`] called directly, past the classifier, with a `WHERE` bound
/// against its delta's direction, or on a zero delta, would let two opposite predicates both
/// pass (G2 write skew). Expect `InvalidArgument` and the slot unchanged; a bound along the
/// delta's direction still reserves.
#[test]
fn a_reservation_with_a_where_bound_against_its_direction_is_refused() {
    let slot = EscrowSlot::seeded(Some(50), IntDomain::Int8)
        .unwrap()
        .unwrap();
    let delta = |delta: i64, where_min: Option<i64>, where_max: Option<i64>| EscrowDelta {
        delta,
        min_bound: None,
        max_bound: None,
        where_min,
        where_max,
    };
    for against in [
        delta(10, Some(60), None),
        delta(-10, None, Some(40)),
        delta(0, Some(5), None),
        delta(0, None, Some(5)),
    ] {
        assert!(
            matches!(slot.reserve(against), Err(LimboError::InvalidArgument(_))),
            "{against:?}"
        );
    }
    assert_eq!((slot.floor(), slot.committed(), slot.ceil()), (50, 50, 50));
    let along = classify_b("UPDATE t SET b = b - 10 WHERE id = 1 AND b >= 50", None).unwrap();
    assert_eq!(slot.reserve(along).unwrap().commit().unwrap(), 40);
}

/// `qualified.b` may name another table's `b`. Expect a guard naming the column qualified not
/// read as a bound on it, so the update is not classified.
#[test]
fn a_qualified_column_in_a_guard_is_not_a_bound() {
    assert_eq!(
        classify_b(
            "UPDATE t SET b = b - 10 WHERE id = 1 AND other.b >= 50",
            None
        ),
        None
    );
}

/// `AC-NS.2.1`, SQLSTATE `22003`: `UPDATE t SET b = b - 5 WHERE id = 1 AND b >= 5` on an `int4`
/// `b = i32::MIN + 2` tests `b >= 5` before it computes `b - 5`: the row is unmatched and nothing
/// overflows. Expect `Constraint` (no row), and likewise `b + 5 WHERE b <= 0` at
/// `i32::MAX - 2`; `CHECK (b >= 0)` and `WHERE b - 5 >= 0` compute `b - 5` first: expect
/// `IntegerOverflow`.
#[test]
fn a_bare_where_bound_that_fails_refuses_as_unmatched_before_the_domain() {
    let int4 = |value: i64| {
        EscrowSlot::seeded(Some(value), IntDomain::Int4)
            .unwrap()
            .unwrap()
    };
    let low = i64::from(i32::MIN) + 2;
    let high = i64::from(i32::MAX) - 2;

    let unmatched = classify_b("UPDATE t SET b = b - 5 WHERE id = 1 AND b >= 5", None).unwrap();
    assert!(matches!(
        int4(low).reserve(unmatched),
        Err(LimboError::Constraint(_))
    ));
    let unmatched = classify_b("UPDATE t SET b = b + 5 WHERE id = 1 AND b <= 0", None).unwrap();
    assert!(matches!(
        int4(high).reserve(unmatched),
        Err(LimboError::Constraint(_))
    ));

    let checked = classify_b(
        "UPDATE t SET b = b - 5 WHERE id = 1",
        Some("UPDATE t SET b = 0 WHERE b >= 0"),
    )
    .unwrap();
    assert!(matches!(
        int4(low).reserve(checked),
        Err(LimboError::IntegerOverflow)
    ));
    let computed = classify_b("UPDATE t SET b = b - 5 WHERE id = 1 AND b - 5 >= 0", None).unwrap();
    assert!(matches!(
        int4(low).reserve(computed),
        Err(LimboError::IntegerOverflow)
    ));

    let matched = classify_b("UPDATE t SET b = b - 5 WHERE id = 1 AND b >= 5", None).unwrap();
    let slot = int4(12);
    assert_eq!(slot.reserve(matched).unwrap().commit().unwrap(), 7);
}

/// An `int4` column's escrow: reservations that could carry it past `i32::MAX` or below
/// `i32::MIN` are refused as overflow (SQLSTATE `22003`), not as a bound; the same deltas on an
/// `int8` column are admitted.
#[test]
fn an_int4_column_refuses_an_outcome_outside_i32() {
    let near_top = i64::from(i32::MAX) - 10;
    let int4 = EscrowSlot::seeded(Some(near_top), IntDomain::Int4)
        .unwrap()
        .unwrap();
    assert!(matches!(
        int4.try_reserve(11, None, None),
        Err(LimboError::IntegerOverflow)
    ));
    let held = int4.try_reserve(10, None, None).unwrap();
    assert!(
        matches!(
            int4.try_reserve(1, None, None),
            Err(LimboError::IntegerOverflow)
        ),
        "the pending +10 already reaches i32::MAX"
    );
    assert_eq!(held.commit().unwrap(), i64::from(i32::MAX));

    let near_bottom = i64::from(i32::MIN) + 3;
    let low = EscrowSlot::seeded(Some(near_bottom), IntDomain::Int4)
        .unwrap()
        .unwrap();
    assert!(matches!(
        low.try_reserve(-4, None, None),
        Err(LimboError::IntegerOverflow)
    ));
    assert_eq!(
        low.try_reserve(-3, None, None).unwrap().commit().unwrap(),
        i64::from(i32::MIN)
    );

    let int8 = EscrowSlot::seeded(Some(near_top), IntDomain::Int8)
        .unwrap()
        .unwrap();
    assert_eq!(
        int8.try_reserve(11, None, None).unwrap().commit().unwrap(),
        i64::from(i32::MAX) + 1
    );
    assert!(matches!(
        EscrowSlot::seeded(Some(i64::from(i32::MAX) + 1), IntDomain::Int4),
        Err(LimboError::IntegerOverflow)
    ));
}

/// `AC-NS.2.1`: an escrow table hosts an `int4` column's slots (`pgbench_branches.bbalance`).
/// Expect a claim of a value outside `int4` refused as overflow with no slot taken, and a claimed
/// `int4` slot refusing a reservation past `i32::MAX` that an `int8` slot of the same table admits.
#[test]
fn an_escrow_table_claims_int4_slots() {
    let table = EscrowTable::new(2);
    assert!(matches!(
        table.claim(i64::from(i32::MAX) + 1, IntDomain::Int4),
        Err(LimboError::IntegerOverflow)
    ));
    let near_top = i64::from(i32::MAX) - 10;
    let int4 = table.claim(near_top, IntDomain::Int4).unwrap();
    let int8 = table.claim(near_top, IntDomain::Int8).unwrap();
    let int4 = table.slot(int4).unwrap();
    assert!(matches!(
        int4.try_reserve(11, None, None),
        Err(LimboError::IntegerOverflow)
    ));
    assert_eq!(
        int4.try_reserve(10, None, None).unwrap().commit().unwrap(),
        i64::from(i32::MAX)
    );
    assert_eq!(
        table
            .slot(int8)
            .unwrap()
            .try_reserve(11, None, None)
            .unwrap()
            .commit()
            .unwrap(),
        i64::from(i32::MAX) + 1
    );
}

/// A stored `NULL` takes no escrow slot (`NULL + d` is `NULL`: the update stays a
/// read-modify-write); a nullable column's stored `0`, as `pgbench -i` writes `bbalance`, takes
/// one and conserves every delta.
#[test]
fn a_stored_null_takes_no_slot_and_a_stored_zero_does() {
    assert!(EscrowSlot::seeded(None, IntDomain::Int4).unwrap().is_none());
    let zero = EscrowSlot::seeded(Some(0), IntDomain::Int4)
        .unwrap()
        .unwrap();
    for delta in [5i64, -7, 3] {
        zero.try_reserve(delta, None, None)
            .unwrap()
            .commit()
            .unwrap();
    }
    assert_eq!(zero.committed(), 1);
}

/// `AC-NS.2.5`: drop a tree, then record an order for it. Expect the order refused `no tree`, a
/// tree still live ordered, and a reopen that recovers the live tree's order and none for the
/// dropped tree.
#[test]
fn ordering_a_dropped_tree_is_refused() {
    let disk = Arc::new(Simulated::new(71, 1).unwrap());
    let (live, dropped);
    {
        let mut d = Descender::new();
        let db = Database::open(disk.clone(), 64, 1, cmp).unwrap();
        live = db.make_tree(&mut d, cmp()).unwrap();
        dropped = db.make_tree(&mut d, cmp()).unwrap();
        db.drop_tree(&mut d, dropped).unwrap();
        let refused = db.order_tree(&mut d, dropped, b"bytes".to_vec());
        assert!(
            matches!(&refused, Err(LimboError::InternalError(m))
                if *m == format!("versioned storage: no tree {dropped}")),
            "{refused:?}"
        );
        db.order_tree(&mut d, live, b"bytes".to_vec()).unwrap();
    }
    let recovered = std::sync::Mutex::new(Vec::new());
    let db = Database::open_ordered(disk, 64, 1, cmp, |tree, order| {
        recovered.lock().unwrap().push((tree, order.to_vec()));
        Ok(cmp())
    })
    .unwrap();
    drop(db);
    assert_eq!(
        recovered.into_inner().unwrap(),
        vec![(live, b"bytes".to_vec())],
        "the live tree's order recovers and the dropped tree has none"
    );
}

/// A delta with no bounds: pgbench's `bbalance = bbalance + $delta WHERE bid = $bid`.
fn plain(delta: i64) -> EscrowDelta {
    EscrowDelta {
        delta,
        min_bound: None,
        max_bound: None,
        where_min: None,
        where_max: None,
    }
}

/// `pgbench_branches` row `bid = 1`, its `bbalance` column 1 an `int4`.
const BRANCH: &[u8] = b"bid=1";
const BBALANCE: u16 = 1;

fn escrowed_branch(initial: Option<i64>) -> Arc<Versioned> {
    escrowed_branch_in(Versioned::new(64, 1, |_| cmp()).unwrap(), initial)
}

fn escrowed_branch_in(v: Versioned, initial: Option<i64>) -> Arc<Versioned> {
    v.enable_escrow(4).unwrap();
    v.register_escrow_column(0, BRANCH, BBALANCE, IntDomain::Int4, initial)
        .unwrap();
    Arc::new(v)
}

fn read_branch(v: &Versioned) -> i64 {
    let mut reader = v.clock.begin().unwrap();
    let value = v.escrow_value(&mut reader, 0, BRANCH, BBALANCE).unwrap();
    let mut d = Descender::new();
    v.abort(reader, &mut d).unwrap();
    value
}

/// `AC-NS.2.1`, pgbench `tpcb-like` hot row: 32 threads each run 200 explicit transactions
/// `BEGIN; escrow_add(bid = 1, a); SAVEPOINT; escrow_add(bid = 1, b); ...`, ending each by
/// `COMMIT` (both deltas), `ROLLBACK TO SAVEPOINT` then `COMMIT` (`a` alone), or `ROLLBACK`
/// (neither). Expect every commit to succeed (no `WriteWriteConflict`, no row lock), the balance
/// to equal the sum of the deltas the threads committed (computed by each thread on its own),
/// no reservation left held (`floor == committed == ceil`), and no delta history kept once no
/// snapshot is open.
#[test]
fn escrow_transactions_on_one_hot_row_conserve_the_balance_across_32_threads() {
    const THREADS: i64 = 32;
    const ROUNDS: i64 = 200;
    // A snapshot that lags keeps every commit after it, and its deltas, for validation. One open
    // across the whole run keeps 1,053,309 B (measured: aarch64 macOS, ede2ed01), four times the
    // 262,144 B of 64 pages; the budget is about twice that, so no schedule fills it.
    const BUDGET: u64 = 2 << 20;
    let v = escrowed_branch_in(
        Versioned::new(64, 1, |_| cmp())
            .unwrap()
            .with_budget(BUDGET),
        Some(0),
    );
    let committed: i64 = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..THREADS)
            .map(|thread| {
                let v = Arc::clone(&v);
                scope.spawn(move || {
                    let mut d = Descender::new();
                    let mut sum = 0i64;
                    for round in 0..ROUNDS {
                        let a = (thread * 7 + round) % 11 - 5;
                        let b = round % 5 + 1;
                        let mut txn = v.clock.begin().unwrap();
                        v.escrow_add(&mut txn, 0, BRANCH, BBALANCE, plain(a))
                            .unwrap();
                        let sp = txn.savepoint();
                        v.escrow_add(&mut txn, 0, BRANCH, BBALANCE, plain(b))
                            .unwrap();
                        match (thread + round) % 3 {
                            0 => {
                                v.commit(txn, &mut d).unwrap();
                                sum += a + b;
                            }
                            1 => {
                                v.rollback_to(&mut txn, sp, &mut d).unwrap();
                                v.commit(txn, &mut d).unwrap();
                                sum += a;
                            }
                            _ => v.abort(txn, &mut d).unwrap(),
                        }
                    }
                    sum
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).sum()
    });
    assert_eq!(read_branch(&v), committed);
    let slot_id = v.escrow_column_for(0, BRANCH, BBALANCE).unwrap();
    let slot = v.escrow_table().unwrap().slot(slot_id).unwrap();
    assert_eq!(
        (slot.floor(), slot.committed(), slot.ceil()),
        (committed, committed, committed),
        "a reservation's headroom was left held"
    );
    let mut d = Descender::new();
    v.collect(&mut d).unwrap();
    assert_eq!(slot.kept_deltas(), 0, "history kept with no snapshot open");
}

/// `AC-NS.2.1`, SQLSTATE `22003`: an `int4` `bbalance` at `i32::MAX - 10` refuses `+11` as
/// overflow and admits `+10` in the same transaction; a `CHECK (bbalance >= 0)` refuses a
/// withdrawal past it as a `Constraint`; a stored `NULL` registers no slot and its delta is
/// refused; a stored value outside `int4` is refused as overflow. Expect each refusal typed and
/// the committed value exactly what the admitted deltas leave.
#[test]
fn escrow_refuses_int4_overflow_check_and_null_with_typed_errors() {
    let near_top = i64::from(i32::MAX) - 10;
    let v = escrowed_branch(Some(near_top));
    let mut d = Descender::new();
    let mut txn = v.clock.begin().unwrap();
    assert!(matches!(
        v.escrow_add(&mut txn, 0, BRANCH, BBALANCE, plain(11)),
        Err(LimboError::IntegerOverflow)
    ));
    v.escrow_add(&mut txn, 0, BRANCH, BBALANCE, plain(10))
        .unwrap();
    v.commit(txn, &mut d).unwrap();
    assert_eq!(read_branch(&v), i64::from(i32::MAX));

    v.register_escrow_column(0, b"bid=2", BBALANCE, IntDomain::Int4, Some(100))
        .unwrap();
    let checked = |delta| EscrowDelta {
        min_bound: Some(0),
        ..plain(delta)
    };
    let mut txn = v.clock.begin().unwrap();
    assert!(matches!(
        v.escrow_add(&mut txn, 0, b"bid=2", BBALANCE, checked(-101)),
        Err(LimboError::Constraint(_))
    ));
    v.escrow_add(&mut txn, 0, b"bid=2", BBALANCE, checked(-100))
        .unwrap();
    assert_eq!(v.escrow_value(&mut txn, 0, b"bid=2", BBALANCE).unwrap(), 0);
    v.commit(txn, &mut d).unwrap();

    assert_eq!(
        v.register_escrow_column(0, b"bid=3", BBALANCE, IntDomain::Int4, None)
            .unwrap(),
        None
    );
    let mut txn = v.clock.begin().unwrap();
    assert!(matches!(
        v.escrow_add(&mut txn, 0, b"bid=3", BBALANCE, plain(1)),
        Err(LimboError::InvalidArgument(_))
    ));
    v.abort(txn, &mut d).unwrap();
    assert!(matches!(
        v.register_escrow_column(
            0,
            b"bid=4",
            BBALANCE,
            IntDomain::Int4,
            Some(i64::from(i32::MAX) + 1)
        ),
        Err(LimboError::IntegerOverflow)
    ));
}

/// `AC-NS.2.1`: a REPEATABLE READ / SERIALIZABLE snapshot keeps the value it began with. Pin a
/// reader at `T0` (balance 1000), commit deltas `+1..=+100` (`+1..=+50` one by one, then four
/// threads committing `+51..=+100` while the `T0` reader reads), pinning a second reader after
/// `+50`. Expect the `T0` reader to read exactly 1000 at every read, the `T50` reader
/// 1000 + 1275, a new reader 1000 + 5050, a writer its own uncommitted `+7` on top (read your
/// writes) that no other reader sees, collection keeping what open snapshots need, and a
/// snapshot older than the history kept refused once collection forgets it.
#[test]
fn snapshots_read_the_exact_escrowed_value_at_their_start() {
    let v = escrowed_branch(Some(1000));
    let mut d = Descender::new();
    let mut at_t0 = v.clock.begin().unwrap();
    let commit = |delta: i64| {
        let mut d = Descender::new();
        let mut txn = v.clock.begin().unwrap();
        v.escrow_add(&mut txn, 0, BRANCH, BBALANCE, plain(delta))
            .unwrap();
        v.commit(txn, &mut d).unwrap();
    };
    for delta in 1..=50 {
        commit(delta);
        v.collect(&mut d).unwrap();
    }
    let mut at_t50 = v.clock.begin().unwrap();
    std::thread::scope(|scope| {
        for lane in 0..4 {
            let commit = &commit;
            scope.spawn(move || {
                for delta in (51..=100).filter(|delta| delta % 4 == lane) {
                    commit(delta);
                }
            });
        }
        for _ in 0..200 {
            assert_eq!(
                v.escrow_value(&mut at_t0, 0, BRANCH, BBALANCE).unwrap(),
                1000
            );
        }
    });
    v.collect(&mut d).unwrap();
    assert_eq!(
        v.escrow_value(&mut at_t0, 0, BRANCH, BBALANCE).unwrap(),
        1000
    );
    assert_eq!(
        v.escrow_value(&mut at_t50, 0, BRANCH, BBALANCE).unwrap(),
        2275
    );
    assert_eq!(read_branch(&v), 6050);

    let mut writer = v.clock.begin().unwrap();
    v.escrow_add(&mut writer, 0, BRANCH, BBALANCE, plain(7))
        .unwrap();
    assert_eq!(
        v.escrow_value(&mut writer, 0, BRANCH, BBALANCE).unwrap(),
        6057
    );
    assert_eq!(read_branch(&v), 6050);
    v.abort(writer, &mut d).unwrap();

    let slot_id = v.escrow_column_for(0, BRANCH, BBALANCE).unwrap();
    let slot = v.escrow_table().unwrap().slot(slot_id).unwrap();
    let t0 = at_t0.start;
    v.abort(at_t0, &mut d).unwrap();
    v.abort(at_t50, &mut d).unwrap();
    v.collect(&mut d).unwrap();
    assert_eq!(slot.kept_deltas(), 0);
    assert!(matches!(
        slot.value_at(t0),
        Err(LimboError::InvalidArgument(_))
    ));
    assert_eq!(read_branch(&v), 6050);
}

/// The record the engine's own writer makes of `values` (the patch's independent oracle).
fn record_of(values: &[Value]) -> Vec<u8> {
    ImmutableRecord::from_values(values.iter(), values.len())
        .unwrap()
        .get_payload()
        .to_vec()
}

/// `pgbench_branches`' row: `(bid, bbalance, filler)`, `bbalance` holding `balance`.
fn branch_row(balance: i64) -> Vec<u8> {
    record_of(&[
        Value::from_i64(1),
        Value::from_i64(balance),
        Value::from_text("branch-1"),
    ])
}

/// Every edge of SQLite's integer serial types (fileformat2 §2.1): the constants 0 and 1, and
/// each width's two ends and one past them.
const EDGES: [i64; 25] = [
    0,
    1,
    -1,
    127,
    128,
    -128,
    -129,
    32_767,
    32_768,
    -32_768,
    -32_769,
    8_388_607,
    8_388_608,
    -8_388_608,
    -8_388_609,
    2_147_483_647,
    2_147_483_648,
    -2_147_483_648,
    -2_147_483_649,
    140_737_488_355_327,
    140_737_488_355_328,
    -140_737_488_355_328,
    -140_737_488_355_329,
    i64::MAX,
    i64::MIN,
];

/// `AC-NS.2.1`: set the integer column of a record, from and to every edge of SQLite's integer
/// serial types, between an integer column and a text one. Expect the very bytes the engine's
/// record writer makes of the new values (its serial type and width changing as the value's
/// does, the other columns kept), and adding a delta the same as setting the sum.
#[test]
fn an_integer_column_patch_is_the_record_the_engine_writes() {
    for &from in &EDGES {
        for &to in &EDGES {
            let before = branch_row(from);
            let set = patch_record_int_column(&before, BBALANCE, |now| {
                assert_eq!(now, from, "the patch reads the column's value");
                Ok(to)
            })
            .unwrap();
            assert_eq!(set, branch_row(to), "{from} -> {to}");
            if let Some(delta) = to.checked_sub(from) {
                let added = patch_record_int_column(&before, BBALANCE, |now| {
                    now.checked_add(delta).ok_or(LimboError::IntegerOverflow)
                })
                .unwrap();
                assert_eq!(added, branch_row(to), "{from} + {delta}");
            }
        }
    }
    // A header past 127 bytes, its size a two-byte varint: the last of 200 columns patched.
    let mut wide: Vec<Value> = (0..200).map(Value::from_i64).collect();
    let before = record_of(&wide);
    *wide.last_mut().unwrap() = Value::from_i64(i64::MIN);
    let patched = patch_record_int_column(&before, 199, |_| Ok(i64::MIN)).unwrap();
    assert_eq!(patched, record_of(&wide));
}

/// `AC-NS.2.1`, CLAUDE.md §3: patch a column that is `NULL`, a float, text or a blob, a column
/// past the record's last, every strict prefix of a record, and a delta that overflows. Expect
/// `Corrupt` for each record or column (the recovery that replays a delta fails closed rather
/// than writing a wrong row), and the delta's own `IntegerOverflow` returned as it is.
#[test]
fn a_patch_refuses_what_is_not_an_integer_column() {
    let mixed = record_of(&[
        Value::Null,
        Value::from_f64(1.5),
        Value::from_text("t"),
        Value::from_blob(vec![1, 2]),
        Value::from_i64(9),
    ]);
    for col in 0..4u16 {
        assert!(
            matches!(
                patch_record_int_column(&mixed, col, Ok),
                Err(LimboError::Corrupt(_))
            ),
            "column {col}"
        );
    }
    assert!(matches!(
        patch_record_int_column(&mixed, 5, Ok),
        Err(LimboError::Corrupt(_))
    ));
    assert_eq!(
        patch_record_int_column(&mixed, 4, |v| Ok(v + 1)).unwrap(),
        record_of(&[
            Value::Null,
            Value::from_f64(1.5),
            Value::from_text("t"),
            Value::from_blob(vec![1, 2]),
            Value::from_i64(10),
        ])
    );
    let row = branch_row(1 << 40);
    for len in 0..row.len() {
        for col in 0..3u16 {
            let patched = patch_record_int_column(&row[..len], col, Ok);
            assert!(
                matches!(patched, Err(LimboError::Corrupt(_))),
                "column {col} of a record cut to {len} of {} bytes: {patched:?}",
                row.len()
            );
        }
    }
    let mut longer = row;
    longer.push(0);
    assert!(matches!(
        patch_record_int_column(&longer, BBALANCE, Ok),
        Err(LimboError::Corrupt(_))
    ));
    assert!(matches!(
        patch_record_int_column(&branch_row(i64::MAX), BBALANCE, |v| v
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)),
        Err(LimboError::IntegerOverflow)
    ));
}

/// The balances the deltas `T1..=T20` leave, from `0`: every integer serial type's width, both
/// signs, the constants 0 and 1, and `i64::MAX - 10` last.
const BALANCES: [i64; 21] = [
    0,
    1,
    127,
    128,
    32_768,
    8_388_608,
    2_147_483_648,
    140_737_488_355_328,
    -5,
    -129,
    0,
    1,
    -1,
    255,
    -32_769,
    70_000,
    -9_000_000_000,
    1 << 50,
    -(1 << 50),
    0,
    i64::MAX - 10,
];

fn durable_branch(db: &Database) -> Option<Vec<u8>> {
    let mut d = Descender::new();
    let snap = db.v.clock.snapshot().unwrap();
    let row = db.get(&mut d, &snap, 0, BRANCH).unwrap();
    db.v.clock.close(snap.start);
    row
}

/// One transaction of `db` adding `delta` to the branch's balance by escrow, durable.
fn commit_delta(db: &Database, delta: i64) -> u64 {
    let mut d = Descender::new();
    let mut txn = db.begin().unwrap();
    db.v.escrow_add(&mut txn, 0, BRANCH, BBALANCE, plain(delta))
        .unwrap();
    db.commit(txn, &mut d, db.lane(), true).unwrap()
}

/// `AC-NS.2.1`, `T-T1.3.1`, §16.6: on a durable database, register the branch's `bbalance` (a
/// SQLite record holding 0) and commit the deltas `T1..=T20` by escrow, each durable, the row's
/// integer changing width at each; checkpoint at `T10`, run checkpoints while `T11..=T15`
/// commit, and commit `T16..=T20` after the last; cut the power and reopen. Expect the row to be
/// exactly the record of `i64::MAX - 10` (no delta lost, none applied twice: the checkpoint holds
/// each slot's value at its timestamp, and the replay adds only those after it), and a second
/// power cut and reopen to find the very same bytes.
#[test]
fn durable_escrow_deltas_recover_exactly_across_checkpoints_and_power_cuts() {
    let disk = Arc::new(Simulated::new(73, 1).unwrap());
    {
        let db = Database::open(disk.clone(), 64, 1, cmp).unwrap();
        let mut d = Descender::new();
        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 0, BRANCH, &branch_row(BALANCES[0]))
            .unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        db.v.enable_escrow(1).unwrap();
        db.v.register_escrow_column(0, BRANCH, BBALANCE, IntDomain::Int8, Some(BALANCES[0]))
            .unwrap()
            .unwrap();
        let delta = |t: usize| BALANCES[t] - BALANCES[t - 1];
        let mut t10 = 0;
        for t in 1..=10 {
            t10 = commit_delta(&db, delta(t));
        }
        assert_eq!(
            db.checkpoint().unwrap(),
            t10,
            "the checkpoint is taken at T10"
        );
        std::thread::scope(|s| {
            let checkpoints =
                s.spawn(|| (0..3).map(|_| db.checkpoint().unwrap()).collect::<Vec<_>>());
            for t in 11..=15 {
                commit_delta(&db, delta(t));
            }
            let taken = checkpoints.join().unwrap();
            assert!(taken.iter().all(|&ts| ts >= t10), "{taken:?}");
        });
        db.checkpoint().unwrap();
        for t in 16..=20 {
            commit_delta(&db, delta(t));
        }
    }
    disk.power_cut().unwrap();
    let after_first = {
        let db = Database::open(disk.clone(), 64, 1, cmp).unwrap();
        durable_branch(&db).expect("the branch row is recovered")
    };
    assert_eq!(after_first, branch_row(i64::MAX - 10));
    disk.power_cut().unwrap();
    let db = Database::open(disk, 64, 1, cmp).unwrap();
    assert_eq!(durable_branch(&db).unwrap(), after_first);
}

/// `AC-NS.2.1`, §16.6, CLAUDE.md §3: on a durable database, commit an escrow delta on the
/// branch, then put the row and remove it in general writes. Expect both refused with
/// `InvalidArgument` while the row has escrow columns (a put would carry the registered value
/// back over the delta, and a delta after a removal would name no row to replay on), the delta
/// still recovered exactly after a power cut, and a general put of the recovered row, which has
/// no escrow columns after a reopen, taken and recovered.
#[test]
fn a_general_write_of_an_escrowed_row_is_refused_and_recovery_stays_exact() {
    let disk = Arc::new(Simulated::new(74, 1).unwrap());
    {
        let db = Database::open(disk.clone(), 64, 1, cmp).unwrap();
        let mut d = Descender::new();
        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 0, BRANCH, &branch_row(100))
            .unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        db.v.enable_escrow(1).unwrap();
        db.v.register_escrow_column(0, BRANCH, BBALANCE, IntDomain::Int8, Some(100))
            .unwrap()
            .unwrap();
        commit_delta(&db, 23);
        let mut txn = db.begin().unwrap();
        assert!(matches!(
            db.put(&mut d, &mut txn, 0, BRANCH, &branch_row(5)),
            Err(LimboError::InvalidArgument(_))
        ));
        assert!(matches!(
            db.remove(&mut d, &mut txn, 0, BRANCH),
            Err(LimboError::InvalidArgument(_))
        ));
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        commit_delta(&db, -3);
    }
    disk.power_cut().unwrap();
    {
        let db = Database::open(disk.clone(), 64, 1, cmp).unwrap();
        assert_eq!(durable_branch(&db).unwrap(), branch_row(120));
        let mut d = Descender::new();
        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 0, BRANCH, &branch_row(7)).unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
    }
    disk.power_cut().unwrap();
    let db = Database::open(disk, 64, 1, cmp).unwrap();
    assert_eq!(durable_branch(&db).unwrap(), branch_row(7));
}

/// `AC-NS.2.1`, CLAUDE.md §2: hold more escrow reservations than a transaction keeps inline (one
/// on each of 7 rows), then end it by abort, by a rollback to a savepoint taken after the first
/// (then an abort), and by commit (then a collection with no snapshot open). Expect the store's
/// budget back at exactly what it held before each transaction: the reservations' heap buffer,
/// their history and their redo records all given back.
#[test]
fn reservations_past_the_inline_room_give_their_charge_back() {
    let v = Versioned::new(64, 1, |_| cmp()).unwrap();
    v.enable_escrow(7).unwrap();
    let rows: Vec<Vec<u8>> = (0..7).map(|i| format!("bid={i}").into_bytes()).collect();
    for row in &rows {
        v.register_escrow_column(0, row, BBALANCE, IntDomain::Int8, Some(0))
            .unwrap()
            .unwrap();
    }
    let mut d = Descender::new();
    let hold_all = |txn: &mut amphora_engine::storage::versioned::version::Txn| {
        for row in &rows {
            v.escrow_add(txn, 0, row, BBALANCE, plain(1)).unwrap();
        }
    };
    v.collect(&mut d).unwrap();
    let before = v.budget_held();

    let mut txn = v.clock.begin().unwrap();
    hold_all(&mut txn);
    v.abort(txn, &mut d).unwrap();
    v.collect(&mut d).unwrap();
    assert_eq!(v.budget_held(), before, "after an abort");

    let mut txn = v.clock.begin().unwrap();
    v.escrow_add(&mut txn, 0, &rows[0], BBALANCE, plain(1))
        .unwrap();
    let sp = txn.savepoint();
    for row in &rows[1..] {
        v.escrow_add(&mut txn, 0, row, BBALANCE, plain(1)).unwrap();
    }
    v.rollback_to(&mut txn, sp, &mut d).unwrap();
    v.abort(txn, &mut d).unwrap();
    v.collect(&mut d).unwrap();
    assert_eq!(v.budget_held(), before, "after a rollback to a savepoint");

    let mut txn = v.clock.begin().unwrap();
    hold_all(&mut txn);
    v.commit(txn, &mut d).unwrap();
    v.collect(&mut d).unwrap();
    assert_eq!(v.budget_held(), before, "after a commit and a collection");
    let mut reader = v.clock.begin().unwrap();
    for row in &rows {
        assert_eq!(v.escrow_value(&mut reader, 0, row, BBALANCE).unwrap(), 1);
    }
    v.abort(reader, &mut d).unwrap();
}

/// `AC-NS.2.1`: a transaction whose only write is an escrow delta is a writer, so its reads are
/// validated at commit. Under OCC and Precision, `T1` reads `flag` and reserves `-10` on the
/// branch; `T2` changes `flag` and commits first. Expect `T1`'s commit refused with
/// `SerializationFailure`, the branch still 100, and the reservation's headroom given back.
#[test]
fn an_escrow_only_transaction_validates_its_reads_like_any_writer() {
    for validation in [Validation::Occ, Validation::Precision] {
        let v = Versioned::new(64, 1, |_| cmp())
            .unwrap()
            .with_validation(validation);
        v.enable_escrow(4).unwrap();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut setup = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut setup, b"flag", b"open")
            .unwrap();
        v.commit(setup, &mut d).unwrap();
        v.register_escrow_column(0, BRANCH, BBALANCE, IntDomain::Int8, Some(100))
            .unwrap()
            .unwrap();

        let mut t1 = v.clock.begin().unwrap();
        assert_eq!(
            t.read(&v.pool, &mut d, &v.clock, &mut t1, b"flag").unwrap(),
            Some(b"open".to_vec())
        );
        v.escrow_add(&mut t1, 0, BRANCH, BBALANCE, plain(-10))
            .unwrap();
        let mut t2 = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut t2, b"flag", b"closed")
            .unwrap();
        v.commit(t2, &mut d).unwrap();

        assert!(
            matches!(v.commit(t1, &mut d), Err(LimboError::SerializationFailure)),
            "{validation:?}: an escrow-only writer committed over a changed read"
        );
        assert_eq!(read_branch(&v), 100, "{validation:?}");
        let slot_id = v.escrow_column_for(0, BRANCH, BBALANCE).unwrap();
        let slot = v.escrow_table().unwrap().slot(slot_id).unwrap();
        assert_eq!((slot.floor(), slot.ceil()), (100, 100), "{validation:?}");
    }
}

/// `AC-NS.2.1`, CLAUDE.md §2: a transaction holding seven reservations is dropped without a
/// commit or an abort. Expect its headroom back (`floor == committed == ceil`) and the store's
/// budget back at what it held before; then a burst of 64 one-delta commits, collected with no
/// snapshot open, leaves the slot's history buffer with room for nothing.
#[test]
fn a_dropped_transaction_and_a_collected_burst_give_everything_back() {
    let v = escrowed_branch(Some(0));
    let mut d = Descender::new();
    v.collect(&mut d).unwrap();
    let before = v.budget_held();
    let mut txn = v.clock.begin().unwrap();
    for _ in 0..7 {
        v.escrow_add(&mut txn, 0, BRANCH, BBALANCE, plain(1))
            .unwrap();
    }
    drop(txn);
    let slot_id = v.escrow_column_for(0, BRANCH, BBALANCE).unwrap();
    let slot = v.escrow_table().unwrap().slot(slot_id).unwrap();
    assert_eq!((slot.floor(), slot.committed(), slot.ceil()), (0, 0, 0));
    v.collect(&mut d).unwrap();
    assert_eq!(v.budget_held(), before, "after a dropped transaction");

    let reader = v.clock.begin().unwrap();
    for _ in 0..64 {
        let mut txn = v.clock.begin().unwrap();
        v.escrow_add(&mut txn, 0, BRANCH, BBALANCE, plain(1))
            .unwrap();
        v.commit(txn, &mut d).unwrap();
    }
    assert_eq!(slot.kept_deltas(), 64);
    assert!(slot.history_capacity() >= 64);
    v.abort(reader, &mut d).unwrap();
    v.collect(&mut d).unwrap();
    assert_eq!(slot.kept_deltas(), 0);
    assert_eq!(slot.history_capacity(), 0, "the burst's buffer was kept");
    assert_eq!(v.budget_held(), before, "after the burst is collected");
    assert_eq!(read_branch(&v), 64);
}

/// `AC-NS.2.1`, SQLSTATE `22003`: a reader's snapshot holds an `int8` column at `i64::MAX - 5`
/// and an `int4` one at `i32::MAX - 5`; another transaction then commits `-100` on both, so the
/// reader may reserve `+50` and `-60` on the `int8` column and `+50` on the `int4` one. Expect
/// the reader's own value of the `int8` column to be exactly `i64::MAX - 15` (no overflow of a
/// partial sum), its `int4` value, `i32::MAX + 45`, refused as overflow, and another store's
/// read of the same transaction refused as `InvalidArgument`.
#[test]
fn a_readers_own_escrow_value_is_summed_exactly_in_its_domain() {
    let v = Versioned::new(64, 1, |_| cmp()).unwrap();
    v.enable_escrow(4).unwrap();
    v.register_escrow_column(0, b"int8", 1, IntDomain::Int8, Some(i64::MAX - 5))
        .unwrap()
        .unwrap();
    v.register_escrow_column(
        0,
        b"int4",
        1,
        IntDomain::Int4,
        Some(i64::from(i32::MAX) - 5),
    )
    .unwrap()
    .unwrap();
    let mut d = Descender::new();
    let mut reader = v.clock.begin().unwrap();
    let mut other = v.clock.begin().unwrap();
    v.escrow_add(&mut other, 0, b"int8", 1, plain(-100))
        .unwrap();
    v.escrow_add(&mut other, 0, b"int4", 1, plain(-100))
        .unwrap();
    v.commit(other, &mut d).unwrap();

    v.escrow_add(&mut reader, 0, b"int8", 1, plain(50)).unwrap();
    v.escrow_add(&mut reader, 0, b"int8", 1, plain(-60))
        .unwrap();
    assert_eq!(
        v.escrow_value(&mut reader, 0, b"int8", 1).unwrap(),
        i64::MAX - 15
    );
    v.escrow_add(&mut reader, 0, b"int4", 1, plain(50)).unwrap();
    assert!(matches!(
        v.escrow_value(&mut reader, 0, b"int4", 1),
        Err(LimboError::IntegerOverflow)
    ));

    let elsewhere = Versioned::new(64, 1, |_| cmp()).unwrap();
    elsewhere.enable_escrow(4).unwrap();
    elsewhere
        .register_escrow_column(0, b"int8", 1, IntDomain::Int8, Some(7))
        .unwrap()
        .unwrap();
    assert!(matches!(
        elsewhere.escrow_value(&mut reader, 0, b"int8", 1),
        Err(LimboError::InvalidArgument(_))
    ));
    v.abort(reader, &mut d).unwrap();
}

/// `AC-NS.2.1`: a column registered after commits holds the value committed by then, which a
/// snapshot taken before them never read. Expect a reader begun before the registering
/// store's last commit refused with `InvalidArgument`, and one begun after it to read the
/// registered value.
#[test]
fn a_snapshot_older_than_a_registered_column_is_refused() {
    let v = Versioned::new(64, 1, |_| cmp()).unwrap();
    v.enable_escrow(4).unwrap();
    let t = v.tree(0).unwrap();
    let mut d = Descender::new();
    let mut before = v.clock.begin().unwrap();
    let mut writer = v.clock.begin().unwrap();
    t.put(&v.pool, &mut d, &v.clock, &mut writer, b"other", b"row")
        .unwrap();
    v.commit(writer, &mut d).unwrap();
    v.register_escrow_column(0, BRANCH, BBALANCE, IntDomain::Int8, Some(42))
        .unwrap()
        .unwrap();
    assert!(matches!(
        v.escrow_value(&mut before, 0, BRANCH, BBALANCE),
        Err(LimboError::InvalidArgument(_))
    ));
    assert_eq!(read_branch(&v), 42);
    v.abort(before, &mut d).unwrap();
}

/// `AC-NS.2.1`, `CLAUDE.md §2`: `History::deltas` must charge its full allocated backing capacity
/// (`history_capacity * size_of::<(u64, i64)>()`) at every point in time — during burst growth,
/// across partial CLRS §17.4.2 contraction (zero uncharged 2x slack), on tight-budget refusal
/// before touching the allocator, on full collection back to baseline, and on drop with uncollected
/// deltas. Its stores validate by snapshot isolation, which keeps no commit for validation, so the
/// budget moves by the history buffer alone (an escrow commit's kept write set is charged under
/// the validations that keep it, `an_escrow_commits_kept_write_set_is_charged_and_collected`).
#[test]
fn history_deltas_charges_exact_capacity_refuses_tight_budget_and_refunds_on_collect() {
    let elem_bytes = u64::try_from(std::mem::size_of::<(u64, i64)>()).unwrap();
    assert_eq!(elem_bytes, 16);

    let v = Versioned::new(64, 1, |_| cmp())
        .unwrap()
        .with_validation(Validation::Snapshot);
    v.enable_escrow(4).unwrap();
    v.register_escrow_column(0, BRANCH, BBALANCE, IntDomain::Int4, Some(0))
        .unwrap();
    let mut d = Descender::new();
    v.collect(&mut d).unwrap();
    let baseline = v.budget_held();
    let slot_id = v.escrow_column_for(0, BRANCH, BBALANCE).unwrap();
    let slot = v.escrow_table().unwrap().slot(slot_id).unwrap();
    assert_eq!(slot.history_capacity(), 0);

    // Pin a lightweight read snapshot (holds 0 budget bytes) so deltas accumulate.
    let snap_start = v.clock.snapshot().unwrap();
    let mut snap_after_48 = None;
    for i in 1..=64u64 {
        let mut txn = v.clock.begin().unwrap();
        v.escrow_add(&mut txn, 0, BRANCH, BBALANCE, plain(1))
            .unwrap();
        v.commit(txn, &mut d).unwrap();
        let cap = slot.history_capacity();
        assert!(cap >= usize::try_from(i).unwrap());
        let cap_bytes = u64::try_from(cap).unwrap() * elem_bytes;
        assert_eq!(
            v.budget_held() - baseline,
            cap_bytes,
            "commit {i}: budget must charge full history capacity ({cap} * {elem_bytes} B), not len"
        );
        if i == 33 {
            // 33rd commit doubles 32 -> 64: slack (31 entries) must still be charged.
            assert!(
                cap > 33,
                "expected doubling headroom past 33 entries, got {cap}"
            );
        }
        if i == 48 {
            snap_after_48 = Some(v.clock.snapshot().unwrap());
        }
    }
    assert_eq!(slot.kept_deltas(), 64);
    assert_eq!(slot.history_capacity(), 64);
    assert_eq!(v.budget_held() - baseline, 64 * elem_bytes);

    // Partial collection: drop snap_start so 48 entries are forgotten, leaving 16 kept.
    // CLRS §17.4.2 contracts 64 -> 32 (2x slack), and all 32 entries must stay charged.
    v.clock.close(snap_start.start);
    v.collect(&mut d).unwrap();
    assert_eq!(slot.kept_deltas(), 16);
    let shrunk_cap = slot.history_capacity();
    assert_eq!(shrunk_cap, 32, "16/64 <= 1/4 must contract to 32");
    assert_eq!(
        v.budget_held() - baseline,
        u64::try_from(shrunk_cap).unwrap() * elem_bytes,
        "2x slack after CLRS §17.4.2 contraction must stay charged"
    );

    // Full collection: drop remaining snapshot -> capacity drops to 0, budget returns to baseline.
    v.clock.close(snap_after_48.unwrap().start);
    v.collect(&mut d).unwrap();
    assert_eq!(slot.kept_deltas(), 0);
    assert_eq!(slot.history_capacity(), 0);
    assert_eq!(v.budget_held(), baseline, "zero leaked bytes after collect");
    assert_eq!(read_branch(&v), 64);

    // Tight budget: refuse growth BEFORE allocating when remaining room < 1 entry (16 B).
    let probe = Versioned::new(64, 1, |_| cmp())
        .unwrap()
        .with_validation(Validation::Snapshot);
    probe.enable_escrow(1).unwrap();
    probe
        .register_escrow_column(0, BRANCH, BBALANCE, IntDomain::Int8, Some(10))
        .unwrap()
        .unwrap();
    let fixed_overhead = probe.budget_held();
    drop(probe);

    // Allow fixed overhead + room for 1 delta entry (16 B) + 1 redo record, but NOT a 2nd entry.
    // Redo record for BRANCH ("bid=1", len 5) is 13 + 5 + 10 = 28 B; let's measure exact headroom
    // for 1 committed delta (whose redo buffer is freed on commit), then pin a snapshot and refuse
    // the 2nd delta before allocating cap=2.
    let tight_limit = fixed_overhead + elem_bytes + 64;
    let tight = Versioned::new(64, 1, |_| cmp())
        .unwrap()
        .with_validation(Validation::Snapshot)
        .with_budget(tight_limit);
    tight.enable_escrow(1).unwrap();
    let tight_slot_id = tight
        .register_escrow_column(0, BRANCH, BBALANCE, IntDomain::Int8, Some(10))
        .unwrap()
        .unwrap();
    let tight_slot = tight.escrow_table().unwrap().slot(tight_slot_id).unwrap();
    let tight_snap = tight.clock.snapshot().unwrap();

    // Commit deltas while budget permits; once the budget cannot accommodate the next capacity
    // growth, `escrow_add` must return `MemoryBudget` BEFORE growing `history_capacity()`.
    let mut committed = 0i64;
    let mut refused = false;
    for _ in 0..16 {
        let mut txn = tight.clock.begin().unwrap();
        let cap_before = tight_slot.history_capacity();
        let held_before = tight.budget_held();
        match tight.escrow_add(&mut txn, 0, BRANCH, BBALANCE, plain(1)) {
            Ok(()) => {
                tight.commit(txn, &mut d).unwrap();
                committed += 1;
            }
            Err(LimboError::MemoryBudget(_)) => {
                assert_eq!(
                    tight_slot.history_capacity(),
                    cap_before,
                    "budget refusal must happen before allocating history capacity"
                );
                assert_eq!(
                    (
                        tight_slot.floor(),
                        tight_slot.committed(),
                        tight_slot.ceil()
                    ),
                    (10 + committed, 10 + committed, 10 + committed),
                    "refused reservation must leave slot headroom unchanged"
                );
                assert_eq!(
                    tight.budget_held(),
                    held_before,
                    "refused growth must leak zero budget bytes"
                );
                tight.abort(txn, &mut d).unwrap();
                refused = true;
                break;
            }
            Err(other) => panic!("expected MemoryBudget refusal, got {other:?}"),
        }
    }
    assert!(committed >= 1, "at least one delta should fit");
    assert!(refused, "tight budget must refuse further history growth");
    tight.clock.close(tight_snap.start);
    tight.collect(&mut d).unwrap();
    assert_eq!(tight_slot.history_capacity(), 0);
    assert_eq!(tight.budget_held(), fixed_overhead);

    // Drop with uncollected history on a shared Source: also verifies direct <16 B pre-charge
    // refusal inside `reserve_held` before touching the allocator, and 100% Drop refund.
    let shared: Arc<Capped> = Arc::new(Capped::new(64 * 1024 * 1024));
    let source: Arc<dyn Source> = shared.clone();
    {
        let owned = Versioned::new_in(Pool::shared(source), 1, |_| cmp())
            .unwrap()
            .with_validation(Validation::Snapshot);
        owned.enable_escrow(1).unwrap();
        let owned_slot_id = owned
            .register_escrow_column(0, BRANCH, BBALANCE, IntDomain::Int8, Some(0))
            .unwrap()
            .unwrap();
        let owned_slot = owned.escrow_table().unwrap().slot(owned_slot_id).unwrap();
        let pin = owned.clock.snapshot().unwrap();
        for _ in 0..32 {
            let mut txn = owned.clock.begin().unwrap();
            owned
                .escrow_add(&mut txn, 0, BRANCH, BBALANCE, plain(1))
                .unwrap();
            owned.commit(txn, &mut d).unwrap();
        }
        assert_eq!(owned_slot.history_capacity(), 32);

        // Drain the shared Source so only 8 B (< 16 B for 1 DeltaEntry) remain: `reserve_held`
        // itself must refuse with `MemoryBudget` before calling `try_reserve_exact`.
        let mut blocked = owned.clock.begin().unwrap();
        let room = shared.room().unwrap();
        let drain = room.saturating_sub(8);
        shared.take("peer pressure", drain).unwrap();
        let held_before = owned.budget_held();
        assert!(matches!(
            owned.escrow_add(&mut blocked, 0, BRANCH, BBALANCE, plain(1)),
            Err(LimboError::MemoryBudget(_))
        ));
        assert_eq!(owned_slot.history_capacity(), 32);
        assert_eq!(owned.budget_held(), held_before);
        assert_eq!(
            (
                owned_slot.floor(),
                owned_slot.committed(),
                owned_slot.ceil()
            ),
            (32, 32, 32)
        );
        owned.abort(blocked, &mut d).unwrap();
        shared.give(drain);

        // Once pressure lifts, the 33rd commit doubles 32 -> 64 cleanly; drop WITHOUT collect().
        let mut txn33 = owned.clock.begin().unwrap();
        owned
            .escrow_add(&mut txn33, 0, BRANCH, BBALANCE, plain(1))
            .unwrap();
        owned.commit(txn33, &mut d).unwrap();
        assert_eq!(owned_slot.history_capacity(), 64);
        owned.clock.close(pin.start);
    }
    assert_eq!(
        shared.held(),
        0,
        "dropping Versioned with uncollected History::deltas must refund 100% of charged capacity"
    );
}

/// `AC-NS.2.1`, §16.6: `durable::Database::register_escrow_column` reads the committed row under
/// `gate.write()` and seeds the slot at `visible`, refusing snapshots older than registration;
/// concurrent escrow delta commits apply on top and persist across checkpoint materialization and
/// power-cut reopen; re-registering an already-registered or post-reopen slot with the same domain
/// returns its live slot without clobbering uncommitted/committed deltas, while a conflicting
/// domain is refused with `InvalidArgument`.
#[test]
fn durable_register_escrow_column_seeds_from_row_persists_and_is_idempotent_across_reopen() {
    let disk = Arc::new(Simulated::new(75, 1).unwrap());
    {
        let db = Arc::new(Database::open(disk.clone(), 64, 1, cmp).unwrap());
        let mut d = Descender::new();

        // Commit initial value 100, pin a snapshot before the next commit, then update to 250.
        let mut t1 = db.begin().unwrap();
        db.put(&mut d, &mut t1, 0, BRANCH, &branch_row(100))
            .unwrap();
        db.commit(t1, &mut d, db.lane(), true).unwrap();

        let mut older_reader = db.begin().unwrap();

        let mut t2 = db.begin().unwrap();
        db.put(&mut d, &mut t2, 0, BRANCH, &branch_row(250))
            .unwrap();
        db.commit(t2, &mut d, db.lane(), true).unwrap();

        db.v.enable_escrow(4).unwrap();
        let slot_id = db
            .register_escrow_column(&mut d, 0, BRANCH, BBALANCE, IntDomain::Int8)
            .unwrap()
            .expect("committed integer row must register");

        // Snapshot taken before durable registration fails closed (never fabricates a value).
        assert!(
            matches!(
                db.v.escrow_value(&mut older_reader, 0, BRANCH, BBALANCE),
                Err(LimboError::InvalidArgument(_))
            ),
            "snapshot older than durable registration must fail closed"
        );
        db.abort(older_reader, &mut d).unwrap();

        // Fresh reader observes exact decoded base 250.
        assert_eq!(read_branch(&db.v), 250);

        // Concurrent escrow delta commits apply cleanly on top of 250.
        std::thread::scope(|s| {
            let db_a = Arc::clone(&db);
            let db_b = Arc::clone(&db);
            let a = s.spawn(move || {
                for _ in 0..10 {
                    commit_delta(&db_a, 3);
                }
            });
            let b = s.spawn(move || {
                for _ in 0..5 {
                    commit_delta(&db_b, -1);
                }
            });
            a.join().unwrap();
            b.join().unwrap();
        });
        assert_eq!(read_branch(&db.v), 275);

        // Idempotent re-registration returns the exact live slot without clobbering 275 back to 250.
        assert_eq!(
            db.register_escrow_column(&mut d, 0, BRANCH, BBALANCE, IntDomain::Int8)
                .unwrap(),
            Some(slot_id)
        );
        assert_eq!(read_branch(&db.v), 275);

        // Conflicting domain on an already-registered column is refused and keeps live slot intact.
        assert!(matches!(
            db.register_escrow_column(&mut d, 0, BRANCH, BBALANCE, IntDomain::Int4),
            Err(LimboError::InvalidArgument(_))
        ));
        assert_eq!(read_branch(&db.v), 275);

        // Checkpoint materializes 275, then commit +10 after checkpoint -> 285.
        db.checkpoint().unwrap();
        commit_delta(&db, 10);
        assert_eq!(read_branch(&db.v), 285);
    }

    // Power cut + reopen: recovery materializes 285 into the row; re-registering seeds 285,
    // subsequent deltas apply on top, and re-registering again keeps the live value intact.
    disk.power_cut().unwrap();
    {
        let db = Database::open(disk.clone(), 64, 1, cmp).unwrap();
        assert_eq!(durable_branch(&db), Some(branch_row(285)));
        let mut d = Descender::new();
        db.v.enable_escrow(4).unwrap();
        let reopened_slot = db
            .register_escrow_column(&mut d, 0, BRANCH, BBALANCE, IntDomain::Int8)
            .unwrap()
            .expect("recovered row must register with recovered value");
        assert_eq!(read_branch(&db.v), 285);

        commit_delta(&db, 15);
        assert_eq!(read_branch(&db.v), 300);

        // Re-registering post-reopen returns the same live slot without clobbering 300.
        assert_eq!(
            db.register_escrow_column(&mut d, 0, BRANCH, BBALANCE, IntDomain::Int8)
                .unwrap(),
            Some(reopened_slot)
        );
        assert_eq!(read_branch(&db.v), 300);
        db.checkpoint().unwrap();
    }

    disk.power_cut().unwrap();
    let db = Database::open(disk, 64, 1, cmp).unwrap();
    assert_eq!(durable_branch(&db), Some(branch_row(300)));
}

/// `AC-NS.2.1`, `CLAUDE.md §3`, §16.6: `durable::Database::register_escrow_column` refuses
/// disabled escrow, non-integer columns (`REAL`/`TEXT`/`BLOB`), out-of-bounds `col_idx`, values
/// outside `IntDomain`, chunked/overflow rows, oversized inline rows without room for full-width
/// integer growth, malformed records, and rows with an open uncommitted writer — returning
/// `Ok(None)` for absent/removed rows and SQL `NULL` columns, claiming zero slots on any refusal.
#[test]
fn durable_register_escrow_column_refuses_absent_null_non_int_overflow_and_open_writer() {
    let disk = Arc::new(Simulated::new(76, 1).unwrap());
    let db = Database::open(disk, 64, 1, cmp).unwrap();
    let mut d = Descender::new();

    // Refused before enable_escrow.
    assert!(matches!(
        db.register_escrow_column(&mut d, 0, BRANCH, BBALANCE, IntDomain::Int8),
        Err(LimboError::InvalidArgument(_))
    ));

    db.v.enable_escrow(8).unwrap();

    // Absent row -> Ok(None), 0 slots claimed.
    assert_eq!(
        db.register_escrow_column(&mut d, 0, b"absent", BBALANCE, IntDomain::Int8)
            .unwrap(),
        None
    );

    // Seed rows covering: removed row, NULL + REAL + TEXT + BLOB + Int8-overflow-Int4,
    // chunked/overflow row, oversized inline row, and corrupt bytes.
    let mixed = record_of(&[
        Value::Null,
        Value::from_f64(2.5),
        Value::from_text("hello"),
        Value::from_blob(vec![1, 2, 3]),
        Value::from_i64(i64::from(i32::MAX) + 1),
    ]);
    let overflow_key = b"chunked";
    let inline_limit = overflow::inline_len(overflow_key).unwrap();
    let big_text = "x".repeat(inline_limit + 128);
    let chunked_row = record_of(&[
        Value::from_i64(1),
        Value::from_i64(50),
        Value::from_text(big_text),
    ]);
    assert!(chunked_row.len() > inline_limit);

    // Inline row with value 0 (width 0) whose length is `inline_limit - 3`: fits inline today,
    // but an Int8 delta widening col 1 to 8 bytes would reach `inline_limit + 5 > inline_limit`.
    let near_key = b"near_full";
    let near_limit = overflow::inline_len(near_key).unwrap();
    let base_zero = record_of(&[Value::from_i64(1), Value::from_i64(0), Value::from_text("")]);
    let pad_len = near_limit - base_zero.len() - 4;
    let mut near_row = record_of(&[
        Value::from_i64(1),
        Value::from_i64(0),
        Value::from_text("y".repeat(pad_len)),
    ]);
    // Adjust padding so `near_row.len()` sits strictly within `(near_limit - 8)..near_limit`.
    if near_row.len() >= near_limit {
        let trim = near_row.len() - near_limit + 3;
        near_row = record_of(&[
            Value::from_i64(1),
            Value::from_i64(0),
            Value::from_text("y".repeat(pad_len - trim)),
        ]);
    }
    assert!(near_row.len() < near_limit);
    assert!(near_row.len() + 8 >= near_limit);

    let mut setup = db.begin().unwrap();
    db.put(&mut d, &mut setup, 0, b"removed", &branch_row(10))
        .unwrap();
    db.put(&mut d, &mut setup, 0, b"mixed", &mixed).unwrap();
    db.put(&mut d, &mut setup, 0, overflow_key, &chunked_row)
        .unwrap();
    db.put(&mut d, &mut setup, 0, near_key, &near_row).unwrap();
    db.put(&mut d, &mut setup, 0, b"corrupt", &[0xff, 0xff, 0xff])
        .unwrap();
    db.put(&mut d, &mut setup, 0, b"open_key", &branch_row(42))
        .unwrap();
    db.commit(setup, &mut d, db.lane(), true).unwrap();

    let mut del = db.begin().unwrap();
    db.remove(&mut d, &mut del, 0, b"removed").unwrap();
    db.commit(del, &mut d, db.lane(), true).unwrap();

    // Removed row -> Ok(None).
    assert_eq!(
        db.register_escrow_column(&mut d, 0, b"removed", BBALANCE, IntDomain::Int8)
            .unwrap(),
        None
    );

    // NULL column -> Ok(None).
    assert_eq!(
        db.register_escrow_column(&mut d, 0, b"mixed", 0, IntDomain::Int8)
            .unwrap(),
        None
    );

    // REAL (col 1), TEXT (col 2), BLOB (col 3), and out-of-bounds (col 5) -> InvalidArgument.
    for col in [1u16, 2, 3, 5] {
        assert!(
            matches!(
                db.register_escrow_column(&mut d, 0, b"mixed", col, IntDomain::Int8),
                Err(LimboError::InvalidArgument(_))
            ),
            "col {col} must be refused with InvalidArgument"
        );
    }

    // Stored value past i32::MAX with IntDomain::Int4 -> IntegerOverflow.
    assert!(matches!(
        db.register_escrow_column(&mut d, 0, b"mixed", 4, IntDomain::Int4),
        Err(LimboError::IntegerOverflow)
    ));

    // Chunked/overflow row -> InvalidArgument (no panic, no truncation, no slot).
    assert!(matches!(
        db.register_escrow_column(&mut d, 0, overflow_key, BBALANCE, IntDomain::Int8),
        Err(LimboError::InvalidArgument(_))
    ));

    // Near-full inline row without Int8 growth headroom -> InvalidArgument.
    assert!(matches!(
        db.register_escrow_column(&mut d, 0, near_key, BBALANCE, IntDomain::Int8),
        Err(LimboError::InvalidArgument(_))
    ));

    // Corrupt SQLite record -> Corrupt.
    assert!(matches!(
        db.register_escrow_column(&mut d, 0, b"corrupt", BBALANCE, IntDomain::Int8),
        Err(LimboError::Corrupt(_))
    ));

    // Open uncommitted writer on row -> WriteWriteConflict; once aborted, registration succeeds.
    let mut open_w = db.begin().unwrap();
    db.put(&mut d, &mut open_w, 0, b"open_key", &branch_row(99))
        .unwrap();
    assert!(matches!(
        db.register_escrow_column(&mut d, 0, b"open_key", BBALANCE, IntDomain::Int8),
        Err(LimboError::WriteWriteConflict)
    ));
    assert_eq!(
        db.v.escrow_table().unwrap().claimed_slots().len(),
        0,
        "no failed or None registration may claim a slot"
    );
    db.abort(open_w, &mut d).unwrap();

    // After the open writer aborts, registration succeeds with committed value 42.
    let slot = db
        .register_escrow_column(&mut d, 0, b"open_key", BBALANCE, IntDomain::Int8)
        .unwrap()
        .expect("committed row after open writer abort must register");
    assert_eq!(db.v.escrow_table().unwrap().claimed_slots().len(), 1);
    assert_eq!(
        db.v.escrow_table().unwrap().slot(slot).unwrap().committed(),
        42
    );
}

/// `AC-NS.2.5`, §16.6: hold an escrow reservation on a row of tree 1, then drop the tree. Expect
/// the drop refused `Busy` while the reservation is held, the reservation's commit to succeed and
/// the drop then to succeed, a delta on the dropped tree's row refused `InvalidArgument`, and the
/// store to reopen after a power cut (no delta is logged after the drop's record).
#[test]
fn a_held_escrow_reservation_holds_off_a_drop_and_a_dropped_row_takes_no_delta() {
    let disk = Arc::new(Simulated::new(901, 1).unwrap());
    {
        let db = Database::open(disk.clone(), 64, 2, cmp).unwrap();
        let mut d = Descender::new();
        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 1, BRANCH, &branch_row(100))
            .unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        db.v.enable_escrow(4).unwrap();
        db.register_escrow_column(&mut d, 1, BRANCH, BBALANCE, IntDomain::Int8)
            .unwrap()
            .unwrap();
        let mut open = db.begin().unwrap();
        db.v.escrow_add(&mut open, 1, BRANCH, BBALANCE, plain(25))
            .unwrap();
        assert!(matches!(db.drop_tree(&mut d, 1), Err(LimboError::Busy)));
        db.commit(open, &mut d, db.lane(), true).unwrap();
        db.drop_tree(&mut d, 1).unwrap();
        let mut after = db.begin().unwrap();
        assert!(matches!(
            db.v.escrow_add(&mut after, 1, BRANCH, BBALANCE, plain(10)),
            Err(LimboError::InvalidArgument(_))
        ));
        db.abort(after, &mut d).unwrap();
    }
    disk.power_cut().unwrap();
    Database::open(disk, 64, 2, cmp).unwrap();
}

/// `AC-NS.2.5`, `CLAUDE.md §2`: register two escrow columns of one row of tree 1 (the second
/// spills the row's column list to the heap), then drop the tree. Expect the registration charged,
/// the store's budget after the drop equal to a twin store's that registered nothing and dropped
/// the same tree (the independent oracle), and a delta on the row refused.
#[test]
fn a_drop_gives_back_its_escrow_registrations_charge() {
    let held_after_drop = |register: bool| {
        let v = Versioned::new(64, 2, |_| cmp()).unwrap();
        v.enable_escrow(4).unwrap();
        let before = v.budget_held();
        if register {
            v.register_escrow_column(1, BRANCH, BBALANCE, IntDomain::Int8, Some(5))
                .unwrap()
                .unwrap();
            v.register_escrow_column(1, BRANCH, 2, IntDomain::Int8, Some(6))
                .unwrap()
                .unwrap();
            assert!(v.budget_held() > before, "the registration is charged");
        }
        v.drop_tree(1).unwrap();
        let mut txn = v.clock.begin().unwrap();
        assert!(matches!(
            v.escrow_add(&mut txn, 1, BRANCH, BBALANCE, plain(1)),
            Err(LimboError::InvalidArgument(_))
        ));
        let mut d = Descender::new();
        v.abort(txn, &mut d).unwrap();
        v.budget_held()
    };
    assert_eq!(held_after_drop(true), held_after_drop(false));
}

/// §16.6, `AC-NS.2.1`: race `register_escrow_column` of a row against a general write of it (a
/// removal on even rounds, a put of balance 7 on odd ones), each on its own thread released
/// together, over 200 rows. A registration is wholly before the write's check (the write refused
/// `InvalidArgument`) or wholly after its commit. Expect a removal and a registration never both
/// to succeed, every registered row's stored record to be `branch_row` of its escrow value (a put
/// that committed first is the value it was seeded with), and, after a delta of 3 on each and a
/// power cut, every registered row to recover as `branch_row(value + 3)`.
#[test]
fn a_general_write_racing_a_registration_never_lands_on_the_escrowed_row() {
    const ROWS: usize = 200;
    let disk = Arc::new(Simulated::new(903, 2).unwrap());
    let db = Arc::new(Database::open(disk.clone(), 128, 1, cmp).unwrap());
    db.v.enable_escrow(ROWS).unwrap();
    let mut d = Descender::new();
    let key = |i: usize| format!("race-{i:04}").into_bytes();
    let mut setup = db.begin().unwrap();
    for i in 0..ROWS {
        db.put(&mut d, &mut setup, 0, &key(i), &branch_row(100))
            .unwrap();
    }
    db.commit(setup, &mut d, db.lane(), true).unwrap();
    let mut registered = Vec::new();
    for i in 0..ROWS {
        let barrier = std::sync::Barrier::new(2);
        let (reg, wrote) = std::thread::scope(|s| {
            let reg = s.spawn(|| {
                let mut d = Descender::new();
                barrier.wait();
                matches!(
                    db.register_escrow_column(&mut d, 0, &key(i), BBALANCE, IntDomain::Int8),
                    Ok(Some(_))
                )
            });
            let wrote = s.spawn(|| {
                let mut d = Descender::new();
                let mut txn = db.begin().unwrap();
                barrier.wait();
                let written = if i % 2 == 0 {
                    db.remove(&mut d, &mut txn, 0, &key(i)).map(|_| ())
                } else {
                    db.put(&mut d, &mut txn, 0, &key(i), &branch_row(7))
                        .map(|_| ())
                };
                match written {
                    Ok(()) => db.commit(txn, &mut d, db.lane(), true).is_ok(),
                    Err(_) => {
                        db.abort(txn, &mut d).unwrap();
                        false
                    }
                }
            });
            (reg.join().unwrap(), wrote.join().unwrap())
        });
        assert!(
            !(reg && wrote && i % 2 == 0),
            "row {i}: a removal landed on its escrowed row"
        );
        if reg {
            registered.push(i);
        }
    }
    let mut values = Vec::new();
    for &i in &registered {
        let mut reader = db.begin().unwrap();
        let value =
            db.v.escrow_value(&mut reader, 0, &key(i), BBALANCE)
                .unwrap();
        db.abort(reader, &mut d).unwrap();
        assert_eq!(
            durable_row(&db, &key(i)),
            Some(branch_row(value)),
            "row {i}"
        );
        let mut txn = db.begin().unwrap();
        db.v.escrow_add(&mut txn, 0, &key(i), BBALANCE, plain(3))
            .unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        values.push((i, value + 3));
    }
    drop(db);
    disk.power_cut().unwrap();
    let db = Database::open(disk, 128, 1, cmp).unwrap();
    for (i, value) in values {
        assert_eq!(
            durable_row(&db, &key(i)),
            Some(branch_row(value)),
            "row {i}"
        );
    }
}

fn durable_row(db: &Database, key: &[u8]) -> Option<Vec<u8>> {
    let mut d = Descender::new();
    let snap = db.v.clock.snapshot().unwrap();
    let row = db.get(&mut d, &snap, 0, key).unwrap();
    db.v.clock.close(snap.start);
    row
}

/// §16.6: a buffered put opened before the row's registration, and a buffered removal opened
/// after it. Expect each commit refused `InvalidArgument` (its flush meets the escrowed row),
/// then a delta of 5 to commit, and the row to recover as `branch_row(105)` after a power cut.
#[test]
fn buffered_writes_of_an_escrowed_row_are_refused_at_commit() {
    let disk = Arc::new(Simulated::new(904, 1).unwrap());
    {
        let db = Database::open(disk.clone(), 64, 1, cmp).unwrap();
        let mut d = Descender::new();
        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 0, BRANCH, &branch_row(100))
            .unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        let mut early = db.begin().unwrap();
        early.put_buffered(0, BRANCH, &branch_row(999)).unwrap();
        db.v.enable_escrow(4).unwrap();
        db.register_escrow_column(&mut d, 0, BRANCH, BBALANCE, IntDomain::Int8)
            .unwrap()
            .unwrap();
        assert!(matches!(
            db.commit(early, &mut d, db.lane(), true),
            Err(LimboError::InvalidArgument(_))
        ));
        let mut removing = db.begin().unwrap();
        removing.remove_buffered(0, BRANCH).unwrap();
        assert!(matches!(
            db.commit(removing, &mut d, db.lane(), true),
            Err(LimboError::InvalidArgument(_))
        ));
        commit_delta(&db, 5);
    }
    disk.power_cut().unwrap();
    let db = Database::open(disk, 64, 1, cmp).unwrap();
    assert_eq!(durable_branch(&db).unwrap(), branch_row(105));
}

/// One store under `validation` with rows `A` and `B` (`B`'s column 1 escrowed at 100).
fn write_skew_store(validation: Validation) -> Versioned {
    let v = Versioned::new(64, 1, |_| cmp())
        .unwrap()
        .with_validation(validation);
    let t = v.tree(0).unwrap();
    let mut d = Descender::new();
    let mut init = v.clock.begin().unwrap();
    t.put(&v.pool, &mut d, &v.clock, &mut init, b"A", &branch_row(100))
        .unwrap();
    t.put(&v.pool, &mut d, &v.clock, &mut init, b"B", &branch_row(100))
        .unwrap();
    v.commit(init, &mut d).unwrap();
    v.enable_escrow(4).unwrap();
    v.register_escrow_column(0, b"B", BBALANCE, IntDomain::Int8, Some(100))
        .unwrap()
        .unwrap();
    v
}

/// G2-item write skew (Adya, MIT 1999 §4.4.2; Fekete et al., TODS 30(2) 2005): `T1` reads `B`'s
/// escrowed balance and writes `A`; `T2` reads `A` and commits an escrow delta of -100 on `B`.
/// Under SSI, Precision and OCC, in either commit order, expect one of the two refused
/// `SerializationFailure`, never both committed.
#[test]
fn a_reader_of_an_escrowed_row_conflicts_with_a_concurrent_delta_under_every_validation() {
    for validation in [Validation::Ssi, Validation::Precision, Validation::Occ] {
        for delta_first in [true, false] {
            let v = write_skew_store(validation);
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut t1 = v.clock.begin().unwrap();
            let mut t2 = v.clock.begin().unwrap();
            assert_eq!(v.escrow_value(&mut t1, 0, b"B", BBALANCE).unwrap(), 100);
            t.read(&v.pool, &mut d, &v.clock, &mut t2, b"A").unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut t1, b"A", &branch_row(0))
                .unwrap();
            v.escrow_add(&mut t2, 0, b"B", BBALANCE, plain(-100))
                .unwrap();
            let (r1, r2) = if delta_first {
                let r2 = v.commit(t2, &mut d);
                (v.commit(t1, &mut d), r2)
            } else {
                let r1 = v.commit(t1, &mut d);
                (r1, v.commit(t2, &mut d))
            };
            assert!(
                r1.is_err() || r2.is_err(),
                "{validation:?}, delta first {delta_first}: both committed"
            );
            for refused in [r1, r2].into_iter().filter_map(Result::err) {
                assert!(
                    matches!(refused, LimboError::SerializationFailure),
                    "{validation:?}: {refused:?}"
                );
            }
        }
    }
}

/// §16.6: under SSI, Precision and OCC, two concurrent blind escrow writers of `B` (neither reads
/// it). Expect both to commit, conflict-free, and the balance to read 100 + 1 + 2.
#[test]
fn blind_escrow_writers_commute_under_every_validation() {
    for validation in [Validation::Ssi, Validation::Precision, Validation::Occ] {
        let v = write_skew_store(validation);
        let mut d = Descender::new();
        let mut a = v.clock.begin().unwrap();
        let mut b = v.clock.begin().unwrap();
        v.escrow_add(&mut a, 0, b"B", BBALANCE, plain(1)).unwrap();
        v.escrow_add(&mut b, 0, b"B", BBALANCE, plain(2)).unwrap();
        v.commit(a, &mut d).unwrap();
        v.commit(b, &mut d).unwrap();
        let mut reader = v.clock.begin().unwrap();
        assert_eq!(v.escrow_value(&mut reader, 0, b"B", BBALANCE).unwrap(), 103);
        v.abort(reader, &mut d).unwrap();
    }
}

/// `CLAUDE.md §2`, §16.6: under Precision, an escrow commit made while another transaction is
/// open is kept for that transaction's validation. Expect it kept and charged while the other is
/// open, and, once it ends and a collection runs, no commit kept and the budget back where it was.
#[test]
fn an_escrow_commits_kept_write_set_is_charged_and_collected() {
    let v = write_skew_store(Validation::Precision);
    let mut d = Descender::new();
    v.collect(&mut d).unwrap();
    let baseline = v.budget_held();
    let open = v.clock.begin().unwrap();
    let mut txn = v.clock.begin().unwrap();
    v.escrow_add(&mut txn, 0, b"B", BBALANCE, plain(1)).unwrap();
    v.commit(txn, &mut d).unwrap();
    assert_eq!(v.recent_commits(), 1);
    assert!(v.budget_held() > baseline);
    v.abort(open, &mut d).unwrap();
    v.collect(&mut d).unwrap();
    assert_eq!(v.recent_commits(), 0);
    assert_eq!(v.budget_held(), baseline);
}

/// §16.6, recovery: an inline row of `inline_len(key) - 4` bytes whose column 1 holds 0,
/// registered as `int4` through the store's own registration (which checks no headroom), takes a
/// delta of 1e9 that widens the column by 4 bytes. Expect the replay of that delta refused
/// `Corrupt` on reopen, never a cell of the overflow sentinel's length with no chunks.
#[test]
fn a_replayed_delta_growing_a_row_to_the_overflow_sentinel_is_corrupt() {
    let key = b"exact_edge";
    let limit = overflow::inline_len(key).unwrap();
    let mut pad = limit;
    let row = loop {
        let row = record_of(&[
            Value::from_i64(1),
            Value::from_i64(0),
            Value::from_text("x".repeat(pad)),
        ]);
        if row.len() == limit - 4 {
            break row;
        }
        pad -= row.len().saturating_sub(limit - 4).max(1);
    };
    let disk = Arc::new(Simulated::new(905, 1).unwrap());
    {
        let db = Database::open(disk.clone(), 64, 1, cmp).unwrap();
        let mut d = Descender::new();
        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 0, key, &row).unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        db.v.enable_escrow(4).unwrap();
        db.v.register_escrow_column(0, key, 1, IntDomain::Int4, Some(0))
            .unwrap()
            .unwrap();
        let mut txn = db.begin().unwrap();
        db.v.escrow_add(&mut txn, 0, key, 1, plain(1_000_000_000))
            .unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
    }
    disk.power_cut().unwrap();
    assert!(matches!(
        Database::open(disk, 64, 1, cmp),
        Err(LimboError::Corrupt(_))
    ));
}

/// G2-item write skew through a span read (Adya, MIT 1999 §4.4.2), §16.6: under OCC, `T1` scans
/// the whole tree (a span covering escrowed `B`) and writes `A`; `T2` reads `A` and commits a
/// delta of -100 on `B` first. Then both scan and each commits a delta on its own escrowed row
/// (`A` and `B` both escrowed), in either order. Expect one of each pair refused
/// `SerializationFailure`, never both committed.
#[test]
fn an_occ_span_reader_of_an_escrowed_row_conflicts_with_a_concurrent_delta() {
    let v = write_skew_store(Validation::Occ);
    let t = v.tree(0).unwrap();
    let mut d = Descender::new();
    let mut t1 = v.clock.begin().unwrap();
    let mut t2 = v.clock.begin().unwrap();
    assert_eq!(
        t.read_range(&v.pool, &mut d, &v.clock, &mut t1, None, 10)
            .unwrap()
            .len(),
        2
    );
    t.read(&v.pool, &mut d, &v.clock, &mut t2, b"A").unwrap();
    t.put(&v.pool, &mut d, &v.clock, &mut t1, b"A", &branch_row(0))
        .unwrap();
    v.escrow_add(&mut t2, 0, b"B", BBALANCE, plain(-100))
        .unwrap();
    v.commit(t2, &mut d).unwrap();
    assert!(matches!(
        v.commit(t1, &mut d),
        Err(LimboError::SerializationFailure)
    ));

    for t2_first in [true, false] {
        let v = write_skew_store(Validation::Occ);
        v.register_escrow_column(0, b"A", BBALANCE, IntDomain::Int8, Some(100))
            .unwrap()
            .unwrap();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut t1 = v.clock.begin().unwrap();
        let mut t2 = v.clock.begin().unwrap();
        t.read_range(&v.pool, &mut d, &v.clock, &mut t1, None, 10)
            .unwrap();
        t.read_range(&v.pool, &mut d, &v.clock, &mut t2, None, 10)
            .unwrap();
        v.escrow_add(&mut t1, 0, b"A", BBALANCE, plain(-100))
            .unwrap();
        v.escrow_add(&mut t2, 0, b"B", BBALANCE, plain(-100))
            .unwrap();
        let (r1, r2) = if t2_first {
            let r2 = v.commit(t2, &mut d);
            (v.commit(t1, &mut d), r2)
        } else {
            let r1 = v.commit(t1, &mut d);
            (r1, v.commit(t2, &mut d))
        };
        assert!(
            r1.is_err() || r2.is_err(),
            "t2 first {t2_first}: both committed"
        );
        for refused in [r1, r2].into_iter().filter_map(Result::err) {
            assert!(matches!(refused, LimboError::SerializationFailure));
        }
    }
}

/// `CLAUDE.md §2`, §16.6: ten transactions each read 50 rows of tree 0 and hold a delta on an
/// escrowed row of tree 1, which is then dropped. Expect each commit refused `SchemaConflict` and,
/// after a collection, the budget equal to a twin store's whose transactions aborted instead (the
/// independent oracle): a refused commit gives its reads' charge back.
#[test]
fn a_commit_refused_for_a_dropped_escrow_row_gives_its_reads_charge_back() {
    let held_after = |commit: bool| {
        let v = Versioned::new(64, 2, |_| cmp())
            .unwrap()
            .with_validation(Validation::Precision);
        let t0 = v.tree(0).unwrap();
        let mut d = Descender::new();
        v.enable_escrow(4).unwrap();
        v.register_escrow_column(1, BRANCH, BBALANCE, IntDomain::Int8, Some(100))
            .unwrap()
            .unwrap();
        let mut txns = Vec::new();
        for _ in 0..10 {
            let mut txn = v.clock.begin().unwrap();
            for r in 0..50u32 {
                t0.read(&v.pool, &mut d, &v.clock, &mut txn, &r.to_be_bytes())
                    .unwrap();
            }
            assert_eq!(v.escrow_value(&mut txn, 1, BRANCH, BBALANCE).unwrap(), 100);
            v.escrow_add(&mut txn, 1, BRANCH, BBALANCE, plain(1))
                .unwrap();
            txns.push(txn);
        }
        v.drop_tree(1).unwrap();
        for txn in txns {
            if commit {
                assert!(matches!(
                    v.commit(txn, &mut d),
                    Err(LimboError::SchemaConflict)
                ));
            } else {
                v.abort(txn, &mut d).unwrap();
            }
        }
        v.collect(&mut d).unwrap();
        v.budget_held()
    };
    assert_eq!(held_after(true), held_after(false));
}

/// `AC-NS.2.5`, §16.6, G2-item: on a durable database, OCC transaction `T1` reads escrowed `B` of
/// tree 1 and writes `A` of tree 0; `T2` reads `A` and commits a delta of -100 on `B`; a snapshot
/// begins; tree 1 is dropped. Expect the snapshot, begun before the drop, to read `B`'s escrow
/// value 0 as it reads the row, one begun after the drop to be refused it, and `T1`'s commit
/// refused `SerializationFailure`.
#[test]
fn a_snapshot_begun_before_a_drop_reads_and_validates_its_escrowed_rows() {
    let disk = Arc::new(Simulated::new(906, 1).unwrap());
    let db = Database::open(disk, 64, 2, cmp).unwrap();
    let mut d = Descender::new();
    let mut init = db.begin().unwrap();
    db.put(&mut d, &mut init, 0, b"A", &branch_row(100))
        .unwrap();
    db.put(&mut d, &mut init, 1, BRANCH, &branch_row(100))
        .unwrap();
    db.commit(init, &mut d, db.lane(), true).unwrap();
    db.v.enable_escrow(4).unwrap();
    db.register_escrow_column(&mut d, 1, BRANCH, BBALANCE, IntDomain::Int8)
        .unwrap()
        .unwrap();
    let occ = Rules {
        validation: Some(Validation::Occ),
        waits: false,
        follows: false,
    };
    let mut t1 = db.begin().unwrap();
    t1.isolate(occ);
    let mut t2 = db.begin().unwrap();
    t2.isolate(occ);
    assert_eq!(
        db.v.escrow_value(&mut t1, 1, BRANCH, BBALANCE).unwrap(),
        100
    );
    let t0 = db.v.tree(0).unwrap();
    t0.read(&db.v.pool, &mut d, &db.v.clock, &mut t2, b"A")
        .unwrap();
    db.put(&mut d, &mut t1, 0, b"A", &branch_row(0)).unwrap();
    db.v.escrow_add(&mut t2, 1, BRANCH, BBALANCE, plain(-100))
        .unwrap();
    db.commit(t2, &mut d, db.lane(), true).unwrap();
    let mut before = db.begin().unwrap();
    db.drop_tree(&mut d, 1).unwrap();
    assert!(db
        .get(&mut d, &before.snapshot(), 1, BRANCH)
        .unwrap()
        .is_some());
    assert_eq!(
        db.v.escrow_value(&mut before, 1, BRANCH, BBALANCE).unwrap(),
        0
    );
    db.abort(before, &mut d).unwrap();
    let mut after = db.begin().unwrap();
    assert!(db.v.escrow_value(&mut after, 1, BRANCH, BBALANCE).is_err());
    db.abort(after, &mut d).unwrap();
    assert!(matches!(
        db.commit(t1, &mut d, db.lane(), true),
        Err(LimboError::SerializationFailure)
    ));
}

/// `CLAUDE.md §2`, §16.6: on a store validated by snapshot isolation, read an escrowed column 100
/// times. Expect the budget unchanged: snapshot isolation validates no read, so none is kept.
#[test]
fn escrow_reads_on_a_snapshot_isolation_store_keep_nothing() {
    let v = Versioned::new(64, 1, |_| cmp())
        .unwrap()
        .with_validation(Validation::Snapshot);
    let mut d = Descender::new();
    v.enable_escrow(4).unwrap();
    v.register_escrow_column(0, BRANCH, BBALANCE, IntDomain::Int8, Some(100))
        .unwrap()
        .unwrap();
    let mut txn = v.clock.begin().unwrap();
    let before = v.budget_held();
    for _ in 0..100 {
        assert_eq!(v.escrow_value(&mut txn, 0, BRANCH, BBALANCE).unwrap(), 100);
    }
    assert_eq!(v.budget_held(), before);
    v.abort(txn, &mut d).unwrap();
}

/// §16.6, `SELECT ... FOR UPDATE`: lock an escrowed row after a delta on it committed. Expect the
/// lock refused `InvalidArgument`, as a general write of the row is, and a later delta to commit.
#[test]
fn a_row_lock_of_an_escrowed_row_is_refused() {
    let disk = Arc::new(Simulated::new(907, 1).unwrap());
    let db = Database::open(disk, 64, 1, cmp).unwrap();
    let mut d = Descender::new();
    let mut init = db.begin().unwrap();
    db.put(&mut d, &mut init, 0, BRANCH, &branch_row(100))
        .unwrap();
    db.commit(init, &mut d, db.lane(), true).unwrap();
    db.v.enable_escrow(4).unwrap();
    db.register_escrow_column(&mut d, 0, BRANCH, BBALANCE, IntDomain::Int8)
        .unwrap()
        .unwrap();
    let mut locker = db.begin().unwrap();
    let seen = locker.snapshot().start;
    let mut delta = db.begin().unwrap();
    db.v.escrow_add(&mut delta, 0, BRANCH, BBALANCE, plain(-50))
        .unwrap();
    db.commit(delta, &mut d, db.lane(), true).unwrap();
    assert!(matches!(
        db.lock(&mut d, &mut locker, 0, BRANCH, seen),
        Err(LimboError::InvalidArgument(_))
    ));
    db.abort(locker, &mut d).unwrap();
    let mut later = db.begin().unwrap();
    db.v.escrow_add(&mut later, 0, BRANCH, BBALANCE, plain(-25))
        .unwrap();
    db.commit(later, &mut d, db.lane(), true).unwrap();
}

/// A redo sync to fail or to hold until released, once armed: the window between a drop's
/// timestamp publishing and its record turning durable.
struct RedoSyncFault {
    inner: Arc<Simulated>,
    fail: AtomicBool,
    hold: AtomicBool,
    /// Whether a held sync has started, and whether it is released.
    held: Mutex<(bool, bool)>,
    wake: Condvar,
}

impl RedoSyncFault {
    fn new(seed: u64) -> Self {
        Self {
            inner: Arc::new(Simulated::new(seed, 1).unwrap()),
            fail: AtomicBool::new(false),
            hold: AtomicBool::new(false),
            held: Mutex::new((false, false)),
            wake: Condvar::new(),
        }
    }

    fn wait_held(&self) {
        let mut held = self.held.lock().unwrap();
        while !held.0 {
            held = self.wake.wait(held).unwrap();
        }
    }

    fn release(&self) {
        self.held.lock().unwrap().1 = true;
        self.wake.notify_all();
    }
}

impl Disk for RedoSyncFault {
    fn read_at(&self, file: File, offset: u64, buf: &mut [u8]) -> amphora_engine::Result<usize> {
        self.inner.read_at(file, offset, buf)
    }
    fn write_at(&self, file: File, offset: u64, data: &[u8]) -> amphora_engine::Result<()> {
        self.inner.write_at(file, offset, data)
    }
    fn sync(&self, file: File) -> amphora_engine::Result<()> {
        if matches!(file, File::Redo { .. }) && self.fail.swap(false, Ordering::AcqRel) {
            return Err(LimboError::InternalError("redo sync refused".into()));
        }
        if matches!(file, File::Redo { .. }) && self.hold.swap(false, Ordering::AcqRel) {
            let mut held = self.held.lock().unwrap();
            held.0 = true;
            self.wake.notify_all();
            while !held.1 {
                held = self.wake.wait(held).unwrap();
            }
        }
        self.inner.sync(file)
    }
    fn len(&self, file: File) -> amphora_engine::Result<u64> {
        self.inner.len(file)
    }
    fn lanes(&self) -> usize {
        self.inner.lanes()
    }
    fn truncate(&self, file: File, len: u64) -> amphora_engine::Result<()> {
        self.inner.truncate(file, len)
    }
}

/// A database of row `A` in tree 0 and `BRANCH` in tree 1, `BRANCH`'s balance escrowed.
fn escrowed_branch_db(disk: Arc<RedoSyncFault>) -> Database {
    let db = Database::open(disk, 64, 2, cmp).unwrap();
    let mut d = Descender::new();
    let mut init = db.begin().unwrap();
    db.put(&mut d, &mut init, 0, b"A", &branch_row(100))
        .unwrap();
    db.put(&mut d, &mut init, 1, BRANCH, &branch_row(100))
        .unwrap();
    db.commit(init, &mut d, db.lane(), true).unwrap();
    db.v.enable_escrow(4).unwrap();
    db.register_escrow_column(&mut d, 1, BRANCH, BBALANCE, IntDomain::Int8)
        .unwrap()
        .unwrap();
    db
}

/// `AC-NS.2.5`, §16.6: drop escrowed tree 1 and hold its record's redo sync, so its timestamp is
/// published and the record not yet durable; in that window begin an OCC transaction. Expect the
/// tree refused to its snapshot and its escrow column refused the same way (`no tree`), and,
/// once the drop returns, the transaction's write of live tree 0 to commit: it kept no read of
/// the dropped tree.
#[test]
fn a_snapshot_begun_while_a_drop_syncs_is_refused_its_escrowed_rows() {
    let disk = Arc::new(RedoSyncFault::new(908));
    let db = escrowed_branch_db(Arc::clone(&disk));
    let mut d = Descender::new();
    disk.hold.store(true, Ordering::Release);
    let mut after = std::thread::scope(|s| {
        let dropper = s.spawn(|| db.drop_tree(&mut Descender::new(), 1));
        disk.wait_held();
        let mut after = db.begin().unwrap();
        after.isolate(Rules {
            validation: Some(Validation::Occ),
            waits: false,
            follows: false,
        });
        let mut d = Descender::new();
        assert!(matches!(
            db.get(&mut d, &after.snapshot(), 1, BRANCH),
            Err(LimboError::InternalError(_))
        ));
        assert!(matches!(
            db.v.escrow_value(&mut after, 1, BRANCH, BBALANCE),
            Err(LimboError::InternalError(_))
        ));
        disk.release();
        dropper.join().unwrap().unwrap();
        after
    });
    db.put(&mut d, &mut after, 0, b"A", &branch_row(50))
        .unwrap();
    db.commit(after, &mut d, db.lane(), true).unwrap();
}

/// `AC-NS.2.5`, §16.6: drop escrowed tree 1 with its record's redo sync refused, so the
/// drop returns the error after its timestamp published. Expect a snapshot begun after it refused
/// the escrow column's value (`no tree`) and a delta on it (`SchemaConflict`, its slot retired,
/// or `InvalidArgument` once a collection took the row out of the registry).
#[test]
fn a_drop_whose_sync_fails_still_retires_its_escrowed_rows() {
    let disk = Arc::new(RedoSyncFault::new(909));
    let db = escrowed_branch_db(Arc::clone(&disk));
    let mut d = Descender::new();
    disk.fail.store(true, Ordering::Release);
    assert!(db.drop_tree(&mut d, 1).is_err());
    let mut after = db.begin().unwrap();
    assert!(matches!(
        db.v.escrow_value(&mut after, 1, BRANCH, BBALANCE),
        Err(LimboError::InternalError(_))
    ));
    assert!(matches!(
        db.v.escrow_add(&mut after, 1, BRANCH, BBALANCE, plain(1)),
        Err(LimboError::SchemaConflict | LimboError::InvalidArgument(_))
    ));
    db.abort(after, &mut d).unwrap();
}

/// `CLAUDE.md §2`, §16.6: 200 times, make a tree, register an escrow column of a 256-byte key in
/// it and drop it, while a thread collects without pause and three read the registry. Expect the
/// budget held after a last collection equal to the same drops' made with nothing beside them
/// (the oracle): every dropped tree's registry rows given back.
#[test]
fn drops_racing_collections_give_back_every_escrow_registration() {
    let held_after = |racing: bool| {
        let v = Versioned::new(256, 1, |_| cmp()).unwrap();
        let mut d = Descender::new();
        v.enable_escrow(512).unwrap();
        v.register_escrow_column(0, b"hot", BBALANCE, IntDomain::Int8, Some(100))
            .unwrap()
            .unwrap();
        v.collect(&mut d).unwrap();
        let stop = AtomicBool::new(false);
        let key = [b'K'; 256];
        std::thread::scope(|s| {
            if racing {
                s.spawn(|| {
                    let mut d = Descender::new();
                    while !stop.load(Ordering::Acquire) {
                        v.collect(&mut d).unwrap();
                    }
                });
                for _ in 0..3 {
                    s.spawn(|| {
                        while !stop.load(Ordering::Acquire) {
                            v.refuse_escrowed_write(0, b"hot").unwrap_err();
                        }
                    });
                }
            }
            for _ in 0..200 {
                let tree = v.make_tree(cmp()).unwrap();
                v.register_escrow_column(tree, &key, BBALANCE, IntDomain::Int8, Some(10))
                    .unwrap()
                    .unwrap();
                v.drop_tree(tree).unwrap();
            }
            stop.store(true, Ordering::Release);
        });
        v.collect(&mut d).unwrap();
        v.budget_held()
    };
    assert_eq!(held_after(true), held_after(false));
}

/// W3-2-FIX (`P1`, §16.6): `Database::quiesce_escrow_row` / `quiesce_escrow_tree` refuse with
/// retryable `WriteWriteConflict` while a transaction holds an open reservation, fold committed
/// deltas into the B-link cell at `effective_ts` once idle (including net-zero `+25/-25` sequences),
/// preserve pre-quiesce snapshot reads via `EscrowTree::quiesced`, allow subsequent general
/// `put`/`lock`/`remove` and checkpoint + power-cut recovery, and reclaim 100% of quiesced budget
/// bytes on `collect()` once old snapshots close.
#[test]
fn quiesce_escrow_row_preserves_snapshots_recovery_and_reclaims_budget() {
    let disk: Arc<dyn Disk> = Arc::new(Simulated::new(910, 1).unwrap());
    let db = Database::open(Arc::clone(&disk), 64, 2, cmp).unwrap();
    let mut d = Descender::new();

    let mut init = db.begin().unwrap();
    db.put(&mut d, &mut init, 1, BRANCH, &branch_row(100))
        .unwrap();
    db.commit(init, &mut d, db.lane(), true).unwrap();

    db.v.enable_escrow(4).unwrap();
    db.v.collect(&mut d).unwrap();
    let budget_baseline = db.v.budget_held();

    db.register_escrow_column(&mut d, 1, BRANCH, BBALANCE, IntDomain::Int8)
        .unwrap()
        .unwrap();

    // Commit +10 -> 110, capture txn s_110; commit +25 -> 135, capture txn s_135; commit -25 -> 110 (net-zero!).
    {
        let mut t = db.begin().unwrap();
        db.v.escrow_add(&mut t, 1, BRANCH, BBALANCE, plain(10))
            .unwrap();
        db.commit(t, &mut d, db.lane(), true).unwrap();
    }
    let mut s_110 = db.begin().unwrap();

    {
        let mut t = db.begin().unwrap();
        db.v.escrow_add(&mut t, 1, BRANCH, BBALANCE, plain(25))
            .unwrap();
        db.commit(t, &mut d, db.lane(), true).unwrap();
    }
    let mut s_135 = db.begin().unwrap();

    {
        let mut t = db.begin().unwrap();
        db.v.escrow_add(&mut t, 1, BRANCH, BBALANCE, plain(-25))
            .unwrap();
        db.commit(t, &mut d, db.lane(), true).unwrap();
    }

    // Open in-flight holder reserving +5 -> both row and tree quiesce return WriteWriteConflict.
    let mut holder = db.begin().unwrap();
    db.v.escrow_add(&mut holder, 1, BRANCH, BBALANCE, plain(5))
        .unwrap();
    assert!(matches!(
        db.quiesce_escrow_row(&mut d, 1, BRANCH),
        Err(LimboError::WriteWriteConflict)
    ));
    assert!(matches!(
        db.quiesce_escrow_tree(&mut d, 1),
        Err(LimboError::WriteWriteConflict)
    ));
    db.commit(holder, &mut d, db.lane(), true).unwrap(); // committed = 115

    // Now quiesce succeeds and unlocks general put / lock / remove.
    assert!(db.quiesce_escrow_row(&mut d, 1, BRANCH).unwrap());
    assert!(!db.quiesce_escrow_row(&mut d, 1, BRANCH).unwrap());

    // Pre-quiesce snapshots STILL resolve exact historical escrow values!
    assert_eq!(
        db.v.escrow_value(&mut s_110, 1, BRANCH, BBALANCE).unwrap(),
        110
    );
    assert_eq!(
        db.v.escrow_value(&mut s_135, 1, BRANCH, BBALANCE).unwrap(),
        135
    );

    // General lock + put now succeed on the quiesced row.
    let mut w = db.begin().unwrap();
    let seen = w.snapshot().start;
    db.lock(&mut d, &mut w, 1, BRANCH, seen).unwrap();
    let got_before = db.get(&mut d, &w.snapshot(), 1, BRANCH).unwrap().unwrap();
    assert_eq!(
        got_before,
        branch_row(115),
        "quiesce must materialize committed escrow value 115 into the B-link cell"
    );
    db.put(&mut d, &mut w, 1, BRANCH, &branch_row(777)).unwrap();
    db.commit(w, &mut d, db.lane(), true).unwrap();

    // Old snapshots STILL see 110 and 135 even after general put(777)!
    assert_eq!(
        db.v.escrow_value(&mut s_110, 1, BRANCH, BBALANCE).unwrap(),
        110
    );
    assert_eq!(
        db.v.escrow_value(&mut s_135, 1, BRANCH, BBALANCE).unwrap(),
        135
    );

    // Close old snapshots and collect -> quiesced history & budget fully reclaimed.
    db.abort(s_110, &mut d).unwrap();
    db.abort(s_135, &mut d).unwrap();
    db.v.collect(&mut d).unwrap();
    assert!(!db.v.has_escrow());
    assert!(
        db.v.budget_held() <= budget_baseline,
        "budget must not leak after quiesce + collect: held={} baseline={}",
        db.v.budget_held(),
        budget_baseline
    );

    // Checkpoint + simulated power-cut reopen recovers exact final value 777!
    db.checkpoint().unwrap();
    drop(db);
    let reopened = Database::open(Arc::clone(&disk), 64, 2, cmp).unwrap();
    let snap = reopened.snapshot().unwrap();
    assert_eq!(
        reopened
            .get(&mut Descender::new(), &snap, 1, BRANCH)
            .unwrap(),
        Some(branch_row(777))
    );
    reopened.v.clock.close(snap.start);
}

/// W3-2-FIX-R4 (`P3`, §16.8): deterministic storage-layer TOCTOU regression test proving
/// `Versioned::try_escrow_add` and `Versioned::try_escrow_value` return typed `NotRegistered`
/// / `None` once a concurrent quiesce removes the registration (while preserving
/// `Versioned::escrow_add`'s `InvalidArgument` contract and never swallowing genuine
/// cross-store `InvalidArgument` errors).
#[test]
fn try_escrow_add_and_value_return_not_registered_after_quiesce_and_keep_real_invalid_arg() {
    let disk: Arc<dyn Disk> = Arc::new(Simulated::new(940, 1).unwrap());
    let db = Database::open(Arc::clone(&disk), 64, 2, cmp).unwrap();
    let mut d = Descender::new();

    let mut init = db.begin().unwrap();
    db.put(&mut d, &mut init, 1, BRANCH, &branch_row(100))
        .unwrap();
    db.commit(init, &mut d, db.lane(), true).unwrap();

    db.v.enable_escrow(4).unwrap();
    db.register_escrow_column(&mut d, 1, BRANCH, BBALANCE, IntDomain::Int8)
        .unwrap()
        .unwrap();
    assert!(db.v.escrow_registered_at(1, BRANCH, BBALANCE).is_some());

    // Inject concurrent quiesce after the caller observed the active registration.
    assert!(db.quiesce_escrow_row(&mut d, 1, BRANCH).unwrap());

    let mut txn = db.begin().unwrap();
    assert_eq!(
        db.v.try_escrow_add(&mut txn, 1, BRANCH, BBALANCE, plain(1))
            .unwrap(),
        EscrowAddOutcome::NotRegistered,
        "try_escrow_add must report NotRegistered after concurrent quiesce"
    );
    assert!(
        !txn.holds_escrow(),
        "NotRegistered must leave txn without escrow reservations"
    );
    assert_eq!(
        db.v.try_escrow_value(&mut txn, 1, BRANCH, BBALANCE)
            .unwrap(),
        None,
        "try_escrow_value must report None when quiesced without prior deltas"
    );
    assert!(
        matches!(
            db.v.escrow_add(&mut txn, 1, BRANCH, BBALANCE, plain(1)),
            Err(LimboError::InvalidArgument(_))
        ),
        "low-level escrow_add keeps its InvalidArgument contract for unregistered columns"
    );
    db.abort(txn, &mut d).unwrap();

    // Cross-store txn holding reservations from a different `Versioned` store MUST still fail
    // with `InvalidArgument`, never `NotRegistered`.
    let other = Versioned::new(64, 1, |_| cmp()).unwrap();
    other.enable_escrow(4).unwrap();
    other
        .register_escrow_column(0, b"other", BBALANCE, IntDomain::Int8, Some(50))
        .unwrap()
        .unwrap();
    let mut foreign = other.clock.begin().unwrap();
    other
        .escrow_add(&mut foreign, 0, b"other", BBALANCE, plain(1))
        .unwrap();
    assert!(
        matches!(
            db.v.try_escrow_add(&mut foreign, 1, BRANCH, BBALANCE, plain(1)),
            Err(LimboError::InvalidArgument(_))
        ),
        "cross-store InvalidArgument must never be reclassified as NotRegistered"
    );
    other.abort(foreign, &mut d).unwrap();
}

mod read_ref_in_write_stmt {
    use std::num::NonZeroUsize;
    use std::sync::{Arc, Barrier};

    use amphora_engine::{
        ConnectOpts, Connection, Database, DatabaseOpts, LimboError, OpenOptions, PlatformIO,
        PostgresDialect, SqliteDialect, Statement, StepResult, Value,
    };

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Dialect {
        Sqlite,
        Postgres,
    }

    const DIALECTS: [Dialect; 2] = [Dialect::Sqlite, Dialect::Postgres];

    fn connect(db: &Arc<Database>) -> Arc<Connection> {
        db.connect(ConnectOpts::new().with_versioned_storage())
            .unwrap()
    }

    fn open_acct_and_cp(d: Dialect, dir: &tempfile::TempDir) -> (Arc<Database>, Arc<Connection>) {
        let path = dir.path().join("escrow_read_ref.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let opts = match d {
            Dialect::Sqlite => OpenOptions::new(Arc::new(SqliteDialect))
                .db_opts(DatabaseOpts::new().with_without_rowid(true)),
            Dialect::Postgres => OpenOptions::new(Arc::new(PostgresDialect::new())),
        };
        let db = Database::open(io, path.to_str().unwrap(), opts).unwrap();
        let conn = connect(&db);
        let pk = match d {
            Dialect::Sqlite => "INTEGER PRIMARY KEY",
            Dialect::Postgres => "INT PRIMARY KEY",
        };
        conn.execute(format!(
            "CREATE TABLE acct (id {pk}, bal INT NOT NULL, note TEXT)"
        ))
        .unwrap();
        conn.execute("INSERT INTO acct VALUES (1, 100, 'a'), (2, 100, 'b')")
            .unwrap();
        conn.execute(format!(
            "CREATE TABLE cp (id {pk}, bal INT NOT NULL, note TEXT)"
        ))
        .unwrap();
        warm(&conn);
        (db, conn)
    }

    fn warm(conn: &Arc<Connection>) {
        let mut s = conn.prepare("SELECT COUNT(*) FROM acct").unwrap();
        let _ = s.run_collect_rows().unwrap();
    }

    fn run_dml(stmt: &mut Statement) -> Result<(), LimboError> {
        loop {
            match stmt.step() {
                Ok(StepResult::Done) => return Ok(()),
                Ok(StepResult::Row) => {}
                Ok(StepResult::IO) | Ok(StepResult::Yield) | Ok(StepResult::Sleep { .. }) => {
                    stmt._io().step()?;
                }
                Ok(StepResult::Interrupt) => return Err(LimboError::Interrupt),
                Ok(StepResult::Busy) => return Err(LimboError::Busy),
                Err(e) => return Err(e),
            }
        }
    }

    fn exec(conn: &Arc<Connection>, sql: &str) -> Result<(), LimboError> {
        let mut s = conn.prepare(sql)?;
        run_dml(&mut s)
    }

    fn rows(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<Value>> {
        let mut s = conn.prepare(sql).unwrap();
        s.run_collect_rows().unwrap()
    }

    fn query_i64(conn: &Arc<Connection>, sql: &str) -> i64 {
        let r = rows(conn, sql);
        assert_eq!(r.len(), 1, "expected 1 row for `{sql}`, got {r:?}");
        r[0][0]
            .as_int()
            .unwrap_or_else(|| panic!("expected int for `{sql}`, got {:?}", r[0][0]))
    }

    fn hits(conn: &Arc<Connection>) -> u64 {
        conn.versioned_storage().unwrap().escrow_direct_hits()
    }

    fn promote_row_1(db: &Arc<Database>) {
        let b = Arc::new(Barrier::new(2));
        let (db1, db2) = (Arc::clone(db), Arc::clone(db));
        let (b1, b2) = (Arc::clone(&b), Arc::clone(&b));
        let p1 = NonZeroUsize::new(1).unwrap();
        let p2 = NonZeroUsize::new(2).unwrap();
        let t1 = std::thread::spawn(move || {
            let c = connect(&db1);
            warm(&c);
            c.execute("BEGIN").unwrap();
            let mut s = c
                .prepare("UPDATE acct SET bal = bal + ?1 WHERE id = ?2")
                .unwrap();
            s.bind_at(p1, Value::from_i64(1)).unwrap();
            s.bind_at(p2, Value::from_i64(1)).unwrap();
            run_dml(&mut s).unwrap();
            b1.wait();
            b1.wait();
            c.execute("COMMIT").unwrap();
        });
        let t2 = std::thread::spawn(move || {
            let c = connect(&db2);
            warm(&c);
            b2.wait();
            let mut s = c
                .prepare("UPDATE acct SET bal = bal + ?1 WHERE id = ?2")
                .unwrap();
            s.bind_at(p1, Value::from_i64(1)).unwrap();
            s.bind_at(p2, Value::from_i64(1)).unwrap();
            let _ = run_dml(&mut s);
            b2.wait();
        });
        t1.join().unwrap();
        t2.join().unwrap();
    }

    /// W3-2-FIX-R3 (`P2`, §16.8): write statements that only READ an escrowed table (`INSERT INTO
    /// cp SELECT ... FROM acct`, scalar subquery in `VALUES`) must succeed without
    /// `WriteWriteConflict` while another session holds an uncommitted escrow delta on `acct`,
    /// match the non-promoted oracle, and leave `acct` hot in escrow (`escrow_direct_hits` climbs).
    #[test]
    fn write_stmt_reading_escrowed_table_not_refused_by_other_escrow_holder() {
        let stmts = [
            "INSERT INTO cp SELECT * FROM acct WHERE id = 2",
            "INSERT INTO cp SELECT id + 10, bal, note FROM acct WHERE id = 1",
            "INSERT INTO cp VALUES (20, (SELECT bal FROM acct WHERE id = 2), 'z')",
        ];
        for d in DIALECTS {
            for sql in stmts {
                // Oracle: no promotion; holder A keeps an ordinary uncommitted update on row 1.
                let odir = tempfile::tempdir().unwrap();
                let (odb, oconn) = open_acct_and_cp(d, &odir);
                let oa = connect(&odb);
                warm(&oa);
                exec(&oa, "BEGIN").unwrap();
                exec(&oa, "UPDATE acct SET bal = bal + 1 WHERE id = 1").unwrap();
                let ores = exec(&oconn, sql);
                exec(&oa, "COMMIT").unwrap();
                assert!(ores.is_ok(), "{d:?} oracle `{sql}` failed: {ores:?}");
                let ocp = rows(&oconn, "SELECT id, bal, note FROM cp ORDER BY id");

                // Subject: row 1 promoted; holder A keeps an uncommitted escrow delta on row 1.
                let dir = tempfile::tempdir().unwrap();
                let (db, conn) = open_acct_and_cp(d, &dir);
                promote_row_1(&db);
                // Baseline balance after promote_row_1 is 101 (t1 committed +1).
                let bal_before_holder = query_i64(&conn, "SELECT bal FROM acct WHERE id = 1");
                let a = connect(&db);
                warm(&a);
                let h0 = hits(&conn);
                exec(&a, "BEGIN").unwrap();
                exec(&a, "UPDATE acct SET bal = bal + 1 WHERE id = 1").unwrap();
                let sres = exec(&conn, sql);
                let holder_commit = exec(&a, "COMMIT");
                let h1 = hits(&conn);
                assert!(
                    sres.is_ok(),
                    "{d:?} `{sql}` must not fail while another txn holds escrow delta: {sres:?}"
                );
                assert!(
                    holder_commit.is_ok(),
                    "{d:?} holder commit failed after `{sql}`: {holder_commit:?}"
                );
                assert!(
                    h1 > h0,
                    "{d:?} holder escrow delta must commit through escrow ({h0}->{h1})"
                );
                let scp = rows(&conn, "SELECT id, bal, note FROM cp ORDER BY id");
                assert_eq!(scp.len(), ocp.len(), "{d:?} `{sql}` row count mismatch");
                if sql.contains("WHERE id = 1") {
                    assert_eq!(
                        query_i64(&conn, "SELECT bal FROM cp WHERE id = 11"),
                        bal_before_holder,
                        "{d:?} `{sql}` must observe committed pre-holder balance"
                    );
                } else {
                    assert_eq!(scp, ocp, "{d:?} `{sql}` copied row must match oracle");
                }
                // Confirm row 1 stayed hot in escrow after the read-only write statement.
                exec(&conn, "UPDATE acct SET bal = bal + 1 WHERE id = 1").unwrap();
                let h2 = hits(&conn);
                assert!(
                    h2 > h1,
                    "{d:?} `{sql}` must not quiesce acct row 1 (hits {h1}->{h2})"
                );
            }
        }
    }

    /// W3-2-FIX-R3 (`P2`, §16.8): `BEGIN; UPDATE acct SET bal = bal + 1 WHERE id = 1; INSERT INTO
    /// cp SELECT * FROM acct WHERE id = 1; COMMIT` must succeed on first try on a promoted row,
    /// observe its own uncommitted escrow delta in `cp`, and keep serving through escrow across
    /// repeated promotions in both SQLite and PostgreSQL.
    #[test]
    fn delta_then_audit_insert_select_in_same_txn_commits_and_keeps_escrow_hot() {
        for d in DIALECTS {
            let dir = tempfile::tempdir().unwrap();
            let (db, conn) = open_acct_and_cp(d, &dir);
            let mut prev_hits = hits(&conn);
            for attempt in 0..3i64 {
                promote_row_1(&db);
                let bal_before = query_i64(&conn, "SELECT bal FROM acct WHERE id = 1");
                exec(&conn, "BEGIN").unwrap();
                exec(&conn, "UPDATE acct SET bal = bal + 1 WHERE id = 1").unwrap();
                let cp_id = 100 * (attempt + 1);
                let ins = exec(
                    &conn,
                    &format!(
                        "INSERT INTO cp SELECT id + {cp_id}, bal, note FROM acct WHERE id = 1"
                    ),
                );
                assert!(
                    ins.is_ok(),
                    "{d:?} attempt {attempt}: INSERT..SELECT reading own escrow delta failed: {ins:?}"
                );
                let commit = exec(&conn, "COMMIT");
                assert!(
                    commit.is_ok(),
                    "{d:?} attempt {attempt}: COMMIT failed: {commit:?}"
                );
                let now_hits = hits(&conn);
                assert!(
                    now_hits > prev_hits,
                    "{d:?} attempt {attempt}: escrow_direct_hits must keep climbing ({prev_hits}->{now_hits})"
                );
                prev_hits = now_hits;
                assert_eq!(
                    query_i64(&conn, &format!("SELECT bal FROM cp WHERE id = {}", cp_id + 1)),
                    bal_before + 1,
                    "{d:?} attempt {attempt}: audit row in cp must see own uncommitted escrow delta"
                );
                assert_eq!(
                    query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"),
                    bal_before + 1
                );
            }
        }
    }

    /// W3-2-FIX-R3 (`P2`, §16.8): read-only references to an escrowed table inside write
    /// statements (`INSERT INTO cp SELECT ... FROM acct`) must leave the hot row active in escrow
    /// so subsequent deltas continue hitting escrow, while copying exact overlaid balances, and
    /// `CREATE INDEX` on an escrowed column remains consistent on subsequent updates.
    #[test]
    fn read_only_reference_in_write_statement_keeps_escrow_and_overlays_exact_value() {
        for d in DIALECTS {
            let dir = tempfile::tempdir().unwrap();
            let (db, conn) = open_acct_and_cp(d, &dir);
            promote_row_1(&db);

            exec(&conn, "UPDATE acct SET bal = bal + 1 WHERE id = 1").unwrap();
            let h1 = hits(&conn);
            assert!(h1 >= 1, "{d:?}: initial delta must hit escrow");

            exec(&conn, "INSERT INTO cp SELECT * FROM acct WHERE id = 2").unwrap();
            exec(&conn, "UPDATE acct SET bal = bal + 1 WHERE id = 1").unwrap();
            let h2 = hits(&conn);
            assert!(
                h2 > h1,
                "{d:?}: INSERT..SELECT reading row 2 must not quiesce row 1 (hits {h1}->{h2})"
            );

            exec(
                &conn,
                "INSERT INTO cp SELECT id + 10, bal, note FROM acct WHERE id = 1",
            )
            .unwrap();
            let live_bal = query_i64(&conn, "SELECT bal FROM acct WHERE id = 1");
            assert_eq!(
                query_i64(&conn, "SELECT bal FROM cp WHERE id = 11"),
                live_bal,
                "{d:?}: INSERT..SELECT must copy overlaid escrowed balance"
            );

            exec(&conn, "UPDATE acct SET bal = bal + 1 WHERE id = 1").unwrap();
            let h3 = hits(&conn);
            assert!(
                h3 > h2,
                "{d:?}: INSERT..SELECT reading row 1 must not quiesce row 1 (hits {h2}->{h3})"
            );

            // Secondary index on the escrowed column must see the overlaid balance and stay
            // consistent on subsequent updates (which fall back to VDBE OpenWrite and quiesce).
            exec(&conn, "CREATE INDEX acct_bal_idx ON acct(bal)").unwrap();
            let expected_after_idx = query_i64(&conn, "SELECT bal FROM acct WHERE id = 1") + 5;
            exec(&conn, "UPDATE acct SET bal = bal + 5 WHERE id = 1").unwrap();
            assert_eq!(
                query_i64(
                    &conn,
                    &format!("SELECT bal FROM acct WHERE bal = {expected_after_idx}")
                ),
                expected_after_idx,
                "{d:?}: secondary index built over escrowed column must stay consistent"
            );
            assert_eq!(
                rows(&conn, "PRAGMA integrity_check"),
                vec![vec![Value::build_text("ok")]],
                "{d:?}: integrity_check must pass after CREATE INDEX + UPDATE on escrowed table"
            );
        }
    }

    /// W3-2-FIX-R4 (`P3`, §16.8): concurrent hot-row delta adders racing general writers that
    /// continuously quiesce row 1 plus `INSERT..SELECT` copiers must lose zero deltas, keep
    /// monotonic copies, hit escrow, and return ZERO `InvalidArgument` errors across both
    /// SQLite and PostgreSQL dialects (matching `rev_w3_2_r3_read_in_write_stmt`).
    #[test]
    fn concurrent_hot_row_adds_racing_quiesces_and_copiers_never_return_invalid_argument() {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::Mutex;

        for (dialect, rounds, iters) in [
            (Dialect::Sqlite, 3usize, 60usize),
            (Dialect::Postgres, 1usize, 40usize),
        ] {
            for round in 0..rounds {
                let dir = tempfile::tempdir().unwrap();
                let (db, conn) = open_acct_and_cp(dialect, &dir);
                promote_row_1(&db);
                let base = query_i64(&conn, "SELECT bal FROM acct WHERE id = 1");
                let h0 = hits(&conn);
                let adds = Arc::new(AtomicU64::new(0));
                let bad: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
                let threads = 8usize; // 4 adders + 2 general/quiescing writers + 2 copiers
                let start = Arc::new(Barrier::new(threads));
                let mut handles = Vec::with_capacity(threads);

                for t in 0..threads {
                    let db = Arc::clone(&db);
                    let adds = Arc::clone(&adds);
                    let bad = Arc::clone(&bad);
                    let start = Arc::clone(&start);
                    handles.push(std::thread::spawn(move || {
                        let c = connect(&db);
                        warm(&c);
                        start.wait();
                        for i in 0..iters {
                            let (sql, is_add) = match t {
                                0..=3 => {
                                    ("UPDATE acct SET bal = bal + 1 WHERE id = 1".to_string(), true)
                                }
                                4 | 5 if i % 3 == 0 => (
                                    format!("UPDATE acct SET note = 'g{t}_{i}' WHERE id = 1"),
                                    false,
                                ),
                                4 | 5 => (
                                    "UPDATE acct SET bal = bal + 0 WHERE id = 2".to_string(),
                                    false,
                                ),
                                _ => (
                                    format!(
                                        "INSERT INTO cp (id, bal, note) SELECT {}, bal, 'c{t}_{i:03}' FROM acct WHERE id = 1",
                                        (t as i64) * 1000 + (i as i64) + 10
                                    ),
                                    false,
                                ),
                            };
                            match exec(&c, &sql) {
                                Ok(()) => {
                                    if is_add {
                                        adds.fetch_add(1, Ordering::SeqCst);
                                    }
                                }
                                Err(
                                    LimboError::WriteWriteConflict
                                    | LimboError::Busy
                                    | LimboError::SerializationFailure,
                                ) => {}
                                Err(e) => {
                                    bad.lock()
                                        .unwrap()
                                        .push(format!("{dialect:?} r{round} t{t} i{i} `{sql}`: {e}"));
                                }
                            }
                        }
                    }));
                }
                for h in handles {
                    h.join().unwrap();
                }

                let h1 = hits(&conn);
                let fin = query_i64(&conn, "SELECT bal FROM acct WHERE id = 1");
                let ok_adds = adds.load(Ordering::SeqCst) as i64;
                let unexpected = bad.lock().unwrap().clone();
                assert!(
                    unexpected.is_empty(),
                    "{dialect:?} round {round}: unexpected errors (must be 0 InvalidArgument): {unexpected:?}"
                );
                assert_eq!(
                    fin,
                    base + ok_adds,
                    "{dialect:?} round {round}: final {fin} != base {base} + adds {ok_adds}"
                );
                assert!(
                    h1 > h0,
                    "{dialect:?} round {round}: vacuous — escrow_direct_hits did not advance ({h0}->{h1})"
                );
                for t in 6..threads {
                    let copied = rows(
                        &conn,
                        &format!("SELECT bal FROM cp WHERE note LIKE 'c{t}_%' ORDER BY note"),
                    );
                    let vals: Vec<i64> = copied
                        .into_iter()
                        .map(|r| match r.first() {
                            Some(Value::Numeric(amphora_engine::Numeric::Integer(v))) => *v,
                            other => panic!("unexpected copied value: {other:?}"),
                        })
                        .collect();
                    for w in vals.windows(2) {
                        assert!(
                            w[1] >= w[0],
                            "{dialect:?} round {round}: copier t{t} went backwards {} -> {}",
                            w[0],
                            w[1]
                        );
                    }
                    if let (Some(&lo), Some(&hi)) = (vals.first(), vals.last()) {
                        assert!(
                            lo >= base && hi <= fin,
                            "{dialect:?} round {round}: copier t{t} out of range [{lo}, {hi}] vs [{base}, {fin}]"
                        );
                    }
                }
            }
        }
    }
}

/// W4-B1b Part 2: 32 contending threads on 1 hot row with sharded `EscrowSlot` quota
/// (`CHECK (bal >= 0)` + `IntDomain::Int4` overflow guard), concurrent linearizable readers,
/// concurrent general non-escrow `UPDATE` + `ALTER TABLE ADD COLUMN` DDL, and simulated
/// `power_cut()` reopen proving exact balance conservation, zero bound/overflow violations,
/// and zero deadlocks/unexpected errors.
#[test]
fn w4_b1b_sharded_hot_row_escrow_32_threads_bounds_readers_ddl_and_power_cut() {
    use amphora_engine::storage::versioned::escrow_bamboo::{EscrowDelta, EscrowSlot, IntDomain};
    use amphora_engine::types::Value;
    use amphora_engine::{
        ConnectOpts, Database as SqlDatabase, OpenOptions, PlatformIO, SqliteDialect, StepResult,
    };
    use std::sync::atomic::{AtomicI64, AtomicUsize};
    use std::sync::Barrier;

    // 1. Hardware-derived power-of-two sharding + Int4 overflow bound under 32 threads.
    let int4_slot = EscrowSlot::seeded(Some(i64::from(i32::MAX) - 10), IntDomain::Int4)
        .unwrap()
        .unwrap();
    let shards = int4_slot.shard_count();
    assert!(
        shards >= 1 && shards.is_power_of_two(),
        "EscrowSlot::shard_count() must be a hardware-derived power of two, got {shards}"
    );
    let barrier = Arc::new(Barrier::new(32));
    let admitted = Arc::new(AtomicI64::new(0));
    std::thread::scope(|scope| {
        for t in 0..32usize {
            let slot = &int4_slot;
            let bar = Arc::clone(&barrier);
            let ok = Arc::clone(&admitted);
            scope.spawn(move || {
                bar.wait();
                // Each thread tries +3 (so at most 3 threads can commit without overflowing i32::MAX).
                let d = EscrowDelta {
                    delta: if t % 4 == 0 { 11 } else { 3 },
                    min_bound: Some(0),
                    max_bound: None,
                    where_min: None,
                    where_max: None,
                };
                match slot.reserve(d) {
                    Ok(res) => {
                        let after = res.commit().unwrap();
                        assert!(
                            after <= i64::from(i32::MAX) && after >= 0,
                            "Int4/CHECK bound violated under sharded quota: after={after}"
                        );
                        ok.fetch_add(d.delta, Ordering::SeqCst);
                    }
                    Err(LimboError::IntegerOverflow | LimboError::Constraint(_)) => {}
                    Err(other) => panic!("unexpected Int4 escrow error: {other:?}"),
                }
            });
        }
    });
    let expected_int4 = i64::from(i32::MAX) - 10 + admitted.load(Ordering::SeqCst);
    assert_eq!(
        (int4_slot.floor(), int4_slot.committed(), int4_slot.ceil()),
        (expected_int4, expected_int4, expected_int4)
    );
    assert!(expected_int4 <= i64::from(i32::MAX));

    // 2. Full durable SQL engine stress: 32 contending writers on 1 hot row (`CHECK (bal >= 0)`)
    //    + concurrent linearizable readers + concurrent general UPDATE / ALTER TABLE DDL + reopen.
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("w4_b1b_sharded_escrow.db");
    let path_str = db_path.to_string_lossy().to_string();
    let io: Arc<dyn amphora_engine::IO> = Arc::new(PlatformIO::new().unwrap());
    let db = SqlDatabase::open(
        io.clone(),
        &path_str,
        OpenOptions::new(Arc::new(SqliteDialect)),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    assert!(
        conn.versioned_storage().is_some(),
        "Part 2 must run on versioned storage"
    );
    conn.execute(
        "CREATE TABLE hot (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL CHECK (bal >= 0), tag TEXT)",
    )
    .unwrap();
    conn.execute("INSERT INTO hot (id, bal, tag) VALUES (1, 10, 'init')")
        .unwrap();

    let exec_sql = |c: &Arc<amphora_engine::Connection>, sql: &str| -> Result<(), LimboError> {
        let mut stmt = c.prepare(sql)?;
        loop {
            match stmt.step()? {
                StepResult::Row | StepResult::IO => {}
                StepResult::Yield | StepResult::Sleep { .. } => std::thread::yield_now(),
                StepResult::Done => return Ok(()),
                StepResult::Interrupt | StepResult::Busy => return Err(LimboError::Busy),
            }
        }
    };
    let read_bal = |c: &Arc<amphora_engine::Connection>| -> Result<i64, LimboError> {
        let rows = c
            .prepare("SELECT bal FROM hot WHERE id = 1")?
            .run_collect_rows()?;
        match rows.first().and_then(|r| r.first()) {
            Some(Value::Numeric(amphora_engine::Numeric::Integer(v))) => Ok(*v),
            other => Err(LimboError::InternalError(format!(
                "unexpected bal value: {other:?}"
            ))),
        }
    };

    let start = Arc::new(Barrier::new(36)); // 32 delta writers + 2 readers + 1 general writer + 1 DDL
    let net_delta = Arc::new(AtomicI64::new(0));
    let commits = Arc::new(AtomicUsize::new(0));
    let check_refusals = Arc::new(AtomicUsize::new(0));
    let general_commits = Arc::new(AtomicUsize::new(0));
    let ddl_done = Arc::new(AtomicBool::new(false));
    let writers_done = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let bad: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

    let mut handles = Vec::new();
    // 32 contending writers on row id=1: deterministic large underflowing withdrawals (-10_000,
    // larger than the maximum possible balance 10 + 512 * 5 = 2_570) alongside the contending
    // -7/+5 mix guarantee schedule-independent CHECK (bal >= 0) refusals AND quota borrowing.
    for t in 0..32usize {
        let db_c = db.clone();
        let bar = Arc::clone(&start);
        let net = Arc::clone(&net_delta);
        let ok = Arc::clone(&commits);
        let checks = Arc::clone(&check_refusals);
        let bad_c = Arc::clone(&bad);
        handles.push(std::thread::spawn(move || {
            let c = db_c
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            bar.wait();
            for i in 0..16usize {
                let delta = if i % 5 == 4 {
                    -10_000i64
                } else if (t + i) % 2 == 0 {
                    -7i64
                } else {
                    5i64
                };
                let sql = if delta < 0 {
                    format!("UPDATE hot SET bal = bal - {} WHERE id = 1", -delta)
                } else {
                    format!("UPDATE hot SET bal = bal + {delta} WHERE id = 1")
                };
                match exec_sql(&c, &sql) {
                    Ok(()) => {
                        net.fetch_add(delta, Ordering::SeqCst);
                        ok.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(LimboError::Constraint(_)) => {
                        checks.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(
                        LimboError::WriteWriteConflict
                        | LimboError::Busy
                        | LimboError::SerializationFailure
                        | LimboError::SchemaUpdated
                        | LimboError::SchemaConflict,
                    ) => {}
                    Err(e) => {
                        bad_c
                            .lock()
                            .unwrap()
                            .push(format!("writer t{t} i{i} `{sql}`: {e}"));
                    }
                }
            }
        }));
    }

    // 2 concurrent linearizable readers verifying `bal >= 0` at every observation.
    for r in 0..2usize {
        let db_c = db.clone();
        let bar = Arc::clone(&start);
        let stop_c = Arc::clone(&stop);
        let bad_c = Arc::clone(&bad);
        handles.push(std::thread::spawn(move || {
            let c = db_c
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            bar.wait();
            while !stop_c.load(Ordering::Acquire) {
                match read_bal(&c) {
                    Ok(v) if v < 0 => {
                        bad_c.lock().unwrap().push(format!(
                            "reader r{r} saw negative bal={v} (CHECK violated!)"
                        ));
                    }
                    Ok(_)
                    | Err(
                        LimboError::Busy
                        | LimboError::SchemaUpdated
                        | LimboError::SchemaConflict
                        | LimboError::WriteWriteConflict,
                    ) => {}
                    Err(e) => {
                        bad_c.lock().unwrap().push(format!("reader r{r}: {e}"));
                    }
                }
            }
        }));
    }

    // 1 concurrent non-escrow general writer updating `tag` on the same hot row (exercises quiesce
    // + re-promotion under live 32-thread contention).
    {
        let db_c = db.clone();
        let bar = Arc::clone(&start);
        let gen_ok = Arc::clone(&general_commits);
        let done_c = Arc::clone(&writers_done);
        let bad_c = Arc::clone(&bad);
        handles.push(std::thread::spawn(move || {
            let c = db_c
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            bar.wait();
            let mut i = 0usize;
            while (!done_c.load(Ordering::Acquire) && i < 256)
                || (gen_ok.load(Ordering::SeqCst) == 0 && i < 512)
            {
                let sql = format!("UPDATE hot SET tag = 'g{i}' WHERE id = 1");
                i += 1;
                match exec_sql(&c, &sql) {
                    Ok(()) => {
                        gen_ok.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(
                        LimboError::WriteWriteConflict
                        | LimboError::Busy
                        | LimboError::SerializationFailure
                        | LimboError::SchemaUpdated
                        | LimboError::SchemaConflict,
                    ) => std::thread::yield_now(),
                    Err(e) => {
                        bad_c
                            .lock()
                            .unwrap()
                            .push(format!("general writer i{i}: {e}"));
                    }
                }
            }
        }));
    }

    // 1 concurrent DDL (`ALTER TABLE hot ADD COLUMN extra INTEGER DEFAULT 0`).
    {
        let db_c = db.clone();
        let bar = Arc::clone(&start);
        let ddl_ok = Arc::clone(&ddl_done);
        let done_c = Arc::clone(&writers_done);
        let bad_c = Arc::clone(&bad);
        handles.push(std::thread::spawn(move || {
            let c = db_c
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            bar.wait();
            for attempt in 0..512usize {
                match exec_sql(&c, "ALTER TABLE hot ADD COLUMN extra INTEGER DEFAULT 0") {
                    Ok(()) => {
                        ddl_ok.store(true, Ordering::Release);
                        break;
                    }
                    Err(
                        LimboError::WriteWriteConflict
                        | LimboError::Busy
                        | LimboError::SerializationFailure
                        | LimboError::SchemaUpdated
                        | LimboError::SchemaConflict,
                    ) => {
                        if !done_c.load(Ordering::Acquire) || attempt + 1 < 512 {
                            std::thread::yield_now();
                        }
                    }
                    Err(e) => {
                        bad_c.lock().unwrap().push(format!("ddl: {e}"));
                        break;
                    }
                }
            }
        }));
    }

    // Wait for writers, signal writers_done so general writer + DDL finish cleanly, then stop readers.
    let writer_handles = handles.drain(..32).collect::<Vec<_>>();
    let reader_handles = handles.drain(..2).collect::<Vec<_>>();
    for h in writer_handles {
        h.join().unwrap();
    }
    writers_done.store(true, Ordering::Release);
    for h in handles {
        h.join().unwrap();
    }
    stop.store(true, Ordering::Release);
    for h in reader_handles {
        h.join().unwrap();
    }

    let unexpected = bad.lock().unwrap().clone();
    assert!(
        unexpected.is_empty(),
        "unexpected errors under 32-thread sharded escrow stress: {unexpected:?}"
    );
    assert!(
        commits.load(Ordering::SeqCst) > 0,
        "non-vacuity: 32-thread sharded escrow stress must commit deltas"
    );
    assert!(
        conn.versioned_storage().unwrap().escrow_direct_hits() > 0,
        "non-vacuity: 32-thread SQL stress must execute sharded versioned escrow direct hits"
    );
    assert!(
        check_refusals.load(Ordering::SeqCst) > 0,
        "non-vacuity: CHECK (bal >= 0) must reject underflowing withdrawals"
    );
    assert!(
        general_commits.load(Ordering::SeqCst) > 0 || ddl_done.load(Ordering::Acquire),
        "non-vacuity: concurrent general writer or DDL must make progress against escrow storm"
    );
    let expected_bal = 10 + net_delta.load(Ordering::SeqCst);
    assert!(expected_bal >= 0);
    assert_eq!(read_bal(&conn).unwrap(), expected_bal);

    // 3. Reopen SQL database and verify exact balance conservation.
    drop(conn);
    drop(db);
    let reopened =
        SqlDatabase::open(io, &path_str, OpenOptions::new(Arc::new(SqliteDialect))).unwrap();
    let conn2 = reopened
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    assert_eq!(
        read_bal(&conn2).unwrap(),
        expected_bal,
        "reopened balance must match exact committed sum of sharded escrow deltas"
    );
    drop(conn2);
    drop(reopened);

    // 4. Simulated `power_cut()` crash-recovery test under 32-thread sharded escrow contention.
    let sim = Arc::new(Simulated::new(912, 4).unwrap());
    let disk: Arc<dyn Disk> = sim.clone();
    let vdb = Arc::new(Database::open(disk.clone(), 64, 2, cmp).unwrap());
    {
        let mut d = Descender::new();
        let mut init = vdb.begin().unwrap();
        vdb.put(&mut d, &mut init, 1, BRANCH, &branch_row(10))
            .unwrap();
        vdb.commit(init, &mut d, vdb.lane(), true).unwrap();
        vdb.v.enable_escrow(4).unwrap();
        vdb.register_escrow_column(&mut d, 1, BRANCH, BBALANCE, IntDomain::Int8)
            .unwrap()
            .unwrap();
    }
    let sim_bar = Arc::new(Barrier::new(32));
    let sim_net = Arc::new(AtomicI64::new(0));
    let sim_commits = Arc::new(AtomicUsize::new(0));
    let sim_refusals = Arc::new(AtomicUsize::new(0));
    std::thread::scope(|scope| {
        for t in 0..32usize {
            let db_c = Arc::clone(&vdb);
            let bar = Arc::clone(&sim_bar);
            let net = Arc::clone(&sim_net);
            let ok = Arc::clone(&sim_commits);
            let refusals = Arc::clone(&sim_refusals);
            scope.spawn(move || {
                let mut d = Descender::new();
                bar.wait();
                for i in 0..8usize {
                    let delta = if i == 7 {
                        -10_000i64
                    } else if (t + i) % 2 == 0 {
                        -7i64
                    } else {
                        5i64
                    };
                    let mut txn = db_c.begin().unwrap();
                    let ed = EscrowDelta {
                        delta,
                        min_bound: Some(0),
                        max_bound: None,
                        where_min: None,
                        where_max: None,
                    };
                    match db_c.v.escrow_add(&mut txn, 1, BRANCH, BBALANCE, ed) {
                        Ok(()) => {
                            db_c.commit(txn, &mut d, db_c.lane(), true).unwrap();
                            net.fetch_add(delta, Ordering::SeqCst);
                            ok.fetch_add(1, Ordering::SeqCst);
                        }
                        Err(LimboError::Constraint(_)) => {
                            db_c.abort(txn, &mut d).unwrap();
                            refusals.fetch_add(1, Ordering::SeqCst);
                        }
                        Err(other) => panic!("unexpected simulated escrow error: {other:?}"),
                    }
                }
            });
        }
    });
    assert!(sim_commits.load(Ordering::SeqCst) > 0);
    assert!(sim_refusals.load(Ordering::SeqCst) > 0);
    let expected_sim_bal = 10 + sim_net.load(Ordering::SeqCst);
    assert!(expected_sim_bal >= 0);
    drop(vdb);
    sim.power_cut().unwrap();
    let recovered = Database::open(disk, 64, 2, cmp).unwrap();
    let mut d = Descender::new();
    let snap = recovered.v.clock.snapshot().unwrap();
    let row = recovered.get(&mut d, &snap, 1, BRANCH).unwrap().unwrap();
    recovered.v.clock.close(snap.start);
    assert_eq!(
        row,
        branch_row(expected_sim_bal),
        "balance after Simulated::power_cut() must equal exact committed sum"
    );
}

/// W4-B1b Part 2: Bamboo single-wave `max_dep_ts` watermark settlement (32-deep dependency chain
/// settles in ONE `advance_durable_watermark` call with zero daisy-chain stalls, mid-chain abort
/// cascades cleanly without settling doomed dependents) AND independent commuting escrow deltas on
/// the same hot row settle in one flush wave without waiting on each other's durability.
#[test]
fn w4_b1b_bamboo_single_wave_watermark_settlement_no_daisy_chain_and_commuting_escrow() {
    use amphora_engine::storage::versioned::escrow_bamboo::{
        BambooCoordinator, DepOutcome, Retirement, TxnId,
    };
    use std::sync::Barrier;
    use std::time::{Duration, Instant};

    // 1a. 32-deep pipelined Bamboo chain: every txn logs its redo commit_ts and receives its
    //     monotonic transitive `max_dep_ts`; ONE `advance_durable_watermark(320)` settles all 32
    //     nodes in a single topological wave, and each owner observes `PredecessorsDurable` and
    //     retires its slot via `mark_durable`, returning 100% of capacity.
    const DEPTH: u64 = 32;
    let coord = Arc::new(BambooCoordinator::new(usize::try_from(DEPTH).unwrap()));
    for i in 1..=DEPTH {
        coord.register(TxnId(i)).unwrap();
    }
    for i in 1..DEPTH {
        assert!(matches!(
            coord.retire_early(TxnId(i), Some(TxnId(i + 1))).unwrap(),
            Retirement::Retired(_)
        ));
    }
    for i in 1..=DEPTH {
        let max_ts = coord.record_committed(TxnId(i), i * 10).unwrap();
        assert_eq!(max_ts, i * 10);
    }
    assert_eq!(coord.max_dep_ts(TxnId(DEPTH)).unwrap(), DEPTH * 10);
    let settled = coord.advance_durable_watermark(DEPTH * 10).unwrap();
    assert_eq!(
        settled,
        usize::try_from(DEPTH).unwrap(),
        "one flush wave must settle the entire 32-deep chain at once"
    );
    for i in 1..=DEPTH {
        assert_eq!(
            coord
                .await_predecessors_durable(TxnId(i), Instant::now() + Duration::from_secs(5))
                .unwrap(),
            DepOutcome::PredecessorsDurable
        );
        coord.mark_durable(TxnId(i)).unwrap();
    }

    // 1b. Concurrent waiter on a 31-deep committed predecessor chain (`T101..T131` -> `T132`
    //     running): ONE `advance_durable_watermark` wakes `T132` immediately with zero daisy-chain.
    for i in 1..=DEPTH {
        coord.register(TxnId(100 + i)).unwrap();
    }
    for i in 1..DEPTH {
        assert!(matches!(
            coord
                .retire_early(TxnId(100 + i), Some(TxnId(100 + i + 1)))
                .unwrap(),
            Retirement::Retired(_)
        ));
    }
    for i in 1..DEPTH {
        let max_ts = coord
            .record_committed(TxnId(100 + i), 1000 + i * 10)
            .unwrap();
        assert_eq!(max_ts, 1000 + i * 10);
    }
    assert_eq!(
        coord.max_dep_ts(TxnId(100 + DEPTH)).unwrap(),
        1000 + (DEPTH - 1) * 10
    );
    let ready = Arc::new(Barrier::new(2));
    let waiter = {
        let c = Arc::clone(&coord);
        let b = Arc::clone(&ready);
        std::thread::spawn(move || {
            b.wait();
            c.await_predecessors_durable(
                TxnId(100 + DEPTH),
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap()
        })
    };
    ready.wait();
    let wave_settled = coord
        .advance_durable_watermark(1000 + (DEPTH - 1) * 10)
        .unwrap();
    assert_eq!(wave_settled, usize::try_from(DEPTH - 1).unwrap());
    assert_eq!(waiter.join().unwrap(), DepOutcome::PredecessorsDurable);
    for i in 1..=DEPTH {
        coord.mark_durable(TxnId(100 + i)).unwrap();
    }

    // 2. Mid-chain abort cascade: `T1 -> ... -> T16`, abort `T4` dooms `T5..T16` (12 txns), and
    //    `advance_durable_watermark(1000)` settles `T1..T3` ONLY (never doomed nodes).
    let coord2 = BambooCoordinator::new(16);
    for i in 1..=16u64 {
        coord2.register(TxnId(i)).unwrap();
    }
    for i in 1..16u64 {
        assert!(matches!(
            coord2.retire_early(TxnId(i), Some(TxnId(i + 1))).unwrap(),
            Retirement::Retired(_)
        ));
    }
    for i in 1..=16u64 {
        coord2.record_committed(TxnId(i), i).unwrap();
    }
    assert_eq!(coord2.notify_abort(TxnId(4)).unwrap(), 12);
    assert_eq!(coord2.advance_durable_watermark(1000).unwrap(), 3);
    for i in 1..=3u64 {
        coord2.mark_durable(TxnId(i)).unwrap();
    }
    for i in 5..=16u64 {
        assert_eq!(
            coord2
                .await_predecessors_durable(TxnId(i), Instant::now() + Duration::from_secs(1))
                .unwrap(),
            DepOutcome::PredecessorAborted { aborted: TxnId(4) }
        );
    }

    // 3. Independent commuting escrow deltas on the SAME hot row (`Database` with simulated
    //    crashable `Disk`): multiple concurrent escrow commits enqueue into the redo log without
    //    waiting on each other's durability and settle together in ONE flush wave (`wait_durable`),
    //    surviving `power_cut()` with exact balance conservation!
    let sim = Arc::new(Simulated::new(911, 1).unwrap());
    let disk: Arc<dyn Disk> = sim.clone();
    let db = Arc::new(Database::open(disk.clone(), 64, 2, cmp).unwrap());
    let mut d = Descender::new();
    let mut init = db.begin().unwrap();
    db.put(&mut d, &mut init, 1, BRANCH, &branch_row(1000))
        .unwrap();
    db.commit(init, &mut d, db.lane(), true).unwrap();
    db.v.enable_escrow(4).unwrap();
    db.register_escrow_column(&mut d, 1, BRANCH, BBALANCE, IntDomain::Int8)
        .unwrap()
        .unwrap();

    // Commit 16 independent commuting escrow deltas with `durable = false` (simulating concurrent
    // writers pipelining into the same redo flush wave before fsync completes — zero wait on
    // earlier delta durability!).
    let mut last_ts = 0u64;
    for _ in 0..16 {
        let mut txn = db.begin().unwrap();
        db.v.escrow_add(&mut txn, 1, BRANCH, BBALANCE, plain(10))
            .unwrap();
        last_ts = db.commit(txn, &mut d, db.lane(), false).unwrap();
    }
    assert!(
        db.durable_published() < last_ts,
        "commuting deltas pipelined ahead of fsync without waiting on each other"
    );
    // One single flush wave settles all 16 commits durably at once!
    db.wait_durable(last_ts).unwrap();
    assert!(db.durable_published() >= last_ts);
    drop(db);

    // Simulated power cut & reopen recovers exact 1000 + 16 * 10 = 1160.
    sim.power_cut().unwrap();
    let reopened = Database::open(disk, 64, 2, cmp).unwrap();
    let snap = reopened.v.clock.snapshot().unwrap();
    let row = reopened.get(&mut d, &snap, 1, BRANCH).unwrap().unwrap();
    reopened.v.clock.close(snap.start);
    assert_eq!(row, branch_row(1160));
}

/// W4-B1b regression (`AC-T1.12.1`): `BambooCoordinator` rejects `commit_ts == 0` and duplicate
/// `record_committed` calls (`InvalidArgument`), refuses `notify_abort` on a durable node
/// (`TxError`), and keeps settled `Phase::Durable` nodes registered until their owners call
/// `mark_durable` so `await_predecessors_durable` never hits spurious `NoSuchTransactionID` and
/// callers retire 100% of slots with zero leaks.
#[test]
fn w4_b1b_bamboo_watermark_rejects_zero_and_duplicate_ts_and_preserves_owner_lifecycle() {
    use amphora_engine::storage::versioned::escrow_bamboo::{
        BambooCoordinator, DepOutcome, Retirement, TxnId,
    };
    use std::time::{Duration, Instant};

    // 1. Duplicate `record_committed` cannot lower `commit_ts` and settle prematurely.
    {
        let coord = BambooCoordinator::new(4);
        let (t1, t2) = (TxnId(1), TxnId(2));
        coord.register(t1).unwrap();
        coord.register(t2).unwrap();
        assert!(matches!(
            coord.retire_early(t1, Some(t2)).unwrap(),
            Retirement::Retired(_)
        ));
        assert_eq!(coord.record_committed(t1, 100).unwrap(), 100);
        assert!(matches!(
            coord.record_committed(t1, 5),
            Err(LimboError::InvalidArgument(_))
        ));
        assert_eq!(coord.advance_durable_watermark(5).unwrap(), 0);
        assert!(matches!(
            coord.await_predecessors_durable(t2, Instant::now()),
            Err(LimboError::Busy)
        ));
        assert_eq!(coord.advance_durable_watermark(100).unwrap(), 1);
        assert!(matches!(
            coord.record_committed(t1, 100),
            Err(LimboError::InvalidArgument(_))
        ));
        assert!(matches!(
            coord.notify_abort(t1),
            Err(LimboError::TxError(_))
        ));
        assert_eq!(
            coord
                .await_predecessors_durable(t2, Instant::now())
                .unwrap(),
            DepOutcome::PredecessorsDurable
        );
        coord.mark_durable(t1).unwrap();
        coord.mark_durable(t2).unwrap();
    }

    // 2. Sentinel `commit_ts == 0` is refused even when durable_watermark >= 1.
    {
        let coord = BambooCoordinator::new(4);
        coord.advance_durable_watermark(10).unwrap();
        let (t1, t2) = (TxnId(1), TxnId(2));
        coord.register(t1).unwrap();
        coord.register(t2).unwrap();
        assert!(matches!(
            coord.retire_early(t1, Some(t2)).unwrap(),
            Retirement::Retired(_)
        ));
        assert!(matches!(
            coord.record_committed(t1, 0),
            Err(LimboError::InvalidArgument(_))
        ));
        assert!(matches!(
            coord.await_predecessors_durable(t2, Instant::now()),
            Err(LimboError::Busy)
        ));
    }

    // 3. Watermark settling both `T1` and `T2` BEFORE `T2` calls `await_predecessors_durable`:
    //    `await_predecessors_durable` returns `Ok(PredecessorsDurable)` (never `NoSuchTransactionID`)
    //    and `mark_durable` retires both slots cleanly, reclaiming 100% of capacity.
    {
        let coord = BambooCoordinator::new(2);
        let (t1, t2) = (TxnId(1), TxnId(2));
        coord.register(t1).unwrap();
        coord.register(t2).unwrap();
        assert!(matches!(
            coord.retire_early(t1, Some(t2)).unwrap(),
            Retirement::Retired(_)
        ));
        coord.record_committed(t1, 10).unwrap();
        coord.record_committed(t2, 12).unwrap();
        assert_eq!(coord.advance_durable_watermark(12).unwrap(), 2);
        assert_eq!(
            coord
                .await_predecessors_durable(t2, Instant::now() + Duration::from_secs(1))
                .unwrap(),
            DepOutcome::PredecessorsDurable
        );
        coord.mark_durable(t1).unwrap();
        coord.mark_durable(t2).unwrap();
        // Capacity 2 is 100% reclaimed.
        coord.register(TxnId(3)).unwrap();
        coord.register(TxnId(4)).unwrap();
    }

    // 4. REV-W4-B1B-R2 P2 Case A (pre-await saturation): `register` refuses with `MemoryBudget`
    //    at capacity rather than evicting live `Phase::Durable` owners, so `await` and
    //    `mark_durable` never suffer spurious `NoSuchTransactionID`.
    {
        let coord = BambooCoordinator::new(2);
        let (t1, t2, t3, t4) = (TxnId(1), TxnId(2), TxnId(3), TxnId(4));
        coord.register(t1).unwrap();
        coord.register(t2).unwrap();
        assert!(matches!(
            coord.retire_early(t1, Some(t2)).unwrap(),
            Retirement::Retired(_)
        ));
        coord.record_committed(t1, 10).unwrap();
        coord.record_committed(t2, 12).unwrap();
        assert_eq!(coord.advance_durable_watermark(12).unwrap(), 2);

        assert!(matches!(
            coord.register(t3),
            Err(LimboError::MemoryBudget(_))
        ));
        assert!(matches!(
            coord.register(t4),
            Err(LimboError::MemoryBudget(_))
        ));
        assert_eq!(
            coord
                .await_predecessors_durable(t2, Instant::now() + Duration::from_secs(1))
                .unwrap(),
            DepOutcome::PredecessorsDurable
        );
        coord.mark_durable(t1).unwrap();
        coord.mark_durable(t2).unwrap();
        coord.register(t3).unwrap();
        coord.register(t4).unwrap();
    }

    // 5. REV-W4-B1B-R2 P2 Case B (post-await saturation before `mark_durable`): after
    //    `await_predecessors_durable` returns (waiters == 0), concurrent `register` at capacity
    //    is refused with `MemoryBudget` so the caller's follow-up `mark_durable` succeeds.
    {
        let coord = BambooCoordinator::new(2);
        let (t1, t2, t3, t4) = (TxnId(10), TxnId(11), TxnId(12), TxnId(13));
        coord.register(t1).unwrap();
        coord.register(t2).unwrap();
        assert!(matches!(
            coord.retire_early(t1, Some(t2)).unwrap(),
            Retirement::Retired(_)
        ));
        coord.record_committed(t1, 10).unwrap();
        coord.record_committed(t2, 12).unwrap();
        assert_eq!(coord.advance_durable_watermark(12).unwrap(), 2);

        assert_eq!(
            coord
                .await_predecessors_durable(t2, Instant::now() + Duration::from_secs(1))
                .unwrap(),
            DepOutcome::PredecessorsDurable
        );
        assert!(matches!(
            coord.register(t3),
            Err(LimboError::MemoryBudget(_))
        ));
        assert!(matches!(
            coord.register(t4),
            Err(LimboError::MemoryBudget(_))
        ));
        coord.mark_durable(t2).unwrap();
        coord.mark_durable(t1).unwrap();
    }

    // 6. REV-W4-B1B-R2 P2 Case C (ABA `TxnId` reuse prevention) + P4 `retire_early` on
    //    `Phase::Durable` returns `Err(TxError)` consistently with `notify_abort`.
    {
        let coord = BambooCoordinator::new(2);
        let (t1, t2, t3) = (TxnId(1), TxnId(2), TxnId(3));
        coord.register(t1).unwrap();
        coord.register(t2).unwrap();
        coord.record_committed(t1, 10).unwrap();
        assert_eq!(coord.advance_durable_watermark(10).unwrap(), 1);

        assert!(matches!(
            coord.retire_early(t1, Some(t2)),
            Err(LimboError::TxError(_))
        ));
        assert!(matches!(
            coord.retire_early(t2, Some(t1)),
            Err(LimboError::TxError(_))
        ));
        assert!(matches!(
            coord.register(t3),
            Err(LimboError::MemoryBudget(_))
        ));
        coord.mark_durable(t2).unwrap();
        // `t1` is still owned by its live owner (`Phase::Durable`), so reusing `TxnId(1)` fails
        // with `InvalidArgument` rather than allowing ABA premature durability on a new attempt.
        assert!(matches!(
            coord.register(t1),
            Err(LimboError::InvalidArgument(_))
        ));
        coord.mark_durable(t1).unwrap();
        coord.register(t1).unwrap();
        coord.register(t3).unwrap();
    }
}

/// W4-B1b regression (`AC-MB.1.2`, `CLAUDE.md §2`): `enable_escrow` charges `quiesce_gate` +
/// `EscrowState` alongside `EscrowTable`, `register_escrow_column` shares `Arc<[u8]>` keys with
/// `ActiveEscrowLookup` and charges its exact bucket-table footprint, tight-budget registration
/// refusal refunds 100% of charges, and quiesce/drop drains `Capped::held()` back to `0`.
#[test]
fn w4_b1b_escrow_state_budget_charges_quiesce_gate_and_active_lookup_cleanly() {
    use amphora_engine::storage::versioned::escrow_bamboo::{EscrowSlot, IntDomain};
    use amphora_engine::storage::versioned::memory::{reclaim_idle_credits, Capped, Source};
    use amphora_engine::storage::versioned::pool::Pool;

    let shards = EscrowSlot::new(0).shard_count();
    let table_only = 16 * std::mem::size_of::<EscrowSlot>() as u64;
    let gate_bytes = (shards * 128) as u64;

    let capped = Arc::new(Capped::new(64 * 1024 * 1024));
    let src: Arc<dyn Source> = capped.clone();
    let v = Versioned::new_in(Pool::shared(src), 1, |_| cmp()).unwrap();
    let held_before = capped.held();
    v.enable_escrow(16).unwrap();
    let enable_charged = capped.held().saturating_sub(held_before);
    assert!(
        enable_charged >= table_only + gate_bytes,
        "enable_escrow must charge table ({table_only}B) + quiesce_gate ({gate_bytes}B) + EscrowState; got {enable_charged}B"
    );

    let held_before_regs = capped.held();
    let mut key = vec![0u8; 4096];
    for i in 0..16u64 {
        key[..8].copy_from_slice(&i.to_be_bytes());
        v.register_escrow_column(0, &key, 0, IntDomain::Int8, Some(100))
            .unwrap()
            .unwrap();
    }
    let regs_charged = capped.held().saturating_sub(held_before_regs);
    let min_expected = 16 * ((shards * 128) as u64 + 4096);
    assert!(
        regs_charged > min_expected,
        "16 x 4KiB registrations must charge shards + shared Arc<[u8]> keys + active_lookup map bytes; got {regs_charged}B <= {min_expected}B"
    );

    drop(v);
    reclaim_idle_credits();
    assert_eq!(
        capped.held(),
        0,
        "dropping Versioned must refund 100% of EscrowState, quiesce_gate, shards, and active_lookup"
    );

    // Tight budget: allow enable_escrow(2) + 1st row, refuse 2nd row with MemoryBudget and 0B leak.
    let probe_cap = Arc::new(Capped::new(64 * 1024 * 1024));
    let v_probe = Versioned::new_in(Pool::shared(probe_cap.clone()), 1, |_| cmp()).unwrap();
    v_probe.enable_escrow(2).unwrap();
    v_probe
        .register_escrow_column(0, b"k0", 0, IntDomain::Int8, Some(10))
        .unwrap()
        .unwrap();
    let one_row_held = probe_cap.held();
    drop(v_probe);
    reclaim_idle_credits();

    let tight_cap = Arc::new(Capped::new(one_row_held + 128));
    let v_tight = Versioned::new_in(Pool::shared(tight_cap.clone()), 1, |_| cmp()).unwrap();
    v_tight.enable_escrow(2).unwrap();
    v_tight
        .register_escrow_column(0, b"k0", 0, IntDomain::Int8, Some(10))
        .unwrap()
        .unwrap();
    let held_after_k0 = tight_cap.held();
    let err = v_tight.register_escrow_column(0, b"k1", 0, IntDomain::Int8, Some(10));
    assert!(
        matches!(err, Err(LimboError::MemoryBudget(_))),
        "expected MemoryBudget refusal on 2nd row under tight limit, got {err:?}"
    );
    assert_eq!(
        tight_cap.held(),
        held_after_k0,
        "refused registration must refund 100% of row, shard, and lookup charges"
    );
    drop(v_tight);
    reclaim_idle_credits();
    assert_eq!(tight_cap.held(), 0);
}

/// REV-W4-B1B-R3 P1 Blocker #3 (`AC-NS.2.1`): `Versioned::try_escrow_add` must atomically reject
/// `txn.start < col.reg_at` under `quiesce_gate.read()` with `EscrowAddOutcome::StaleSnapshot`
/// (and `escrow_add` with `WriteWriteConflict`), closing the quiesce + overwrite + re-promote ABA
/// TOCTOU window even under `Validation::Snapshot`.
#[test]
fn w4_b1b_r3_try_escrow_add_rejects_stale_snapshot_across_quiesce_overwrite_repromote_aba() {
    let sim = Arc::new(Simulated::new(77, 1).unwrap());
    let disk: Arc<dyn Disk> = sim;
    let db = Database::open(disk, 64, 2, cmp).unwrap();
    let mut d = Descender::new();
    let row_key = 1i64.to_be_bytes();
    let make_row = |k: i64, bal: i64| -> Vec<u8> {
        ImmutableRecord::from_values(&[Value::from_i64(k), Value::from_i64(bal)], 2)
            .unwrap()
            .get_payload()
            .to_vec()
    };

    let mut init = db.begin().unwrap();
    db.put(&mut d, &mut init, 1, &row_key, &make_row(10, 1000))
        .unwrap();
    let t_init = db.commit(init, &mut d, db.lane(), true).unwrap();
    db.v.enable_escrow(4).unwrap();
    db.register_escrow_column(&mut d, 1, &row_key, 1, IntDomain::Int8)
        .unwrap()
        .unwrap();
    let reg_s1 = db.v.escrow_registered_at(1, &row_key, 1).unwrap();
    assert_eq!(reg_s1, t_init);

    // T2 opens under Snapshot isolation at t_init == reg_s1.
    let mut t2 = db.begin().unwrap();
    t2.isolate(Rules {
        validation: Some(Validation::Snapshot),
        waits: true,
        follows: false,
    });
    assert!(t2.start >= reg_s1);

    // ABA: quiesce S1, overwrite row to (k=99, bal=500) at t_move > t2.start, re-register Slot S2.
    assert!(db.quiesce_escrow_row(&mut d, 1, &row_key).unwrap());
    let mut t1 = db.begin().unwrap();
    db.put(&mut d, &mut t1, 1, &row_key, &make_row(99, 500))
        .unwrap();
    let t_move = db.commit(t1, &mut d, db.lane(), true).unwrap();
    assert!(t_move > t2.start);
    db.register_escrow_column(&mut d, 1, &row_key, 1, IntDomain::Int8)
        .unwrap()
        .unwrap();
    let reg_s2 = db.v.escrow_registered_at(1, &row_key, 1).unwrap();
    assert!(reg_s2 >= t_move && reg_s2 > t2.start);

    // Both try_escrow_add and escrow_add must refuse stale T2 atomically under quiesce_gate.read().
    assert_eq!(
        db.v.try_escrow_add(&mut t2, 1, &row_key, 1, plain(1))
            .unwrap(),
        EscrowAddOutcome::StaleSnapshot
    );
    assert!(matches!(
        db.v.escrow_add(&mut t2, 1, &row_key, 1, plain(1)),
        Err(LimboError::WriteWriteConflict)
    ));
    db.abort(t2, &mut d).unwrap();

    // Verify k=99 balance stayed 500, and a fresh transaction at start >= reg_s2 applies cleanly.
    let mut r = db.begin().unwrap();
    assert_eq!(db.v.escrow_value(&mut r, 1, &row_key, 1).unwrap(), 500);
    db.abort(r, &mut d).unwrap();

    let mut t3 = db.begin().unwrap();
    assert!(t3.start >= reg_s2);
    assert_eq!(
        db.v.try_escrow_add(&mut t3, 1, &row_key, 1, plain(1))
            .unwrap(),
        EscrowAddOutcome::Applied
    );
    db.commit(t3, &mut d, db.lane(), true).unwrap();

    let mut r2 = db.begin().unwrap();
    assert_eq!(db.v.escrow_value(&mut r2, 1, &row_key, 1).unwrap(), 501);
    db.abort(r2, &mut d).unwrap();
}

/// Helper: promotes row `id` of `table` (`col = col + ?1 WHERE id = ?2`) to transactional escrow
/// through the real SQL contention path (w1 open write + w2 collision + w1 commit + w2 apply).
fn promote_sql_row_to_escrow(
    w1: &Arc<amphora_engine::Connection>,
    w2: &Arc<amphora_engine::Connection>,
    table: &str,
    col: &str,
    id: i64,
    first_delta: i64,
    escrow_delta: i64,
) {
    let p = |i: usize| std::num::NonZeroUsize::new(i).unwrap();
    let sql = format!("UPDATE {table} SET {col} = {col} + ?1 WHERE id = ?2");
    let run = |stmt: &mut amphora_engine::Statement| -> amphora_engine::Result<()> {
        loop {
            match stmt.step()? {
                amphora_engine::StepResult::Done => return Ok(()),
                amphora_engine::StepResult::Row => {}
                amphora_engine::StepResult::IO
                | amphora_engine::StepResult::Yield
                | amphora_engine::StepResult::Sleep { .. } => {
                    stmt._io().step()?;
                }
                amphora_engine::StepResult::Interrupt => return Err(LimboError::Interrupt),
                amphora_engine::StepResult::Busy => return Err(LimboError::Busy),
            }
        }
    };
    w1.execute("BEGIN").unwrap();
    {
        let mut s1 = w1.prepare(&sql).unwrap();
        s1.bind_at(p(1), Value::from_i64(first_delta)).unwrap();
        s1.bind_at(p(2), Value::from_i64(id)).unwrap();
        run(&mut s1).unwrap();
    }
    let mut s2 = w2.prepare(&sql).unwrap();
    s2.bind_at(p(1), Value::from_i64(1)).unwrap();
    s2.bind_at(p(2), Value::from_i64(id)).unwrap();
    assert!(
        run(&mut s2).is_err(),
        "collision against open w1 must arm pending escrow promotion on ({table}, {col}, id={id})"
    );
    w1.execute("COMMIT").unwrap();
    s2.reset().unwrap();
    s2.bind_at(p(1), Value::from_i64(escrow_delta)).unwrap();
    s2.bind_at(p(2), Value::from_i64(id)).unwrap();
    run(&mut s2).unwrap();
}

/// W50-1 red-first (`AC-NS.2.1`, `T-T1.3.1`): AMAC batch reads (`try_stream_point_batch_fast_in_burst`,
/// `try_stream_point_fast_in_burst`, and `try_stream_point_batch_fast` in autocommit AND explicit
/// `BEGIN`) over mixed active-escrowed + quiesced-escrowed + non-escrowed + pre-reg-snapshot +
/// `INT4`/`INT8` overflow (`22003` vs `IntegerOverflow`) + `dropped_at` rows must be served
/// directly (never falling back to `None`) and match VDBE `step()` row-for-row.
#[test]
fn w50_1_amac_batch_escrow_overlay_matches_vdbe_across_states() {
    use amphora_engine::{
        ConnectOpts, Database as SqlDatabase, DatabaseOpts, MemoryIO, OpenOptions, PostgresDialect,
        SqliteDialect, SyncMode,
    };

    let p = |i: usize| std::num::NonZeroUsize::new(i).unwrap();

    for is_postgres in [false, true] {
        let io: Arc<dyn amphora_engine::IO> = Arc::new(MemoryIO::new());
        let opts = if is_postgres {
            OpenOptions::new(Arc::new(PostgresDialect::new()))
                .db_opts(DatabaseOpts::new().with_without_rowid(true))
        } else {
            OpenOptions::new(Arc::new(SqliteDialect))
                .db_opts(DatabaseOpts::new().with_without_rowid(true))
        };
        let db = SqlDatabase::open(io, ":memory:", opts).unwrap();
        let connect = || {
            let c = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            c.set_sync_mode(SyncMode::Full);
            c
        };

        let setup = connect();
        if is_postgres {
            setup
                .execute(
                    "CREATE TABLE acct (\
                     id BIGINT PRIMARY KEY, \
                     bal BIGINT NOT NULL, \
                     small_bal INTEGER NOT NULL, \
                     tag TEXT NOT NULL)",
                )
                .unwrap();
        } else {
            setup
                .execute(
                    "CREATE TABLE acct (\
                     id INTEGER PRIMARY KEY, \
                     bal INTEGER NOT NULL, \
                     small_bal INTEGER NOT NULL, \
                     tag TEXT NOT NULL)",
                )
                .unwrap();
        }
        setup
            .execute(
                "INSERT INTO acct VALUES \
                 (1, 100, 10, 'active'), \
                 (2, 200, 20, 'to_quiesce'), \
                 (3, 300, 30, 'plain'), \
                 (4, 400, 40, 'pre_reg'), \
                 (5, 6000000000000000000, 2000000000, 'ovf8'), \
                 (6, 600, 2000000000, 'ovf4')",
            )
            .unwrap();
        let storage = setup.versioned_storage().unwrap();
        let w1 = connect();
        let w2 = connect();

        // Warm schema on w1/w2.
        for c in [&w1, &w2] {
            let _ = c
                .prepare("SELECT bal FROM acct WHERE id = 1")
                .unwrap()
                .run_collect_rows()
                .unwrap();
        }

        // Open an explicit repeatable-read reader BEFORE row 4 is updated & promoted (pre-reg snapshot).
        let pre_reg_reader = connect();
        pre_reg_reader
            .execute("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .unwrap_or_else(|_| {
                pre_reg_reader.execute("BEGIN").unwrap();
            });
        // Pin pre_reg_reader's snapshot at initial state (bal=400 for id=4).
        let pre_reg_init = pre_reg_reader
            .prepare("SELECT bal FROM acct WHERE id = 4")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(pre_reg_init[0][0].as_int(), Some(400));

        // Promote rows 1 (active), 2 (will quiesce), and 4 (post pre_reg_reader) to escrow.
        promote_sql_row_to_escrow(&w1, &w2, "acct", "bal", 1, 5, 10);
        promote_sql_row_to_escrow(&w1, &w2, "acct", "bal", 2, 1, 50);
        promote_sql_row_to_escrow(&w1, &w2, "acct", "bal", 4, 2, 8);
        assert!(
            storage.escrow_direct_hits() >= 3,
            "is_postgres={is_postgres}: expected >= 3 escrow direct hits"
        );

        // Open a mid-snapshot reader BEFORE quiescing row 2 so `keep_quiesced == true`.
        let pre_quiesce_reader = connect();
        pre_quiesce_reader
            .execute("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .unwrap_or_else(|_| {
                pre_quiesce_reader.execute("BEGIN").unwrap();
            });
        let mid_pin = pre_quiesce_reader
            .prepare("SELECT bal FROM acct WHERE id = 2")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(mid_pin[0][0].as_int(), Some(251));

        // Commit one more escrow delta on row 2 AFTER `pre_quiesce_reader` pinned (`251 -> 261`),
        // then quiesce row 2 via a general write (`tag = 'quiesced'`) while `pre_quiesce_reader`
        // keeps `lwm < effective_ts`, forcing `keep_quiesced == true`!
        w1.execute("UPDATE acct SET bal = bal + 10 WHERE id = 2")
            .unwrap();
        w1.execute("UPDATE acct SET tag = 'quiesced' WHERE id = 2")
            .unwrap();

        // 1. Autocommit AMAC batch (`in_burst` AND `batch_fast`) + single-key `in_burst` over
        //    mixed active (1 -> 115), quiesced (2 -> 261), non-escrowed (3 -> 300),
        //    active (4 -> 410), absent (999).
        let reader = connect();
        let keys = [1i64, 2, 3, 4, 999];
        let expected: [Option<i64>; 5] = [Some(115), Some(261), Some(300), Some(410), None];
        let mut stmt = reader
            .prepare("SELECT bal FROM acct WHERE id = ?1")
            .unwrap();

        // 1a. `try_stream_point_batch_fast` (autocommit)
        let mut got = [None; 5];
        let served = stmt
            .try_stream_point_batch_fast(&keys, |k_idx, _c_idx, val| {
                got[k_idx] = val.as_int();
                Ok(())
            })
            .unwrap();
        assert_eq!(
            served,
            Some(4),
            "is_postgres={is_postgres}: batch_fast must serve escrowed table directly, not fall back"
        );
        assert_eq!(
            got, expected,
            "is_postgres={is_postgres}: batch_fast parity"
        );

        // 1b. `try_stream_point_batch_fast_in_burst` + `try_stream_point_fast_in_burst`
        let burst = reader.begin_read_burst().unwrap().expect("burst");
        let mut got_burst = [None; 5];
        let served_burst = stmt
            .try_stream_point_batch_fast_in_burst(&burst, &keys, |k_idx, _c_idx, val| {
                got_burst[k_idx] = val.as_int();
                Ok(())
            })
            .unwrap();
        assert_eq!(
            served_burst,
            Some(4),
            "is_postgres={is_postgres}: batch_in_burst must serve escrowed table directly"
        );
        assert_eq!(
            got_burst, expected,
            "is_postgres={is_postgres}: batch_in_burst parity"
        );
        for (idx, &k) in keys.iter().enumerate() {
            stmt.reset().unwrap();
            stmt.bind_at(p(1), Value::from_i64(k)).unwrap();
            let mut single_val = None;
            let hit = stmt
                .try_stream_point_fast_in_burst(&burst, |_c, v| {
                    single_val = v.as_int();
                    Ok(())
                })
                .unwrap();
            assert_eq!(
                hit,
                Some(expected[idx].is_some()),
                "is_postgres={is_postgres}: point_in_burst must serve key={k}"
            );
            assert_eq!(single_val, expected[idx]);
        }
        burst.finish().unwrap();

        // 1c. Compare against VDBE `step()` (forced via non-direct query with `+ 0`).
        let mut vdbe_stmt = reader
            .prepare("SELECT bal + 0 FROM acct WHERE id = ?1")
            .unwrap();
        for (idx, &k) in keys.iter().enumerate() {
            vdbe_stmt.reset().unwrap();
            vdbe_stmt.bind_at(p(1), Value::from_i64(k)).unwrap();
            let rows = vdbe_stmt.run_collect_rows().unwrap();
            let vdbe_val = rows.first().and_then(|r| r[0].as_int());
            assert_eq!(
                got[idx], vdbe_val,
                "is_postgres={is_postgres}: VDBE match k={k}"
            );
        }

        // 2. `in_txn` AMAC batch on `pre_reg_reader` (pre-reg snapshot: sees 100, 200, 300, 400).
        {
            let mut s = pre_reg_reader
                .prepare("SELECT bal FROM acct WHERE id = ?1")
                .unwrap();
            let mut got_pre = [None; 5];
            let served_pre = s
                .try_stream_point_batch_fast(&keys, |k_idx, _c_idx, val| {
                    got_pre[k_idx] = val.as_int();
                    Ok(())
                })
                .unwrap();
            assert_eq!(
                served_pre,
                Some(4),
                "is_postgres={is_postgres}: pre_reg in_txn batch_fast must serve directly"
            );
            assert_eq!(
                got_pre,
                [Some(100), Some(200), Some(300), Some(400), None],
                "is_postgres={is_postgres}: pre_reg snapshot must ignore post-snap escrow regs"
            );
        }
        pre_reg_reader.execute("COMMIT").unwrap();

        // 3. `in_txn` AMAC batch on `pre_quiesce_reader` (sees quiesced row 2 at pre-quiesce 251!).
        {
            let mut s = pre_quiesce_reader
                .prepare("SELECT bal FROM acct WHERE id = ?1")
                .unwrap();
            let mut got_mid = [None; 5];
            let served_mid = s
                .try_stream_point_batch_fast(&keys, |k_idx, _c_idx, val| {
                    got_mid[k_idx] = val.as_int();
                    Ok(())
                })
                .unwrap();
            assert_eq!(
                served_mid,
                Some(4),
                "is_postgres={is_postgres}: pre_quiesce in_txn batch_fast must serve directly"
            );
            assert_eq!(
                got_mid,
                [Some(115), Some(251), Some(300), Some(410), None],
                "is_postgres={is_postgres}: pre_quiesce snapshot must read quiesced history 251"
            );
        }
        pre_quiesce_reader.execute("COMMIT").unwrap();

        // 4. `in_txn` own uncommitted escrow deltas + INT4/INT8 overflow (`22003` vs `IntegerOverflow`).
        //    Promote row 5 `bal` (INT8) and (on PG) row 6 `small_bal` (INT4).
        promote_sql_row_to_escrow(&w1, &w2, "acct", "bal", 5, 0, 0);
        if is_postgres {
            promote_sql_row_to_escrow(&w1, &w2, "acct", "small_bal", 6, 0, 0);
        }
        // 4a. Own uncommitted delta visible in `in_txn` batch_fast.
        let own_txn = connect();
        own_txn.execute("BEGIN").unwrap();
        own_txn
            .execute("UPDATE acct SET bal = bal + 7 WHERE id = 1")
            .unwrap();
        {
            let mut s = own_txn
                .prepare("SELECT bal FROM acct WHERE id = ?1")
                .unwrap();
            let mut got_own = [None; 2];
            let served_own = s
                .try_stream_point_batch_fast(&[1, 3], |k_idx, _c_idx, val| {
                    got_own[k_idx] = val.as_int();
                    Ok(())
                })
                .unwrap();
            assert_eq!(served_own, Some(2));
            assert_eq!(
                got_own,
                [Some(122), Some(300)],
                "is_postgres={is_postgres}: in_txn batch must include own uncommitted escrow delta"
            );
        }
        own_txn.execute("ROLLBACK").unwrap();

        // 4b. INT8 read overflow (and INT4 read overflow on Postgres):
        //     `ovf_reader` pins snap while row 5 has bal=6e18 (and small_bal=2e9);
        //     `w1` commits -6e18 (and -2e9) freeing headroom;
        //     `ovf_reader` reserves +4e18 (and +1e9) and reads via AMAC batch_fast!
        let ovf_reader = connect();
        ovf_reader
            .execute("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .unwrap_or_else(|_| {
                ovf_reader.execute("BEGIN").unwrap();
            });
        let pin5 = ovf_reader
            .prepare("SELECT bal FROM acct WHERE id = 5")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(pin5[0][0].as_int(), Some(6_000_000_000_000_000_000));
        w1.execute("UPDATE acct SET bal = bal + -6000000000000000000 WHERE id = 5")
            .unwrap();
        ovf_reader
            .execute("UPDATE acct SET bal = bal + 4000000000000000000 WHERE id = 5")
            .unwrap();
        {
            let mut s = ovf_reader
                .prepare("SELECT bal FROM acct WHERE id = ?1")
                .unwrap();
            let err = s.try_stream_point_batch_fast(&[3, 5], |_, _, _| Ok(()));
            if is_postgres {
                assert!(
                    matches!(
                        err,
                        Err(LimboError::Postgres {
                            sqlstate: "22003",
                            ..
                        })
                    ),
                    "Postgres INT8 batch escrow overflow must return SQLSTATE 22003; got {err:?}"
                );
            } else {
                assert!(
                    matches!(err, Err(LimboError::IntegerOverflow)),
                    "SQLite INT8 batch escrow overflow must return IntegerOverflow; got {err:?}"
                );
            }
        }
        ovf_reader.execute("ROLLBACK").unwrap();

        if is_postgres {
            let ovf4 = connect();
            ovf4.execute("BEGIN").unwrap();
            let pin4 = ovf4
                .prepare("SELECT small_bal FROM acct WHERE id = 6")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(pin4[0][0].as_int(), Some(2_000_000_000));
            w1.execute("UPDATE acct SET small_bal = small_bal + -2000000000 WHERE id = 6")
                .unwrap();
            ovf4.execute("UPDATE acct SET small_bal = small_bal + 1000000000 WHERE id = 6")
                .unwrap();
            let mut s4 = ovf4
                .prepare("SELECT small_bal FROM acct WHERE id = ?1")
                .unwrap();
            let err4 = s4.try_stream_point_batch_fast(&[3, 6], |_, _, _| Ok(()));
            assert!(
                matches!(
                    err4,
                    Err(LimboError::Postgres {
                        sqlstate: "22003",
                        ..
                    })
                ),
                "Postgres INT4 batch escrow overflow must return SQLSTATE 22003; got {err4:?}"
            );
            ovf4.execute("ROLLBACK").unwrap();
        }

        // 5. `dropped_at`: open pre-drop `ReadBurstGuard` (pinned before DDL changed schema_cookie)
        //    and a pre-drop `in_txn` snapshot, DROP TABLE on `w1`, verify pre-drop burst AMAC batch
        //    directly reads the retired `EscrowReadTree` (`snap.start < dropped_at`) while post-DDL
        //    `in_txn` falls back cleanly on schema_cookie mismatch.
        let drop_burst_reader = connect();
        let mut drop_burst_stmt = drop_burst_reader
            .prepare("SELECT bal FROM acct WHERE id = ?1")
            .unwrap();
        let drop_burst = drop_burst_reader
            .begin_read_burst()
            .unwrap()
            .expect("pre-drop burst");

        w1.execute("DROP TABLE acct").unwrap();

        let mut got_drop_burst = [None; 3];
        assert_eq!(
            drop_burst_stmt
                .try_stream_point_batch_fast_in_burst(&drop_burst, &[1, 2, 3], |k_idx, _, v| {
                    got_drop_burst[k_idx] = v.as_int();
                    Ok(())
                })
                .unwrap(),
            Some(3),
            "is_postgres={is_postgres}: pre-drop burst batch must read retired escrow rows"
        );
        assert_eq!(got_drop_burst, [Some(115), Some(261), Some(300)]);
        // Single-key `in_burst` on the dropped table must also see exact pre-drop escrowed rows.
        drop_burst_stmt.reset().unwrap();
        drop_burst_stmt.bind_at(p(1), Value::from_i64(1)).unwrap();
        let mut single_drop_val = None;
        assert_eq!(
            drop_burst_stmt
                .try_stream_point_fast_in_burst(&drop_burst, |_, v| {
                    single_drop_val = v.as_int();
                    Ok(())
                })
                .unwrap(),
            Some(true)
        );
        assert_eq!(single_drop_val, Some(115));
        drop_burst.finish().unwrap();

        // After drop, a new autocommit batch on the stale statement must decline cleanly (`None`).
        assert_eq!(
            drop_burst_stmt
                .try_stream_point_batch_fast(&[1, 2, 3], |_, _, _| Ok(()))
                .unwrap(),
            None
        );
    }
}

/// W50-1 red-first (`CLAUDE.md §2`, `data-structures-first`): point reads of non-escrowed rows in
/// an escrowed table must perform exact `0` heap allocations (and steady-state reads of escrowed
/// rows must reuse `FastRowidCache` scratch with `0` heap allocations after warmup).
#[test]
fn w50_1_zero_heap_allocations_on_non_escrowed_row_in_escrowed_table() {
    use amphora_engine::{
        ConnectOpts, Database as SqlDatabase, DatabaseOpts, MemoryIO, OpenOptions, SqliteDialect,
        SyncMode,
    };

    let io: Arc<dyn amphora_engine::IO> = Arc::new(MemoryIO::new());
    let opts = OpenOptions::new(Arc::new(SqliteDialect))
        .db_opts(DatabaseOpts::new().with_without_rowid(true));
    let db = SqlDatabase::open(io, ":memory:", opts).unwrap();
    let connect = || {
        let c = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        c.set_sync_mode(SyncMode::Full);
        c
    };
    let setup = connect();
    setup
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL, pad TEXT NOT NULL)")
        .unwrap();
    setup.execute("BEGIN").unwrap();
    for id in 1..=64i64 {
        setup
            .execute(format!(
                "INSERT INTO t VALUES ({id}, {}, 'payload-{id:04}')",
                id * 10
            ))
            .unwrap();
    }
    setup.execute("COMMIT").unwrap();
    let w1 = connect();
    let w2 = connect();
    promote_sql_row_to_escrow(&w1, &w2, "t", "bal", 1, 5, 15);
    assert!(setup.versioned_storage().unwrap().escrow_direct_hits() >= 1);

    let reader = connect();
    let mut stmt = reader.prepare("SELECT bal FROM t WHERE id = ?1").unwrap();
    let p1 = std::num::NonZeroUsize::new(1).unwrap();

    // Warm up FastRowidCache, descender, and leased snapshot slot on a non-escrowed row.
    stmt.bind_at(p1, Value::from_i64(50)).unwrap();
    let mut warm_val = None;
    assert_eq!(
        stmt.try_stream_point_fast(|_, v| {
            warm_val = v.as_int();
            Ok(())
        })
        .unwrap(),
        Some(true)
    );
    assert_eq!(warm_val, Some(500));

    // Measure non-escrowed rows 50..60 on an escrowed table: MUST be exact 0 heap allocations!
    let mut observed_sum = 0i64;
    let allocs_non_escrowed = allocations_in(|| {
        for id in 50..60i64 {
            stmt.reset().unwrap();
            stmt.bind_at(p1, Value::from_i64(id)).unwrap();
            let hit = stmt
                .try_stream_point_fast(|_, v| {
                    observed_sum += v.as_int().unwrap();
                    Ok(())
                })
                .unwrap();
            assert_eq!(hit, Some(true));
        }
    });
    assert_eq!(observed_sum, (50..60i64).map(|id| id * 10).sum::<i64>());
    assert_eq!(
        allocs_non_escrowed, 0,
        "point reads of non-escrowed rows in an escrowed table must make 0 heap allocations; got {allocs_non_escrowed}"
    );

    // Warm up once on escrowed row 1 (grows FastRowidCache::escrow_row_buf once), then assert 0
    // steady-state heap allocations on subsequent escrowed point reads AND burst reads!
    stmt.reset().unwrap();
    stmt.bind_at(p1, Value::from_i64(1)).unwrap();
    let mut esc_val = None;
    assert_eq!(
        stmt.try_stream_point_fast(|_, v| {
            esc_val = v.as_int();
            Ok(())
        })
        .unwrap(),
        Some(true)
    );
    assert_eq!(esc_val, Some(30));

    let allocs_escrowed_warm = allocations_in(|| {
        for _ in 0..16 {
            stmt.reset().unwrap();
            stmt.bind_at(p1, Value::from_i64(1)).unwrap();
            let mut v_got = None;
            let hit = stmt
                .try_stream_point_fast(|_, v| {
                    v_got = v.as_int();
                    Ok(())
                })
                .unwrap();
            assert_eq!(hit, Some(true));
            assert_eq!(v_got, Some(30));
        }
    });
    assert_eq!(
        allocs_escrowed_warm, 0,
        "warm point reads of escrowed row must reuse FastRowidCache scratch with 0 heap allocations; got {allocs_escrowed_warm}"
    );

    // Burst AMAC batch over mixed non-escrowed + escrowed rows: warm once, then 0 allocations!
    let mix_keys = [1i64, 10, 20, 30, 40, 50, 60];
    let burst = reader.begin_read_burst().unwrap().expect("burst");
    assert_eq!(
        stmt.try_stream_point_batch_fast_in_burst(&burst, &mix_keys, |_, _, _| Ok(()))
            .unwrap(),
        Some(7)
    );
    let allocs_burst_batch = allocations_in(|| {
        let mut sum = 0i64;
        let served = stmt
            .try_stream_point_batch_fast_in_burst(&burst, &mix_keys, |_, _, v| {
                sum += v.as_int().unwrap();
                Ok(())
            })
            .unwrap();
        assert_eq!(served, Some(7));
        assert_eq!(sum, 30 + 100 + 200 + 300 + 400 + 500 + 600);
    });
    burst.finish().unwrap();
    assert_eq!(
        allocs_burst_batch, 0,
        "warm AMAC burst batch over escrowed table must make 0 heap allocations; got {allocs_burst_batch}"
    );
}

/// W50-1 red-first (`no-shared-writes`, `CLAUDE.md §2`): concurrency stress test racing
/// `quiesce_escrow_row` (with `keep_quiesced == true`), `register_escrow_column`,
/// `forget_escrow_history` (`collect`), `retire_escrow_tree` / `forget_dropped_escrow`, and
/// multi-thread AMAC readers — verifying zero stale reads across active->quiesced transitions and
/// exact `0` leaked budget bytes on drop and tight-budget refusal.
#[test]
fn w50_1_concurrency_stress_escrow_transitions_zero_stale_and_zero_leak() {
    use amphora_engine::storage::versioned::memory::reclaim_idle_credits;
    use amphora_engine::{
        ConnectOpts, Database as SqlDatabase, DatabaseOpts, MemoryIO, OpenOptions, SqliteDialect,
        SyncMode,
    };

    // Part A: Multi-thread SQL AMAC readers racing register -> escrow_add -> quiesce (keep_quiesced
    // == true) -> re-register -> collect + concurrent DROP TABLE on ephemeral escrowed tables.
    let io: Arc<dyn amphora_engine::IO> = Arc::new(MemoryIO::new());
    let opts = OpenOptions::new(Arc::new(SqliteDialect))
        .db_opts(DatabaseOpts::new().with_without_rowid(true));
    let db = SqlDatabase::open(io, ":memory:", opts).unwrap();
    let connect = |db: &Arc<SqlDatabase>| {
        let c = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        c.set_sync_mode(SyncMode::Off);
        c
    };

    let setup = connect(&db);
    setup
        .execute(
            "CREATE TABLE hot (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL, seq INTEGER NOT NULL)",
        )
        .unwrap();
    setup
        .execute("INSERT INTO hot VALUES (1, 1000, 0), (2, 1000, 0), (3, 1000, 0), (4, 1000, 0)")
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let reader_iters = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let done_cycles = Arc::new(std::sync::atomic::AtomicUsize::new(0));

    std::thread::scope(|scope| {
        // 4 AMAC reader threads checking monotonicity & exact non-stale balance across transitions.
        for _ in 0..4 {
            let db = Arc::clone(&db);
            let stop = Arc::clone(&stop);
            let reader_iters = Arc::clone(&reader_iters);
            scope.spawn(move || {
                let conn = connect(&db);
                let mut stmt = conn.prepare("SELECT bal FROM hot WHERE id = ?1").unwrap();
                let mut prev = [1000i64; 4];
                while !stop.load(Ordering::Acquire) {
                    // Alternate between `batch_fast` and `batch_fast_in_burst`.
                    let iter = reader_iters.fetch_add(1, Ordering::Relaxed);
                    let mut vals = [0i64; 4];
                    let served = if iter.is_multiple_of(2) {
                        stmt.try_stream_point_batch_fast(&[1, 2, 3, 4], |k_idx, _, v| {
                            vals[k_idx] = v.as_int().unwrap();
                            Ok(())
                        })
                        .unwrap()
                    } else if let Some(burst) = conn.begin_read_burst().unwrap() {
                        let res = stmt
                            .try_stream_point_batch_fast_in_burst(
                                &burst,
                                &[1, 2, 3, 4],
                                |k_idx, _, v| {
                                    vals[k_idx] = v.as_int().unwrap();
                                    Ok(())
                                },
                            )
                            .unwrap();
                        burst.finish().unwrap();
                        res
                    } else {
                        continue;
                    };
                    assert_eq!(
                        served,
                        Some(4),
                        "AMAC batch must serve escrowed table directly under concurrent transitions"
                    );
                    for i in 0..4 {
                        assert!(
                            vals[i] >= prev[i],
                            "stale read detected on id={}: saw {} after already seeing {}",
                            i + 1,
                            vals[i],
                            prev[i]
                        );
                        prev[i] = vals[i];
                    }
                }
            });
        }

        // 1 pinned-snapshot reader that keeps `lwm < effective_ts` across quiesces (forcing
        // `keep_quiesced == true`), verifying its frozen snapshot value NEVER changes mid-quiesce!
        {
            let db = Arc::clone(&db);
            let stop = Arc::clone(&stop);
            scope.spawn(move || {
                let conn = connect(&db);
                while !stop.load(Ordering::Acquire) {
                    conn.execute("BEGIN").unwrap();
                    let mut stmt = conn.prepare("SELECT bal FROM hot WHERE id = ?1").unwrap();
                    let mut snap_vals = [0i64; 4];
                    let served = stmt
                        .try_stream_point_batch_fast(&[1, 2, 3, 4], |k_idx, _, v| {
                            snap_vals[k_idx] = v.as_int().unwrap();
                            Ok(())
                        })
                        .unwrap();
                    assert_eq!(served, Some(4));
                    for _ in 0..8 {
                        let mut recheck = [0i64; 4];
                        let s2 = stmt
                            .try_stream_point_batch_fast(&[1, 2, 3, 4], |k_idx, _, v| {
                                recheck[k_idx] = v.as_int().unwrap();
                                Ok(())
                            })
                            .unwrap();
                        assert_eq!(s2, Some(4));
                        assert_eq!(
                            recheck, snap_vals,
                            "frozen snapshot observed stale/drifting value across active->quiesced transition"
                        );
                        std::thread::yield_now();
                    }
                    conn.execute("COMMIT").unwrap();
                }
            });
        }

        // 1 writer/lifecycle thread cycling promote -> escrow_add -> quiesce -> re-promote ->
        // ephemeral table create/promote/drop.
        {
            let db = Arc::clone(&db);
            let stop = Arc::clone(&stop);
            let done_cycles = Arc::clone(&done_cycles);
            scope.spawn(move || {
                let w1 = connect(&db);
                let w2 = connect(&db);
                for cycle in 0..16i64 {
                    let target_id = (cycle % 4) + 1;
                    promote_sql_row_to_escrow(&w1, &w2, "hot", "bal", target_id, 1, 1);
                    for _ in 0..4 {
                        let _ = w1.execute(format!(
                            "UPDATE hot SET bal = bal + 1 WHERE id = {target_id}"
                        ));
                    }
                    // General write forces `quiesce_escrow_row` (often with `keep_quiesced == true`).
                    loop {
                        match w1.execute(format!(
                            "UPDATE hot SET seq = {} WHERE id = {target_id}",
                            cycle + 1
                        )) {
                            Ok(_) => break,
                            Err(LimboError::WriteWriteConflict) => std::thread::yield_now(),
                            Err(e) => panic!("unexpected quiesce error: {e:?}"),
                        }
                    }
                    done_cycles.fetch_add(1, Ordering::Release);
                }
                stop.store(true, Ordering::Release);
            });
        }
    });

    // Also exercise ephemeral `CREATE TABLE` -> escrow promote -> `DROP TABLE` (`retire_escrow_tree`
    // + `forget_dropped_escrow`) alongside active readers that re-prepare on DDL schema cookie bump.
    let w1 = connect(&db);
    let w2 = connect(&db);
    for cycle in 0..4i64 {
        let eph = format!("eph_{cycle}");
        w1.execute(format!(
            "CREATE TABLE {eph} (id INTEGER PRIMARY KEY, c INTEGER NOT NULL)"
        ))
        .unwrap();
        w1.execute(format!("INSERT INTO {eph} VALUES (1, 10)"))
            .unwrap();
        promote_sql_row_to_escrow(&w1, &w2, &eph, "c", 1, 1, 1);
        w1.execute(format!("DROP TABLE {eph}")).unwrap();
    }

    assert_eq!(done_cycles.load(Ordering::Acquire), 16);
    assert!(
        reader_iters.load(Ordering::Acquire) > 0,
        "AMAC stress readers must execute non-vacuously"
    );

    // Part B: Direct `Database` budget-accounting stress: verify exact 0 leaked bytes across
    // register -> escrow_add -> quiesce (keep_quiesced == true) -> forget_escrow_history ->
    // drop_tree (retire_escrow_tree) -> forget_dropped_escrow -> drop!
    let disk: Arc<dyn Disk> = Arc::new(Simulated::new(951, 1).unwrap());
    let vdb = Database::open(Arc::clone(&disk), 64, 3, cmp).unwrap();
    let mut d = Descender::new();
    let make_row = |k: i64, bal: i64| -> Vec<u8> {
        ImmutableRecord::from_values(&[Value::from_i64(k), Value::from_i64(bal)], 2)
            .unwrap()
            .get_payload()
            .to_vec()
    };
    let k1 = 1i64.to_be_bytes();
    let k2 = 2i64.to_be_bytes();
    let mut init = vdb.begin().unwrap();
    vdb.put(&mut d, &mut init, 1, &k1, &make_row(1, 100))
        .unwrap();
    vdb.put(&mut d, &mut init, 2, &k2, &make_row(2, 200))
        .unwrap();
    vdb.commit(init, &mut d, vdb.lane(), true).unwrap();
    vdb.v.enable_escrow(16).unwrap();
    vdb.v.collect(&mut d).unwrap();
    let baseline_held = vdb.v.budget_held();

    vdb.register_escrow_column(&mut d, 1, &k1, 1, IntDomain::Int8)
        .unwrap()
        .unwrap();
    vdb.register_escrow_column(&mut d, 2, &k2, 1, IntDomain::Int8)
        .unwrap()
        .unwrap();
    let mut t_add = vdb.begin().unwrap();
    vdb.v.escrow_add(&mut t_add, 1, &k1, 1, plain(10)).unwrap();
    vdb.v.escrow_add(&mut t_add, 2, &k2, 1, plain(20)).unwrap();
    vdb.commit(t_add, &mut d, vdb.lane(), true).unwrap();

    let mut hold_txn = vdb.begin().unwrap();
    let mut t_add2 = vdb.begin().unwrap();
    vdb.v.escrow_add(&mut t_add2, 1, &k1, 1, plain(5)).unwrap();
    vdb.commit(t_add2, &mut d, vdb.lane(), true).unwrap();

    // Quiesce tree 1 while `hold_txn` is open (`keep_quiesced == true`), verify exact pre-quiesce
    // read (110), then close `hold_txn` and collect (`forget_escrow_history`).
    assert!(vdb.quiesce_escrow_row(&mut d, 1, &k1).unwrap());
    assert_eq!(vdb.v.escrow_value(&mut hold_txn, 1, &k1, 1).unwrap(), 110);
    vdb.abort(hold_txn, &mut d).unwrap();
    vdb.v.collect(&mut d).unwrap();

    // Drop tree 2 and collect so `forget_dropped_escrow` removes it and refunds 100% of lookup bytes.
    vdb.drop_tree(&mut d, 2).unwrap();
    vdb.v.collect(&mut d).unwrap();
    assert!(!vdb.v.has_escrow());
    assert_eq!(
        vdb.v.budget_held(),
        baseline_held,
        "quiesce + forget_escrow_history + drop_tree + forget_dropped_escrow must return budget_held to exact baseline"
    );
    drop(vdb);
    reclaim_idle_credits();
}
