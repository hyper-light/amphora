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
    disk::Simulated,
    durable::Database,
    escrow_bamboo::{
        classify_escrow_update, EscrowDelta, EscrowSlot, EscrowTable, Guard, IntDomain,
    },
};
use amphora_engine::LimboError;
use amphora_engine_parser::ast::{Cmd, Expr, Stmt};
use amphora_engine_parser::parser::Parser;
use std::num::NonZeroU32;
use std::sync::Arc;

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
            max_bound: None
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
                max_bound: None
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

/// `AC-NS.2.1`: bounds no value meets (`WHERE b >= 10 AND b <= 5`, or a `CHECK` against a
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
            "UPDATE t SET b = b + 0 WHERE id = 1 AND b >= 10 AND b <= 5",
            None
        ),
        None
    );
    assert_eq!(
        classify(
            "UPDATE t SET b = b + 0 WHERE id = 1 AND b >= 10",
            Some("UPDATE t SET b = 0 WHERE b <= 5")
        ),
        None
    );
    assert_eq!(
        classify(
            "UPDATE t SET b = b + 0 WHERE id = 1 AND b >= 5 AND b <= 5",
            None
        ),
        Some(EscrowDelta {
            delta: 0,
            min_bound: Some(5),
            max_bound: Some(5)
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
            max_bound: Some(100)
        })
    );
    assert_eq!(
        classify("UPDATE t SET b = b - 5 WHERE id = 1 AND b >= 5", None),
        Some(EscrowDelta {
            delta: -5,
            min_bound: Some(0),
            max_bound: None
        })
    );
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
