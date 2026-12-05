//! Statement handles kept per connection (docs/CONCURRENCY_DESIGN_PT2.md, Item 12.1, S12.1.1;
//! PT2 adaptation §6.3, H7): a binding's connection object owns its statements'
//! `LocalHandleTable` and reaches it through `&mut` from inside its connection's slot, so
//! preparing, stepping and finalizing on one connection shares no lock, free list or budget with
//! any other. Ids stay generation-checked: a finalized statement's id is refused `Closed` on every
//! later use, after its slot is issued again too.
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros
    )
)]

use std::num::{NonZeroU32, NonZeroU64};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use amphora_ffi::handles::{
    Db, HandleBudget, HandleTable, LocalHandleTable, Stmt, StmtHandle, TxnHandle,
};
use amphora_ffi::{FfiError, FfiErrorKind};

fn budget(max_handles: u32, idle_lease_ns: Option<u64>) -> HandleBudget {
    HandleBudget {
        max_handles: NonZeroU32::new(max_handles).unwrap(),
        idle_lease_ns: idle_lease_ns.map(|ns| NonZeroU64::new(ns).unwrap()),
    }
}

/// A prepared statement: the connection and sequence it was prepared for, and how often it
/// stepped. It counts itself live, so a leak or a double drop shows.
#[derive(Debug)]
struct Statement {
    owner: usize,
    seq: usize,
    steps: usize,
    live: Arc<AtomicUsize>,
}

impl Statement {
    fn new(owner: usize, seq: usize, live: &Arc<AtomicUsize>) -> Self {
        live.fetch_add(1, Ordering::SeqCst);
        Self {
            owner,
            seq,
            steps: 0,
            live: Arc::clone(live),
        }
    }
}

impl Drop for Statement {
    fn drop(&mut self) {
        self.live.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A binding's connection object: its statements are its own.
struct Connection {
    statements: LocalHandleTable<Stmt, Statement>,
}

fn assert_closed<T: std::fmt::Debug>(result: Result<T, FfiError>) {
    let error = result.expect_err("a finalized statement was accepted");
    assert_eq!(error.kind, FfiErrorKind::Closed, "{error}");
    assert_eq!(&error.sqlstate, b"08003");
}

/// Finalize a statement, step it, finalize it again, then prepare on the slot it left and use
/// the old id again. Expect every use of the old id refused `Closed` (generation-checked, never the
/// new statement), the new statement on the same slot at the next generation, and nothing leaked.
#[test]
fn s12_1_1_a_finalized_statement_is_refused_closed_after_its_slot_is_reissued() {
    let live = Arc::new(AtomicUsize::new(0));
    let mut statements = LocalHandleTable::<Stmt, Statement>::new(budget(4, None));
    let first = statements.insert(Statement::new(0, 1, &live), 0).unwrap();
    statements.get_mut(first, 1).unwrap().steps += 1;
    let finalized = statements.close(first).unwrap();
    assert_eq!((finalized.seq, finalized.steps), (1, 1));
    drop(finalized);
    assert_closed(statements.get_mut(first, 2));
    assert_closed(statements.close(first));

    let second = statements.insert(Statement::new(0, 2, &live), 3).unwrap();
    assert_eq!(
        second.id().slot(),
        first.id().slot(),
        "the slot is issued again"
    );
    assert_eq!(second.id().generation(), first.id().generation() + 1);
    assert_ne!(second, first);
    assert_closed(statements.get_mut(first, 4));
    assert_closed(statements.close(first));
    assert_eq!(statements.get_mut(second, 5).unwrap().seq, 2);
    drop(statements.close(second).unwrap());
    assert_eq!(live.load(Ordering::SeqCst), 0);

    let txn = TxnHandle::try_from_raw(first.id().raw());
    assert_eq!(txn.unwrap_err().kind, FfiErrorKind::InvalidInput);
    let stmt = StmtHandle::try_from_raw(first.id().raw()).unwrap();
    assert_closed(statements.get_mut(stmt, 6));
}

/// Two connections, each allowed two statements. Fill the first. Expect its third prepare refused
/// `MemoryBudget` with the statement dropped, the second connection's two prepares accepted, and
/// after one finalize the first prepares again: no connection's statements count against another.
#[test]
fn s12_1_1_each_connection_charges_its_statements_to_its_own_budget() {
    let live = Arc::new(AtomicUsize::new(0));
    let connections = HandleTable::<Db, Connection>::new(budget(2, None));
    let open = || Connection {
        statements: LocalHandleTable::new(budget(2, None)),
    };
    let (a, b) = (
        connections.insert(open(), 0).unwrap(),
        connections.insert(open(), 0).unwrap(),
    );
    let held = connections
        .with(a, 1, |conn| {
            let held = [
                conn.statements
                    .insert(Statement::new(0, 0, &live), 1)
                    .unwrap(),
                conn.statements
                    .insert(Statement::new(0, 1, &live), 1)
                    .unwrap(),
            ];
            let full = conn.statements.insert(Statement::new(0, 2, &live), 1);
            assert_eq!(full.unwrap_err().kind, FfiErrorKind::MemoryBudget);
            held
        })
        .unwrap();
    assert_eq!(
        live.load(Ordering::SeqCst),
        2,
        "the refused statement was dropped"
    );
    connections
        .with(b, 2, |conn| {
            for seq in 0..2 {
                conn.statements
                    .insert(Statement::new(1, seq, &live), 2)
                    .unwrap();
            }
        })
        .unwrap();
    assert_eq!(live.load(Ordering::SeqCst), 4);
    connections
        .with(a, 3, |conn| {
            drop(conn.statements.close(held[0]).unwrap());
            let again = conn
                .statements
                .insert(Statement::new(0, 3, &live), 3)
                .unwrap();
            assert_eq!(conn.statements.get_mut(again, 3).unwrap().seq, 3);
        })
        .unwrap();

    drop(connections.close(a).unwrap());
    assert_eq!(
        live.load(Ordering::SeqCst),
        2,
        "a closed connection drops its statements"
    );
    let gone = connections.with(a, 4, |conn| conn.statements.get_mut(held[1], 4).is_ok());
    assert_eq!(gone.unwrap_err().kind, FfiErrorKind::Closed);
    drop(connections.close(b).unwrap());
    assert_eq!(live.load(Ordering::SeqCst), 0);
}

/// Statements unused for the idle lease are reclaimed, renewed ones kept; a table without a lease
/// reclaims nothing.
#[test]
fn s12_1_1_idle_statements_past_their_lease_are_reclaimed_and_refused_after() {
    let live = Arc::new(AtomicUsize::new(0));
    let mut leased = LocalHandleTable::<Stmt, Statement>::new(budget(4, Some(100)));
    let idle = leased.insert(Statement::new(0, 0, &live), 0).unwrap();
    let used = leased.insert(Statement::new(0, 1, &live), 0).unwrap();
    leased.get_mut(used, 90).unwrap();
    let mut reclaimed = Vec::new();
    assert_eq!(
        leased.reap_expired(150, |handle, statement| reclaimed
            .push((handle, statement.seq))),
        1
    );
    assert_eq!(reclaimed, [(idle, 0)]);
    assert_closed(leased.get_mut(idle, 151));
    assert_eq!(leased.get_mut(used, 151).unwrap().seq, 1);
    assert_eq!(live.load(Ordering::SeqCst), 1);

    let mut unleased = LocalHandleTable::<Stmt, Statement>::new(budget(1, None));
    unleased.insert(Statement::new(0, 2, &live), 0).unwrap();
    assert_eq!(
        unleased.reap_expired(u64::MAX, |_, _| panic!("no lease")),
        0
    );
}

/// S12.1.1 under contention: 16 threads, each on its own connection, prepare, step and finalize
/// 2,000 statements in a rolling window of 4, using each finalized id once more. Expect each
/// statement stepped exactly as often as its thread stepped it and never another connection's,
/// every finalized id refused `Closed`, no connection past its budget of 4, and nothing leaked.
#[test]
fn s12_1_1_threads_on_their_own_connections_prepare_step_and_finalize_independently() {
    const THREADS: usize = 16;
    const STATEMENTS: usize = 2_000;
    const WINDOW: usize = 4;
    let live = Arc::new(AtomicUsize::new(0));
    let connections =
        HandleTable::<Db, Connection>::new(budget(u32::try_from(THREADS).unwrap(), None));
    std::thread::scope(|scope| {
        for owner in 0..THREADS {
            let (connections, live) = (&connections, &live);
            scope.spawn(move || {
                let conn = connections
                    .insert(
                        Connection {
                            statements: LocalHandleTable::new(budget(
                                u32::try_from(WINDOW).unwrap(),
                                None,
                            )),
                        },
                        0,
                    )
                    .unwrap();
                let mut open: Vec<StmtHandle> = Vec::new();
                for seq in 0..STATEMENTS {
                    let now = u64::try_from(seq).unwrap();
                    connections
                        .with(conn, now, |c| {
                            if open.len() == WINDOW {
                                let oldest = open.remove(0);
                                let done = c.statements.close(oldest).unwrap();
                                assert_eq!((done.owner, done.steps), (owner, done.seq % 3 + 1));
                                assert_closed(c.statements.get_mut(oldest, now));
                            }
                            let statement = Statement::new(owner, seq, live);
                            let handle = c.statements.insert(statement, now).unwrap();
                            for _ in 0..seq % 3 + 1 {
                                let stepped = c.statements.get_mut(handle, now).unwrap();
                                assert_eq!((stepped.owner, stepped.seq), (owner, seq));
                                stepped.steps += 1;
                            }
                            open.push(handle);
                        })
                        .unwrap();
                }
                let leftover = connections.close(conn).unwrap();
                drop(leftover);
                assert_closed(connections.with(conn, 0, |_| ()));
            });
        }
    });
    assert_eq!(
        live.load(Ordering::SeqCst),
        0,
        "every statement was dropped once"
    );
}
