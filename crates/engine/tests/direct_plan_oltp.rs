//! Lane W3-2 (`AC-NS.2.1`, `T-NS.2.6`, `docs/design/engine.md §16.8`):
//! Unified planner-IR `DirectPlan` (0-VDBE OLTP point reads/writes) + automatic zero-knob
//! contention-triggered transactional escrow across both SQLite 3.54.1 and PostgreSQL 19.0.
//!
//! Covers:
//! 1. 32-thread `tpcb` workload against 1 hot branch + 10 tellers across both `SqliteDialect`
//!    (rowid PKs) and `PostgresDialect` (`UniqueIntBe8` PKs + PG-lowered `pg_proc_177`), proving:
//!    - exact conservation (`SUM(bbalance) == SUM(tbalance) == SUM(abalance) == SUM(delta)`),
//!    - zero lost updates (`COUNT(*) FROM pgbench_history == committed_txns`),
//!    - 0 VDBE instructions (`insn_executed` delta == 0) on all 5 statements,
//!    - non-vacuous automatic escrow hits (`storage.escrow_direct_hits() > 0`) with zero knobs,
//!    - exact crash/reopen durability from disk.
//! 2. Differential VDBE oracle (`ForceVdbeGuard`) parity for `CommutativeDeltaUpdate`,
//!    `PointUpdate`, `PointDelete`, `PointInsert`, and `PointSelect` across:
//!    - missing rows (`changes == 0`),
//!    - `NULL` values and `NOT NULL` (`23502` / `Constraint`),
//!    - duplicate primary keys (`23505` / `UNIQUE constraint failed`) on both `Rowid` and `UniqueIntBe8`,
//!    - `INT4` / `INT8` overflow (`22003` on PG; SQLite float promotion fallback),
//!    - `CHECK` constraints (`23514` / `CHECK constraint failed`) and directional `WHERE` guards
//!      (`changes == 0`) on both cold rows and promoted escrowed rows,
//!    - triggers, foreign keys, secondary/partial/expression indexes (clean VDBE fallback),
//!    - `SAVEPOINT` / `ROLLBACK TO` / `ROLLBACK`,
//!    - `ReadCommitted`, `RepeatableRead`/`Snapshot`, and `Serializable` (SSI write skew),
//!    - `SyncMode::Deferred` (`last_versioned_commit_ts` / `last_dependency_ts`),
//!    - `last_insert_rowid()`, `changes()`, `total_changes()`,
//!    - `COLUMNAR` table visibility after 0-VDBE direct writes.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};

use amphora_engine::storage::versioned::switch::Level;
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

impl Dialect {
    fn open_at(self, path: &std::path::Path) -> (Arc<Database>, Arc<Connection>) {
        let io = Arc::new(PlatformIO::new().unwrap());
        let opts = match self {
            Dialect::Sqlite => OpenOptions::new(Arc::new(SqliteDialect))
                .db_opts(DatabaseOpts::new().with_without_rowid(true)),
            Dialect::Postgres => OpenOptions::new(Arc::new(PostgresDialect::new())),
        };
        let db = Database::open(io, path.to_str().unwrap(), opts).unwrap();
        let conn = connect(&db);
        (db, conn)
    }

    fn open(self, dir: &tempfile::TempDir) -> (Arc<Database>, Arc<Connection>) {
        let path = dir.path().join("direct_plan.db");
        self.open_at(&path)
    }

    fn param(self, n: usize) -> String {
        match self {
            Dialect::Sqlite => format!("?{n}"),
            Dialect::Postgres => format!("${n}"),
        }
    }
}

fn connect(db: &Arc<Database>) -> Arc<Connection> {
    db.connect(ConnectOpts::new().with_versioned_storage())
        .unwrap()
}

/// Forces every statement executed on `conn` onto the standard VDBE by installing a no-op
/// progress handler (`no-bolt-ons`: uses an existing public Connection API).
struct ForceVdbeGuard<'a>(&'a Arc<Connection>);

impl<'a> ForceVdbeGuard<'a> {
    fn new(conn: &'a Arc<Connection>) -> Self {
        conn.set_progress_handler(100_000, Some(Box::new(|| false)));
        Self(conn)
    }
}

impl Drop for ForceVdbeGuard<'_> {
    fn drop(&mut self) {
        self.0.set_progress_handler(0, None);
    }
}

fn p(idx: usize) -> NonZeroUsize {
    NonZeroUsize::new(idx).unwrap()
}

/// Drives a prepared DML statement to `Done`, returning `(insn_delta, Result<()>)`.
fn run_dml(stmt: &mut Statement) -> (u64, Result<(), LimboError>) {
    let before = stmt.metrics().insn_executed;
    loop {
        match stmt.step() {
            Ok(StepResult::Done) => {
                let delta = stmt.metrics().insn_executed.saturating_sub(before);
                return (delta, Ok(()));
            }
            Ok(StepResult::Row) => {}
            Ok(StepResult::IO) | Ok(StepResult::Yield) | Ok(StepResult::Sleep { .. }) => {
                if let Err(e) = stmt._io().step() {
                    let delta = stmt.metrics().insn_executed.saturating_sub(before);
                    return (delta, Err(e));
                }
            }
            Ok(StepResult::Interrupt) => {
                let delta = stmt.metrics().insn_executed.saturating_sub(before);
                return (delta, Err(LimboError::Interrupt));
            }
            Ok(StepResult::Busy) => {
                let delta = stmt.metrics().insn_executed.saturating_sub(before);
                return (delta, Err(LimboError::Busy));
            }
            Err(err) => {
                let delta = stmt.metrics().insn_executed.saturating_sub(before);
                return (delta, Err(err));
            }
        }
    }
}

fn query_i64(conn: &Arc<Connection>, sql: &str) -> i64 {
    let mut stmt = conn.prepare(sql).unwrap();
    let rows = stmt.run_collect_rows().unwrap();
    assert_eq!(rows.len(), 1, "expected 1 row from `{sql}`, got {rows:?}");
    rows[0][0]
        .as_int()
        .unwrap_or_else(|| panic!("expected int from `{sql}`, got {:?}", rows[0][0]))
}

fn query_all_debug(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<String>> {
    let mut stmt = conn.prepare(sql).unwrap();
    stmt.run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|row| row.iter().map(|v| format!("{v:?}")).collect())
        .collect()
}

fn error_tag(err: &LimboError) -> String {
    match err {
        LimboError::Postgres { sqlstate, .. } => format!("PG:{sqlstate}"),
        LimboError::Constraint(msg) if msg.contains("NOT NULL") => "SQLITE:NOT_NULL".into(),
        LimboError::Constraint(msg) if msg.contains("UNIQUE") => "SQLITE:UNIQUE".into(),
        LimboError::Constraint(msg) if msg.contains("CHECK") => "SQLITE:CHECK".into(),
        LimboError::Constraint(msg) if msg.contains("FOREIGN KEY") => "SQLITE:FK".into(),
        LimboError::Constraint(_) => "SQLITE:CONSTRAINT".into(),
        LimboError::IntegerOverflow => "OVERFLOW".into(),
        LimboError::SerializationFailure => "SSI".into(),
        LimboError::WriteWriteConflict => "WWC".into(),
        LimboError::RowTaken(_) => "ROW_TAKEN".into(),
        other => format!("OTHER:{other}"),
    }
}

/// Seeds the database schema cookie cache on `conn` via one VDBE read of `sqlite_schema`
/// (never scanning user `COLUMNAR` tables) so subsequent `DirectPlan` runs execute with 0 VDBE
/// instructions immediately.
fn warm_cookie(conn: &Arc<Connection>, _table: &str) {
    let mut s = conn.prepare("SELECT COUNT(*) FROM sqlite_schema").unwrap();
    let _ = s.run_collect_rows().unwrap();
}

/// W3-2 (`AC-NS.2.1`, `T-NS.2.6`): 32-thread `tpcb` against 1 hot branch + 10 tellers in BOTH
/// SQLite 3.54.1 (rowid PKs) and PostgreSQL 19.0 (`UniqueIntBe8` PKs + PG-lowered `pg_proc_177`).
/// Verifies:
/// 1. Exact conservation (`SUM(bbalance) == SUM(tbalance) == SUM(abalance) == SUM(delta)`).
/// 2. Zero lost updates (`COUNT(*) FROM pgbench_history == committed_txns`).
/// 3. Zero VDBE instructions (`insn_executed == 0`) on ALL 5 statements.
/// 4. Non-vacuous automatic zero-knob escrow activation (`escrow_direct_hits() > 0`).
/// 5. Exact crash/reopen durability after closing and reopening from disk.
#[test]
fn tpcb_32_threads_hot_branch_0_vdbe_auto_escrow_conservation_and_reopen_durability() {
    const THREADS: usize = 32;
    const TXNS_PER_THREAD: usize = 20;
    const ACCOUNTS: i64 = 1000;
    const TELLERS: i64 = 10;

    for dialect in DIALECTS {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(format!("tpcb_{dialect:?}.db"));
        let expected_sum: i64;
        let expected_txns: i64;

        {
            let (db, setup) = dialect.open_at(&path);
            let int_pk = match dialect {
                Dialect::Sqlite => "INTEGER PRIMARY KEY",
                Dialect::Postgres => "INT PRIMARY KEY",
            };
            setup
                .execute(format!(
                    "CREATE TABLE pgbench_branches (bid {int_pk}, bbalance INT NOT NULL, filler TEXT)"
                ))
                .unwrap();
            setup
                .execute(format!(
                    "CREATE TABLE pgbench_tellers (tid {int_pk}, bid INT NOT NULL, tbalance INT NOT NULL, filler TEXT)"
                ))
                .unwrap();
            setup
                .execute(format!(
                    "CREATE TABLE pgbench_accounts (aid {int_pk}, bid INT NOT NULL, abalance INT NOT NULL, filler TEXT)"
                ))
                .unwrap();
            setup
                .execute(
                    "CREATE TABLE pgbench_history (tid INT, bid INT, aid INT, delta INT, mtime INT)",
                )
                .unwrap();

            setup.execute("BEGIN").unwrap();
            setup
                .execute("INSERT INTO pgbench_branches VALUES (1, 0, 'b1')")
                .unwrap();
            for tid in 1..=TELLERS {
                setup
                    .execute(format!(
                        "INSERT INTO pgbench_tellers VALUES ({tid}, 1, 0, 't{tid}')"
                    ))
                    .unwrap();
            }
            for aid in 1..=ACCOUNTS {
                setup
                    .execute(format!(
                        "INSERT INTO pgbench_accounts VALUES ({aid}, 1, 0, 'a{aid}')"
                    ))
                    .unwrap();
            }
            setup.execute("COMMIT").unwrap();

            let barrier = Arc::new(Barrier::new(THREADS));
            let total_delta = Arc::new(AtomicU64::new(0));
            let total_commits = Arc::new(AtomicU64::new(0));
            let total_vdbe_insns = Arc::new(AtomicU64::new(0));

            // For Postgres, use the exact PG-19 lowered `pg_proc_177` (int4pl) form for updates
            // to prove DirectPlan normalizes PG lowered arithmetic procs into escrow deltas.
            let upd_acct_sql = match dialect {
                Dialect::Sqlite => {
                    "UPDATE pgbench_accounts SET abalance = abalance + ?1 WHERE aid = ?2"
                }
                Dialect::Postgres => {
                    "UPDATE \"pgbench_accounts\" SET \"abalance\" = pg_proc_177(\"abalance\", ?1) WHERE (\"aid\" = ?2)"
                }
            };
            let sel_acct_sql = match dialect {
                Dialect::Sqlite => "SELECT abalance FROM pgbench_accounts WHERE aid = ?1",
                Dialect::Postgres => {
                    "SELECT \"abalance\" FROM \"pgbench_accounts\" WHERE (\"aid\" = ?1)"
                }
            };
            let upd_teller_sql = match dialect {
                Dialect::Sqlite => {
                    "UPDATE pgbench_tellers SET tbalance = tbalance + ?1 WHERE tid = ?2"
                }
                Dialect::Postgres => {
                    "UPDATE \"pgbench_tellers\" SET \"tbalance\" = pg_proc_177(\"tbalance\", ?1) WHERE (\"tid\" = ?2)"
                }
            };
            let upd_branch_sql = match dialect {
                Dialect::Sqlite => {
                    "UPDATE pgbench_branches SET bbalance = bbalance + ?1 WHERE bid = ?2"
                }
                Dialect::Postgres => {
                    "UPDATE \"pgbench_branches\" SET \"bbalance\" = pg_proc_177(\"bbalance\", ?1) WHERE (\"bid\" = ?2)"
                }
            };
            let ins_hist_sql =
                "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES (?1, ?2, ?3, ?4, ?5)";

            std::thread::scope(|scope| {
                for tid_idx in 0..THREADS {
                    let db = Arc::clone(&db);
                    let barrier = Arc::clone(&barrier);
                    let total_delta = Arc::clone(&total_delta);
                    let total_commits = Arc::clone(&total_commits);
                    let total_vdbe_insns = Arc::clone(&total_vdbe_insns);
                    scope.spawn(move || {
                        let conn = connect(&db);
                        if dialect == Dialect::Postgres {
                            conn.set_isolation(Level::ReadCommitted);
                        }
                        warm_cookie(&conn, "pgbench_branches");

                        let mut stmt_upd_acct = conn.prepare(upd_acct_sql).unwrap();
                        let mut stmt_sel_acct = conn.prepare(sel_acct_sql).unwrap();
                        let mut stmt_upd_teller = conn.prepare(upd_teller_sql).unwrap();
                        let mut stmt_upd_branch = conn.prepare(upd_branch_sql).unwrap();
                        let mut stmt_ins_hist = conn.prepare(ins_hist_sql).unwrap();

                        barrier.wait();

                        let mut committed = 0usize;
                        let mut sum_delta = 0i64;
                        let mut attempt = 0usize;
                        while committed < TXNS_PER_THREAD {
                            attempt += 1;
                            // Disjoint account range per thread so accounts stay uncontended while
                            // 1 branch and 10 tellers experience extreme 32-thread hot contention.
                            let aid = (tid_idx as i64) * 30 + ((committed as i64) % 30) + 1;
                            let tid = ((tid_idx + committed) as i64 % TELLERS) + 1;
                            let bid = 1i64;
                            let delta = ((tid_idx as i64 + 1) * 10) + (committed as i64);
                            let mtime = (tid_idx * 1000 + committed) as i64;

                            conn.execute("BEGIN").unwrap();
                            let tx_res: Result<(), LimboError> = (|| {
                                stmt_upd_acct.reset()?;
                                stmt_upd_acct.bind_at(p(1), Value::from_i64(delta))?;
                                stmt_upd_acct.bind_at(p(2), Value::from_i64(aid))?;
                                let (d1, r1) = run_dml(&mut stmt_upd_acct);
                                r1?;
                                total_vdbe_insns.fetch_add(d1, Ordering::Relaxed);

                                stmt_sel_acct.reset()?;
                                stmt_sel_acct.bind_at(p(1), Value::from_i64(aid))?;
                                let sel_before = stmt_sel_acct.metrics().insn_executed;
                                let rows = stmt_sel_acct.run_collect_rows()?;
                                let d2 = stmt_sel_acct
                                    .metrics()
                                    .insn_executed
                                    .saturating_sub(sel_before);
                                total_vdbe_insns.fetch_add(d2, Ordering::Relaxed);
                                assert_eq!(rows.len(), 1);

                                stmt_upd_teller.reset()?;
                                stmt_upd_teller.bind_at(p(1), Value::from_i64(delta))?;
                                stmt_upd_teller.bind_at(p(2), Value::from_i64(tid))?;
                                let (d3, r3) = run_dml(&mut stmt_upd_teller);
                                r3?;
                                total_vdbe_insns.fetch_add(d3, Ordering::Relaxed);

                                stmt_upd_branch.reset()?;
                                stmt_upd_branch.bind_at(p(1), Value::from_i64(delta))?;
                                stmt_upd_branch.bind_at(p(2), Value::from_i64(bid))?;
                                let (d4, r4) = run_dml(&mut stmt_upd_branch);
                                r4?;
                                total_vdbe_insns.fetch_add(d4, Ordering::Relaxed);

                                stmt_ins_hist.reset()?;
                                stmt_ins_hist.bind_at(p(1), Value::from_i64(tid))?;
                                stmt_ins_hist.bind_at(p(2), Value::from_i64(bid))?;
                                stmt_ins_hist.bind_at(p(3), Value::from_i64(aid))?;
                                stmt_ins_hist.bind_at(p(4), Value::from_i64(delta))?;
                                stmt_ins_hist.bind_at(p(5), Value::from_i64(mtime))?;
                                let (d5, r5) = run_dml(&mut stmt_ins_hist);
                                r5?;
                                total_vdbe_insns.fetch_add(d5, Ordering::Relaxed);

                                conn.execute("COMMIT")?;
                                Ok(())
                            })();

                            match tx_res {
                                Ok(()) => {
                                    committed += 1;
                                    sum_delta += delta;
                                }
                                Err(
                                    LimboError::WriteWriteConflict
                                    | LimboError::RowTaken(_)
                                    | LimboError::SerializationFailure,
                                ) => {
                                    // Roll back if still in an explicit txn (e.g., PG RowTaken).
                                    if !conn.get_auto_commit() {
                                        let _ = conn.execute("ROLLBACK");
                                    }
                                    assert!(
                                        attempt < TXNS_PER_THREAD * 200,
                                        "{dialect:?} thread {tid_idx}: excessive conflict retries ({attempt})"
                                    );
                                    std::thread::yield_now();
                                }
                                Err(other) => {
                                    panic!("{dialect:?} thread {tid_idx} unexpected error: {other}")
                                }
                            }
                        }

                        total_delta.fetch_add(sum_delta as u64, Ordering::Relaxed);
                        total_commits.fetch_add(committed as u64, Ordering::Relaxed);
                    });
                }
            });

            expected_sum = total_delta.load(Ordering::Acquire) as i64;
            expected_txns = total_commits.load(Ordering::Acquire) as i64;
            assert_eq!(expected_txns, (THREADS * TXNS_PER_THREAD) as i64);

            // Non-vacuity #1: ZERO VDBE instructions executed across ALL 5 statements!
            assert_eq!(
                total_vdbe_insns.load(Ordering::Acquire),
                0,
                "{dialect:?}: all 5 tpcb statements must execute with 0 VDBE instructions"
            );

            // Non-vacuity #2: automatic zero-knob escrow activated on hot branch/tellers!
            let escrow_hits = setup.versioned_storage().unwrap().escrow_direct_hits();
            assert!(
                escrow_hits > 0,
                "{dialect:?}: expected non-vacuous automatic escrow hits (> 0) under 32-thread contention, got {escrow_hits}"
            );

            // Conservation check BEFORE reopen (reads through both PointSelect & VDBE SUM scan).
            let branch_sum = query_i64(&setup, "SELECT SUM(bbalance) FROM pgbench_branches");
            let teller_sum = query_i64(&setup, "SELECT SUM(tbalance) FROM pgbench_tellers");
            let acct_sum = query_i64(&setup, "SELECT SUM(abalance) FROM pgbench_accounts");
            let hist_sum = query_i64(&setup, "SELECT SUM(delta) FROM pgbench_history");
            let hist_cnt = query_i64(&setup, "SELECT COUNT(*) FROM pgbench_history");
            let branch_point = query_i64(
                &setup,
                "SELECT bbalance FROM pgbench_branches WHERE bid = 1",
            );

            assert_eq!(branch_sum, expected_sum, "{dialect:?}: branch SUM mismatch");
            assert_eq!(
                branch_point, expected_sum,
                "{dialect:?}: branch point-select mismatch"
            );
            assert_eq!(teller_sum, expected_sum, "{dialect:?}: teller SUM mismatch");
            assert_eq!(acct_sum, expected_sum, "{dialect:?}: account SUM mismatch");
            assert_eq!(hist_sum, expected_sum, "{dialect:?}: history SUM mismatch");
            assert_eq!(
                hist_cnt, expected_txns,
                "{dialect:?}: history COUNT mismatch (lost updates!)"
            );
        }

        // Crash / reopen durability: reopen from disk and re-verify exact conservation!
        {
            let (_db, reopened) = dialect.open_at(&path);
            let branch_sum = query_i64(&reopened, "SELECT SUM(bbalance) FROM pgbench_branches");
            let teller_sum = query_i64(&reopened, "SELECT SUM(tbalance) FROM pgbench_tellers");
            let acct_sum = query_i64(&reopened, "SELECT SUM(abalance) FROM pgbench_accounts");
            let hist_sum = query_i64(&reopened, "SELECT SUM(delta) FROM pgbench_history");
            let hist_cnt = query_i64(&reopened, "SELECT COUNT(*) FROM pgbench_history");

            assert_eq!(
                branch_sum, expected_sum,
                "{dialect:?}: reopened branch SUM mismatch"
            );
            assert_eq!(
                teller_sum, expected_sum,
                "{dialect:?}: reopened teller SUM mismatch"
            );
            assert_eq!(
                acct_sum, expected_sum,
                "{dialect:?}: reopened account SUM mismatch"
            );
            assert_eq!(
                hist_sum, expected_sum,
                "{dialect:?}: reopened history SUM mismatch"
            );
            assert_eq!(
                hist_cnt, expected_txns,
                "{dialect:?}: reopened history COUNT mismatch"
            );
        }
    }
}

/// W3-2 (`AC-NS.2.1`): Differential VDBE oracle (`ForceVdbeGuard`) parity across BOTH SQLite and
/// PostgreSQL for `PointInsert`, `PointUpdate`, `CommutativeDeltaUpdate`, `PointDelete`, and
/// `PointSelect` covering: missing rows, NULL, NOT NULL (`23502`), UNIQUE duplicate PK (`23505`),
/// INT4/INT8 overflow (`22003` vs SQLite float fallback), CHECK (`23514`), and WHERE guards
/// (`changes == 0`).
#[test]
fn differential_vdbe_oracle_parity_across_dml_errors_nulls_overflow_and_guards() {
    for dialect in DIALECTS {
        let dir_direct = tempfile::tempdir().unwrap();
        let dir_oracle = tempfile::tempdir().unwrap();
        let (_db_d, direct) = dialect.open(&dir_direct);
        let (_db_o, oracle) = dialect.open(&dir_oracle);

        let setup_ddl = |conn: &Arc<Connection>| {
            let pk = match dialect {
                Dialect::Sqlite => "INTEGER PRIMARY KEY",
                Dialect::Postgres => "INT PRIMARY KEY",
            };
            conn.execute(format!(
                "CREATE TABLE acct (id {pk}, bal INT CHECK (bal >= 0), nn INT NOT NULL, label TEXT)"
            ))
            .unwrap();
            conn.execute(format!("CREATE TABLE kv (id {pk}, name TEXT NOT NULL)"))
                .unwrap();
            conn.execute("CREATE TABLE log (k INT, v INT NOT NULL)")
                .unwrap();
            conn.execute("INSERT INTO acct VALUES (1, 100, 10, 'one'), (2, NULL, 20, 'two')")
                .unwrap();
            conn.execute("INSERT INTO kv VALUES (1, 'a'), (2, 'b')")
                .unwrap();
            warm_cookie(conn, "acct");
        };
        setup_ddl(&direct);
        setup_ddl(&oracle);

        let _vdbe = ForceVdbeGuard::new(&oracle);

        let p1 = dialect.param(1);
        let p2 = dialect.param(2);
        let p3 = dialect.param(3);
        let p4 = dialect.param(4);

        // Helper comparing direct (0-VDBE when `expect_zero_vdbe`) against VDBE oracle.
        let compare_dml = |sql: &str, binds: &[Value], expect_zero_vdbe: bool, label: &str| {
            let mut s_d = direct.prepare(sql).unwrap();
            let mut s_o = oracle.prepare(sql).unwrap();
            for (i, val) in binds.iter().enumerate() {
                s_d.bind_at(p(i + 1), val.clone()).unwrap();
                s_o.bind_at(p(i + 1), val.clone()).unwrap();
            }
            let (insns_d, res_d) = run_dml(&mut s_d);
            let (insns_o, res_o) = run_dml(&mut s_o);
            assert!(insns_o > 0, "{dialect:?} {label}: oracle must use VDBE");
            if expect_zero_vdbe {
                assert_eq!(
                    insns_d, 0,
                    "{dialect:?} {label}: direct path must execute 0 VDBE insns, got {insns_d}"
                );
            }
            match (&res_d, &res_o) {
                (Ok(()), Ok(())) => {
                    assert_eq!(
                        direct.changes(),
                        oracle.changes(),
                        "{dialect:?} {label}: changes() mismatch"
                    );
                }
                (Err(ed), Err(eo)) => {
                    assert_eq!(
                        error_tag(ed),
                        error_tag(eo),
                        "{dialect:?} {label}: error mismatch direct={ed:?} oracle={eo:?}"
                    );
                }
                _ => panic!(
                    "{dialect:?} {label}: outcome mismatch direct={res_d:?} oracle={res_o:?}"
                ),
            }
            assert_eq!(
                query_all_debug(&direct, "SELECT id, bal, nn, label FROM acct ORDER BY id"),
                query_all_debug(&oracle, "SELECT id, bal, nn, label FROM acct ORDER BY id"),
                "{dialect:?} {label}: acct table diverged"
            );
            assert_eq!(
                query_all_debug(&direct, "SELECT k, v FROM log ORDER BY rowid"),
                query_all_debug(&oracle, "SELECT k, v FROM log ORDER BY rowid"),
                "{dialect:?} {label}: log table diverged"
            );
        };

        // 1. PointInsert: 0-VDBE on non-CHECK tables (`kv` with PK + `log` auto-rowid) across
        //    normal insert, duplicate PK (23505 / UNIQUE), NOT NULL (23502 / Constraint), and
        //    last_insert_rowid() parity; plus CHECK-table (`acct`) VDBE fallback parity.
        let ins_kv = format!("INSERT INTO kv VALUES ({p1}, {p2})");
        compare_dml(
            &ins_kv,
            &[Value::from_i64(3), Value::from_text("three")],
            true,
            "insert_kv_ok",
        );
        compare_dml(
            &ins_kv,
            &[Value::from_i64(3), Value::from_text("dup")],
            true,
            "insert_kv_dup_pk",
        );
        compare_dml(
            &ins_kv,
            &[Value::from_i64(4), Value::Null],
            true,
            "insert_kv_not_null",
        );
        let ins_acct = format!("INSERT INTO acct VALUES ({p1}, {p2}, {p3}, {p4})");
        compare_dml(
            &ins_acct,
            &[
                Value::from_i64(3),
                Value::from_i64(50),
                Value::from_i64(30),
                Value::from_text("three"),
            ],
            false,
            "insert_acct_check_fallback_ok",
        );
        compare_dml(
            &ins_acct,
            &[
                Value::from_i64(3),
                Value::from_i64(60),
                Value::from_i64(31),
                Value::from_text("dup"),
            ],
            false,
            "insert_acct_dup_pk",
        );
        compare_dml(
            &ins_acct,
            &[
                Value::from_i64(4),
                Value::from_i64(60),
                Value::Null,
                Value::from_text("null_nn"),
            ],
            false,
            "insert_acct_not_null",
        );
        let ins_log = format!("INSERT INTO log (k, v) VALUES ({p1}, {p2})");
        compare_dml(
            &ins_log,
            &[Value::from_i64(7), Value::from_i64(77)],
            true,
            "insert_auto_rowid",
        );
        assert_eq!(
            direct.last_insert_rowid(),
            oracle.last_insert_rowid(),
            "{dialect:?}: last_insert_rowid mismatch"
        );

        // 2. CommutativeDeltaUpdate: normal, missing row (changes == 0), NULL col (stays NULL,
        //    changes == 1), CHECK violation (23514 / Constraint), WHERE guard false (changes == 0),
        //    INT4 overflow (PG 22003 via lowered pg_proc_177) / INT8 overflow (SQLite float fallback).
        let delta_sql = match dialect {
            Dialect::Sqlite => format!("UPDATE acct SET bal = bal + {p1} WHERE id = {p2}"),
            Dialect::Postgres => {
                format!("UPDATE acct SET bal = pg_proc_177(bal, {p1}) WHERE id = {p2}")
            }
        };
        compare_dml(
            &delta_sql,
            &[Value::from_i64(25), Value::from_i64(1)],
            true,
            "delta_add_ok",
        );
        compare_dml(
            &delta_sql,
            &[Value::from_i64(25), Value::from_i64(999)],
            true,
            "delta_missing_row",
        );
        compare_dml(
            &delta_sql,
            &[Value::from_i64(25), Value::from_i64(2)],
            true,
            "delta_null_col",
        );
        compare_dml(
            &delta_sql,
            &[Value::from_i64(-500), Value::from_i64(1)],
            true,
            "delta_check_violation",
        );
        let guard_sql = format!("UPDATE acct SET bal = bal - {p1} WHERE id = {p2} AND bal >= {p1}");
        compare_dml(
            &guard_sql,
            &[Value::from_i64(500), Value::from_i64(1)],
            true,
            "delta_where_guard_false",
        );
        compare_dml(
            &guard_sql,
            &[Value::from_i64(25), Value::from_i64(1)],
            true,
            "delta_where_guard_true",
        );

        // Overflow parity: PG INT4 raises 22003 with 0 VDBE insns; SQLite promotes i64 overflow
        // cleanly via VDBE fallback.
        if dialect == Dialect::Postgres {
            compare_dml(
                &delta_sql,
                &[Value::from_i64(i64::from(i32::MAX)), Value::from_i64(1)],
                true,
                "pg_int4_overflow_22003",
            );
        } else {
            compare_dml(
                &delta_sql,
                &[Value::from_i64(i64::MAX), Value::from_i64(1)],
                false,
                "sqlite_int8_overflow_float_fallback",
            );
            // Restore row 1 back to integer 100 for remaining checks.
            direct
                .execute("UPDATE acct SET bal = 100 WHERE id = 1")
                .unwrap();
            oracle
                .execute("UPDATE acct SET bal = 100 WHERE id = 1")
                .unwrap();
        }

        // 3. PointUpdate: non-CHECK table `kv` (update text + NOT NULL violation + missing row).
        let upd_kv = format!("UPDATE kv SET name = {p1} WHERE id = {p2}");
        compare_dml(
            &upd_kv,
            &[Value::from_text("alpha"), Value::from_i64(1)],
            true,
            "point_update_ok",
        );
        compare_dml(
            &upd_kv,
            &[Value::from_text("ghost"), Value::from_i64(999)],
            true,
            "point_update_missing",
        );
        compare_dml(
            &upd_kv,
            &[Value::Null, Value::from_i64(1)],
            true,
            "point_update_not_null",
        );
        assert_eq!(
            query_all_debug(&direct, "SELECT id, name FROM kv ORDER BY id"),
            query_all_debug(&oracle, "SELECT id, name FROM kv ORDER BY id"),
            "{dialect:?}: kv diverged after point updates"
        );

        // 4. PointDelete: existing row + missing row.
        let del_kv = format!("DELETE FROM kv WHERE id = {p1}");
        compare_dml(&del_kv, &[Value::from_i64(2)], true, "point_delete_ok");
        compare_dml(
            &del_kv,
            &[Value::from_i64(999)],
            true,
            "point_delete_missing",
        );
        assert_eq!(
            query_all_debug(&direct, "SELECT id, name FROM kv ORDER BY id"),
            query_all_debug(&oracle, "SELECT id, name FROM kv ORDER BY id"),
            "{dialect:?}: kv diverged after point deletes"
        );
    }
}

/// W3-2 (`AC-NS.2.1`): Tables with triggers, foreign keys, secondary indexes, partial indexes, or
/// expression indexes must cleanly decline `DirectPlan` and execute identically to VDBE.
#[test]
fn direct_plan_declines_triggers_foreign_keys_and_secondary_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = Dialect::Sqlite.open(&dir);

    // 1. Trigger must fire on INSERT/UPDATE/DELETE.
    conn.execute("CREATE TABLE src (id INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    conn.execute("CREATE TABLE audit (op TEXT, k INTEGER)")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER tr_ins AFTER INSERT ON src BEGIN INSERT INTO audit VALUES ('I', NEW.id); END",
    )
    .unwrap();
    conn.execute(
        "CREATE TRIGGER tr_upd AFTER UPDATE ON src BEGIN INSERT INTO audit VALUES ('U', NEW.id); END",
    )
    .unwrap();
    conn.execute(
        "CREATE TRIGGER tr_del AFTER DELETE ON src BEGIN INSERT INTO audit VALUES ('D', OLD.id); END",
    )
    .unwrap();
    warm_cookie(&conn, "src");

    let mut ins = conn.prepare("INSERT INTO src VALUES (?1, ?2)").unwrap();
    ins.bind_at(p(1), Value::from_i64(1)).unwrap();
    ins.bind_at(p(2), Value::from_i64(10)).unwrap();
    let (d_ins, r_ins) = run_dml(&mut ins);
    r_ins.unwrap();
    assert!(d_ins > 0, "trigger table must decline DirectPlan INSERT");

    let mut upd = conn
        .prepare("UPDATE src SET v = v + ?1 WHERE id = ?2")
        .unwrap();
    upd.bind_at(p(1), Value::from_i64(5)).unwrap();
    upd.bind_at(p(2), Value::from_i64(1)).unwrap();
    let (d_upd, r_upd) = run_dml(&mut upd);
    r_upd.unwrap();
    assert!(d_upd > 0, "trigger table must decline DirectPlan UPDATE");

    let mut del = conn.prepare("DELETE FROM src WHERE id = ?1").unwrap();
    del.bind_at(p(1), Value::from_i64(1)).unwrap();
    let (d_del, r_del) = run_dml(&mut del);
    r_del.unwrap();
    assert!(d_del > 0, "trigger table must decline DirectPlan DELETE");

    assert_eq!(
        query_all_debug(&conn, "SELECT op, k FROM audit ORDER BY rowid"),
        vec![
            vec![
                "Text(Text { value: \"I\", subtype: Text })",
                "Numeric(Integer(1))"
            ],
            vec![
                "Text(Text { value: \"U\", subtype: Text })",
                "Numeric(Integer(1))"
            ],
            vec![
                "Text(Text { value: \"D\", subtype: Text })",
                "Numeric(Integer(1))"
            ],
        ]
    );

    // 2. Foreign keys must be enforced (parent & child decline DirectPlan).
    conn.execute("PRAGMA foreign_keys = ON").unwrap();
    conn.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE child (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id))")
        .unwrap();
    conn.execute("INSERT INTO parent VALUES (1)").unwrap();
    conn.execute("INSERT INTO child VALUES (10, 1)").unwrap();
    warm_cookie(&conn, "parent");

    let mut bad_child = conn.prepare("INSERT INTO child VALUES (?1, ?2)").unwrap();
    bad_child.bind_at(p(1), Value::from_i64(11)).unwrap();
    bad_child.bind_at(p(2), Value::from_i64(999)).unwrap();
    let (d_fk_ins, r_fk_ins) = run_dml(&mut bad_child);
    assert!(d_fk_ins > 0, "FK child must decline DirectPlan INSERT");
    assert!(r_fk_ins.is_err(), "FK violation must fail");

    let mut bad_parent_del = conn.prepare("DELETE FROM parent WHERE id = ?1").unwrap();
    bad_parent_del.bind_at(p(1), Value::from_i64(1)).unwrap();
    let (d_fk_del, r_fk_del) = run_dml(&mut bad_parent_del);
    assert!(d_fk_del > 0, "FK parent must decline DirectPlan DELETE");
    assert!(r_fk_del.is_err(), "FK parent delete must fail");

    // 3. Secondary / partial / expression indexes must stay consistent via VDBE fallback.
    conn.execute("CREATE TABLE indexed (id INTEGER PRIMARY KEY, v INTEGER, name TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX idx_partial ON indexed(v) WHERE v > 0")
        .unwrap();
    conn.execute("CREATE INDEX idx_expr ON indexed(lower(name))")
        .unwrap();
    conn.execute("INSERT INTO indexed VALUES (1, 10, 'Hello')")
        .unwrap();
    warm_cookie(&conn, "indexed");

    let mut upd_idx = conn
        .prepare("UPDATE indexed SET v = v + ?1 WHERE id = ?2")
        .unwrap();
    upd_idx.bind_at(p(1), Value::from_i64(5)).unwrap();
    upd_idx.bind_at(p(2), Value::from_i64(1)).unwrap();
    let (d_idx, r_idx) = run_dml(&mut upd_idx);
    r_idx.unwrap();
    assert!(d_idx > 0, "indexed table must decline DirectPlan UPDATE");
    assert_eq!(query_i64(&conn, "SELECT id FROM indexed WHERE v = 15"), 1);
}

/// W3-2 (`AC-NS.2.1`): `SAVEPOINT`, `ROLLBACK TO`, `ROLLBACK`, `ReadCommitted`, `RepeatableRead`,
/// `Serializable` (SSI write skew), and `SyncMode::Deferred` commit/dependency timestamps across
/// direct 0-VDBE writes and promoted escrow rows.
#[test]
fn savepoints_isolation_ssi_write_skew_and_deferred_sync_on_direct_writes_and_escrow() {
    for dialect in DIALECTS {
        let dir = tempfile::tempdir().unwrap();
        let (db, conn) = dialect.open(&dir);
        let pk = match dialect {
            Dialect::Sqlite => "INTEGER PRIMARY KEY",
            Dialect::Postgres => "INT PRIMARY KEY",
        };
        conn.execute(format!(
            "CREATE TABLE acct (id {pk}, bal INT NOT NULL CHECK (bal >= 0))"
        ))
        .unwrap();
        conn.execute("INSERT INTO acct VALUES (1, 100), (2, 100)")
            .unwrap();
        warm_cookie(&conn, "acct");

        // Trigger automatic escrow on row 1 via a 2-thread conflict on a hot counter.
        {
            let b = Arc::new(Barrier::new(2));
            let db1 = Arc::clone(&db);
            let db2 = Arc::clone(&db);
            let b1 = Arc::clone(&b);
            let b2 = Arc::clone(&b);
            let t1 = std::thread::spawn(move || {
                let c = connect(&db1);
                warm_cookie(&c, "acct");
                c.execute("BEGIN").unwrap();
                let mut s = c
                    .prepare("UPDATE acct SET bal = bal + ?1 WHERE id = ?2")
                    .unwrap();
                s.bind_at(p(1), Value::from_i64(1)).unwrap();
                s.bind_at(p(2), Value::from_i64(1)).unwrap();
                let (_, res) = run_dml(&mut s);
                res.unwrap();
                b1.wait();
                // Wait briefly for peer to hit conflict and queue promotion, then commit.
                b1.wait();
                c.execute("COMMIT").unwrap();
            });
            let t2 = std::thread::spawn(move || {
                let c = connect(&db2);
                warm_cookie(&c, "acct");
                b2.wait();
                let mut s = c
                    .prepare("UPDATE acct SET bal = bal + ?1 WHERE id = ?2")
                    .unwrap();
                s.bind_at(p(1), Value::from_i64(1)).unwrap();
                s.bind_at(p(2), Value::from_i64(1)).unwrap();
                let (_, res) = run_dml(&mut s);
                assert!(
                    res.is_err(),
                    "{dialect:?}: concurrent writer should collide on unescrowed row"
                );
                b2.wait();
            });
            t1.join().unwrap();
            t2.join().unwrap();
        }
        // Now row 1 is automatically promoted to escrow; verify next delta hits escrow with 0 VDBE!
        {
            let mut s = conn
                .prepare("UPDATE acct SET bal = bal + ?1 WHERE id = ?2")
                .unwrap();
            s.bind_at(p(1), Value::from_i64(9)).unwrap();
            s.bind_at(p(2), Value::from_i64(1)).unwrap();
            let (insns, res) = run_dml(&mut s);
            res.unwrap();
            assert_eq!(insns, 0);
            assert!(conn.versioned_storage().unwrap().escrow_direct_hits() > 0);
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 110);
        }

        // 1. CHECK (23514) and WHERE guard false (changes == 0) on promoted escrowed row 1!
        {
            let mut s_chk = conn
                .prepare("UPDATE acct SET bal = bal + ?1 WHERE id = ?2")
                .unwrap();
            s_chk.bind_at(p(1), Value::from_i64(-200)).unwrap();
            s_chk.bind_at(p(2), Value::from_i64(1)).unwrap();
            let (insns, res) = run_dml(&mut s_chk);
            assert_eq!(insns, 0);
            assert_eq!(error_tag(&res.unwrap_err()), "SQLITE:CHECK");

            let mut s_where = conn
                .prepare("UPDATE acct SET bal = bal - ?1 WHERE id = ?2 AND bal >= ?1")
                .unwrap();
            s_where.bind_at(p(1), Value::from_i64(500)).unwrap();
            s_where.bind_at(p(2), Value::from_i64(1)).unwrap();
            let (insns, res) = run_dml(&mut s_where);
            res.unwrap();
            assert_eq!(insns, 0);
            assert_eq!(conn.changes(), 0);
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 110);
        }

        // 2. SAVEPOINT / ROLLBACK TO / ROLLBACK on escrowed row 1 + cold row 2.
        {
            conn.execute("BEGIN").unwrap();
            let mut upd = conn
                .prepare("UPDATE acct SET bal = bal + ?1 WHERE id = ?2")
                .unwrap();
            upd.bind_at(p(1), Value::from_i64(5)).unwrap();
            upd.bind_at(p(2), Value::from_i64(1)).unwrap();
            let (i1, r1) = run_dml(&mut upd);
            r1.unwrap();
            assert_eq!(i1, 0);
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 115);

            conn.execute("SAVEPOINT sp1").unwrap();
            upd.reset().unwrap();
            upd.bind_at(p(1), Value::from_i64(50)).unwrap();
            upd.bind_at(p(2), Value::from_i64(1)).unwrap();
            let (i2, r2) = run_dml(&mut upd);
            r2.unwrap();
            assert_eq!(i2, 0);
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 165);

            conn.execute("ROLLBACK TO sp1").unwrap();
            assert_eq!(
                query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"),
                115,
                "{dialect:?}: ROLLBACK TO must undo escrowed delta after savepoint"
            );
            conn.execute("RELEASE sp1").unwrap();
            conn.execute("COMMIT").unwrap();
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 115);

            // Full ROLLBACK hides escrowed delta completely.
            conn.execute("BEGIN").unwrap();
            upd.reset().unwrap();
            upd.bind_at(p(1), Value::from_i64(40)).unwrap();
            upd.bind_at(p(2), Value::from_i64(1)).unwrap();
            let (_, r3) = run_dml(&mut upd);
            r3.unwrap();
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 155);
            conn.execute("ROLLBACK").unwrap();
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 115);
        }

        // 3. RepeatableRead hides concurrent escrowed commit; ReadCommitted sees it on renew_snapshot().
        {
            let reader = connect(&db);
            let writer = connect(&db);
            warm_cookie(&reader, "acct");
            warm_cookie(&writer, "acct");

            reader.set_isolation(Level::RepeatableRead);
            reader.execute("BEGIN").unwrap();
            let snap_before = query_i64(&reader, "SELECT bal FROM acct WHERE id = 1");
            assert_eq!(snap_before, 115);

            let mut w_upd = writer
                .prepare("UPDATE acct SET bal = bal + ?1 WHERE id = ?2")
                .unwrap();
            w_upd.bind_at(p(1), Value::from_i64(10)).unwrap();
            w_upd.bind_at(p(2), Value::from_i64(1)).unwrap();
            let (iw, rw) = run_dml(&mut w_upd);
            rw.unwrap();
            assert_eq!(iw, 0);

            assert_eq!(
                query_i64(&reader, "SELECT bal FROM acct WHERE id = 1"),
                115,
                "{dialect:?}: RepeatableRead must see pre-commit escrow snapshot"
            );
            reader.execute("COMMIT").unwrap();

            reader.set_isolation(Level::ReadCommitted);
            reader.execute("BEGIN").unwrap();
            assert_eq!(query_i64(&reader, "SELECT bal FROM acct WHERE id = 1"), 125);
            w_upd.reset().unwrap();
            w_upd.bind_at(p(1), Value::from_i64(5)).unwrap();
            w_upd.bind_at(p(2), Value::from_i64(1)).unwrap();
            let (_, rw2) = run_dml(&mut w_upd);
            rw2.unwrap();
            reader.renew_snapshot().unwrap();
            assert_eq!(
                query_i64(&reader, "SELECT bal FROM acct WHERE id = 1"),
                130,
                "{dialect:?}: ReadCommitted must see concurrent escrowed commit after renew_snapshot"
            );
            reader.execute("COMMIT").unwrap();
        }

        // 4. Serializable SSI write skew: T1 reads row 1 & writes row 2, T2 reads row 2 & writes
        //    escrowed row 1 -> second commit MUST fail with SerializationFailure!
        {
            let c1 = connect(&db);
            let c2 = connect(&db);
            c1.set_isolation(Level::Serializable);
            c2.set_isolation(Level::Serializable);
            warm_cookie(&c1, "acct");
            warm_cookie(&c2, "acct");

            c1.execute("BEGIN").unwrap();
            c2.execute("BEGIN").unwrap();
            let r1 = query_i64(&c1, "SELECT bal FROM acct WHERE id = 1");
            let r2 = query_i64(&c2, "SELECT bal FROM acct WHERE id = 2");
            assert_eq!(r1, 130);
            assert_eq!(r2, 100);

            let mut u1 = c1
                .prepare("UPDATE acct SET bal = bal + ?1 WHERE id = ?2")
                .unwrap();
            u1.bind_at(p(1), Value::from_i64(1)).unwrap();
            u1.bind_at(p(2), Value::from_i64(2)).unwrap();
            let (i1, res1) = run_dml(&mut u1);
            res1.unwrap();
            assert_eq!(i1, 0);

            let mut u2 = c2
                .prepare("UPDATE acct SET bal = bal + ?1 WHERE id = ?2")
                .unwrap();
            u2.bind_at(p(1), Value::from_i64(1)).unwrap();
            u2.bind_at(p(2), Value::from_i64(1)).unwrap();
            let (i2, res2) = run_dml(&mut u2);
            res2.unwrap();
            assert_eq!(i2, 0);

            c1.execute("COMMIT").unwrap();
            let commit2 = c2.execute("COMMIT");
            assert!(
                matches!(commit2, Err(LimboError::SerializationFailure)),
                "{dialect:?}: SSI write skew involving escrowed row must fail with SerializationFailure, got {commit2:?}"
            );
        }

        // 5. SyncMode::Deferred: last_versioned_commit_ts and last_dependency_ts advance monotonically.
        {
            let def = connect(&db);
            warm_cookie(&def, "acct");
            def.set_versioned_deferred_sync(true);
            let ts0 = def.last_versioned_commit_ts();
            let dep0 = def.last_dependency_ts();
            let mut u = def
                .prepare("UPDATE acct SET bal = bal + ?1 WHERE id = ?2")
                .unwrap();
            u.bind_at(p(1), Value::from_i64(1)).unwrap();
            u.bind_at(p(2), Value::from_i64(1)).unwrap();
            let (iu, ru) = run_dml(&mut u);
            ru.unwrap();
            assert_eq!(iu, 0);
            let ts1 = def.last_versioned_commit_ts();
            let dep1 = def.last_dependency_ts();
            assert!(ts1 > ts0, "{dialect:?}: deferred commit_ts must advance");
            assert!(
                dep1 >= ts1 && dep1 > dep0,
                "{dialect:?}: deferred dependency_ts must cover commit_ts"
            );
            def.versioned_storage().unwrap().sync_through(ts1).unwrap();
            def.set_versioned_deferred_sync(false);
        }
    }
}

/// W3-2 (`AC-NS.2.1`): `COLUMNAR` table copies stay 100% consistent and immediately visible after
/// 0-VDBE `PointInsert`, `CommutativeDeltaUpdate`, `PointUpdate`, and `PointDelete`.
#[test]
fn columnar_visibility_preserved_across_all_direct_writes() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = Dialect::Sqlite.open(&dir);

    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, qty INTEGER NOT NULL) COLUMNAR")
        .unwrap();
    conn.execute("INSERT INTO items VALUES (1, 10), (2, 20)")
        .unwrap();
    warm_cookie(&conn, "items");

    // Trigger columnar copy build.
    let storage = conn.versioned_storage().unwrap();
    for _ in 0..8 {
        assert_eq!(query_i64(&conn, "SELECT SUM(qty) FROM items"), 30);
        if storage.copy_counts().kept > 0 {
            break;
        }
    }
    assert!(
        storage.copy_counts().kept > 0,
        "expected COLUMNAR copy to be resident"
    );

    // 1. Direct PointInsert (0 VDBE insns) -> immediately visible in columnar SUM.
    let mut ins = conn.prepare("INSERT INTO items VALUES (?1, ?2)").unwrap();
    ins.bind_at(p(1), Value::from_i64(3)).unwrap();
    ins.bind_at(p(2), Value::from_i64(30)).unwrap();
    let (d_ins, r_ins) = run_dml(&mut ins);
    r_ins.unwrap();
    assert_eq!(d_ins, 0);
    assert_eq!(query_i64(&conn, "SELECT SUM(qty) FROM items"), 60);

    // 2. Direct CommutativeDeltaUpdate (0 VDBE insns, stays on B-link while COLUMNAR copy exists) -> visible.
    let mut delta = conn
        .prepare("UPDATE items SET qty = qty + ?1 WHERE id = ?2")
        .unwrap();
    delta.bind_at(p(1), Value::from_i64(5)).unwrap();
    delta.bind_at(p(2), Value::from_i64(1)).unwrap();
    let (d_delta, r_delta) = run_dml(&mut delta);
    r_delta.unwrap();
    assert_eq!(d_delta, 0);
    assert_eq!(query_i64(&conn, "SELECT SUM(qty) FROM items"), 65);

    // 3. Direct PointUpdate (0 VDBE insns) -> visible.
    let mut upd = conn
        .prepare("UPDATE items SET qty = ?1 WHERE id = ?2")
        .unwrap();
    upd.bind_at(p(1), Value::from_i64(25)).unwrap();
    upd.bind_at(p(2), Value::from_i64(2)).unwrap();
    let (d_upd, r_upd) = run_dml(&mut upd);
    r_upd.unwrap();
    assert_eq!(d_upd, 0);
    assert_eq!(query_i64(&conn, "SELECT SUM(qty) FROM items"), 70);

    // 4. Direct PointDelete (0 VDBE insns) -> visible.
    let mut del = conn.prepare("DELETE FROM items WHERE id = ?1").unwrap();
    del.bind_at(p(1), Value::from_i64(3)).unwrap();
    let (d_del, r_del) = run_dml(&mut del);
    r_del.unwrap();
    assert_eq!(d_del, 0);
    assert_eq!(query_i64(&conn, "SELECT SUM(qty) FROM items"), 40);
}

/// Promotes `(table, id = row_id)` to active escrow via a deterministic 2-thread write conflict,
/// then commits `delta_verify` through the escrow path (asserting `escrow_direct_hits()` advances
/// by 1 and 0 VDBE instructions run). Net balance added to `row_id` is `delta_initial + delta_verify`.
fn promote_row_to_escrow(
    db: &Arc<Database>,
    dialect: Dialect,
    table: &str,
    row_id: i64,
    delta_initial: i64,
    delta_verify: i64,
) {
    let p1 = dialect.param(1);
    let p2 = dialect.param(2);
    let sql = format!("UPDATE {table} SET bal = bal + {p1} WHERE id = {p2}");
    let b = Arc::new(Barrier::new(2));
    let db1 = Arc::clone(db);
    let db2 = Arc::clone(db);
    let b1 = Arc::clone(&b);
    let b2 = Arc::clone(&b);
    let sql1 = sql.clone();
    let sql2 = sql.clone();
    let table1 = table.to_string();
    let table2 = table.to_string();
    let t1 = std::thread::spawn(move || {
        let c = connect(&db1);
        warm_cookie(&c, &table1);
        c.execute("BEGIN").unwrap();
        let mut s = c.prepare(&sql1).unwrap();
        s.bind_at(p(1), Value::from_i64(delta_initial)).unwrap();
        s.bind_at(p(2), Value::from_i64(row_id)).unwrap();
        let (_, res) = run_dml(&mut s);
        res.unwrap();
        b1.wait();
        b1.wait();
        c.execute("COMMIT").unwrap();
    });
    let t2 = std::thread::spawn(move || {
        let c = connect(&db2);
        warm_cookie(&c, &table2);
        b2.wait();
        let mut s = c.prepare(&sql2).unwrap();
        s.bind_at(p(1), Value::from_i64(1)).unwrap();
        s.bind_at(p(2), Value::from_i64(row_id)).unwrap();
        let (_, res) = run_dml(&mut s);
        assert!(
            res.is_err(),
            "{dialect:?} ({table2}): concurrent writer should collide on unescrowed row"
        );
        b2.wait();
    });
    t1.join().unwrap();
    t2.join().unwrap();

    let verify = connect(db);
    warm_cookie(&verify, table);
    let hits_before = verify.versioned_storage().unwrap().escrow_direct_hits();
    let mut s = verify.prepare(&sql).unwrap();
    s.bind_at(p(1), Value::from_i64(delta_verify)).unwrap();
    s.bind_at(p(2), Value::from_i64(row_id)).unwrap();
    let (insns, res) = run_dml(&mut s);
    res.unwrap();
    assert_eq!(
        insns, 0,
        "{dialect:?} ({table}): escrow delta must run 0 VDBE insns"
    );
    let hits_after = verify.versioned_storage().unwrap().escrow_direct_hits();
    assert_eq!(
        hits_after,
        hits_before + 1,
        "{dialect:?} ({table}): committed escrow delta must increment escrow_direct_hits() by 1"
    );
}

/// W3-2-FIX (`P1`, `P4`, `P5`, `Insn::RowData`): promoted escrowed rows quiesce seamlessly for
/// every general write, row lock, DDL, and transfer (`INSERT ... SELECT *`), re-promote when
/// contention recurs, never leak `InvalidArgument`, and increment `escrow_direct_hits()` strictly
/// on committed escrow transactions (never on rollback or refused commit).
#[test]
fn escrow_quiescing_allows_all_general_writes_ddl_xfer_repromotion_and_commit_counted_hits() {
    for dialect in DIALECTS {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(format!("quiesce_{dialect:?}.db"));
        let pk = match dialect {
            Dialect::Sqlite => "INTEGER PRIMARY KEY",
            Dialect::Postgres => "INT PRIMARY KEY",
        };
        let p1 = dialect.param(1);
        let p2 = dialect.param(2);

        {
            let (db, conn) = dialect.open_at(&path);
            conn.execute(format!(
                "CREATE TABLE acct (id {pk}, bal INT NOT NULL, note TEXT NOT NULL)"
            ))
            .unwrap();
            conn.execute(format!(
                "CREATE TABLE acct_copy (id {pk}, bal INT NOT NULL, note TEXT NOT NULL)"
            ))
            .unwrap();
            conn.execute("INSERT INTO acct VALUES (1, 100, 'init'), (2, 200, 'other')")
                .unwrap();
            warm_cookie(&conn, "acct");

            // Promote row 1: 100 + 5 + 3 = 108.
            promote_row_to_escrow(&db, dialect, "acct", 1, 5, 3);
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 108);

            // Verify commit-counted `escrow_direct_hits()`: rolled-back escrow txn must NOT count.
            {
                let storage = conn.versioned_storage().unwrap();
                let before = storage.escrow_direct_hits();
                conn.execute("BEGIN").unwrap();
                let mut u = conn
                    .prepare(format!("UPDATE acct SET bal = bal + {p1} WHERE id = {p2}"))
                    .unwrap();
                u.bind_at(p(1), Value::from_i64(7)).unwrap();
                u.bind_at(p(2), Value::from_i64(1)).unwrap();
                let (insns, res) = run_dml(&mut u);
                res.unwrap();
                assert_eq!(insns, 0);
                assert_eq!(
                    storage.escrow_direct_hits(),
                    before,
                    "{dialect:?}: uncommitted escrow reservation must not increment hits"
                );
                conn.execute("ROLLBACK").unwrap();
                assert_eq!(
                    storage.escrow_direct_hits(),
                    before,
                    "{dialect:?}: rolled-back escrow reservation must not increment hits"
                );
                assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 108);

                // Now commit an explicit escrow txn (+2 -> 110) and verify hits increments by 1.
                conn.execute("BEGIN").unwrap();
                u.reset().unwrap();
                u.bind_at(p(1), Value::from_i64(2)).unwrap();
                u.bind_at(p(2), Value::from_i64(1)).unwrap();
                let (insns2, res2) = run_dml(&mut u);
                res2.unwrap();
                assert_eq!(insns2, 0);
                assert_eq!(storage.escrow_direct_hits(), before);
                conn.execute("COMMIT").unwrap();
                assert_eq!(storage.escrow_direct_hits(), before + 1);
                assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 110);
            }

            // `Insn::RowData` xfer (`INSERT INTO acct_copy SELECT * FROM acct`) while actively escrowed!
            conn.execute("INSERT INTO acct_copy SELECT * FROM acct")
                .unwrap();
            assert_eq!(
                query_i64(&conn, "SELECT bal FROM acct_copy WHERE id = 1"),
                110,
                "{dialect:?}: Insn::RowData xfer must see live escrowed balance 110, not stale pre-reg 105"
            );

            // 1. Direct PointUpdate on non-escrowed column -> quiesces cleanly.
            conn.execute("UPDATE acct SET note = 'renamed' WHERE id = 1")
                .unwrap();
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 110);
            assert_eq!(
                query_all_debug(&conn, "SELECT note FROM acct WHERE id = 1"),
                vec![vec![
                    "Text(Text { value: \"renamed\", subtype: Text })".to_string()
                ]]
            );

            // Re-promote (110 + 1 + 3 = 114), then Direct PointUpdate setting bal directly.
            promote_row_to_escrow(&db, dialect, "acct", 1, 1, 3);
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 114);
            conn.execute("UPDATE acct SET bal = 50 WHERE id = 1")
                .unwrap();
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 50);

            // Re-promote (50 + 2 + 4 = 56), then VDBE expression UPDATE (`bal = bal * 2`).
            promote_row_to_escrow(&db, dialect, "acct", 1, 2, 4);
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 56);
            conn.execute("UPDATE acct SET bal = bal * 2 WHERE id = 1")
                .unwrap();
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 112);

            // Re-promote (112 + 3 + 5 = 120), then table-wide UPDATE.
            promote_row_to_escrow(&db, dialect, "acct", 1, 3, 5);
            conn.execute("UPDATE acct SET note = 'all'").unwrap();
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 120);

            // Re-promote (120 + 2 + 3 = 125), then UPDATE ... RETURNING bal.
            promote_row_to_escrow(&db, dialect, "acct", 1, 2, 3);
            assert_eq!(
                query_i64(
                    &conn,
                    "UPDATE acct SET bal = bal + 1 WHERE id = 1 RETURNING bal"
                ),
                126
            );

            // Re-promote (126 + 1 + 3 = 130), then WHERE id IN (1, 2).
            promote_row_to_escrow(&db, dialect, "acct", 1, 1, 3);
            conn.execute("UPDATE acct SET bal = bal + 1 WHERE id IN (1, 2)")
                .unwrap();
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 131);
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 2"), 201);

            // Re-promote (131 + 4 + 5 = 140), then row-locking path (`Insn::LockRow`, the engine
            // lowering of PG `SELECT ... FOR UPDATE` under `READ COMMITTED`, plus SQLite
            // `BEGIN IMMEDIATE` write-lock transaction).
            promote_row_to_escrow(&db, dialect, "acct", 1, 4, 5);
            match dialect {
                Dialect::Postgres => {
                    let locker = connect(&db);
                    locker.set_isolation(Level::ReadCommitted);
                    let lock_sql = "UPDATE acct SET bal = bal WHERE id = 1 RETURNING bal";
                    let explain = query_all_debug(&locker, &format!("EXPLAIN {lock_sql}"));
                    assert!(
                        explain
                            .iter()
                            .any(|row| row.iter().any(|cell| cell.contains("LockRow"))),
                        "PG READ COMMITTED lowered FOR UPDATE must emit Insn::LockRow"
                    );
                    locker.execute("BEGIN").unwrap();
                    assert_eq!(query_i64(&locker, lock_sql), 140);
                    locker.execute("COMMIT").unwrap();
                }
                Dialect::Sqlite => {
                    conn.execute("BEGIN IMMEDIATE").unwrap();
                    assert_eq!(
                        query_i64(
                            &conn,
                            "UPDATE acct SET bal = bal WHERE id = 1 RETURNING bal"
                        ),
                        140
                    );
                    conn.execute("COMMIT").unwrap();
                }
            }

            // Re-promote (+2 + 3), then CREATE INDEX + delta update + DROP INDEX.
            let expected_before_idx = query_i64(&conn, "SELECT bal FROM acct WHERE id = 1");
            promote_row_to_escrow(&db, dialect, "acct", 1, 2, 3);
            conn.execute("CREATE INDEX acct_note_idx ON acct(note)")
                .unwrap();
            conn.execute("UPDATE acct SET bal = bal + 5 WHERE id = 1")
                .unwrap();
            assert_eq!(
                query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"),
                expected_before_idx + 10
            );
            conn.execute("DROP INDEX acct_note_idx").unwrap();

            // Re-promote (+1 + 2), then ALTER TABLE ADD/DROP COLUMN (SQLite; PostgresDialect
            // intentionally declines ALTER TABLE ADD/DROP COLUMN to preserve pg_class OIDs).
            if dialect == Dialect::Sqlite {
                let expected_before_alter = query_i64(&conn, "SELECT bal FROM acct WHERE id = 1");
                promote_row_to_escrow(&db, dialect, "acct", 1, 1, 2);
                conn.execute("ALTER TABLE acct ADD COLUMN tag TEXT DEFAULT 'v1'")
                    .unwrap();
                conn.execute("ALTER TABLE acct DROP COLUMN tag").unwrap();
                assert_eq!(
                    query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"),
                    expected_before_alter + 3
                );
            }

            // Re-promote (+1 + 2), then Direct PointDelete, re-insert, re-promote, full DELETE,
            // re-insert, re-promote, DROP TABLE + re-CREATE TABLE + INSERT!
            promote_row_to_escrow(&db, dialect, "acct", 1, 1, 2);
            conn.execute("DELETE FROM acct WHERE id = 1").unwrap();
            assert_eq!(
                query_i64(&conn, "SELECT COUNT(*) FROM acct WHERE id = 1"),
                0
            );

            conn.execute("INSERT INTO acct VALUES (1, 500, 'reborn')")
                .unwrap();
            promote_row_to_escrow(&db, dialect, "acct", 1, 3, 4);
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 507);

            conn.execute("DELETE FROM acct").unwrap();
            assert_eq!(query_i64(&conn, "SELECT COUNT(*) FROM acct"), 0);

            conn.execute("INSERT INTO acct VALUES (1, 700, 'after_clear')")
                .unwrap();
            promote_row_to_escrow(&db, dialect, "acct", 1, 1, 2);
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 703);

            conn.execute("DROP TABLE acct").unwrap();
            conn.execute(format!(
                "CREATE TABLE acct (id {pk}, bal INT NOT NULL, note TEXT NOT NULL)"
            ))
            .unwrap();
            conn.execute("INSERT INTO acct VALUES (1, 999, 'fresh')")
                .unwrap();
        }

        // Reopen from disk and verify durable state.
        let (_db2, conn2) = dialect.open_at(&path);
        assert_eq!(query_i64(&conn2, "SELECT bal FROM acct WHERE id = 1"), 999);
        assert_eq!(
            query_i64(&conn2, "SELECT bal FROM acct_copy WHERE id = 1"),
            110
        );
    }
}

/// W3-2-FIX (`P1`): concurrent in-flight escrow holder forces retryable `WriteWriteConflict`
/// (never `InvalidArgument`) on general writes (`PointUpdate`, `PointDelete`, VDBE `UPDATE`),
/// and pre-quiesce open snapshots retain exact historical values across net-zero `+5/-5` deltas,
/// quiescing, post-quiesce writes, and re-promotion.
#[test]
fn escrow_quiescing_inflight_holder_returns_wwc_and_preserves_pre_quiesce_snapshots() {
    for dialect in DIALECTS {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(format!("quiesce_snap_{dialect:?}.db"));
        let pk = match dialect {
            Dialect::Sqlite => "INTEGER PRIMARY KEY",
            Dialect::Postgres => "INT PRIMARY KEY",
        };
        let p1 = dialect.param(1);
        let p2 = dialect.param(2);

        {
            let (db, conn) = dialect.open_at(&path);
            conn.execute(format!(
                "CREATE TABLE acct (id {pk}, bal INT NOT NULL, note TEXT NOT NULL)"
            ))
            .unwrap();
            conn.execute("INSERT INTO acct VALUES (1, 100, 'init'), (2, 200, 'other')")
                .unwrap();
            warm_cookie(&conn, "acct");

            // Promote row 1: 100 + 5 + 5 = 110.
            promote_row_to_escrow(&db, dialect, "acct", 1, 5, 5);
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 110);

            // Open pre-quiesce snapshot reader `r_110` at bal=110.
            let r_110 = connect(&db);
            r_110.set_isolation(Level::RepeatableRead);
            r_110.execute("BEGIN").unwrap();
            assert_eq!(query_i64(&r_110, "SELECT bal FROM acct WHERE id = 1"), 110);
            assert_eq!(query_i64(&r_110, "SELECT SUM(bal) FROM acct"), 310);

            // Commit +5 -> 115, open snapshot `r_115`, then commit -5 -> 110 (net-zero delta!).
            let mut delta_stmt = conn
                .prepare(format!("UPDATE acct SET bal = bal + {p1} WHERE id = {p2}"))
                .unwrap();
            delta_stmt.bind_at(p(1), Value::from_i64(5)).unwrap();
            delta_stmt.bind_at(p(2), Value::from_i64(1)).unwrap();
            run_dml(&mut delta_stmt).1.unwrap();

            let r_115 = connect(&db);
            r_115.set_isolation(Level::RepeatableRead);
            r_115.execute("BEGIN").unwrap();
            assert_eq!(query_i64(&r_115, "SELECT bal FROM acct WHERE id = 1"), 115);

            delta_stmt.reset().unwrap();
            delta_stmt.bind_at(p(1), Value::from_i64(-5)).unwrap();
            delta_stmt.bind_at(p(2), Value::from_i64(1)).unwrap();
            run_dml(&mut delta_stmt).1.unwrap();
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 110);

            // Hold an open uncommitted escrow reservation (+20) on `holder`.
            let holder = connect(&db);
            warm_cookie(&holder, "acct");
            holder.execute("BEGIN").unwrap();
            let mut h_stmt = holder
                .prepare(format!("UPDATE acct SET bal = bal + {p1} WHERE id = {p2}"))
                .unwrap();
            h_stmt.bind_at(p(1), Value::from_i64(20)).unwrap();
            h_stmt.bind_at(p(2), Value::from_i64(1)).unwrap();
            let (h_insns, h_res) = run_dml(&mut h_stmt);
            h_res.unwrap();
            assert_eq!(h_insns, 0);

            // Concurrent general writes MUST fail with retryable `WriteWriteConflict` (NEVER InvalidArgument).
            let writer = connect(&db);
            warm_cookie(&writer, "acct");
            for sql in [
                "UPDATE acct SET note = 'blocked' WHERE id = 1",
                "DELETE FROM acct WHERE id = 1",
                "UPDATE acct SET bal = bal * 2 WHERE id = 1",
            ] {
                let err = writer.execute(sql).unwrap_err();
                assert!(
                    matches!(err, LimboError::WriteWriteConflict),
                    "{dialect:?}: `{sql}` while escrow holder is in flight must return WriteWriteConflict, got {err:?}"
                );
            }

            // Holder commits (bal = 130); general write now quiesces and succeeds!
            holder.execute("COMMIT").unwrap();
            writer
                .execute("UPDATE acct SET note = 'quiesced' WHERE id = 1")
                .unwrap();
            assert_eq!(query_i64(&writer, "SELECT bal FROM acct WHERE id = 1"), 130);

            // Pre-quiesce snapshots MUST still read exact historical balances (both fast PointSelect & VDBE scan)!
            assert_eq!(
                query_i64(&r_110, "SELECT bal FROM acct WHERE id = 1"),
                110,
                "{dialect:?}: r_110 PointSelect after quiesce"
            );
            assert_eq!(
                query_i64(&r_110, "SELECT SUM(bal) FROM acct"),
                310,
                "{dialect:?}: r_110 VDBE SUM after quiesce"
            );
            assert_eq!(
                query_i64(&r_115, "SELECT bal FROM acct WHERE id = 1"),
                115,
                "{dialect:?}: r_115 PointSelect after net-zero +5/-5 & quiesce"
            );
            assert_eq!(
                query_i64(&r_115, "SELECT SUM(bal) FROM acct"),
                315,
                "{dialect:?}: r_115 VDBE SUM after net-zero +5/-5 & quiesce"
            );

            // Re-promote row 1 while `r_110` and `r_115` are STILL open (130 + 4 + 6 = 140)!
            promote_row_to_escrow(&db, dialect, "acct", 1, 4, 6);
            assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 140);
            assert_eq!(query_i64(&r_110, "SELECT bal FROM acct WHERE id = 1"), 110);
            assert_eq!(query_i64(&r_115, "SELECT bal FROM acct WHERE id = 1"), 115);

            r_110.execute("COMMIT").unwrap();
            r_115.execute("COMMIT").unwrap();
        }

        // Reopen from disk and confirm exact durability.
        let (_db2, conn2) = dialect.open_at(&path);
        assert_eq!(query_i64(&conn2, "SELECT bal FROM acct WHERE id = 1"), 140);
    }
}

/// W3-2-FIX (`P2`): escrow on `acct` and `COLUMNAR` copies on unrelated `items` coexist cleanly
/// in either order (`whole_from_redo_for_trees` skips non-columnar escrow deltas), AND building
/// a `COLUMNAR` copy on an already-escrowed table quiesces that table cleanly.
#[test]
fn escrow_first_then_columnar_on_unrelated_and_same_table_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("escrow_columnar.db");

    {
        let (db, conn) = Dialect::Sqlite.open_at(&path);
        conn.execute("CREATE TABLE acct (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL)")
            .unwrap();
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, qty INTEGER NOT NULL) COLUMNAR")
            .unwrap();
        conn.execute("CREATE TABLE both (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL) COLUMNAR")
            .unwrap();
        conn.execute("INSERT INTO acct VALUES (1, 100)").unwrap();
        conn.execute("INSERT INTO items VALUES (1, 10), (2, 20)")
            .unwrap();
        conn.execute("INSERT INTO both VALUES (1, 50)").unwrap();
        warm_cookie(&conn, "acct");
        warm_cookie(&conn, "both");

        // 1. Promote `acct` row 1 AND `both` row 1 to escrow BEFORE any COLUMNAR copy exists.
        let storage = conn.versioned_storage().unwrap();
        assert_eq!(
            storage.copy_counts().kept,
            0,
            "no COLUMNAR copy may exist before escrow promotion"
        );
        promote_row_to_escrow(&db, Dialect::Sqlite, "acct", 1, 1, 1);
        assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 102);
        promote_row_to_escrow(&db, Dialect::Sqlite, "both", 1, 2, 3);
        assert_eq!(query_i64(&conn, "SELECT bal FROM both WHERE id = 1"), 55);
        assert_eq!(
            storage.copy_counts().kept,
            0,
            "promoting `both` must happen while no COLUMNAR copy is installed"
        );

        // 2. Build COLUMNAR copy on unrelated `items` while `acct` has active escrow.
        for _ in 0..8 {
            assert_eq!(query_i64(&conn, "SELECT SUM(qty) FROM items"), 30);
            if storage.copy_counts().kept > 0 {
                break;
            }
        }
        assert!(
            storage.copy_counts().kept > 0,
            "expected COLUMNAR copy on items to be resident"
        );

        // 3. Subsequent autocommit AND explicit-txn escrow commits on `acct` MUST succeed!
        let hits_before = storage.escrow_direct_hits();
        let mut u = conn
            .prepare("UPDATE acct SET bal = bal + ?1 WHERE id = ?2")
            .unwrap();
        u.bind_at(p(1), Value::from_i64(1)).unwrap();
        u.bind_at(p(2), Value::from_i64(1)).unwrap();
        run_dml(&mut u).1.unwrap();
        assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 103);

        conn.execute("BEGIN").unwrap();
        u.reset().unwrap();
        u.bind_at(p(1), Value::from_i64(1)).unwrap();
        u.bind_at(p(2), Value::from_i64(1)).unwrap();
        run_dml(&mut u).1.unwrap();
        conn.execute("COMMIT").unwrap();
        assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 104);
        assert_eq!(
            storage.escrow_direct_hits(),
            hits_before + 2,
            "acct escrow deltas must continue committing through escrow while items has a COLUMNAR copy"
        );

        // `items` writes + SUM stay exact too.
        conn.execute("INSERT INTO items VALUES (3, 30)").unwrap();
        assert_eq!(query_i64(&conn, "SELECT SUM(qty) FROM items"), 60);

        // 4. Now trigger COLUMNAR copy build on `both` itself (which had active escrow = 55).
        // `Database::keep_columns` must quiesce `both` cleanly so SUM == 55 and further updates work!
        let kept_before = storage.copy_counts().kept;
        for _ in 0..8 {
            assert_eq!(query_i64(&conn, "SELECT SUM(bal) FROM both"), 55);
            if storage.copy_counts().kept > kept_before {
                break;
            }
        }
        assert!(
            storage.copy_counts().kept > kept_before,
            "expected COLUMNAR copy on `both` to install after quiescing escrow"
        );
        conn.execute("UPDATE both SET bal = bal + 5 WHERE id = 1")
            .unwrap();
        assert_eq!(query_i64(&conn, "SELECT SUM(bal) FROM both"), 60);
    }

    // Reopen from disk and verify exact durability across all three tables.
    let (_db2, conn2) = Dialect::Sqlite.open_at(&path);
    assert_eq!(query_i64(&conn2, "SELECT bal FROM acct WHERE id = 1"), 104);
    assert_eq!(query_i64(&conn2, "SELECT SUM(qty) FROM items"), 60);
    assert_eq!(query_i64(&conn2, "SELECT SUM(bal) FROM both"), 60);
}

/// W3-2-FIX (`P3`): direct SQLite literal `-9223372036854775808` stores `INTEGER` (`i64::MIN`)
/// across `INSERT VALUES`, `UPDATE SET`, `DEFAULT`, and `WHERE`, while `-(9223372036854775808)`,
/// `- -9223372036854775808`, and `- - -9223372036854775808` match the VDBE oracle bit-for-bit.
#[test]
fn sqlite_i64_min_direct_literal_matches_vdbe_oracle() {
    let dir_d = tempfile::tempdir().unwrap();
    let dir_v = tempfile::tempdir().unwrap();
    let (_dbd, direct) = Dialect::Sqlite.open(&dir_d);
    let (_dbv, vdbe) = Dialect::Sqlite.open(&dir_v);
    let _guard = ForceVdbeGuard::new(&vdbe);

    let ddl = "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER DEFAULT -9223372036854775808)";
    direct.execute(ddl).unwrap();
    vdbe.execute(ddl).unwrap();
    warm_cookie(&direct, "t");

    let mut ins_min = direct
        .prepare("INSERT INTO t(id, a) VALUES (1, -9223372036854775808)")
        .unwrap();
    let (insns_ins, r_ins) = run_dml(&mut ins_min);
    r_ins.unwrap();
    assert_eq!(
        insns_ins, 0,
        "direct INSERT of i64::MIN must run 0 VDBE insns"
    );
    vdbe.execute("INSERT INTO t(id, a) VALUES (1, -9223372036854775808)")
        .unwrap();

    for sql in [
        "INSERT INTO t(id, a) VALUES (2, -(9223372036854775808))",
        "INSERT INTO t(id, a) VALUES (3, - -9223372036854775808)",
        "INSERT INTO t(id, a) VALUES (4, - - -9223372036854775808)",
        "INSERT INTO t(id, a) VALUES (5, +-9223372036854775808)",
        "INSERT INTO t(id, a) VALUES (-9223372036854775808, 42)",
    ] {
        direct.execute(sql).unwrap();
        vdbe.execute(sql).unwrap();
    }

    let mut upd_min = direct
        .prepare("UPDATE t SET a = -9223372036854775808 WHERE id = 2")
        .unwrap();
    let (insns_upd, r_upd) = run_dml(&mut upd_min);
    r_upd.unwrap();
    assert_eq!(
        insns_upd, 0,
        "direct UPDATE to i64::MIN must run 0 VDBE insns"
    );
    vdbe.execute("UPDATE t SET a = -9223372036854775808 WHERE id = 2")
        .unwrap();

    assert_eq!(
        query_i64(&direct, "SELECT a FROM t WHERE id = -9223372036854775808"),
        42
    );
    assert_eq!(
        query_all_debug(
            &direct,
            "SELECT id, typeof(a), a, typeof(b), b FROM t ORDER BY id"
        ),
        query_all_debug(
            &vdbe,
            "SELECT id, typeof(a), a, typeof(b), b FROM t ORDER BY id"
        ),
        "direct i64::MIN literal/default/update/where types and values must match VDBE oracle"
    );
    // Explicitly assert row 1 and row 2 have INTEGER (not REAL) storage class.
    assert_eq!(
        query_all_debug(&direct, "SELECT typeof(a), typeof(b) FROM t WHERE id = 1"),
        vec![vec![
            "Text(Text { value: \"integer\", subtype: Text })".to_string(),
            "Text(Text { value: \"integer\", subtype: Text })".to_string(),
        ]]
    );
}

/// BUG-CP25-1a (`AC-NS.2.1`): `DirectPlan::PointInsert` at autocommit is a blind write, its one
/// read the probe of its own key. Do: connection `a` inserts key 7; connection `b` then inserts
/// key 7 and key 8 through its direct plan; 8 writers then insert disjoint keys at once, all at
/// deferred sync. Expect `b`'s duplicate refused as a unique violation (`UNIQUE` / `23505`, never
/// a write-write conflict) by the direct plan, as the VDBE oracle refuses it, `a`'s row kept, and
/// every disjoint insert committed through its direct plan (0 VDBE instructions), both dialects.
#[test]
fn cp25_1a_blind_direct_inserts_refuse_a_same_key_commit_and_commit_disjoint_writers() {
    const WRITERS: usize = 8;
    const PER_WRITER: i64 = 200;
    for dialect in DIALECTS {
        let dir = tempfile::tempdir().unwrap();
        let (db, setup) = dialect.open(&dir);
        let int_pk = match dialect {
            Dialect::Sqlite => "INTEGER PRIMARY KEY",
            Dialect::Postgres => "INT PRIMARY KEY",
        };
        setup
            .execute(format!("CREATE TABLE kv (k {int_pk}, v TEXT)"))
            .unwrap();
        let sql = format!(
            "INSERT INTO kv VALUES ({}, {})",
            dialect.param(1),
            dialect.param(2)
        );
        let insert = |stmt: &mut Statement, k: i64, v: &str| {
            stmt.reset().unwrap();
            stmt.bind_at(p(1), Value::from_i64(k)).unwrap();
            stmt.bind_at(p(2), Value::from_text(v.to_string())).unwrap();
            run_dml(stmt)
        };

        let (a, b) = (connect(&db), connect(&db));
        for c in [&a, &b] {
            c.set_versioned_deferred_sync(true);
            warm_cookie(c, "kv");
        }
        let mut ins_a = a.prepare(&sql).unwrap();
        let (insns, res) = insert(&mut ins_a, 7, "a");
        res.unwrap();
        assert_eq!(insns, 0, "{dialect:?}: a's insert runs its direct plan");

        let mut ins_b = b.prepare(&sql).unwrap();
        let (insns, res) = insert(&mut ins_b, 7, "b");
        let err = res.expect_err("a key another connection committed is refused");
        let direct_tag = error_tag(&err);
        assert!(
            matches!(direct_tag.as_str(), "SQLITE:UNIQUE" | "PG:23505"),
            "{dialect:?}: a unique violation, not {err}"
        );
        assert_eq!(
            insns, 0,
            "{dialect:?}: the direct plan refuses the duplicate"
        );
        {
            let _vdbe = ForceVdbeGuard::new(&b);
            let mut oracle = b.prepare(&sql).unwrap();
            let (insns, res) = insert(&mut oracle, 7, "b");
            let err = res.expect_err("the VDBE refuses the duplicate");
            assert_eq!(error_tag(&err), direct_tag, "{dialect:?} oracle: {err}");
            assert!(insns > 0, "{dialect:?}: the oracle ran on the VDBE");
        }
        let (insns, res) = insert(&mut ins_b, 8, "b");
        res.unwrap();
        assert_eq!(
            insns, 0,
            "{dialect:?}: b's disjoint insert runs its direct plan"
        );

        let barrier = Arc::new(Barrier::new(WRITERS));
        let writers: Vec<_> = (0..WRITERS)
            .map(|w| {
                let (db, barrier, sql) = (Arc::clone(&db), Arc::clone(&barrier), sql.clone());
                std::thread::spawn(move || {
                    let conn = connect(&db);
                    conn.set_versioned_deferred_sync(true);
                    warm_cookie(&conn, "kv");
                    let mut stmt = conn.prepare(&sql).unwrap();
                    barrier.wait();
                    let first = 1_000 + i64::try_from(w).unwrap() * PER_WRITER;
                    (first..first + PER_WRITER)
                        .map(|k| {
                            let (insns, res) = insert(&mut stmt, k, "w");
                            res.unwrap();
                            insns
                        })
                        .sum::<u64>()
                })
            })
            .collect();
        for writer in writers {
            assert_eq!(
                writer.join().unwrap(),
                0,
                "{dialect:?}: every disjoint insert runs its direct plan"
            );
        }
        let total = 2 + i64::try_from(WRITERS).unwrap() * PER_WRITER;
        assert_eq!(query_i64(&setup, "SELECT COUNT(*) FROM kv"), total);
        assert_eq!(
            query_all_debug(&setup, "SELECT v FROM kv WHERE k = 7"),
            vec![vec![
                "Text(Text { value: \"a\", subtype: Text })".to_string()
            ]],
            "{dialect:?}: the first insert's row stays"
        );
    }
}

/// BUG-CP25-3b(b) (`AC-NS.2.1`): `pgbench -i` ends with `VACUUM ANALYZE`, after which the cost
/// model plans `WHERE pk = $1` on the 1-row `pgbench_branches` and the 10-row `pgbench_tellers`
/// as a full scan. Do: `ANALYZE` both, then run tpcb's delta updates, a point select, a point
/// update and a point delete on them. Expect the VDBE's plan of a point lookup on each to be that
/// scan (`EXPLAIN QUERY PLAN`), and each to run its direct plan (0 VDBE instructions:
/// `CommutativeDeltaUpdate`, `PointSelect`, `PointUpdate`, `PointDelete`) and leave the values
/// the VDBE oracle reads, both dialects.
#[test]
fn cp25_3b_analyzed_small_tables_keep_their_direct_point_plans() {
    for dialect in DIALECTS {
        let dir = tempfile::tempdir().unwrap();
        let (_db, conn) = dialect.open(&dir);
        let int_pk = match dialect {
            Dialect::Sqlite => "INTEGER PRIMARY KEY",
            Dialect::Postgres => "INT PRIMARY KEY",
        };
        conn.execute(format!(
            "CREATE TABLE pgbench_branches (bid {int_pk}, bbalance INT NOT NULL, filler TEXT)"
        ))
        .unwrap();
        conn.execute(format!(
            "CREATE TABLE pgbench_tellers (tid {int_pk}, bid INT NOT NULL, tbalance INT NOT NULL, filler TEXT)"
        ))
        .unwrap();
        conn.execute("INSERT INTO pgbench_branches VALUES (1, 0, NULL)")
            .unwrap();
        for tid in 1..=10 {
            conn.execute(format!(
                "INSERT INTO pgbench_tellers VALUES ({tid}, 1, 0, NULL)"
            ))
            .unwrap();
        }
        conn.execute("ANALYZE").unwrap();
        {
            let _vdbe = ForceVdbeGuard::new(&conn);
            for (table, pk) in [("pgbench_branches", "bid"), ("pgbench_tellers", "tid")] {
                let plan = query_all_debug(
                    &conn,
                    &format!("EXPLAIN QUERY PLAN SELECT {pk} FROM {table} WHERE {pk} = 1"),
                );
                assert!(
                    plan.iter().flatten().any(|step| step.contains("SCAN")),
                    "{dialect:?} {table}: non-vacuity, the analyzed point lookup is planned as a scan: {plan:?}"
                );
            }
        }
        warm_cookie(&conn, "pgbench_tellers");
        let (p1, p2) = (dialect.param(1), dialect.param(2));

        for (table, pk, bal, key) in [
            ("pgbench_branches", "bid", "bbalance", 1),
            ("pgbench_tellers", "tid", "tbalance", 7),
        ] {
            let mut delta = conn
                .prepare(format!(
                    "UPDATE {table} SET {bal} = {bal} + {p1} WHERE {pk} = {p2}"
                ))
                .unwrap();
            for d in [5, -2, 10] {
                delta.reset().unwrap();
                delta.bind_at(p(1), Value::from_i64(d)).unwrap();
                delta.bind_at(p(2), Value::from_i64(key)).unwrap();
                let (insns, res) = run_dml(&mut delta);
                res.unwrap();
                assert_eq!(insns, 0, "{dialect:?} {table}: delta update runs direct");
            }

            let mut sel = conn
                .prepare(format!("SELECT {bal} FROM {table} WHERE {pk} = {p1}"))
                .unwrap();
            sel.bind_at(p(1), Value::from_i64(key)).unwrap();
            let before = sel.metrics().insn_executed;
            let rows = sel.run_collect_rows().unwrap();
            assert_eq!(
                sel.metrics().insn_executed.saturating_sub(before),
                0,
                "{dialect:?} {table}: point select runs direct"
            );
            assert_eq!(rows.len(), 1, "{dialect:?} {table}: {rows:?}");
            assert_eq!(rows[0][0].as_int(), Some(13), "{dialect:?} {table}");

            let mut upd = conn
                .prepare(format!(
                    "UPDATE {table} SET filler = {p1} WHERE {pk} = {p2}"
                ))
                .unwrap();
            upd.bind_at(p(1), Value::from_text("x".to_string()))
                .unwrap();
            upd.bind_at(p(2), Value::from_i64(key)).unwrap();
            let (insns, res) = run_dml(&mut upd);
            res.unwrap();
            assert_eq!(insns, 0, "{dialect:?} {table}: point update runs direct");

            let read = format!("SELECT {pk}, {bal}, filler FROM {table} ORDER BY {pk}");
            let direct_rows = query_all_debug(&conn, &read);
            let _vdbe = ForceVdbeGuard::new(&conn);
            assert_eq!(
                direct_rows,
                query_all_debug(&conn, &read),
                "{dialect:?} {table}: the VDBE reads what the direct plans wrote"
            );
        }

        let mut del = conn
            .prepare(format!("DELETE FROM pgbench_tellers WHERE tid = {p1}"))
            .unwrap();
        del.bind_at(p(1), Value::from_i64(10)).unwrap();
        let (insns, res) = run_dml(&mut del);
        res.unwrap();
        assert_eq!(insns, 0, "{dialect:?}: point delete runs direct");
        assert_eq!(query_i64(&conn, "SELECT COUNT(*) FROM pgbench_tellers"), 9);
        assert_eq!(
            query_i64(&conn, "SELECT SUM(bbalance) FROM pgbench_branches"),
            13
        );
        assert_eq!(
            query_i64(&conn, "SELECT SUM(tbalance) FROM pgbench_tellers"),
            13
        );
    }
}

/// REV-CP25-FIX-1 P1 (`AC-NS.2.1`): when the optimizer plans a partial-index scan (`INDEXED BY`
/// or optimizer-chosen covering partial-index scan) and consumes the partial-index `WHERE`
/// predicate, `DirectPlan` must NOT drop that predicate by routing straight to the table/PK
/// B-tree; direct output must equal the VDBE oracle on both SQLite and PostgreSQL.
#[test]
fn cp25_s5_partial_index_scan_never_drops_where_predicate_direct_vs_vdbe() {
    for dialect in DIALECTS {
        let dir = tempfile::tempdir().unwrap();
        let (_db, conn) = dialect.open(&dir);
        let int_pk = match dialect {
            Dialect::Sqlite => "INTEGER PRIMARY KEY",
            Dialect::Postgres => "INT PRIMARY KEY",
        };
        conn.execute(format!(
            "CREATE TABLE t_idx (id {int_pk}, active INT NOT NULL, v TEXT)"
        ))
        .unwrap();
        conn.execute("CREATE INDEX idx_active ON t_idx(v) WHERE active = 1")
            .unwrap();
        conn.execute("INSERT INTO t_idx VALUES (1, 0, 'inactive'), (2, 1, 'active')")
            .unwrap();

        let opt_ddl = match dialect {
            Dialect::Sqlite => {
                "CREATE TABLE t_opt (id INTEGER PRIMARY KEY, k INT NOT NULL UNIQUE, active INT NOT NULL, f2 INT NOT NULL, f3 INT NOT NULL, v TEXT) STRICT"
            }
            Dialect::Postgres => {
                "CREATE TABLE t_opt (id INT PRIMARY KEY, k INT NOT NULL UNIQUE, active INT NOT NULL, f2 INT NOT NULL, f3 INT NOT NULL, v TEXT)"
            }
        };
        conn.execute(opt_ddl).unwrap();
        conn.execute(
            "CREATE INDEX idx_opt_active ON t_opt(v, k, active, f2, f3) WHERE active = 1 AND f2 = 1 AND f3 = 1",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO t_opt VALUES (1, 1, 0, 0, 0, 'inact_1'), (2, 2, 1, 1, 1, 'act_2')",
        )
        .unwrap();
        warm_cookie(&conn, "t_idx");

        let assert_direct_matches_vdbe = |sql: &str,
                                          expected_index: &str,
                                          expect_empty: bool,
                                          label: &str| {
            let plan = query_all_debug(&conn, &format!("EXPLAIN QUERY PLAN {sql}"));
            assert!(
                    plan.iter()
                        .flatten()
                        .any(|step| step.contains("SCAN") && step.contains(expected_index)),
                    "{dialect:?} {label}: non-vacuity, expected partial-index SCAN `{expected_index}`, got {plan:?}"
                );
            let direct_rows = query_all_debug(&conn, sql);
            let vdbe_rows = {
                let _vdbe = ForceVdbeGuard::new(&conn);
                query_all_debug(&conn, sql)
            };
            assert_eq!(
                direct_rows, vdbe_rows,
                "{dialect:?} {label}: direct output diverged from VDBE oracle"
            );
            if expect_empty {
                assert!(
                        direct_rows.is_empty(),
                        "{dialect:?} {label}: row failing partial predicate must not be returned: {direct_rows:?}"
                    );
            } else {
                assert_eq!(
                    direct_rows.len(),
                    1,
                    "{dialect:?} {label}: matching row must be returned: {direct_rows:?}"
                );
            }
        };

        assert_direct_matches_vdbe(
            "SELECT id, v FROM t_idx INDEXED BY idx_active WHERE id = 1 AND active = 1",
            "idx_active",
            true,
            "indexed_by_miss",
        );
        assert_direct_matches_vdbe(
            "SELECT id, v FROM t_idx INDEXED BY idx_active WHERE id = 2 AND active = 1",
            "idx_active",
            false,
            "indexed_by_hit",
        );
        assert_direct_matches_vdbe(
            "SELECT k, v FROM t_opt WHERE id = 1 AND active = 1 AND f2 = 1 AND f3 = 1",
            "idx_opt_active",
            true,
            "optimizer_chosen_miss",
        );
        assert_direct_matches_vdbe(
            "SELECT k, v FROM t_opt WHERE id = 2 AND active = 1 AND f2 = 1 AND f3 = 1",
            "idx_opt_active",
            false,
            "optimizer_chosen_hit",
        );
    }
}

/// REV-CP25-FIX-1-S5 P3 (`AC-NS.2.1`): SQLite's `NOT INDEXED` forbids secondary-index seeks
/// (including unique secondary indexes) while still permitting `INTEGER PRIMARY KEY` / rowid
/// lookups (`https://www.sqlite.org/lang_indexedby.html`). Do: `ANALYZE` a small table with
/// `id INTEGER PRIMARY KEY` and `UNIQUE INDEX by_n ON t(n)`, then execute `SELECT`, `UPDATE`,
/// and `DELETE` with `NOT INDEXED` on `n = ...` and `SELECT ... NOT INDEXED WHERE id = ...`.
/// Expect `btree_index_seeks == 0` and exact VDBE oracle parity on every `NOT INDEXED` secondary
/// lookup, while `NOT INDEXED WHERE id = 2` keeps its direct rowid lookup (0 VDBE instructions)
/// and unhinted `SELECT ... WHERE n = 20` keeps its direct unique-index lookup.
#[test]
fn cp25_s6_not_indexed_forbids_secondary_index_seek_and_keeps_rowid_lookup() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = Dialect::Sqlite.open(&dir);
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INT NOT NULL, tag TEXT) STRICT")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 10, 'first'), (2, 20, 'second')")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX by_n ON t(n)").unwrap();
    conn.execute("ANALYZE").unwrap();
    warm_cookie(&conn, "t");

    // Non-vacuity: without `NOT INDEXED`, the analyzed small table plans `SCAN t` and still
    // promotes `WHERE n = 20` to the direct `UniqueIntIndex` route.
    let unhinted_sql = "SELECT tag FROM t WHERE n = 20";
    let unhinted_plan = query_all_debug(&conn, &format!("EXPLAIN QUERY PLAN {unhinted_sql}"));
    assert!(
        unhinted_plan
            .iter()
            .flatten()
            .any(|step| step.contains("SCAN t")),
        "non-vacuity: expected analyzed small table to plan SCAN t, got {unhinted_plan:?}"
    );
    {
        let mut stmt = conn.prepare(unhinted_sql).unwrap();
        let rows = stmt.run_collect_rows().unwrap();
        let m = stmt.metrics();
        assert_eq!(rows, vec![vec![Value::from_text("second".to_string())]]);
        assert_eq!(m.insn_executed, 0, "unhinted lookup keeps direct route");
        assert_eq!(
            m.btree_index_seeks, 1,
            "unhinted lookup uses unique secondary index"
        );
    }

    // `NOT INDEXED` on unique secondary index `n`: 0 index seeks and exact VDBE parity (hit + miss).
    for (sql, expected_rows) in [
        (
            "SELECT tag FROM t NOT INDEXED WHERE n = 20",
            vec![vec![Value::from_text("second".to_string())]],
        ),
        ("SELECT tag FROM t NOT INDEXED WHERE n = 999", vec![]),
    ] {
        let plan = query_all_debug(&conn, &format!("EXPLAIN QUERY PLAN {sql}"));
        assert!(
            plan.iter().flatten().any(|step| step.contains("SCAN t")),
            "expected SCAN t for `{sql}`, got {plan:?}"
        );
        let mut direct_stmt = conn.prepare(sql).unwrap();
        let direct_rows = direct_stmt.run_collect_rows().unwrap();
        let direct_m = direct_stmt.metrics();

        let (vdbe_rows, vdbe_index_seeks) = {
            let _vdbe = ForceVdbeGuard::new(&conn);
            let mut vdbe_stmt = conn.prepare(sql).unwrap();
            let rows = vdbe_stmt.run_collect_rows().unwrap();
            (rows, vdbe_stmt.metrics().btree_index_seeks)
        };
        assert_eq!(direct_rows, expected_rows, "`{sql}` rows");
        assert_eq!(direct_rows, vdbe_rows, "`{sql}` direct vs VDBE parity");
        assert_eq!(vdbe_index_seeks, 0, "`{sql}` VDBE oracle index seeks");
        assert_eq!(
            direct_m.btree_index_seeks, 0,
            "`{sql}` must not seek unique secondary index `by_n` under NOT INDEXED"
        );
    }

    // `NOT INDEXED` still permits `INTEGER PRIMARY KEY` / rowid direct point lookups.
    let rowid_sql = "SELECT tag FROM t NOT INDEXED WHERE id = 2";
    {
        let mut direct_stmt = conn.prepare(rowid_sql).unwrap();
        let direct_rows = direct_stmt.run_collect_rows().unwrap();
        let direct_m = direct_stmt.metrics();
        let vdbe_rows = {
            let _vdbe = ForceVdbeGuard::new(&conn);
            conn.prepare(rowid_sql).unwrap().run_collect_rows().unwrap()
        };
        assert_eq!(
            direct_rows,
            vec![vec![Value::from_text("second".to_string())]]
        );
        assert_eq!(direct_rows, vdbe_rows, "rowid NOT INDEXED parity");
        assert_eq!(
            direct_m.btree_index_seeks, 0,
            "rowid NOT INDEXED must not touch secondary index"
        );
        assert_eq!(
            direct_m.insn_executed, 0,
            "rowid NOT INDEXED preserves direct rowid point lookup"
        );
        assert_eq!(
            direct_m.btree_table_seeks, 1,
            "rowid NOT INDEXED performs one direct table seek"
        );
    }

    // `UPDATE ... NOT INDEXED` and `DELETE ... NOT INDEXED` on unique secondary index `n`
    // also forbid searching via `by_n` and match the VDBE oracle (note: `DELETE` still seeks
    // `by_n` during VDBE index maintenance to remove the deleted row's entry).
    let mut upd = conn
        .prepare("UPDATE t NOT INDEXED SET tag = 'updated' WHERE n = 20")
        .unwrap();
    let (upd_insns, upd_res) = run_dml(&mut upd);
    upd_res.unwrap();
    assert!(
        upd_insns > 0 && upd.metrics().btree_index_seeks == 0,
        "UPDATE NOT INDEXED must scan via VDBE without seeking `by_n`"
    );

    let mut del = conn
        .prepare("DELETE FROM t NOT INDEXED WHERE n = 10")
        .unwrap();
    let (del_insns, del_res) = run_dml(&mut del);
    del_res.unwrap();
    let del_m = del.metrics();
    assert!(
        del_insns > 0 && del_m.fullscan_steps > 0,
        "DELETE NOT INDEXED must scan `t` via VDBE rather than seeking `by_n`"
    );

    let direct_final = query_all_debug(&conn, "SELECT id, n, tag FROM t ORDER BY id");
    let (expected_final, oracle_del_index_seeks) = {
        let dir2 = tempfile::tempdir().unwrap();
        let (_db2, oracle) = Dialect::Sqlite.open(&dir2);
        let _vdbe = ForceVdbeGuard::new(&oracle);
        oracle
            .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INT NOT NULL, tag TEXT) STRICT")
            .unwrap();
        oracle
            .execute("INSERT INTO t VALUES (1, 10, 'first'), (2, 20, 'second')")
            .unwrap();
        oracle.execute("CREATE UNIQUE INDEX by_n ON t(n)").unwrap();
        oracle.execute("ANALYZE").unwrap();
        oracle
            .execute("UPDATE t NOT INDEXED SET tag = 'updated' WHERE n = 20")
            .unwrap();
        let mut oracle_del = oracle
            .prepare("DELETE FROM t NOT INDEXED WHERE n = 10")
            .unwrap();
        let (_, oracle_del_res) = run_dml(&mut oracle_del);
        oracle_del_res.unwrap();
        let oracle_seeks = oracle_del.metrics().btree_index_seeks;
        (
            query_all_debug(&oracle, "SELECT id, n, tag FROM t ORDER BY id"),
            oracle_seeks,
        )
    };
    assert_eq!(
        del_m.btree_index_seeks, oracle_del_index_seeks,
        "DELETE NOT INDEXED index seeks must match VDBE oracle (IdxDelete maintenance only)"
    );
    assert_eq!(
        direct_final, expected_final,
        "UPDATE/DELETE NOT INDEXED final rows must match VDBE oracle"
    );
}

/// REV-CP25-FIX-1-S5 P2 (`AC-NS.2.1`, `CP-T1.12`): `try_build_insert_direct_plan` must require
/// `only.is_public()` before taking `DirectPlan::PointInsert` on a table with a `UniqueIntBe8`
/// index. Do: stage `CREATE UNIQUE INDEX by_n ON t(n)` in `DeleteOnly` and `WriteOnly`, then
/// insert duplicate indexed values `(3, 50, 'alpha')` and `(4, 50, 'bravo')` under both direct
/// and forced-VDBE paths; also verify a `Public` unique index still uses `DirectPlan::PointInsert`
/// (0 VDBE instructions). Expect `DeleteOnly` to accept both rows (matching VDBE), `WriteOnly` to
/// fall through to VDBE and reject the duplicate with `SQLITE:UNIQUE`, and `Public` to execute
/// directly with 0 VDBE instructions.
#[test]
fn cp25_s6_staged_online_unique_index_insert_falls_back_to_vdbe() {
    use amphora_engine::schema::IndexState;

    let setup_staged = |state: IndexState| {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(format!("staged_{state:?}.db"));
        {
            let (_db, conn) = Dialect::Sqlite.open_at(&path);
            conn.execute(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, n INT NOT NULL, tag TEXT) STRICT",
            )
            .unwrap();
            conn.execute("INSERT INTO t VALUES (1, 10, 'first'), (2, 20, 'second')")
                .unwrap();
            if let Some(stored) = state.stored() {
                conn.execute(
                    "CREATE TABLE __amphora_index_states (name TEXT PRIMARY KEY, state INTEGER NOT NULL)",
                )
                .unwrap();
                conn.execute(format!(
                    "INSERT INTO __amphora_index_states VALUES ('by_n', {stored})"
                ))
                .unwrap();
            }
        }
        let (db, conn) = Dialect::Sqlite.open_at(&path);
        conn.execute("CREATE UNIQUE INDEX by_n ON t(n)").unwrap();
        warm_cookie(&conn, "t");
        let schema = conn.current_schema();
        let idx = schema.get_index("t", "by_n").unwrap();
        assert_eq!(idx.state, state, "non-vacuity: staged index state");
        assert!(
            schema.index_is_unique_int_be8(idx),
            "non-vacuity: by_n is a UniqueIntBe8 index"
        );
        (dir, db, conn)
    };

    // 1. DeleteOnly: both duplicate inserts succeed on direct and VDBE oracle alike.
    let mut delete_only_states = Vec::new();
    for force_vm in [false, true] {
        let (_dir, _db, conn) = setup_staged(IndexState::DeleteOnly);
        let _guard = force_vm.then(|| ForceVdbeGuard::new(&conn));

        let mut ins1 = conn
            .prepare("INSERT INTO t VALUES (3, 50, 'alpha')")
            .unwrap();
        let (insns1, r1) = run_dml(&mut ins1);
        r1.unwrap();

        let mut ins2 = conn
            .prepare("INSERT INTO t VALUES (4, 50, 'bravo')")
            .unwrap();
        let (insns2, r2) = run_dml(&mut ins2);
        assert!(
            r2.is_ok(),
            "force_vm={force_vm}: DeleteOnly index must not reject duplicate key: {r2:?}"
        );
        assert_eq!(query_i64(&conn, "SELECT COUNT(*) FROM t WHERE n = 50"), 2);
        assert!(
            insns1 > 0 && insns2 > 0,
            "force_vm={force_vm}: DeleteOnly inserts must run on VDBE (insns=({insns1}, {insns2}))"
        );
        delete_only_states.push(query_all_debug(
            &conn,
            "SELECT id, n, tag FROM t ORDER BY id",
        ));
    }
    assert_eq!(
        delete_only_states[0], delete_only_states[1],
        "DeleteOnly direct vs VDBE oracle parity"
    );

    // 2. WriteOnly: falls through to VDBE, enforces uniqueness on new keys, keeps preexisting rows.
    let mut write_only_states = Vec::new();
    for force_vm in [false, true] {
        let (_dir, _db, conn) = setup_staged(IndexState::WriteOnly);
        let _guard = force_vm.then(|| ForceVdbeGuard::new(&conn));

        let mut ins1 = conn
            .prepare("INSERT INTO t VALUES (3, 50, 'alpha')")
            .unwrap();
        let (insns1, r1) = run_dml(&mut ins1);
        r1.unwrap();
        assert!(
            insns1 > 0,
            "force_vm={force_vm}: WriteOnly insert must fall through to VDBE"
        );

        let mut ins2 = conn
            .prepare("INSERT INTO t VALUES (4, 50, 'bravo')")
            .unwrap();
        let (insns2, r2) = run_dml(&mut ins2);
        let err = r2.expect_err("WriteOnly index enforces uniqueness on newly inserted keys");
        assert_eq!(error_tag(&err), "SQLITE:UNIQUE");
        assert!(
            insns2 > 0,
            "force_vm={force_vm}: WriteOnly duplicate insert must run on VDBE"
        );
        write_only_states.push(query_all_debug(
            &conn,
            "SELECT id, n, tag FROM t ORDER BY id",
        ));
    }
    assert_eq!(
        write_only_states[0], write_only_states[1],
        "WriteOnly direct vs VDBE oracle parity"
    );

    // 3. Public: non-vacuity check that a public UniqueIntBe8 index still takes DirectPlan::PointInsert.
    {
        let (_dir, _db, conn) = setup_staged(IndexState::Public);
        let mut ins1 = conn
            .prepare("INSERT INTO t VALUES (3, 50, 'alpha')")
            .unwrap();
        let (insns1, r1) = run_dml(&mut ins1);
        r1.unwrap();
        assert_eq!(
            insns1, 0,
            "Public UniqueIntBe8 index keeps 0-VDBE DirectPlan::PointInsert"
        );
        let mut ins2 = conn
            .prepare("INSERT INTO t VALUES (4, 50, 'bravo')")
            .unwrap();
        let (insns2, r2) = run_dml(&mut ins2);
        let err = r2.expect_err("Public UniqueIntBe8 index enforces uniqueness directly");
        assert_eq!(error_tag(&err), "SQLITE:UNIQUE");
        assert_eq!(
            insns2, 0,
            "Public UniqueIntBe8 duplicate refusal stays on DirectPlan::PointInsert"
        );
    }
}

/// W4-B1b (`AC-NS.2.1`, `T-T1.3.1`): Autocommit single-key RMW (`DirectPlan::CommutativeDeltaUpdate`,
/// `DirectPlan::PointUpdate`, `DirectPlan::PointDelete`, and single-cursor VDBE `UPDATE`/`DELETE`)
/// opens unsealed without taking `ShardedGate::write()` (`publish_gate_write_count() == 0` across
/// 16 concurrent threads on disjoint keys), while lazily sealing & renewing whenever a probed key
/// (table or unique index or graveyard) hits a commit newer than `snap.start` — preserving exact
/// linearizability across `INSERT->UPDATE`, `UPDATE->UPDATE`, `DELETE->UPDATE`, `INSERT->DELETE`,
/// `UPDATE->SELECT`, range `UPDATE`, and explicit `BEGIN` transactions.
#[test]
fn w4_b1b_unsealed_autocommit_single_key_rmw_zero_publish_gate_writes_and_linearizable_conflicts() {
    const THREADS: usize = 16;
    const OPS_PER_THREAD: i64 = 24;

    // Part A: Prove literally ZERO `ShardedGate::write()` acquisitions on disjoint-key autocommit
    // single-key UPDATE / DELETE across 16 threads for DirectPlan (SQLite Rowid + PG UniqueIntBe8)
    // and VDBE single-key RMW (SQLite ForceVdbeGuard).
    let cases = [
        (Dialect::Sqlite, false, "sqlite-direct"),
        (Dialect::Postgres, false, "postgres-direct"),
        (Dialect::Sqlite, true, "sqlite-vdbe"),
    ];
    for (dialect, force_vdbe, label) in cases {
        let dir = tempfile::tempdir().unwrap();
        let (db, setup) = dialect.open(&dir);
        let int_pk = match dialect {
            Dialect::Sqlite => "INTEGER PRIMARY KEY",
            Dialect::Postgres => "INT PRIMARY KEY",
        };
        setup
            .execute(format!("CREATE TABLE t (id {int_pk}, v INT NOT NULL)"))
            .unwrap();
        // Establish a checkpointed baseline data file well above the burst's redo footprint so
        // `amphora-vckpt` does not trigger a background checkpoint mid-burst (checkpointing itself
        // acquires `publish_gate.write()` inside `checkpoint_as`).
        setup
            .execute(format!(
                "CREATE TABLE ckpt_baseline (id {int_pk}, pad TEXT NOT NULL)"
            ))
            .unwrap();
        setup.execute("BEGIN").unwrap();
        for id in 1..=(THREADS as i64 * OPS_PER_THREAD) {
            setup
                .execute(format!("INSERT INTO t VALUES ({id}, {})", id * 10))
                .unwrap();
        }
        let pad = "x".repeat(4096);
        for pad_id in 1..=24i64 {
            setup
                .execute(format!(
                    "INSERT INTO ckpt_baseline VALUES ({pad_id}, '{pad}')"
                ))
                .unwrap();
        }
        setup.execute("COMMIT").unwrap();
        // Ensure prior setup commit is checkpointed and settled before measuring the RMW burst.
        let storage = setup.versioned_storage().unwrap();
        storage
            .checkpoint(amphora_engine::CheckpointMode::Full)
            .unwrap();
        let _ = storage.latest_published();

        let p1 = dialect.param(1);
        let p2 = dialect.param(2);
        let delta_sql = match dialect {
            Dialect::Sqlite => format!("UPDATE t SET v = v + {p1} WHERE id = {p2}"),
            Dialect::Postgres => {
                format!("UPDATE \"t\" SET \"v\" = pg_proc_177(\"v\", {p1}) WHERE (\"id\" = {p2})")
            }
        };
        let point_upd_sql = format!("UPDATE t SET v = {p1} WHERE id = {p2}");
        let point_del_sql = format!("DELETE FROM t WHERE id = {p1}");

        // Warm all connections & prepared statements BEFORE taking the baseline gate-write count.
        let conns: Vec<Arc<Connection>> = (0..THREADS)
            .map(|_| {
                let c = connect(&db);
                c.set_versioned_deferred_sync(true);
                if dialect == Dialect::Postgres {
                    c.set_isolation(Level::ReadCommitted);
                }
                warm_cookie(&c, "t");
                c
            })
            .collect();

        // Seal any setup epoch cleanly so the burst starts from a clean epoch, and pin the
        // causal `commit_sec` floor ahead of wall time so an arbitrary Unix second rollover
        // cannot trigger a legitimate `ParallelCommitSec::NeedExclusive` refresh mid-burst.
        let _ = query_i64(&setup, "SELECT COUNT(*) FROM t");
        let pinned_sec = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            .saturating_add(3600);
        storage.observe_causal_sec(pinned_sec);
        let bg_before = storage.background_checkpoints();
        let writes_before = storage.publish_gate_write_count();
        let barrier = Arc::new(Barrier::new(THREADS));
        let vdbe_insns = Arc::new(AtomicU64::new(0));

        std::thread::scope(|scope| {
            for (t_idx, conn) in conns.iter().enumerate() {
                let barrier = Arc::clone(&barrier);
                let vdbe_insns = Arc::clone(&vdbe_insns);
                let delta_sql = delta_sql.clone();
                let point_upd_sql = point_upd_sql.clone();
                let point_del_sql = point_del_sql.clone();
                scope.spawn(move || {
                    let _guard = force_vdbe.then(|| ForceVdbeGuard::new(conn));
                    let mut st_delta = conn.prepare(&delta_sql).unwrap();
                    let mut st_upd = conn.prepare(&point_upd_sql).unwrap();
                    let mut st_del = conn.prepare(&point_del_sql).unwrap();
                    barrier.wait();

                    let base = (t_idx as i64) * OPS_PER_THREAD + 1;
                    for off in 0..OPS_PER_THREAD {
                        let id = base + off;
                        match off % 3 {
                            0 => {
                                st_delta.reset().unwrap();
                                st_delta.bind_at(p(1), Value::from_i64(5)).unwrap();
                                st_delta.bind_at(p(2), Value::from_i64(id)).unwrap();
                                let (insns, res) = run_dml(&mut st_delta);
                                res.unwrap();
                                vdbe_insns.fetch_add(insns, Ordering::Relaxed);
                            }
                            1 => {
                                st_upd.reset().unwrap();
                                st_upd.bind_at(p(1), Value::from_i64(id * 10 + 7)).unwrap();
                                st_upd.bind_at(p(2), Value::from_i64(id)).unwrap();
                                let (insns, res) = run_dml(&mut st_upd);
                                res.unwrap();
                                vdbe_insns.fetch_add(insns, Ordering::Relaxed);
                            }
                            _ => {
                                st_del.reset().unwrap();
                                st_del.bind_at(p(1), Value::from_i64(id)).unwrap();
                                let (insns, res) = run_dml(&mut st_del);
                                res.unwrap();
                                vdbe_insns.fetch_add(insns, Ordering::Relaxed);
                            }
                        }
                    }
                });
            }
        });

        let writes_after = storage.publish_gate_write_count();
        let bg_after = storage.background_checkpoints();
        assert_eq!(
            bg_after, bg_before,
            "{label}: setup baseline must prevent background checkpoints during the burst \
             (bg_before={bg_before}, bg_after={bg_after})"
        );
        assert_eq!(
            writes_after, writes_before,
            "{label}: disjoint autocommit single-key RMW must acquire 0 ShardedGate::write() locks \
             (before={writes_before}, after={writes_after})"
        );
        if force_vdbe {
            assert!(
                vdbe_insns.load(Ordering::Acquire) > 0,
                "{label}: non-vacuity: ForceVdbeGuard must execute VDBE instructions"
            );
        } else {
            assert_eq!(
                vdbe_insns.load(Ordering::Acquire),
                0,
                "{label}: DirectPlan RMW must execute 0 VDBE instructions"
            );
        }

        // Flush deferred commits durably before `SyncMode::Full` `setup` verifies the final state.
        drop(conns);
        let latest = storage.latest_published();
        storage.sync_through(latest).unwrap();

        // Verify exact final state of every updated and deleted row.
        let remaining = query_i64(&setup, "SELECT COUNT(*) FROM t");
        let expected_remaining = (THREADS as i64) * (OPS_PER_THREAD * 2 / 3);
        assert_eq!(remaining, expected_remaining, "{label}: row count mismatch");
        let sum_v = query_i64(&setup, "SELECT SUM(v) FROM t");
        let expected_sum: i64 = (0..THREADS as i64)
            .flat_map(|t_idx| {
                let base = t_idx * OPS_PER_THREAD + 1;
                (0..OPS_PER_THREAD).filter_map(move |off| {
                    let id = base + off;
                    match off % 3 {
                        0 => Some(id * 10 + 5),
                        1 => Some(id * 10 + 7),
                        _ => None,
                    }
                })
            })
            .sum();
        assert_eq!(sum_v, expected_sum, "{label}: final SUM(v) mismatch");
    }

    // Part B: Exact linearizability & lazy seal+renew on conflicting same-key ops in an unsealed
    // parallel epoch (both SyncMode::Off where epochs remain unsealed and SyncMode::Full).
    for (dialect, force_vdbe, label) in cases {
        for sync_mode in ["OFF", "FULL"] {
            let dir = tempfile::tempdir().unwrap();
            let (db, c1) = dialect.open(&dir);
            let c2 = connect(&db);
            let int_pk = match dialect {
                Dialect::Sqlite => "INTEGER PRIMARY KEY",
                Dialect::Postgres => "INT PRIMARY KEY",
            };
            c1.execute(format!("CREATE TABLE t (id {int_pk}, v INT NOT NULL)"))
                .unwrap();
            c1.execute(format!("PRAGMA synchronous = {sync_mode}"))
                .unwrap();
            c2.execute(format!("PRAGMA synchronous = {sync_mode}"))
                .unwrap();
            if dialect == Dialect::Postgres {
                c1.set_isolation(Level::ReadCommitted);
                c2.set_isolation(Level::ReadCommitted);
            }
            warm_cookie(&c1, "t");
            warm_cookie(&c2, "t");
            let _g1 = force_vdbe.then(|| ForceVdbeGuard::new(&c1));
            let _g2 = force_vdbe.then(|| ForceVdbeGuard::new(&c2));

            // 1. Unsealed INSERT -> immediate autocommit UPDATE on another connection.
            c1.execute("INSERT INTO t VALUES (9001, 10)").unwrap();
            c2.execute("UPDATE t SET v = v + 5 WHERE id = 9001")
                .unwrap();
            assert_eq!(
                c2.changes(),
                1,
                "{label}/{sync_mode}: INSERT->UPDATE must see unsealed insert"
            );
            assert_eq!(
                query_i64(&c1, "SELECT v FROM t WHERE id = 9001"),
                15,
                "{label}/{sync_mode}: INSERT->UPDATE value mismatch"
            );

            // 2. Unsealed UPDATE -> immediate autocommit UPDATE (zero lost updates).
            c1.execute("UPDATE t SET v = 25 WHERE id = 9001").unwrap();
            c2.execute("UPDATE t SET v = v + 7 WHERE id = 9001")
                .unwrap();
            assert_eq!(c2.changes(), 1);
            assert_eq!(
                query_i64(&c1, "SELECT v FROM t WHERE id = 9001"),
                32,
                "{label}/{sync_mode}: UPDATE->UPDATE lost update"
            );

            // 3. Unsealed DELETE -> immediate autocommit UPDATE & DELETE (graveyard/tombstone guard).
            c1.execute("DELETE FROM t WHERE id = 9001").unwrap();
            assert_eq!(c1.changes(), 1);
            c2.execute("UPDATE t SET v = 999 WHERE id = 9001").unwrap();
            assert_eq!(
                c2.changes(),
                0,
                "{label}/{sync_mode}: DELETE->UPDATE must see 0 rows"
            );
            c2.execute("DELETE FROM t WHERE id = 9001").unwrap();
            assert_eq!(
                c2.changes(),
                0,
                "{label}/{sync_mode}: DELETE->DELETE must see 0 rows"
            );
            assert_eq!(
                query_i64(&c1, "SELECT COUNT(*) FROM t WHERE id = 9001"),
                0,
                "{label}/{sync_mode}: deleted row must remain absent"
            );

            // 4. Unsealed INSERT -> immediate autocommit DELETE.
            c1.execute("INSERT INTO t VALUES (9002, 50)").unwrap();
            c2.execute("DELETE FROM t WHERE id = 9002").unwrap();
            assert_eq!(
                c2.changes(),
                1,
                "{label}/{sync_mode}: INSERT->DELETE must delete unsealed row"
            );
            assert_eq!(query_i64(&c1, "SELECT COUNT(*) FROM t WHERE id = 9002"), 0);

            // 5. Fail-closed range UPDATE + explicit BEGIN after unsealed commits.
            c1.execute("INSERT INTO t VALUES (9101, 1)").unwrap();
            c1.execute("INSERT INTO t VALUES (9102, 2)").unwrap();
            c1.execute("INSERT INTO t VALUES (9103, 3)").unwrap();
            c2.execute("UPDATE t SET v = v + 10 WHERE id BETWEEN 9101 AND 9103")
                .unwrap();
            assert_eq!(
                query_i64(&c2, "SELECT SUM(v) FROM t WHERE id BETWEEN 9101 AND 9103"),
                36,
                "{label}/{sync_mode}: range UPDATE must see all unsealed commits"
            );
            c1.execute("UPDATE t SET v = 100 WHERE id = 9101").unwrap();
            c2.execute("BEGIN").unwrap();
            c2.execute("UPDATE t SET v = v + 1 WHERE id = 9101")
                .unwrap();
            c2.execute("COMMIT").unwrap();
            assert_eq!(
                query_i64(&c1, "SELECT v FROM t WHERE id = 9101"),
                101,
                "{label}/{sync_mode}: explicit BEGIN UPDATE must see prior unsealed commit"
            );
        }
    }
}

/// W4-B1b (`AC-NS.2.1`): Multi-thread SSI / Elle linearizability check mixing unsealed autocommit
/// single-key RMW (`UPDATE`/`DELETE`/`INSERT`), explicit multi-statement `SERIALIZABLE` write-skew
/// transactions (`bal(1) + bal(2) >= 0`), and concurrent DDL (`CREATE TABLE` / `DROP TABLE`).
#[test]
fn w4_b1b_elle_ssi_mixed_autocommit_rmw_explicit_txns_and_ddl() {
    let dir = tempfile::tempdir().unwrap();
    let (db, setup) = Dialect::Sqlite.open(&dir);
    setup
        .execute("CREATE TABLE accts (id INTEGER PRIMARY KEY, bal INT NOT NULL)")
        .unwrap();
    setup
        .execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, v INT NOT NULL)")
        .unwrap();
    setup.execute("BEGIN").unwrap();
    setup
        .execute("INSERT INTO accts VALUES (1, 10), (2, 10)")
        .unwrap();
    for id in 1..=32i64 {
        setup
            .execute(format!("INSERT INTO kv VALUES ({id}, 0)"))
            .unwrap();
    }
    setup.execute("COMMIT").unwrap();

    const RMW_THREADS: usize = 4;
    const SKEW_THREADS: usize = 4;
    let barrier = Arc::new(Barrier::new(RMW_THREADS + SKEW_THREADS + 1));
    let expected_kv_sum = Arc::new(AtomicU64::new(0));
    let skew_commits = Arc::new(AtomicU64::new(0));

    std::thread::scope(|scope| {
        // 4 threads doing autocommit single-key RMW on `kv` (overlapping + disjoint keys).
        for t_idx in 0..RMW_THREADS {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            let expected_kv_sum = Arc::clone(&expected_kv_sum);
            scope.spawn(move || {
                let conn = connect(&db);
                conn.set_isolation(Level::Serializable);
                warm_cookie(&conn, "kv");
                barrier.wait();
                let mut local_sum = 0i64;
                for round in 0..40i64 {
                    let key = ((t_idx as i64 * 7 + round) % 16) + 1;
                    let delta = (round % 5) + 1;
                    loop {
                        match conn
                            .execute(format!("UPDATE kv SET v = v + {delta} WHERE id = {key}"))
                        {
                            Ok(()) => {
                                local_sum += delta;
                                break;
                            }
                            Err(
                                LimboError::WriteWriteConflict
                                | LimboError::RowTaken(_)
                                | LimboError::SerializationFailure
                                | LimboError::SchemaConflict
                                | LimboError::SchemaUpdated,
                            ) => {
                                std::thread::yield_now();
                            }
                            Err(other) => panic!("RMW thread {t_idx} unexpected error: {other}"),
                        }
                    }
                }
                expected_kv_sum.fetch_add(local_sum as u64, Ordering::Relaxed);
            });
        }

        // 4 threads attempting classic SSI write skew on `accts`: check `bal(1) + bal(2) >= 10`
        // then withdraw 10 from either id=1 or id=2. Total must NEVER drop below 0!
        for t_idx in 0..SKEW_THREADS {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            let skew_commits = Arc::clone(&skew_commits);
            scope.spawn(move || {
                let conn = connect(&db);
                conn.set_isolation(Level::Serializable);
                barrier.wait();
                let target_id = if t_idx % 2 == 0 { 1 } else { 2 };
                for _ in 0..10 {
                    if conn.execute("BEGIN").is_err() {
                        continue;
                    }
                    let res: Result<bool, LimboError> = (|| {
                        let mut s1 = conn.prepare("SELECT bal FROM accts WHERE id = 1")?;
                        let r1 = s1.run_collect_rows()?;
                        let b1 = r1[0][0].as_int().unwrap();
                        let mut s2 = conn.prepare("SELECT bal FROM accts WHERE id = 2")?;
                        let r2 = s2.run_collect_rows()?;
                        let b2 = r2[0][0].as_int().unwrap();
                        if b1 + b2 >= 10 {
                            conn.execute(format!(
                                "UPDATE accts SET bal = bal - 10 WHERE id = {target_id}"
                            ))?;
                            conn.execute("COMMIT")?;
                            Ok(true)
                        } else {
                            conn.execute("ROLLBACK")?;
                            Ok(false)
                        }
                    })();
                    match res {
                        Ok(true) => {
                            skew_commits.fetch_add(1, Ordering::Relaxed);
                        }
                        Ok(false) => break,
                        Err(
                            LimboError::WriteWriteConflict
                            | LimboError::RowTaken(_)
                            | LimboError::SerializationFailure
                            | LimboError::SchemaConflict
                            | LimboError::SchemaUpdated,
                        ) => {
                            if !conn.get_auto_commit() {
                                let _ = conn.execute("ROLLBACK");
                            }
                            std::thread::yield_now();
                        }
                        Err(other) => panic!("SSI thread {t_idx} unexpected error: {other}"),
                    }
                }
            });
        }

        // 1 thread running concurrent DDL.
        {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            scope.spawn(move || {
                let conn = connect(&db);
                barrier.wait();
                for i in 0..5 {
                    let tbl = format!("ddl_aux_{i}");
                    for _ in 0..10 {
                        match conn.execute(format!("CREATE TABLE {tbl} (x INT)")) {
                            Ok(()) => break,
                            Err(
                                LimboError::SchemaConflict
                                | LimboError::SchemaUpdated
                                | LimboError::WriteWriteConflict
                                | LimboError::SerializationFailure
                                | LimboError::Busy,
                            ) => std::thread::yield_now(),
                            Err(e) => panic!("DDL create error: {e}"),
                        }
                    }
                    for _ in 0..10 {
                        match conn.execute(format!("DROP TABLE IF EXISTS {tbl}")) {
                            Ok(()) => break,
                            Err(
                                LimboError::SchemaConflict
                                | LimboError::SchemaUpdated
                                | LimboError::WriteWriteConflict
                                | LimboError::SerializationFailure
                                | LimboError::Busy,
                            ) => std::thread::yield_now(),
                            Err(e) => panic!("DDL drop error: {e}"),
                        }
                    }
                }
            });
        }
    });

    // Check zero write skew: total balance of `accts` must be >= 0 and match `20 - 10 * commits`.
    let b1 = query_i64(&setup, "SELECT bal FROM accts WHERE id = 1");
    let b2 = query_i64(&setup, "SELECT bal FROM accts WHERE id = 2");
    let total_accts = b1 + b2;
    let commits = skew_commits.load(Ordering::Acquire) as i64;
    assert!(
        total_accts >= 0,
        "SSI write skew detected: bal(1)={b1}, bal(2)={b2}, sum={total_accts} < 0"
    );
    assert_eq!(
        total_accts,
        20 - 10 * commits,
        "account balance conservation mismatch (b1={b1}, b2={b2}, commits={commits})"
    );
    assert!(commits >= 1, "non-vacuity: at least one transfer committed");

    // Check zero lost updates on `kv`.
    let actual_kv_sum = query_i64(&setup, "SELECT SUM(v) FROM kv");
    assert_eq!(
        actual_kv_sum,
        expected_kv_sum.load(Ordering::Acquire) as i64,
        "autocommit RMW lost update detected"
    );
}

/// Regression test (`T-T1.3.1`, `AC-T1.12.1`): a flat-combiner serial commit (`!FLAG_EPOCH_MEMBER`)
/// executing when `!has_pending_seal()` must advance the open parity's serial floor instead of
/// tallying into `EpochMembers::above`. Otherwise a subsequent standalone serial commit (DDL /
/// escrow `push_framed_serial(_, false)`) raises `halves.floor` past the combiner commit while
/// leaving its orphaned count+digest in `bucket`, causing the next parallel epoch's `Op::EpochSeal`
/// to fail `seal_holds` on reopen and silently truncate all post-DDL commits.
#[test]
fn combiner_serial_commit_before_ddl_and_parallel_epoch_recovers_without_dropped_seal() {
    for dialect in DIALECTS {
        let dir = tempfile::tempdir().unwrap();
        let path = dir
            .path()
            .join(format!("combiner_epoch_seal_{dialect:?}.db"));
        let pk = match dialect {
            Dialect::Sqlite => "INTEGER PRIMARY KEY",
            Dialect::Postgres => "INT PRIMARY KEY",
        };

        // Case 1: Clean epoch (`!has_pending_seal()`) -> flat-combiner serial commit (non-subsumed
        // read + write) -> standalone serial DDL (`push_framed_serial(_, false)`) -> parallel
        // epoch commit (`FLAG_EPOCH_MEMBER`, emits `Op::EpochSeal`) -> close & reopen.
        {
            let (_db, conn) = dialect.open_at(&path);
            conn.execute(format!("CREATE TABLE t (id {pk}, bal INT NOT NULL)"))
                .unwrap();
            conn.execute("INSERT INTO t VALUES (1, 100), (2, 200)")
                .unwrap();

            // Settle setup epoch so `!has_pending_seal()` holds before the combiner commit.
            let storage = conn.versioned_storage().unwrap();
            let setup_ts = storage.latest_published();
            storage.sync_through(setup_ts).unwrap();

            // Step A: flat-combiner serial commit (`!FLAG_EPOCH_MEMBER`, `!has_pending_seal()`).
            // Reading row 2 while updating row 1 keeps `reads` non-empty, bypassing parallel epoch
            // commit and routing through `CommitCombiner`.
            conn.execute("BEGIN").unwrap();
            assert_eq!(query_i64(&conn, "SELECT bal FROM t WHERE id = 2"), 200);
            conn.execute("UPDATE t SET bal = 111 WHERE id = 1").unwrap();
            conn.execute("COMMIT").unwrap();

            // Step B: standalone serial commit (`push_framed_serial(_, false)`) advances
            // `halves.floor` past Step A.
            conn.execute(format!("CREATE TABLE ddl_after_combiner (id {pk}, v INT)"))
                .unwrap();
            conn.execute("INSERT INTO ddl_after_combiner VALUES (10, 42)")
                .unwrap();

            // Step C: parallel epoch commit (`FLAG_EPOCH_MEMBER`) emits `Op::EpochSeal`.
            conn.execute("UPDATE t SET bal = 333 WHERE id = 1").unwrap();
            conn.execute("INSERT INTO t VALUES (3, 300)").unwrap();

            assert_eq!(query_i64(&conn, "SELECT bal FROM t WHERE id = 1"), 333);
            assert_eq!(query_i64(&conn, "SELECT bal FROM t WHERE id = 3"), 300);
            assert_eq!(
                query_i64(&conn, "SELECT v FROM ddl_after_combiner WHERE id = 10"),
                42
            );
        }

        // Reopen and verify zero dropped `Op::EpochSeal` and zero truncated commits.
        {
            let (_db, conn) = dialect.open_at(&path);
            assert_eq!(
                query_i64(&conn, "SELECT bal FROM t WHERE id = 1"),
                333,
                "{dialect:?}: post-DDL parallel commit was silently truncated on reopen (dropped EpochSeal)"
            );
            assert_eq!(
                query_i64(&conn, "SELECT bal FROM t WHERE id = 2"),
                200,
                "{dialect:?}: row 2 mismatch after reopen"
            );
            assert_eq!(
                query_i64(&conn, "SELECT bal FROM t WHERE id = 3"),
                300,
                "{dialect:?}: post-DDL parallel insert was silently truncated on reopen"
            );
            assert_eq!(
                query_i64(&conn, "SELECT v FROM ddl_after_combiner WHERE id = 10"),
                42,
                "{dialect:?}: DDL table row mismatch after reopen"
            );
        }

        // Case 2: Open parallel epoch (`has_pending_seal() == true`, deferred sync) -> combiner
        // serial commit (must tally as `EpochTally::Member`) -> DDL (`in_open_epoch == true`) ->
        // parallel commit -> durable sync -> close & reopen.
        let path2 = dir
            .path()
            .join(format!("combiner_in_open_epoch_{dialect:?}.db"));
        {
            let (db, conn) = dialect.open_at(&path2);
            conn.execute(format!("CREATE TABLE t (id {pk}, bal INT NOT NULL)"))
                .unwrap();
            conn.execute("INSERT INTO t VALUES (1, 100), (2, 200)")
                .unwrap();
            let storage = conn.versioned_storage().unwrap();
            storage.sync_through(storage.latest_published()).unwrap();

            let def = connect(&db);
            def.set_versioned_deferred_sync(true);

            // Open a parallel epoch without emitting `Op::EpochSeal` yet.
            def.execute("UPDATE t SET bal = 105 WHERE id = 1").unwrap();

            // Combiner serial commit inside the open parallel epoch (`in_open_epoch == true`).
            def.execute("BEGIN").unwrap();
            assert_eq!(query_i64(&def, "SELECT bal FROM t WHERE id = 2"), 200);
            def.execute("UPDATE t SET bal = 222 WHERE id = 1").unwrap();
            def.execute("COMMIT").unwrap();

            // Standalone DDL commit while the open parallel epoch is still unsealed.
            def.execute(format!("CREATE TABLE ddl_mid_epoch (id {pk}, v INT)"))
                .unwrap();

            // Final parallel commit + durable flush sealing the whole open epoch.
            def.execute("UPDATE t SET bal = 444 WHERE id = 1").unwrap();
            drop(def);
            storage.sync_through(storage.latest_published()).unwrap();
        }

        {
            let (_db, conn) = dialect.open_at(&path2);
            assert_eq!(
                query_i64(&conn, "SELECT bal FROM t WHERE id = 1"),
                444,
                "{dialect:?}: open-epoch combiner + DDL + parallel commit truncated on reopen"
            );
            assert_eq!(
                query_i64(&conn, "SELECT COUNT(*) FROM ddl_mid_epoch"),
                0,
                "{dialect:?}: DDL table created mid-epoch missing after reopen"
            );
        }
    }
}

/// REV-W4-B1B-R2 P1 (`AC-NS.2.1`): when a `PointLookupRoute::UniqueIntIndex` delta update
/// (`UPDATE u SET bal = bal + 1 WHERE k = 10`) contends, promotes the row to escrow, and retries
/// on either a fresh autocommit transaction (`!in_txn`) or a renewed explicit `READ COMMITTED`
/// transaction, it must re-resolve `UniqueIntIndex` rather than applying to the stale `rowid`.
/// Do: race a general writer moving `(k = 10, bal = 1000) -> (k = 99, bal = 500)` against
/// contending `UniqueIntIndex` direct delta writers (verified `insn_executed == 0`) in both
/// autocommit and explicit `READ COMMITTED` modes across SQLite `STRICT` and PostgreSQL `BIGINT
/// PRIMARY KEY`. Expect `SELECT bal FROM u WHERE k = 99` to equal `500` on every single round
/// (zero silent corruption of the moved row).
#[test]
fn w4_b1b_unique_int_index_contended_promotion_reresolves_moved_key() {
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    for (dialect, explicit_rc) in [
        (Dialect::Sqlite, false),
        (Dialect::Postgres, false),
        (Dialect::Sqlite, true),
        (Dialect::Postgres, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (db, setup) = dialect.open(&dir);
        let (ddl, init_sql, move_to_99, reset_to_10, other_ddl, other_init) = match dialect {
            Dialect::Postgres => (
                "CREATE TABLE u (k BIGINT PRIMARY KEY, bal BIGINT NOT NULL)",
                "INSERT INTO u (k, bal) VALUES (10, 1000)",
                "UPDATE u SET k = 99, bal = 500 WHERE k = 10",
                "UPDATE u SET k = 10, bal = 1000 WHERE k = 99",
                "CREATE TABLE other (id BIGINT PRIMARY KEY, v BIGINT NOT NULL, tag TEXT)",
                "INSERT INTO other (id, v, tag) VALUES (1, 0, 'a')",
            ),
            Dialect::Sqlite => (
                "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER UNIQUE NOT NULL, bal INTEGER NOT NULL) STRICT",
                "INSERT INTO u (id, k, bal) VALUES (1, 10, 1000)",
                "UPDATE u SET k = 99, bal = 500 WHERE id = 1",
                "UPDATE u SET k = 10, bal = 1000 WHERE id = 1",
                "CREATE TABLE other (id INTEGER PRIMARY KEY, v INTEGER NOT NULL, tag TEXT) STRICT",
                "INSERT INTO other (id, v, tag) VALUES (1, 0, 'a')",
            ),
        };
        setup.execute(ddl).unwrap();
        setup.execute(init_sql).unwrap();
        setup.execute(other_ddl).unwrap();
        setup.execute(other_init).unwrap();

        // Non-vacuity: verify `UPDATE u SET bal = bal + 0 WHERE k = 10` runs via
        // `DirectPlan::CommutativeDeltaUpdate` with 0 VDBE instructions.
        {
            let check = connect(&db);
            let mut s = check
                .prepare("UPDATE u SET bal = bal + 0 WHERE k = 10")
                .unwrap();
            let (insns, res) = run_dml(&mut s);
            res.unwrap();
            assert_eq!(
                insns, 0,
                "{dialect:?} (explicit_rc={explicit_rc}): expected 0-VDBE DirectPlan::CommutativeDeltaUpdate"
            );
        }

        let stop = Arc::new(AtomicBool::new(false));
        let pause_t2 = Arc::new(AtomicBool::new(true));
        let t2_threads = 6usize;
        let noise_threads = 2usize;
        let bar = Arc::new(Barrier::new(t2_threads + noise_threads + 1));
        let t2_attempts = Arc::new(AtomicUsize::new(0));
        let mut hs = Vec::new();

        for n in 0..noise_threads {
            let dbn = Arc::clone(&db);
            let stopn = Arc::clone(&stop);
            let barn = Arc::clone(&bar);
            hs.push(std::thread::spawn(move || {
                let cn = connect(&dbn);
                let sql = if n == 0 {
                    "UPDATE other SET tag = 'b' WHERE id = 1"
                } else {
                    "UPDATE other SET v = v + 1 WHERE id = 1"
                };
                let mut stmt = cn.prepare(sql).unwrap();
                barn.wait();
                while !stopn.load(Ordering::Acquire) {
                    stmt.reset().unwrap();
                    let _ = run_dml(&mut stmt);
                }
            }));
        }

        for _ in 0..t2_threads {
            let db2 = Arc::clone(&db);
            let stop2 = Arc::clone(&stop);
            let pause2 = Arc::clone(&pause_t2);
            let bar2 = Arc::clone(&bar);
            let attempts2 = Arc::clone(&t2_attempts);
            hs.push(std::thread::spawn(move || {
                let c2 = connect(&db2);
                if explicit_rc {
                    c2.set_isolation(Level::ReadCommitted);
                }
                let mut stmt = c2
                    .prepare("UPDATE u SET bal = bal + 1 WHERE k = 10")
                    .unwrap();
                bar2.wait();
                while !stop2.load(Ordering::Acquire) {
                    if pause2.load(Ordering::Acquire) {
                        std::hint::spin_loop();
                        continue;
                    }
                    attempts2.fetch_add(1, Ordering::Relaxed);
                    if explicit_rc {
                        let _ = c2.execute("ROLLBACK");
                        if c2.execute("BEGIN").is_err() {
                            continue;
                        }
                    }
                    stmt.reset().unwrap();
                    let (_, res) = run_dml(&mut stmt);
                    if explicit_rc {
                        if res.is_ok() {
                            let _ = c2.execute("COMMIT");
                        } else {
                            let _ = c2.execute("ROLLBACK");
                        }
                    }
                }
                if explicit_rc {
                    let _ = c2.execute("ROLLBACK");
                }
            }));
        }

        let c1 = connect(&db);
        bar.wait();

        for round in 0..80usize {
            loop {
                let _ = c1.execute("ROLLBACK");
                if c1.execute("BEGIN").is_ok() && c1.execute(move_to_99).is_ok() {
                    break;
                }
                let _ = c1.execute("ROLLBACK");
                std::thread::yield_now();
            }
            pause_t2.store(false, Ordering::Release);
            for _ in 0..((round % 5) * 40 + 40) {
                std::hint::spin_loop();
            }
            c1.execute("COMMIT").unwrap();
            for _ in 0..300 {
                std::hint::spin_loop();
            }
            pause_t2.store(true, Ordering::Release);
            std::thread::sleep(std::time::Duration::from_micros(150));

            let rows = setup
                .prepare("SELECT bal FROM u WHERE k = 99")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(rows.len(), 1, "{dialect:?} round {round}: row k=99 missing");
            let bal = rows[0][0].as_int().unwrap();
            assert_eq!(
                bal, 500,
                "{dialect:?} (explicit_rc={explicit_rc}) round {round}: stale rowid corrupted moved row k=99 to bal={bal}"
            );

            loop {
                if setup.execute(reset_to_10).is_ok() {
                    break;
                }
                std::thread::yield_now();
            }
        }

        stop.store(true, Ordering::Release);
        for h in hs {
            h.join().unwrap();
        }
        assert!(
            t2_attempts.load(Ordering::Relaxed) > 0,
            "{dialect:?} (explicit_rc={explicit_rc}): contending delta writers must execute"
        );
    }
}

/// REV-W4-B1B-R3 P1 Blocker #1 (`AC-NS.2.1`): `op_open_write` must never reuse a versioned
/// `Cursor::Dyn` across `OpenRead -> OpenWrite` without entering `CursorIntent::WriteTree`.
/// Do: promote a PG `BIGINT PRIMARY KEY` row to auto-escrow under contention, wait for all
/// contenders to exit (zero active reservations), then run PK-updating `UPDATE u SET k = 99,
/// bal = 500 WHERE k = 10` (both fresh and via reused prepared statement). Expect `Ok`, exact row
/// movement (`k = 10` absent, `k = 99` has `bal = 500`), and zero `InvalidArgument`.
#[test]
fn w4_b1b_r3_pg_pk_update_after_escrow_promotion_quiesces_via_write_tree_intent() {
    let dir = tempfile::tempdir().unwrap();
    let (db, setup) = Dialect::Postgres.open(&dir);
    setup
        .execute("CREATE TABLE u (k BIGINT PRIMARY KEY, bal BIGINT NOT NULL)")
        .unwrap();
    setup
        .execute("INSERT INTO u (k, bal) VALUES (10, 1000)")
        .unwrap();

    let bar = Arc::new(Barrier::new(4));
    let mut hs = Vec::new();
    for _ in 0..4 {
        let db2 = Arc::clone(&db);
        let b = Arc::clone(&bar);
        hs.push(std::thread::spawn(move || {
            let c = connect(&db2);
            let mut stmt = c
                .prepare("UPDATE u SET bal = bal + 1 WHERE k = 10")
                .unwrap();
            b.wait();
            for _ in 0..200 {
                stmt.reset().unwrap();
                let _ = run_dml(&mut stmt);
            }
        }));
    }
    for h in hs {
        h.join().unwrap();
    }
    assert!(
        setup.versioned_storage().unwrap().escrow_direct_hits() > 0,
        "non-vacuity: row k=10 must have promoted to escrow"
    );

    let c1 = connect(&db);
    let mut upd = c1
        .prepare("UPDATE u SET k = 99, bal = 500 WHERE k = 10")
        .unwrap();
    let (_, res) = run_dml(&mut upd);
    res.expect("PG PK-updating UPDATE must quiesce escrowed row via CursorIntent::WriteTree");
    assert_eq!(c1.changes(), 1);
    assert!(
        setup
            .prepare("SELECT bal FROM u WHERE k = 10")
            .unwrap()
            .run_collect_rows()
            .unwrap()
            .is_empty(),
        "old key k=10 must be removed"
    );
    let rows = setup
        .prepare("SELECT bal FROM u WHERE k = 99")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 500);
}

/// REV-W4-B1B-R3 P1 Blocker #2 (`AC-NS.2.1`): `Switch::execute_direct_point_update`,
/// `execute_direct_point_delete`, and `execute_direct_point_insert` must pin `table_tree` BEFORE
/// checking `row_has_active_escrow` (and never surface internal `InvalidArgument` under concurrent
/// cold-start escrow promotion or duplicate `PointInsert` onto an escrowed row).
#[test]
fn w4_b1b_r3_direct_point_update_delete_insert_pin_before_escrow_check_and_never_return_invalid_arg(
) {
    use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize};

    let dir = tempfile::tempdir().unwrap();
    let (db, setup) = Dialect::Sqlite.open(&dir);
    // No CHECK constraint so `PointUpdate`, `PointDelete`, and `PointInsert` all run 0-VDBE.
    setup
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL, tag TEXT)")
        .unwrap();
    setup
        .execute("INSERT INTO t (id, bal, tag) VALUES (1, 100, 'init'), (2, 100, 'init')")
        .unwrap();

    // Non-vacuity: verify `PointUpdate` runs 0-VDBE before starting contention.
    {
        let c = connect(&db);
        let mut s = c.prepare("UPDATE t SET tag = 'warm' WHERE id = 1").unwrap();
        let (insns, res) = run_dml(&mut s);
        res.unwrap();
        assert_eq!(insns, 0, "PointUpdate must run 0-VDBE");
    }

    let start = Arc::new(Barrier::new(11)); // 8 delta writers + 1 PointUpdate + 1 PointDelete/Insert + 1 dup PointInsert
    let done = Arc::new(AtomicBool::new(false));
    let net_bal1 = Arc::new(AtomicI64::new(0));
    let upd_ok = Arc::new(AtomicUsize::new(0));
    let dup_constraint = Arc::new(AtomicUsize::new(0));
    let bad: Arc<std::sync::Mutex<Vec<String>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut hs = Vec::new();

    for w in 0..8usize {
        let db_c = Arc::clone(&db);
        let bar = Arc::clone(&start);
        let net = Arc::clone(&net_bal1);
        let bad_c = Arc::clone(&bad);
        hs.push(std::thread::spawn(move || {
            let c = connect(&db_c);
            let mut s1 = c
                .prepare("UPDATE t SET bal = bal + 1 WHERE id = 1")
                .unwrap();
            let mut s2 = c
                .prepare("UPDATE t SET bal = bal + 1 WHERE id = 2")
                .unwrap();
            bar.wait();
            for i in 0..120usize {
                let s = if (w + i) % 4 == 0 { &mut s2 } else { &mut s1 };
                s.reset().unwrap();
                match run_dml(s).1 {
                    Ok(()) => {
                        if (w + i) % 4 != 0 {
                            net.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                    Err(
                        LimboError::WriteWriteConflict
                        | LimboError::Busy
                        | LimboError::SerializationFailure,
                    ) => {}
                    Err(e) => bad_c.lock().unwrap().push(format!("delta w{w} i{i}: {e}")),
                }
            }
        }));
    }

    // 0-VDBE PointUpdate racing against cold-start and active escrow promotion on row id=1.
    {
        let db_c = Arc::clone(&db);
        let bar = Arc::clone(&start);
        let done_c = Arc::clone(&done);
        let ok_c = Arc::clone(&upd_ok);
        let bad_c = Arc::clone(&bad);
        hs.push(std::thread::spawn(move || {
            let c = connect(&db_c);
            let mut stmt = c.prepare("UPDATE t SET tag = ?1 WHERE id = 1").unwrap();
            bar.wait();
            let mut i = 0usize;
            while (!done_c.load(Ordering::Acquire) && i < 200)
                || (ok_c.load(Ordering::SeqCst) == 0 && i < 400)
            {
                stmt.reset().unwrap();
                stmt.bind_at(
                    NonZeroUsize::new(1).unwrap(),
                    Value::from_text(format!("g{i}")),
                )
                .unwrap();
                i += 1;
                match run_dml(&mut stmt).1 {
                    Ok(()) => {
                        ok_c.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(
                        LimboError::WriteWriteConflict
                        | LimboError::Busy
                        | LimboError::SerializationFailure,
                    ) => std::thread::yield_now(),
                    Err(e) => bad_c
                        .lock()
                        .unwrap()
                        .push(format!("point_update i{i}: {e}")),
                }
            }
        }));
    }

    // 0-VDBE PointDelete + PointInsert racing against escrow promotion on row id=2.
    {
        let db_c = Arc::clone(&db);
        let bar = Arc::clone(&start);
        let done_c = Arc::clone(&done);
        let bad_c = Arc::clone(&bad);
        hs.push(std::thread::spawn(move || {
            let c = connect(&db_c);
            let mut del = c.prepare("DELETE FROM t WHERE id = 2").unwrap();
            let mut ins = c
                .prepare("INSERT INTO t (id, bal, tag) VALUES (2, 100, 're')")
                .unwrap();
            bar.wait();
            let mut i = 0usize;
            while !done_c.load(Ordering::Acquire) && i < 120 {
                i += 1;
                del.reset().unwrap();
                match run_dml(&mut del).1 {
                    Ok(())
                    | Err(
                        LimboError::WriteWriteConflict
                        | LimboError::Busy
                        | LimboError::SerializationFailure,
                    ) => {}
                    Err(e) => bad_c
                        .lock()
                        .unwrap()
                        .push(format!("point_delete i{i}: {e}")),
                }
                ins.reset().unwrap();
                match run_dml(&mut ins).1 {
                    Ok(())
                    | Err(
                        LimboError::Constraint(_)
                        | LimboError::WriteWriteConflict
                        | LimboError::Busy
                        | LimboError::SerializationFailure,
                    ) => {}
                    Err(e) => bad_c
                        .lock()
                        .unwrap()
                        .push(format!("point_insert2 i{i}: {e}")),
                }
            }
        }));
    }

    // 0-VDBE duplicate PointInsert targeting escrowed row id=1 must surface Constraint, never InvalidArgument.
    {
        let db_c = Arc::clone(&db);
        let bar = Arc::clone(&start);
        let done_c = Arc::clone(&done);
        let dup_c = Arc::clone(&dup_constraint);
        let bad_c = Arc::clone(&bad);
        hs.push(std::thread::spawn(move || {
            let c = connect(&db_c);
            let mut ins = c
                .prepare("INSERT INTO t (id, bal, tag) VALUES (1, 999, 'dup')")
                .unwrap();
            bar.wait();
            let mut i = 0usize;
            while !done_c.load(Ordering::Acquire) && i < 120 {
                i += 1;
                ins.reset().unwrap();
                match run_dml(&mut ins).1 {
                    Err(LimboError::Constraint(_)) => {
                        dup_c.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(
                        LimboError::WriteWriteConflict
                        | LimboError::Busy
                        | LimboError::SerializationFailure,
                    ) => {}
                    other => bad_c
                        .lock()
                        .unwrap()
                        .push(format!("dup_insert i{i}: {other:?}")),
                }
            }
        }));
    }

    let delta_handles = hs.drain(..8).collect::<Vec<_>>();
    for h in delta_handles {
        h.join().unwrap();
    }
    done.store(true, Ordering::Release);
    for h in hs {
        h.join().unwrap();
    }

    let unexpected = bad.lock().unwrap().clone();
    assert!(
        unexpected.is_empty(),
        "unexpected errors under DirectPlan vs escrow promotion race: {unexpected:?}"
    );
    assert!(
        setup.versioned_storage().unwrap().escrow_direct_hits() > 0,
        "non-vacuity: delta writers must hit auto-escrow"
    );
    assert!(
        upd_ok.load(Ordering::SeqCst) > 0,
        "non-vacuity: 0-VDBE PointUpdate must commit against contending escrow writers"
    );
    assert!(
        dup_constraint.load(Ordering::SeqCst) > 0,
        "non-vacuity: duplicate PointInsert onto escrowed row must surface Constraint"
    );
    let bal1 = setup
        .prepare("SELECT bal FROM t WHERE id = 1")
        .unwrap()
        .run_collect_rows()
        .unwrap()[0][0]
        .as_int()
        .unwrap();
    assert_eq!(bal1, 100 + net_bal1.load(Ordering::SeqCst));
}

/// Regression (`AC-NS.2.1`): concurrent `SkipRegistry` probe/install + warm single-lock autocommit
/// `PointUpdate` on a shared `Arc<Connection>` must never ABBA-deadlock (`Switch::state` <->
/// `SkipRegistry::entries`), and concurrent `set_skipping` on the written table must preserve
/// Dekker visibility across distinct connections.
#[test]
fn warm_autocommit_direct_write_and_skipping_concurrent_no_deadlock_and_dekker_visibility() {
    use amphora_engine::skipping::{set_skipping, skipping_candidates, SkipKind};
    use amphora_engine::MemoryIO;
    use std::sync::atomic::AtomicBool;
    use std::time::{Duration, Instant};

    // Part 1: Shared `Arc<Connection>` ABBA deadlock stress.
    {
        let db = Database::open(
            Arc::new(MemoryIO::new()),
            ":memory:",
            OpenOptions::new(Arc::new(SqliteDialect)),
        )
        .unwrap();
        let setup = connect(&db);
        setup
            .execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
            .unwrap();
        setup
            .execute("CREATE TABLE t2 (id INTEGER PRIMARY KEY, a INTEGER NOT NULL, pad TEXT)")
            .unwrap();
        setup.execute("INSERT INTO t1 VALUES (1, 0)").unwrap();
        setup.execute("BEGIN").unwrap();
        for i in 1..=256i64 {
            setup
                .execute(format!("INSERT INTO t2 VALUES ({i}, {i}, 'pad_{i}')"))
                .unwrap();
        }
        setup.execute("COMMIT").unwrap();
        set_skipping(&setup, "t2", "a", Some(SkipKind::ZoneMaps)).unwrap();

        let shared_conn = connect(&db);
        let builder_conn = connect(&db);

        // Warm up `shared_conn`'s `spare_txn` so subsequent updates hit the single-lock path.
        {
            let mut warm = shared_conn
                .prepare("UPDATE t1 SET v = ?1 WHERE id = ?2")
                .unwrap();
            warm.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(1))
                .unwrap();
            warm.bind_at(NonZeroUsize::new(2).unwrap(), Value::from_i64(1))
                .unwrap();
            let (insns, res) = run_dml(&mut warm);
            res.unwrap();
            assert_eq!(insns, 0);
        }

        let stop = Arc::new(AtomicBool::new(false));
        let writer_iters = Arc::new(AtomicU64::new(0));
        let prober_iters = Arc::new(AtomicU64::new(0));
        let zero_vdbe_hits = Arc::new(AtomicU64::new(0));
        let bar = Arc::new(Barrier::new(3));

        let h_writer = {
            let conn = Arc::clone(&shared_conn);
            let stop = Arc::clone(&stop);
            let iters = Arc::clone(&writer_iters);
            let zhits = Arc::clone(&zero_vdbe_hits);
            let bar = Arc::clone(&bar);
            std::thread::spawn(move || {
                let mut stmt = conn.prepare("UPDATE t1 SET v = ?1 WHERE id = ?2").unwrap();
                let p1 = NonZeroUsize::new(1).unwrap();
                let p2 = NonZeroUsize::new(2).unwrap();
                bar.wait();
                for v in 2..8_000i64 {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    stmt.reset().unwrap();
                    stmt.bind_at(p1, Value::from_i64(v)).unwrap();
                    stmt.bind_at(p2, Value::from_i64(1)).unwrap();
                    let (insns, res) = run_dml(&mut stmt);
                    if res.is_ok() && insns == 0 {
                        zhits.fetch_add(1, Ordering::Relaxed);
                    }
                    iters.fetch_add(1, Ordering::Relaxed);
                }
            })
        };

        let h_prober = {
            let conn = Arc::clone(&shared_conn);
            let stop = Arc::clone(&stop);
            let iters = Arc::clone(&prober_iters);
            let bar = Arc::clone(&bar);
            std::thread::spawn(move || {
                bar.wait();
                while !stop.load(Ordering::Relaxed) {
                    let _ = skipping_candidates(&conn, "t2", 10, 50);
                    iters.fetch_add(1, Ordering::Relaxed);
                }
            })
        };

        let h_installer = {
            let conn = Arc::clone(&builder_conn);
            let stop = Arc::clone(&stop);
            let bar = Arc::clone(&bar);
            std::thread::spawn(move || {
                bar.wait();
                while !stop.load(Ordering::Relaxed) {
                    let _ = set_skipping(&conn, "t2", "a", Some(SkipKind::ZoneMaps));
                }
            })
        };

        let started = Instant::now();
        let mut last_w = 0u64;
        let mut last_p = 0u64;
        let mut last_progress = Instant::now();
        while started.elapsed() < Duration::from_secs(10) {
            std::thread::sleep(Duration::from_millis(25));
            let cur_w = writer_iters.load(Ordering::Relaxed);
            let cur_p = prober_iters.load(Ordering::Relaxed);
            if cur_w >= 7_998 {
                break;
            }
            if cur_w != last_w || cur_p != last_p {
                last_w = cur_w;
                last_p = cur_p;
                last_progress = Instant::now();
            } else if last_progress.elapsed() >= Duration::from_secs(3) {
                stop.store(true, Ordering::SeqCst);
                panic!(
                    "ABBA deadlock detected between Switch::state and SkipRegistry::entries: \
                     writer_iters={cur_w} prober_iters={cur_p}"
                );
            }
        }
        stop.store(true, Ordering::SeqCst);
        h_writer.join().unwrap();
        h_prober.join().unwrap();
        h_installer.join().unwrap();
        assert!(zero_vdbe_hits.load(Ordering::Relaxed) > 0);
    }

    // Part 2: DirectSkipGuard Dekker ordering across distinct connections.
    for trial in 0..8usize {
        let db = Database::open(
            Arc::new(MemoryIO::new()),
            ":memory:",
            OpenOptions::new(Arc::new(SqliteDialect)),
        )
        .unwrap();
        let builder = connect(&db);
        let writer = connect(&db);
        let reader = connect(&db);
        builder
            .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER NOT NULL)")
            .unwrap();
        builder.execute("BEGIN").unwrap();
        for i in 1..=200i64 {
            builder
                .execute(format!("INSERT INTO t VALUES ({i}, {i})"))
                .unwrap();
        }
        builder.execute("COMMIT").unwrap();

        let p1 = NonZeroUsize::new(1).unwrap();
        let p2 = NonZeroUsize::new(2).unwrap();
        let mut upd = writer.prepare("UPDATE t SET a = ?1 WHERE id = ?2").unwrap();
        upd.bind_at(p1, Value::from_i64(500)).unwrap();
        upd.bind_at(p2, Value::from_i64(200)).unwrap();
        let (warm_insns, warm_res) = run_dml(&mut upd);
        warm_res.unwrap();
        assert_eq!(warm_insns, 0);

        let bar = Arc::new(Barrier::new(2));
        let b2 = Arc::clone(&bar);
        let builder2 = Arc::clone(&builder);
        let h_build = std::thread::spawn(move || {
            b2.wait();
            set_skipping(&builder2, "t", "a", Some(SkipKind::ZoneMaps)).unwrap();
        });

        bar.wait();
        upd.reset().unwrap();
        upd.bind_at(p1, Value::from_i64(15)).unwrap();
        upd.bind_at(p2, Value::from_i64(199)).unwrap();
        let (_, res) = run_dml(&mut upd);
        res.unwrap();
        h_build.join().unwrap();

        let rows = reader
            .prepare("SELECT id FROM t WHERE a BETWEEN 10 AND 20 ORDER BY id")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        let ids: Vec<i64> = rows.iter().map(|r| r[0].as_int().unwrap()).collect();
        assert!(
            ids.contains(&199),
            "trial {trial}: skipping summary dropped committed warm PointUpdate (ids={ids:?})"
        );
    }
}

/// Regression (`AC-NS.2.1`): under `Level::Serializable`, warm autocommit missing-row `PointUpdate`
/// and `PointDelete` must commit SSI read validation in place with 0 VDBE instructions, report
/// `changes() == 0` / `n_change() == 0` / `total_changes()` delta == 0 across all sync modes and
/// both dialects, and lose 0 rows in the update-then-insert upsert pattern.
#[test]
fn warm_autocommit_serializable_missing_row_noop_reports_zero_changes_and_zero_insns() {
    use amphora_engine::SyncMode;

    let p1 = NonZeroUsize::new(1).unwrap();
    let p2 = NonZeroUsize::new(2).unwrap();

    for dialect in DIALECTS {
        for mode in [SyncMode::Full, SyncMode::Off] {
            for deferred in [false, true] {
                if mode == SyncMode::Off && deferred {
                    continue;
                }
                let dir = tempfile::tempdir().unwrap();
                let (_db, conn) = dialect.open(&dir);
                if deferred {
                    conn.set_versioned_deferred_sync(true);
                } else {
                    conn.set_sync_mode(mode);
                }
                let pk = match dialect {
                    Dialect::Sqlite => "INTEGER PRIMARY KEY",
                    Dialect::Postgres => "BIGINT PRIMARY KEY",
                };
                conn.execute(format!("CREATE TABLE kv (id {pk}, v INT NOT NULL)"))
                    .unwrap();
                conn.execute("INSERT INTO kv VALUES (1, 10), (2, 20)")
                    .unwrap();
                conn.set_isolation(Level::Serializable);

                let upd_sql = format!(
                    "UPDATE kv SET v = {} WHERE id = {}",
                    dialect.param(1),
                    dialect.param(2)
                );
                let del_sql = format!("DELETE FROM kv WHERE id = {}", dialect.param(1));
                let ins_sql = format!(
                    "INSERT INTO kv VALUES ({}, {})",
                    dialect.param(1),
                    dialect.param(2)
                );
                let mut upd = conn.prepare(&upd_sql).unwrap();
                let mut del = conn.prepare(&del_sql).unwrap();
                let mut ins = conn.prepare(&ins_sql).unwrap();

                // Warm up spare_txn with existing-row UPDATE.
                upd.bind_at(p1, Value::from_i64(11)).unwrap();
                upd.bind_at(p2, Value::from_i64(1)).unwrap();
                let (insns, res) = run_dml(&mut upd);
                res.unwrap();
                assert_eq!(insns, 0);
                assert_eq!(upd.n_change(), 1);
                assert_eq!(conn.changes(), 1);

                // Warm missing-row UPDATE must stay 0-VDBE and report 0 changes.
                let tot_before = conn.total_changes();
                upd.reset().unwrap();
                upd.bind_at(p1, Value::from_i64(99)).unwrap();
                upd.bind_at(p2, Value::from_i64(999)).unwrap();
                let (insns, res) = run_dml(&mut upd);
                res.unwrap();
                assert_eq!(
                    insns, 0,
                    "{dialect:?} {mode:?} deferred={deferred} upd miss"
                );
                assert_eq!(upd.n_change(), 0);
                assert_eq!(conn.changes(), 0);
                assert_eq!(conn.total_changes() - tot_before, 0);

                // Re-warm with existing-row DELETE.
                del.bind_at(p1, Value::from_i64(2)).unwrap();
                let (insns, res) = run_dml(&mut del);
                res.unwrap();
                assert_eq!(insns, 0);
                assert_eq!(del.n_change(), 1);
                assert_eq!(conn.changes(), 1);

                // Warm missing-row DELETE must stay 0-VDBE and report 0 changes.
                let tot_before = conn.total_changes();
                del.reset().unwrap();
                del.bind_at(p1, Value::from_i64(999)).unwrap();
                let (insns, res) = run_dml(&mut del);
                res.unwrap();
                assert_eq!(
                    insns, 0,
                    "{dialect:?} {mode:?} deferred={deferred} del miss"
                );
                assert_eq!(del.n_change(), 0);
                assert_eq!(conn.changes(), 0);
                assert_eq!(conn.total_changes() - tot_before, 0);

                // Upsert pattern (`UPDATE`, then `INSERT` if `changes() == 0`) must lose 0 rows.
                conn.execute("DELETE FROM kv").unwrap();
                conn.execute("INSERT INTO kv VALUES (1, 0), (2, 0)")
                    .unwrap();
                for id in [1i64, 10, 2, 20] {
                    upd.reset().unwrap();
                    upd.bind_at(p1, Value::from_i64(id * 100)).unwrap();
                    upd.bind_at(p2, Value::from_i64(id)).unwrap();
                    run_dml(&mut upd).1.unwrap();
                    if conn.changes() == 0 {
                        ins.reset().unwrap();
                        ins.bind_at(p1, Value::from_i64(id)).unwrap();
                        ins.bind_at(p2, Value::from_i64(id * 100)).unwrap();
                        run_dml(&mut ins).1.unwrap();
                    }
                }
                let count = conn
                    .prepare("SELECT COUNT(*) FROM kv")
                    .unwrap()
                    .run_collect_rows()
                    .unwrap()[0][0]
                    .as_int()
                    .unwrap();
                assert_eq!(
                    count, 4,
                    "{dialect:?} {mode:?} deferred={deferred} upsert lost rows"
                );
            }
        }
    }
}

/// Regression: (1) direct `PointUpdate` hitting a small row then falling back to VDBE on a
/// spilled overflow row must report `changes() == 1` (never stale `2`); (2) refused direct writes
/// (`UNIQUE`, `NOT NULL`) must reset `changes()` and `n_change()` to `0`, matching VDBE/SQLite.
#[test]
fn direct_write_spill_fallback_and_refusal_clear_stale_change_counts() {
    use amphora_engine::SyncMode;

    let p1 = NonZeroUsize::new(1).unwrap();
    let p2 = NonZeroUsize::new(2).unwrap();

    // Part 1: Spill-to-overflow fallback after direct hit.
    for (mode, deferred) in [
        (SyncMode::Full, false),
        (SyncMode::Full, true),
        (SyncMode::Off, false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (_db, conn) = Dialect::Sqlite.open(&dir);
        if deferred {
            conn.set_versioned_deferred_sync(true);
        } else {
            conn.set_sync_mode(mode);
        }
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, big TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'small')").unwrap();
        conn.execute(format!("INSERT INTO t VALUES (2, '{}')", "s".repeat(9000)))
            .unwrap();
        let mut upd = conn.prepare("UPDATE t SET big = ?1 WHERE id = ?2").unwrap();

        upd.bind_at(p1, Value::from_text("x")).unwrap();
        upd.bind_at(p2, Value::from_i64(1)).unwrap();
        let (insns1, res1) = run_dml(&mut upd);
        res1.unwrap();
        assert_eq!(insns1, 0);
        assert_eq!((upd.n_change(), conn.changes()), (1, 1));

        let tot_before = conn.total_changes();
        upd.reset().unwrap();
        upd.bind_at(p1, Value::from_text("y")).unwrap();
        upd.bind_at(p2, Value::from_i64(2)).unwrap();
        let (_, res2) = run_dml(&mut upd);
        res2.unwrap();
        assert_eq!(
            (
                upd.n_change(),
                conn.changes(),
                conn.total_changes() - tot_before
            ),
            (1, 1, 1),
            "mode={mode:?} deferred={deferred} spill fallback leaked stale change count"
        );
    }

    // Part 2: Refused direct writes (UNIQUE + NOT NULL) clear `changes()` to 0.
    for dialect in DIALECTS {
        let dir = tempfile::tempdir().unwrap();
        let (_db, conn) = dialect.open(&dir);
        let pk = match dialect {
            Dialect::Sqlite => "INTEGER PRIMARY KEY",
            Dialect::Postgres => "BIGINT PRIMARY KEY",
        };
        conn.execute(format!("CREATE TABLE u (id {pk}, name TEXT NOT NULL)"))
            .unwrap();
        let ins_sql = format!(
            "INSERT INTO u VALUES ({}, {})",
            dialect.param(1),
            dialect.param(2)
        );
        let mut ins = conn.prepare(&ins_sql).unwrap();

        // Successful direct insert sets changes() == 1.
        ins.bind_at(p1, Value::from_i64(1)).unwrap();
        ins.bind_at(p2, Value::from_text("ok")).unwrap();
        let (insns, res) = run_dml(&mut ins);
        res.unwrap();
        assert_eq!(insns, 0);
        assert_eq!(conn.changes(), 1);

        // Duplicate PK refusal must reset changes() == 0.
        ins.reset().unwrap();
        ins.bind_at(p1, Value::from_i64(1)).unwrap();
        ins.bind_at(p2, Value::from_text("dup")).unwrap();
        let (_, dup_res) = run_dml(&mut ins);
        assert!(dup_res.is_err(), "{dialect:?}: duplicate PK must fail");
        assert_eq!(
            conn.changes(),
            0,
            "{dialect:?}: duplicate PK must clear changes()"
        );
        assert_eq!(
            ins.n_change(),
            0,
            "{dialect:?}: duplicate PK must clear n_change()"
        );

        // Re-set changes() == 1 with another valid insert.
        ins.reset().unwrap();
        ins.bind_at(p1, Value::from_i64(2)).unwrap();
        ins.bind_at(p2, Value::from_text("ok2")).unwrap();
        run_dml(&mut ins).1.unwrap();
        assert_eq!(conn.changes(), 1);

        // NOT NULL refusal must reset changes() == 0.
        ins.reset().unwrap();
        ins.bind_at(p1, Value::from_i64(3)).unwrap();
        ins.bind_at(p2, Value::Null).unwrap();
        let (_, nn_res) = run_dml(&mut ins);
        assert!(nn_res.is_err(), "{dialect:?}: NOT NULL violation must fail");
        assert_eq!(
            conn.changes(),
            0,
            "{dialect:?}: NOT NULL must clear changes()"
        );
        assert_eq!(
            ins.n_change(),
            0,
            "{dialect:?}: NOT NULL must clear n_change()"
        );
    }
}

/// Regression (`AC-NS.2.1`): an equal-cookie `Storage::install_snapshot` while a connection holds
/// a `ReadBurstGuard` must never let a warm direct write commit into the retired generation and
/// silently drop an acknowledged write.
#[test]
fn warm_direct_write_across_equal_cookie_install_snapshot_never_silently_loses_write() {
    use amphora_engine::MemoryIO;

    let db = Database::open(
        Arc::new(MemoryIO::new()),
        ":memory:",
        OpenOptions::new(Arc::new(SqliteDialect)),
    )
    .unwrap();
    let conn = connect(&db);
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 100)").unwrap();

    let storage = conn.versioned_storage().unwrap();
    let mut snap_bytes = Vec::new();
    storage.write_snapshot(&mut snap_bytes).unwrap();

    let p1 = NonZeroUsize::new(1).unwrap();
    let p2 = NonZeroUsize::new(2).unwrap();
    let mut upd = conn.prepare("UPDATE t SET v = ?1 WHERE id = ?2").unwrap();
    upd.bind_at(p1, Value::from_i64(200)).unwrap();
    upd.bind_at(p2, Value::from_i64(1)).unwrap();
    let (warm_insns, warm_res) = run_dml(&mut upd);
    warm_res.unwrap();
    assert_eq!(warm_insns, 0);

    // Pin gen-0 with a ReadBurstGuard while swapping storage_gen 0 -> 1 with identical cookie.
    let burst = conn.begin_read_burst().unwrap().expect("read burst");
    let (new_gen, _) = storage
        .install_snapshot(&snap_bytes[..], None, None)
        .unwrap();
    assert_eq!(new_gen, 1);

    upd.reset().unwrap();
    upd.bind_at(p1, Value::from_i64(999)).unwrap();
    upd.bind_at(p2, Value::from_i64(1)).unwrap();
    let (_, upd_res) = run_dml(&mut upd);
    assert!(
        matches!(upd_res, Err(LimboError::SchemaConflict)),
        "write on retired generation must be refused with SchemaConflict, got {upd_res:?}"
    );
    assert_eq!(conn.changes(), 0);
    drop(burst);

    // Active gen-1 still holds snapshot value 100, and subsequent writes after burst release land on gen-1.
    let reader = connect(&db);
    let v_before = reader
        .prepare("SELECT v FROM t WHERE id = 1")
        .unwrap()
        .run_collect_rows()
        .unwrap()[0][0]
        .as_int()
        .unwrap();
    assert_eq!(v_before, 100);

    upd.reset().unwrap();
    upd.bind_at(p1, Value::from_i64(999)).unwrap();
    upd.bind_at(p2, Value::from_i64(1)).unwrap();
    run_dml(&mut upd).1.unwrap();
    assert_eq!(conn.changes(), 1);
    let v_after = reader
        .prepare("SELECT v FROM t WHERE id = 1")
        .unwrap()
        .run_collect_rows()
        .unwrap()[0][0]
        .as_int()
        .unwrap();
    assert_eq!(v_after, 999);
}

/// Regression (`AC-NS.2.1`): concurrent `DROP TABLE` during warm direct `PointUpdate`,
/// `PointDelete`, and `PointInsert` must surface `SchemaConflict` / clean schema errors, never
/// `InternalError("versioned storage: no tree ...")`.
#[test]
fn concurrent_drop_table_during_warm_direct_writes_never_surfaces_no_tree_internal_error() {
    use amphora_engine::MemoryIO;

    let p1 = NonZeroUsize::new(1).unwrap();
    let p2 = NonZeroUsize::new(2).unwrap();
    let mut bad_errors = Vec::new();

    for trial in 0..8usize {
        let db = Database::open(
            Arc::new(MemoryIO::new()),
            ":memory:",
            OpenOptions::new(Arc::new(SqliteDialect)),
        )
        .unwrap();
        let setup = connect(&db);
        setup
            .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
            .unwrap();
        setup.execute("INSERT INTO t VALUES (1, 10)").unwrap();

        let bar = Arc::new(Barrier::new(2));
        let b2 = Arc::clone(&bar);
        let db2 = Arc::clone(&db);
        let h_drop = std::thread::spawn(move || {
            let c = connect(&db2);
            b2.wait();
            loop {
                match c.execute("DROP TABLE t") {
                    Ok(()) => break,
                    Err(
                        LimboError::Busy
                        | LimboError::WriteWriteConflict
                        | LimboError::SerializationFailure
                        | LimboError::SchemaConflict,
                    ) => continue,
                    Err(e) => panic!("unexpected DROP TABLE error: {e:?}"),
                }
            }
        });

        let writer = connect(&db);
        let mut upd = writer.prepare("UPDATE t SET v = ?1 WHERE id = ?2").unwrap();
        upd.bind_at(p1, Value::from_i64(11)).unwrap();
        upd.bind_at(p2, Value::from_i64(1)).unwrap();
        run_dml(&mut upd).1.unwrap();

        bar.wait();
        for k in 12..400i64 {
            upd.reset().unwrap();
            upd.bind_at(p1, Value::from_i64(k)).unwrap();
            upd.bind_at(p2, Value::from_i64(1)).unwrap();
            match run_dml(&mut upd).1 {
                Ok(()) => {}
                Err(
                    LimboError::SchemaConflict
                    | LimboError::WriteWriteConflict
                    | LimboError::SerializationFailure
                    | LimboError::ParseError(_)
                    | LimboError::SqlError(_),
                ) => break,
                Err(e) => {
                    bad_errors.push(format!("trial {trial} k={k}: {e:?}"));
                    break;
                }
            }
        }
        h_drop.join().unwrap();
    }
    assert!(
        bad_errors.is_empty(),
        "concurrent DROP TABLE during warm direct PointUpdate surfaced non-schema error: {bad_errors:?}"
    );
}

/// Regression (`AC-NS.2.1`): concurrent `CREATE INDEX` during warm autocommit `PointInsert` and
/// `PointUpdate` must never commit rows after the DDL timestamp without maintaining the new
/// secondary index (never `Corrupt("IdxDelete: no matching index entry found...")` or
/// `table != INDEXED BY`).
#[test]
fn concurrent_create_index_with_warm_direct_point_writes_never_corrupts_index() {
    use amphora_engine::MemoryIO;
    use std::sync::atomic::AtomicBool;

    let p1 = NonZeroUsize::new(1).unwrap();
    let p2 = NonZeroUsize::new(2).unwrap();

    for trial in 0..40usize {
        let db = Database::open(
            Arc::new(MemoryIO::new()),
            ":memory:",
            OpenOptions::new(Arc::new(SqliteDialect)),
        )
        .unwrap();
        let setup = connect(&db);
        setup
            .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
            .unwrap();
        setup
            .execute("INSERT INTO t VALUES (1, 10), (2, 20)")
            .unwrap();

        let bar = Arc::new(Barrier::new(4));
        let stop = Arc::new(AtomicBool::new(false));
        let errs: Arc<std::sync::Mutex<Vec<String>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut hs = Vec::new();

        // Warm PointInsert writer
        {
            let db2 = Arc::clone(&db);
            let b = Arc::clone(&bar);
            let stop2 = Arc::clone(&stop);
            let errs2 = Arc::clone(&errs);
            hs.push(std::thread::spawn(move || {
                let c = connect(&db2);
                let mut s = c.prepare("INSERT INTO t VALUES (?1, ?2)").unwrap();
                s.bind_at(p1, Value::from_i64(100)).unwrap();
                s.bind_at(p2, Value::from_i64(100)).unwrap();
                let (warm_insns, warm_res) = run_dml(&mut s);
                warm_res.unwrap();
                assert_eq!(warm_insns, 0, "warm PointInsert must run 0-VDBE");
                b.wait();
                let mut id = 101i64;
                while !stop2.load(Ordering::Relaxed) && id < 600 {
                    s.reset().unwrap();
                    s.bind_at(p1, Value::from_i64(id)).unwrap();
                    s.bind_at(p2, Value::from_i64(id * 10)).unwrap();
                    match run_dml(&mut s).1 {
                        Ok(())
                        | Err(
                            LimboError::SchemaConflict
                            | LimboError::WriteWriteConflict
                            | LimboError::SerializationFailure
                            | LimboError::Busy,
                        ) => {}
                        Err(e) => errs2
                            .lock()
                            .unwrap()
                            .push(format!("ins t{trial} id{id}: {e:?}")),
                    }
                    id += 1;
                }
            }));
        }

        // Warm PointUpdate writer
        {
            let db2 = Arc::clone(&db);
            let b = Arc::clone(&bar);
            let stop2 = Arc::clone(&stop);
            let errs2 = Arc::clone(&errs);
            hs.push(std::thread::spawn(move || {
                let c = connect(&db2);
                let mut s = c.prepare("UPDATE t SET v = ?1 WHERE id = ?2").unwrap();
                s.bind_at(p1, Value::from_i64(11)).unwrap();
                s.bind_at(p2, Value::from_i64(1)).unwrap();
                let (warm_insns, warm_res) = run_dml(&mut s);
                warm_res.unwrap();
                assert_eq!(warm_insns, 0, "warm PointUpdate must run 0-VDBE");
                b.wait();
                let mut k = 12i64;
                while !stop2.load(Ordering::Relaxed) && k < 600 {
                    s.reset().unwrap();
                    s.bind_at(p1, Value::from_i64(k)).unwrap();
                    s.bind_at(p2, Value::from_i64(1)).unwrap();
                    match run_dml(&mut s).1 {
                        Ok(())
                        | Err(
                            LimboError::SchemaConflict
                            | LimboError::WriteWriteConflict
                            | LimboError::SerializationFailure
                            | LimboError::Busy,
                        ) => {}
                        Err(e) => errs2
                            .lock()
                            .unwrap()
                            .push(format!("upd t{trial} k{k}: {e:?}")),
                    }
                    k += 1;
                }
            }));
        }

        // Concurrent CREATE INDEX DDL thread
        {
            let db2 = Arc::clone(&db);
            let b = Arc::clone(&bar);
            let stop2 = Arc::clone(&stop);
            let errs2 = Arc::clone(&errs);
            hs.push(std::thread::spawn(move || {
                let c = connect(&db2);
                b.wait();
                loop {
                    match c.execute("CREATE INDEX idx_v ON t(v)") {
                        Ok(()) => break,
                        Err(
                            LimboError::WriteWriteConflict
                            | LimboError::SerializationFailure
                            | LimboError::SchemaConflict
                            | LimboError::Busy,
                        ) => continue,
                        Err(e) => {
                            errs2.lock().unwrap().push(format!("ddl t{trial}: {e:?}"));
                            break;
                        }
                    }
                }
                std::thread::sleep(std::time::Duration::from_millis(2));
                stop2.store(true, Ordering::SeqCst);
            }));
        }

        bar.wait();
        for h in hs {
            h.join().unwrap();
        }
        let errs = errs.lock().unwrap();
        assert!(
            errs.is_empty(),
            "trial {trial}: unexpected errors during concurrent CREATE INDEX: {errs:?}"
        );
        let full_rows = setup
            .prepare("SELECT id, v FROM t ORDER BY id")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        let idx_rows = setup
            .prepare("SELECT id, v FROM t INDEXED BY idx_v ORDER BY id")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            full_rows, idx_rows,
            "trial {trial}: table scan diverged from INDEXED BY idx_v"
        );
    }
}

/// Regression (`AC-NS.2.1`): `DirectPlan::{PointUpdate, PointDelete, PointInsert,
/// CommutativeDeltaUpdate}` inside an explicit transaction after `FreshCopySession` stages a
/// fresh tree must demote staged fresh trees before mutating so updates/deletes/inserts never
/// miss staged rows or get lost on `COMMIT` / reopen.
#[test]
fn direct_plan_mutations_in_explicit_txn_after_staged_fresh_copy_demote_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("staged_fresh_direct.db");
    let path_str = db_path.to_str().unwrap();

    let p1 = NonZeroUsize::new(1).unwrap();
    let p2 = NonZeroUsize::new(2).unwrap();

    // Helper: stage 10 fresh-copied rows (ids 1..=10, v = 10..=100) inside an explicit txn.
    let stage_fresh = |conn: &Arc<Connection>, table: &str| {
        conn.execute("BEGIN").unwrap();
        let mut fc = conn
            .try_begin_fresh_copy(table, Some(&["v"]))
            .unwrap()
            .expect("empty table in explicit txn must open FreshCopySession");
        for i in 1..=10i64 {
            fc.push_owned_row(&[Value::from_i64(i * 10)]).unwrap();
        }
        assert_eq!(fc.finish().unwrap(), 10);
    };

    {
        let db = Database::open(
            Arc::new(PlatformIO::new().unwrap()),
            path_str,
            OpenOptions::new(Arc::new(SqliteDialect)),
        )
        .unwrap();
        let conn = connect(&db);

        // 1. PointUpdate immediately after staged FreshCopySession in same explicit txn.
        conn.execute("CREATE TABLE t_upd (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
            .unwrap();
        let mut upd = conn
            .prepare("UPDATE t_upd SET v = ?1 WHERE id = ?2")
            .unwrap();
        stage_fresh(&conn, "t_upd");
        upd.bind_at(p1, Value::from_i64(999)).unwrap();
        upd.bind_at(p2, Value::from_i64(1)).unwrap();
        let (insns, res) = run_dml(&mut upd);
        res.unwrap();
        assert_eq!(
            insns, 0,
            "PointUpdate after fresh copy must stay on DirectPlan"
        );
        assert_eq!(conn.changes(), 1);
        conn.execute("COMMIT").unwrap();

        // 2. PointDelete immediately after staged FreshCopySession in same explicit txn.
        conn.execute("CREATE TABLE t_del (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
            .unwrap();
        let mut del = conn.prepare("DELETE FROM t_del WHERE id = ?1").unwrap();
        stage_fresh(&conn, "t_del");
        del.bind_at(p1, Value::from_i64(2)).unwrap();
        let (insns, res) = run_dml(&mut del);
        res.unwrap();
        assert_eq!(
            insns, 0,
            "PointDelete after fresh copy must stay on DirectPlan"
        );
        assert_eq!(conn.changes(), 1);
        conn.execute("COMMIT").unwrap();

        // 3. PointInsert (explicit AND auto-rowid) immediately after staged FreshCopySession.
        conn.execute("CREATE TABLE t_ins (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
            .unwrap();
        let mut ins_exp = conn
            .prepare("INSERT INTO t_ins (id, v) VALUES (?1, ?2)")
            .unwrap();
        let mut ins_auto = conn.prepare("INSERT INTO t_ins (v) VALUES (?1)").unwrap();
        stage_fresh(&conn, "t_ins");
        ins_exp.bind_at(p1, Value::from_i64(20)).unwrap();
        ins_exp.bind_at(p2, Value::from_i64(200)).unwrap();
        let (insns, res) = run_dml(&mut ins_exp);
        res.unwrap();
        assert_eq!(
            insns, 0,
            "explicit PointInsert after fresh copy must stay on DirectPlan"
        );
        ins_auto.bind_at(p1, Value::from_i64(210)).unwrap();
        let (insns, res) = run_dml(&mut ins_auto);
        res.unwrap();
        assert_eq!(
            insns, 0,
            "auto-rowid PointInsert after fresh copy must stay on DirectPlan"
        );
        conn.execute("COMMIT").unwrap();

        // 4. CommutativeDeltaUpdate immediately after staged FreshCopySession.
        conn.execute("CREATE TABLE t_delta (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
            .unwrap();
        let mut delta = conn
            .prepare("UPDATE t_delta SET v = v + ?1 WHERE id = ?2")
            .unwrap();
        stage_fresh(&conn, "t_delta");
        delta.bind_at(p1, Value::from_i64(7)).unwrap();
        delta.bind_at(p2, Value::from_i64(3)).unwrap();
        let (insns, res) = run_dml(&mut delta);
        res.unwrap();
        assert_eq!(
            insns, 0,
            "CommutativeDeltaUpdate after fresh copy must stay on DirectPlan"
        );
        assert_eq!(conn.changes(), 1);
        conn.execute("COMMIT").unwrap();
    }

    // Reopen from disk to prove redo and durable storage match exact post-mutation rows.
    let db = Database::open(
        Arc::new(PlatformIO::new().unwrap()),
        path_str,
        OpenOptions::new(Arc::new(SqliteDialect)),
    )
    .unwrap();
    let conn = connect(&db);

    let upd_rows = conn
        .prepare("SELECT id, v FROM t_upd ORDER BY id")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(upd_rows.len(), 10);
    assert_eq!(upd_rows[0], vec![Value::from_i64(1), Value::from_i64(999)]);
    assert_eq!(upd_rows[9], vec![Value::from_i64(10), Value::from_i64(100)]);

    let del_rows = conn
        .prepare("SELECT id, v FROM t_del ORDER BY id")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(del_rows.len(), 9);
    assert!(del_rows.iter().all(|r| r[0] != Value::from_i64(2)));

    let ins_rows = conn
        .prepare("SELECT id, v FROM t_ins ORDER BY id")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(ins_rows.len(), 12);
    assert_eq!(
        ins_rows[10],
        vec![Value::from_i64(20), Value::from_i64(200)]
    );
    assert_eq!(
        ins_rows[11],
        vec![Value::from_i64(21), Value::from_i64(210)]
    );

    let delta_rows = conn
        .prepare("SELECT id, v FROM t_delta ORDER BY id")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(delta_rows.len(), 10);
    assert_eq!(delta_rows[2], vec![Value::from_i64(3), Value::from_i64(37)]);
}

/// Regression (`T-PG.9.3`, `AC-NS.2.1`): mixing multi-row VDBE `INSERT`, warm
/// `DirectPlan::PointInsert`, and `FreshCopySession` on a PK-less PostgreSQL table must share
/// one rowid allocator (`VTree::rowid_alloc`) and never collide or overwrite existing rows.
#[test]
fn postgres_dialect_mixed_vdbe_direct_and_fresh_copy_auto_rowids_never_collide() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = Dialect::Postgres.open(&dir);
    let p1 = NonZeroUsize::new(1).unwrap();
    let p2 = NonZeroUsize::new(2).unwrap();

    // Case 1: VDBE multi-row -> DirectPlan::PointInsert -> FreshCopySession (live wave) -> VDBE multi-row.
    conn.execute("CREATE TABLE pg_mix (a INTEGER NOT NULL, tag TEXT NOT NULL)")
        .unwrap();
    conn.execute("INSERT INTO pg_mix VALUES (1, 'v1'), (2, 'v2')")
        .unwrap();

    let mut direct_ins = conn.prepare("INSERT INTO pg_mix VALUES (?1, ?2)").unwrap();
    for (a, tag) in [(3i64, "d3"), (4, "d4")] {
        direct_ins.reset().unwrap();
        direct_ins.bind_at(p1, Value::from_i64(a)).unwrap();
        direct_ins.bind_at(p2, Value::from_text(tag)).unwrap();
        let (insns, res) = run_dml(&mut direct_ins);
        res.unwrap();
        assert_eq!(insns, 0, "DirectPlan::PointInsert must run 0-VDBE");
    }

    conn.execute("BEGIN").unwrap();
    let mut fc = conn
        .try_begin_fresh_copy("pg_mix", None)
        .unwrap()
        .expect("PK-less PG table must open FreshCopySession");
    fc.push_owned_row(&[Value::from_i64(5), Value::from_text("c5")])
        .unwrap();
    fc.push_owned_row(&[Value::from_i64(6), Value::from_text("c6")])
        .unwrap();
    assert_eq!(fc.finish().unwrap(), 2);
    conn.execute("COMMIT").unwrap();

    // Multi-row VDBE INSERT after DirectPlan + FreshCopySession must NOT collide on rowids 3..6.
    conn.execute("INSERT INTO pg_mix VALUES (7, 'v7'), (8, 'v8')")
        .unwrap();

    let rows = conn
        .prepare("SELECT a, tag FROM pg_mix ORDER BY a")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    let expected: Vec<Vec<Value>> = [
        (1, "v1"),
        (2, "v2"),
        (3, "d3"),
        (4, "d4"),
        (5, "c5"),
        (6, "c6"),
        (7, "v7"),
        (8, "v8"),
    ]
    .into_iter()
    .map(|(a, t)| vec![Value::from_i64(a), Value::from_text(t)])
    .collect();
    assert_eq!(rows, expected);

    // Case 2: Empty table -> FreshCopySession fresh tree -> VDBE multi-row -> DirectPlan -> VDBE.
    conn.execute("CREATE TABLE pg_fresh (a INTEGER NOT NULL, tag TEXT NOT NULL)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    let mut fc2 = conn
        .try_begin_fresh_copy("pg_fresh", None)
        .unwrap()
        .expect("empty PK-less PG table must open FreshCopySession");
    for i in 1..=4i64 {
        fc2.push_owned_row(&[Value::from_i64(i), Value::from_text(format!("f{i}"))])
            .unwrap();
    }
    assert_eq!(fc2.finish().unwrap(), 4);
    conn.execute("COMMIT").unwrap();

    conn.execute("INSERT INTO pg_fresh VALUES (5, 'v5'), (6, 'v6')")
        .unwrap();
    let mut direct_ins2 = conn
        .prepare("INSERT INTO pg_fresh VALUES (?1, ?2)")
        .unwrap();
    direct_ins2.bind_at(p1, Value::from_i64(7)).unwrap();
    direct_ins2.bind_at(p2, Value::from_text("d7")).unwrap();
    let (insns, res) = run_dml(&mut direct_ins2);
    res.unwrap();
    assert_eq!(
        insns, 0,
        "DirectPlan::PointInsert on pg_fresh must run 0-VDBE"
    );
    conn.execute("INSERT INTO pg_fresh VALUES (8, 'v8'), (9, 'v9')")
        .unwrap();

    let rows2 = conn
        .prepare("SELECT a, tag FROM pg_fresh ORDER BY a")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows2.len(), 9);
    for (idx, row) in rows2.iter().enumerate() {
        assert_eq!(row[0], Value::from_i64(i64::try_from(idx + 1).unwrap()));
    }

    // Case 3 (P0 exact silent-overwrite repro): PG table with PRIMARY KEY (a):
    // bulk_insert_rows (1 row) -> DirectPlan::PointInsert (1 row) -> bulk_insert_rows (300 rows)
    // must yield 302 rows with every PK lookup matching the exact row (zero silent overwrite).
    conn.execute("CREATE TABLE led (a INTEGER NOT NULL PRIMARY KEY, b INTEGER, src TEXT)")
        .unwrap();
    let bulk_opts = amphora_engine::BulkInsertOpts::default();
    let copy1 = [vec![
        Value::from_i64(1),
        Value::from_i64(1),
        Value::from_text("copy"),
    ]];
    let out1 = conn
        .bulk_insert_rows("led", None, &copy1, bulk_opts)
        .unwrap();
    assert_eq!(out1.rows_inserted, 1);

    let p3 = NonZeroUsize::new(3).unwrap();
    let mut pk_ins = conn.prepare("INSERT INTO led VALUES (?1, ?2, ?3)").unwrap();
    pk_ins.bind_at(p1, Value::from_i64(1001)).unwrap();
    pk_ins.bind_at(p2, Value::from_i64(1001)).unwrap();
    pk_ins.bind_at(p3, Value::from_text("insert")).unwrap();
    let (insns, res) = run_dml(&mut pk_ins);
    res.unwrap();
    assert_eq!(insns, 0, "PG PK PointInsert must run 0-VDBE");

    let copy300: Vec<Vec<Value>> = (2001..2301i64)
        .map(|i| {
            vec![
                Value::from_i64(i),
                Value::from_i64(i),
                Value::from_text("copy"),
            ]
        })
        .collect();
    let out2 = conn
        .bulk_insert_rows("led", None, &copy300, bulk_opts)
        .unwrap();
    assert_eq!(out2.rows_inserted, 300);

    let total_rows = conn
        .prepare("SELECT COUNT(*) FROM led")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(total_rows, vec![vec![Value::from_i64(302)]]);

    let inserted_row = conn
        .prepare("SELECT a, b, src FROM led WHERE a = 1001")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        inserted_row,
        vec![vec![
            Value::from_i64(1001),
            Value::from_i64(1001),
            Value::from_text("insert"),
        ]]
    );
    for key in [1i64, 1001, 2001, 2150, 2300] {
        let got = conn
            .prepare(format!("SELECT a, b FROM led WHERE a = {key}"))
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(got, vec![vec![Value::from_i64(key), Value::from_i64(key)]]);
    }
}

/// Regression (`AC-NS.2.1`, `B1a`, `B1b`): under PostgreSQL `ReadCommitted` and `Serializable`
/// isolation, `CREATE INDEX` must enforce strict precision validation (refusing `SerializationFailure`
/// when a concurrent direct `PointInsert` commits on the source table, even after a `READ COMMITTED`
/// follow-up `SELECT 1`), and an open `FreshCopySession` (empty staged-fresh and seeded live-wave)
/// must refuse `SchemaConflict` when a concurrent `CREATE INDEX` commits before flush/finish.
#[test]
fn b1a_b1b_pg_isolation_create_index_and_open_fresh_copy_enforce_strict_validation() {
    use amphora_engine::storage::versioned::switch::Level;
    use amphora_engine::{MemoryIO, PostgresDialect};

    let p1 = NonZeroUsize::new(1).unwrap();
    let p2 = NonZeroUsize::new(2).unwrap();

    for level in [Level::ReadCommitted, Level::Serializable] {
        let db = Database::open(
            Arc::new(MemoryIO::new()),
            ":memory:",
            OpenOptions::new(Arc::new(PostgresDialect::new())),
        )
        .unwrap();
        let a = connect(&db);
        let b = connect(&db);
        a.set_isolation(level);
        b.set_isolation(level);

        // B1a: explicit BEGIN; CREATE INDEX; <concurrent PointInsert>; SELECT 1; COMMIT -> SerializationFailure.
        a.execute("CREATE TABLE t (n BIGINT, s TEXT)").unwrap();
        a.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
            .unwrap();
        a.execute("BEGIN").unwrap();
        a.execute("CREATE INDEX t_s ON t(s)").unwrap();

        let mut ins = b.prepare("INSERT INTO t VALUES (?1, ?2)").unwrap();
        ins.bind_at(p1, Value::from_i64(3)).unwrap();
        ins.bind_at(p2, Value::from_text("concurrent")).unwrap();
        let (_, ins_res) = run_dml(&mut ins);
        ins_res.unwrap();

        assert_eq!(
            a.prepare("SELECT 1").unwrap().run_collect_rows().unwrap(),
            vec![vec![Value::from_i64(1)]]
        );
        let commit_res = a.execute("COMMIT");
        assert!(
            matches!(commit_res, Err(LimboError::SerializationFailure)),
            "{level:?}: CREATE INDEX beside concurrent INSERT must fail SerializationFailure, got {commit_res:?}"
        );
        let _ = a.execute("ROLLBACK");

        // B1b: open FreshCopySession (empty staged-fresh & seeded live-wave) beside CREATE INDEX -> SchemaConflict.
        for (table, seeded) in [("fc_empty", false), ("fc_seeded", true)] {
            a.execute(format!("CREATE TABLE {table} (n BIGINT, s TEXT)"))
                .unwrap();
            if seeded {
                a.execute(format!("INSERT INTO {table} VALUES (1, 'old')"))
                    .unwrap();
            }
            a.execute("BEGIN").unwrap();
            let mut fc = a
                .try_begin_fresh_copy(table, None)
                .unwrap()
                .expect("eligible table must open FreshCopySession");
            b.execute(format!("CREATE INDEX {table}_s ON {table}(s)"))
                .unwrap();
            fc.push_owned_row(&[Value::from_i64(2), Value::from_text("late")])
                .unwrap();
            let finish_res = fc.finish();
            assert!(
                matches!(finish_res, Err(LimboError::SchemaConflict)),
                "{level:?} {table}: open FreshCopySession after concurrent CREATE INDEX must fail SchemaConflict, got {finish_res:?}"
            );
            a.execute("ROLLBACK").unwrap();
        }
    }
}
