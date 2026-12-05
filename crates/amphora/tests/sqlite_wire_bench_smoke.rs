//! The real-connection SQLite wire benchmark's harness (SQLITE-W1; T-T1.3.1), run against a real
//! `amphora start`: all three pgbench workloads over TCP and the local socket complete with no
//! error, every acknowledged write is in the database while the server runs and again after it is
//! killed and restarted, and the harness's check reports a write the database lost.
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

#[path = "../examples/sqlite_wire_bench.rs"]
pub mod wire;

use std::path::{Path, PathBuf};

use amphora_api::Value;
use wire::{
    Client, Config, Mismatch, RunSpec, Scale, Server, Stop, Transport, Workload, statement,
};

const OPS: u64 = 20;

fn amphora_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_amphora"))
}

fn one_integer(client: &mut Client, sql: &str) -> i64 {
    let table = client.read(statement(sql, Vec::new())).unwrap();
    match &table.rows[..] {
        [row] => match &row[..] {
            [Value::Integer(v)] => *v,
            [Value::Null] => 0,
            other => panic!("{sql}: {other:?}"),
        },
        rows => panic!("{sql}: {} rows", rows.len()),
    }
}

/// T-T1.3.1 (acknowledged writes survive a crash), SQLITE-W1's harness: do `select_only`,
/// `simple_update` and `tpcb` over TCP and the local socket with 1 and 3 clients, 20 operations
/// each, then kill the server and restart it; expect no error, every operation counted, and the
/// database to hold exactly the acknowledged writes both before and after the kill, by the
/// harness's ledger and by pgbench's own invariants read on a fresh restart.
#[test]
fn every_workload_over_tcp_and_uds_keeps_every_acknowledged_write_across_a_kill() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let clients = [1usize, 3];
    let config = Config {
        amphora_bin: amphora_bin(),
        data: data.clone(),
        clients: clients.to_vec(),
        scale: Scale::new(1).unwrap(),
        stop: Stop::Ops(OPS),
        transports: vec![Transport::Tcp, Transport::Uds],
        workloads: Workload::ALL.to_vec(),
        seed: 7,
    };
    let mut jsonl = Vec::new();
    let report = wire::run(&config, &mut jsonl).unwrap();

    assert_eq!(report.runs.len(), 2 * 3 * clients.len());
    for r in &report.runs {
        assert_eq!(r.errors, 0, "{:?}: {:?}", r.spec, r.first_error);
        assert_eq!(r.ops, OPS * r.spec.clients as u64, "{:?}", r.spec);
        assert_eq!(r.latency.count(), r.ops, "{:?}", r.spec);
        assert!(r.server_rss_bytes > 0, "{:?}", r.spec);
    }
    // Writes acknowledged by hand: per write workload, OPS by each of 1 + 3 clients, per transport.
    let per_write_workload = OPS * (1 + 3) * 2;
    assert_eq!(report.ledger.acked_writes, 2 * per_write_workload);
    assert_eq!(report.ledger.history_rows, per_write_workload);
    assert_eq!(report.ledger.uncertain, 0);
    assert_eq!(report.live, Vec::<Mismatch>::new());
    assert_eq!(report.after_restart, Vec::<Mismatch>::new());
    assert!(report.passed());

    let text = String::from_utf8(jsonl).unwrap();
    assert_eq!(text.lines().count(), report.runs.len() + 2);
    let checks: Vec<&str> = text
        .lines()
        .filter(|l| l.contains("\"bench\":\"sqlite_wire_verify\""))
        .collect();
    assert_eq!(checks.len(), 2);
    assert!(
        checks.iter().all(|l| l.contains("\"ok\":true")),
        "{checks:?}"
    );

    // pgbench's invariants, read on a second restart without the ledger: every tpcb transaction
    // moved its teller, its branch and the history by the same delta, and wrote one history row.
    let server = Server::start(&amphora_bin(), &data).unwrap();
    let mut c = server.connect(Transport::Tcp).unwrap();
    let tellers = one_integer(&mut c, "SELECT SUM(tbalance) FROM pgbench_tellers");
    let branches = one_integer(&mut c, "SELECT SUM(bbalance) FROM pgbench_branches");
    let history = one_integer(&mut c, "SELECT SUM(delta) FROM pgbench_history");
    let rows = one_integer(&mut c, "SELECT COUNT(*) FROM pgbench_history");
    let accounts = one_integer(&mut c, "SELECT COUNT(*) FROM pgbench_accounts");
    assert_eq!(tellers, branches);
    assert_eq!(branches, history);
    assert_eq!(rows, i64::try_from(per_write_workload).unwrap());
    assert_eq!(accounts, wire::ACCOUNTS_PER_BRANCH);
}

fn loaded(data: &Path) -> (Server, Client, Scale) {
    let server = Server::start(&amphora_bin(), data).unwrap();
    let scale = Scale::new(1).unwrap();
    let mut admin = server.connect(Transport::Uds).unwrap();
    wire::init(&mut admin, scale).unwrap();
    (server, admin, scale)
}

/// SQLITE-W1's ledger check is not vacuous: do `simple_update` over TCP, then take one account's
/// acknowledged deltas back out behind the ledger's back, as a lost write would; expect the check,
/// clean before, to report exactly that account.
#[test]
fn the_check_reports_an_acknowledged_update_the_database_lost() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut admin, scale) = loaded(&dir.path().join("data"));
    let result = wire::run_one(
        &server,
        RunSpec {
            workload: Workload::SimpleUpdate,
            transport: Transport::Tcp,
            clients: 2,
            stop: Stop::Ops(10),
            scale,
            seed: 3,
        },
    )
    .unwrap();
    assert_eq!(result.errors, 0, "{:?}", result.first_error);
    assert_eq!(result.ledger.acked_writes, 20);
    assert_eq!(wire::verify(&mut admin, &result.ledger).unwrap(), vec![]);

    let (&aid, &sum) = result
        .ledger
        .accounts
        .iter()
        .find(|(_, sum)| **sum != 0)
        .unwrap();
    admin
        .write(vec![statement(
            "UPDATE pgbench_accounts SET abalance = abalance - ?1 WHERE aid = ?2",
            vec![Value::Integer(sum), Value::Integer(aid)],
        )])
        .unwrap();
    assert_eq!(
        wire::verify(&mut admin, &result.ledger).unwrap(),
        vec![Mismatch::Account {
            id: aid,
            expected: sum,
            found: 0
        }]
    );
}

/// SQLITE-W1's ledger check counts history: do `tpcb` over the local socket, then delete one
/// acknowledged transaction's history row; expect the check, clean before, to report the history
/// one row and that row's delta short, and nothing else.
#[test]
fn the_check_reports_an_acknowledged_history_row_the_database_lost() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut admin, scale) = loaded(&dir.path().join("data"));
    let result = wire::run_one(
        &server,
        RunSpec {
            workload: Workload::Tpcb,
            transport: Transport::Uds,
            clients: 1,
            stop: Stop::Ops(10),
            scale,
            seed: 5,
        },
    )
    .unwrap();
    assert_eq!(result.errors, 0, "{:?}", result.first_error);
    assert_eq!(result.ledger.history_rows, 10);
    assert_eq!(wire::verify(&mut admin, &result.ledger).unwrap(), vec![]);

    let first = one_integer(
        &mut admin,
        "SELECT delta FROM pgbench_history ORDER BY rowid LIMIT 1",
    );
    admin
        .write(vec![statement(
            "DELETE FROM pgbench_history WHERE rowid = (SELECT MIN(rowid) FROM pgbench_history)",
            Vec::new(),
        )])
        .unwrap();
    assert_eq!(
        wire::verify(&mut admin, &result.ledger).unwrap(),
        vec![Mismatch::History {
            expected_rows: 10,
            found_rows: 9,
            expected_delta: result.ledger.history_delta,
            found_delta: result.ledger.history_delta - first,
        }]
    );
}
