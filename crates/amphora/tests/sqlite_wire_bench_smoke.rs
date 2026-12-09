//! The real-connection SQLite wire benchmark's harness (SQLITE-W1; T-T1.3.1), run against a real
//! `amphora start`: all three pgbench workloads over TCP and the local socket complete with no
//! error, every acknowledged write is in the database while the server runs and again after it is
//! killed and restarted, and the harness's check reports a write or a row the database lost. Its
//! pages fit the server's answer bound, and its parsers refuse what they can't read.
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

use amphora::database::AnswerBytes as _;
use amphora::serve::Table;
use amphora_api::Value;
use wire::{
    Client, Config, Mismatch, RunSpec, Scale, Server, SqliteEngine, Stop, Transport, Workload,
    statement,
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
        engine: SqliteEngine::Versioned,
        clients: clients.to_vec(),
        scale: Scale::new(1).unwrap(),
        stop: Stop::Ops(OPS),
        transports: vec![Transport::Tcp, Transport::Uds],
        workloads: Workload::ALL.to_vec(),
        pipeline: 4,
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
    assert!(
        data.join("state.db-versioned").is_dir(),
        "default amphora start must serve Versioned (state.db-versioned/)"
    );
    assert_eq!(text.lines().count(), report.runs.len() + 2);
    assert!(
        text.lines().all(|l| l.contains("\"engine\":\"versioned\"")),
        "every JSONL line must carry run-provenance engine field: {text}"
    );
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
            pipeline: 1,
            stop: Stop::Ops(10),
            scale,
            seed: 3,
        },
    )
    .unwrap();
    assert_eq!(result.errors, 0, "{:?}", result.first_error);
    assert_eq!(result.ledger.acked_writes, 20);
    assert_eq!(
        wire::verify(&mut admin, &result.ledger, scale).unwrap(),
        vec![]
    );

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
        wire::verify(&mut admin, &result.ledger, scale).unwrap(),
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
            pipeline: 1,
            stop: Stop::Ops(10),
            scale,
            seed: 5,
        },
    )
    .unwrap();
    assert_eq!(result.errors, 0, "{:?}", result.first_error);
    assert_eq!(result.ledger.history_rows, 10);
    assert_eq!(
        wire::verify(&mut admin, &result.ledger, scale).unwrap(),
        vec![]
    );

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
        wire::verify(&mut admin, &result.ledger, scale).unwrap(),
        vec![Mismatch::History {
            expected_rows: 10,
            found_rows: 9,
            expected_delta: result.ledger.history_delta,
            found_delta: result.ledger.history_delta - first,
        }]
    );
}

/// SQLITE-W1's verify counts rows: do `simple_update`, then delete one untouched account behind
/// the ledger's back; expect the check, clean before, to report the accounts table one row short of
/// the scale, and nothing else.
#[test]
fn the_check_reports_a_loaded_row_the_database_lost() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut admin, scale) = loaded(&dir.path().join("data"));
    let result = wire::run_one(
        &server,
        RunSpec {
            workload: Workload::SimpleUpdate,
            transport: Transport::Uds,
            clients: 1,
            pipeline: 1,
            stop: Stop::Ops(5),
            scale,
            seed: 11,
        },
    )
    .unwrap();
    assert_eq!(result.errors, 0, "{:?}", result.first_error);
    assert_eq!(
        wire::verify(&mut admin, &result.ledger, scale).unwrap(),
        vec![]
    );

    let untouched = (1..=scale.accounts)
        .find(|aid| !result.ledger.accounts.contains_key(aid))
        .unwrap();
    admin
        .write(vec![statement(
            "DELETE FROM pgbench_accounts WHERE aid = ?1",
            vec![Value::Integer(untouched)],
        )])
        .unwrap();
    assert_eq!(
        wire::verify(&mut admin, &result.ledger, scale).unwrap(),
        vec![Mismatch::Rows {
            table: "pgbench_accounts",
            expected: wire::ACCOUNTS_PER_BRANCH,
            found: wire::ACCOUNTS_PER_BRANCH - 1,
        }]
    );
}

/// SQLITE-W1's keyset pages read every row once, in key order, across pages: do a read of ten
/// rows three at a time over the real wire; expect keys 1 to 10 once each, in order. Expect a
/// table of more rows than its budget refused once its budget's rows are read, before one more
/// is, and a negative budget refused even for an empty table.
#[test]
fn keyset_pages_read_every_row_once_and_refuse_past_their_budget() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(&amphora_bin(), &dir.path().join("data")).unwrap();
    let mut c = server.connect(Transport::Tcp).unwrap();
    c.write(vec![statement(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)",
        Vec::new(),
    )])
    .unwrap();
    c.write(
        (1..=10)
            .map(|id| {
                statement(
                    "INSERT INTO t VALUES (?1, ?2)",
                    vec![Value::Integer(id), Value::Integer(id * 7)],
                )
            })
            .collect(),
    )
    .unwrap();
    let sql = "SELECT id, v FROM t WHERE id > ?1 ORDER BY id LIMIT ?2";
    let mut seen = Vec::new();
    let read = wire::keyset(&mut c, sql, 3, 10, |table, row| {
        let [Value::Integer(id), Value::Integer(v)] = &table.rows[row][..] else {
            panic!("{:?}", table.rows[row]);
        };
        seen.push((*id, *v));
        Ok(())
    })
    .unwrap();
    assert_eq!(read, 10);
    assert_eq!(seen, (1..=10).map(|id| (id, id * 7)).collect::<Vec<_>>());

    let mut past_budget = 0;
    assert!(
        wire::keyset(&mut c, sql, 3, 5, |_, _| {
            past_budget += 1;
            Ok(())
        })
        .is_err()
    );
    assert_eq!(past_budget, 5);
    assert!(wire::keyset(&mut c, sql, 0, 10, |_, _| Ok(())).is_err());

    c.write(vec![statement(
        "CREATE TABLE e(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)",
        Vec::new(),
    )])
    .unwrap();
    let empty = "SELECT id, v FROM e WHERE id > ?1 ORDER BY id LIMIT ?2";
    assert_eq!(wire::keyset(&mut c, empty, 3, 0, |_, _| Ok(())).unwrap(), 0);
    assert!(wire::keyset(&mut c, empty, 3, -1, |_, _| Ok(())).is_err());
}

/// The server's own count of a read's answer of `rows` rows of an integer and a `payload`-byte blob
/// (two integers for no payload), built as the server builds it (`run_native_sql_tables`,
/// daemon.rs): each row pushed onto `Vec::new()`, the table in a list of one.
fn answer_bytes(columns: &[&str], payload: usize, rows: usize) -> usize {
    let mut list = Vec::new();
    for _ in 0..rows {
        list.push(if payload == 0 {
            vec![Value::Integer(i64::MAX), Value::Integer(i64::MIN)]
        } else {
            vec![Value::Integer(i64::MAX), Value::Blob(vec![7; payload])]
        });
    }
    vec![Table {
        columns: columns.iter().map(|c| (*c).to_owned()).collect(),
        rows: list,
        affected: 0,
        last_insert_rowid: 0,
    }]
    .answer_bytes()
}

/// SQLITE-W1's pages fit the server's answer bound (the kvtest refusal at 8,112 rows of 4 KiB):
/// for pages of kvtest's 4 KiB blobs, of pgbench's integer pairs, of one-byte blobs and of blobs
/// of half the bound, expect the server's own count of a page of `rows_per_answer` rows within
/// `RESULT_MAX` and of one row more past it: the most rows an answer holds. Expect a row that
/// can't fit alone refused.
#[test]
fn a_page_of_rows_fits_the_servers_answer_bound() {
    for (columns, payload) in [
        (["k", "v"], 4096usize),
        (["aid", "abalance"], 0),
        (["k", "v"], 1),
        (["k", "v"], 16_776_959),
    ] {
        let page = usize::try_from(wire::rows_per_answer(&columns, payload).unwrap()).unwrap();
        let bytes = answer_bytes(&columns, payload, page);
        assert!(
            bytes <= amphora_api::RESULT_MAX,
            "{columns:?} {payload}: a page of {page} is {bytes} bytes"
        );
        let more = answer_bytes(&columns, payload, page + 1);
        assert!(
            more > amphora_api::RESULT_MAX,
            "{columns:?} {payload}: {} rows fit too ({more} bytes)",
            page + 1
        );
    }
    assert_eq!(
        wire::rows_per_answer(&["k", "v"], 4096).unwrap(),
        7897,
        "(33,554,432 - 186 for the list of one table - 8,192 slots x 24) / (4,096 + 4 x 32)"
    );
    assert_eq!(answer_bytes(&["k", "v"], 16_776_959, 2), 33_554_456);
    assert_eq!(wire::rows_per_answer(&["k", "v"], 16_776_959).unwrap(), 1);
    assert_eq!(answer_bytes(&["k", "v"], 33_554_050, 1), 33_554_460);
    assert!(wire::rows_per_answer(&["k", "v"], 33_554_050).is_err());
    assert!(wire::rows_per_answer(&["v"], amphora_api::RESULT_MAX).is_err());
}

/// The server's resident set is read from its metrics, and only from a well-formed answer: expect
/// the unlabelled gauge's value from an HTTP/1.x `200` answer, its body whole by its
/// `Content-Length` or by the connection's close, and a refusal for a missing, repeated,
/// labelled-only, negative or non-numeric gauge, a gauge whose name only starts the line, a
/// non-`200` answer, an answer with no end to its head, one not HTTP/1.x, one framed by
/// `Transfer-Encoding`, and one whose body its `Content-Length` doesn't count.
#[test]
fn the_resident_gauge_is_read_only_from_a_well_formed_metrics_answer() {
    let name = "amphora_daemon_memory_resident_bytes";
    let ok = |body: &str| {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    };
    let read = |answer: &str| wire::ok_body(answer).and_then(|body| wire::gauge(body, name));
    assert_eq!(
        read(&ok("# TYPE amphora_daemon_memory_resident_bytes gauge\namphora_daemon_memory_resident_bytes 123456\n")).unwrap(),
        123456
    );
    assert_eq!(
        read(
            "HTTP/1.0 200 OK\r\ncontent-length: 39\r\n\r\namphora_daemon_memory_resident_bytes 7\n"
        )
        .unwrap(),
        7
    );
    assert_eq!(
        read(
            "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\namphora_daemon_memory_resident_bytes 8\n"
        )
        .unwrap(),
        8
    );
    for bad in [
        "HTTP/2 200 OK\r\n\r\namphora_daemon_memory_resident_bytes 9\n",
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n27\r\namphora_daemon_memory_resident_bytes 9\n\r\n0\r\n\r\n",
        "HTTP/1.1 200 OK\r\nContent-Length: 999\r\n\r\namphora_daemon_memory_resident_bytes 9\n",
        "HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\namphora_daemon_memory_resident_bytes 9\n",
    ] {
        assert!(wire::ok_body(bad).is_err(), "{bad:?}");
    }
    for bad in [
        ok("amphora_daemon_memory_held_bytes{use=\"queues\"} 5\n"),
        ok("amphora_daemon_memory_resident_bytes 1\namphora_daemon_memory_resident_bytes 2\n"),
        ok("amphora_daemon_memory_resident_bytes{x=\"y\"} 5\n"),
        ok("amphora_daemon_memory_resident_bytes -5\n"),
        ok("amphora_daemon_memory_resident_bytes 1e9\n"),
        ok("amphora_daemon_memory_resident_bytes_total 7\n"),
        "HTTP/1.1 404 Not Found\r\n\r\namphora_daemon_memory_resident_bytes 9\n".to_owned(),
        "HTTP/1.1 200 OK\r\namphora_daemon_memory_resident_bytes 9\n".to_owned(),
    ] {
        assert!(read(&bad).is_err(), "{bad:?}");
    }
}

/// speedtest1's errors go out as JSON strings (RFC 8259 section 7): expect quotes, backslashes and
/// control characters escaped, and every other character, multi-byte ones too, as it is.
#[test]
fn json_strings_escape_quotes_backslashes_and_control_characters() {
    assert_eq!(wire::json_string(""), "\"\"");
    assert_eq!(
        wire::json_string("no such table: \"a\\b\"\n\t\u{0}\u{1f} é"),
        "\"no such table: \\\"a\\\\b\\\"\\u000a\\u0009\\u0000\\u001f é\""
    );
}

/// A run stops after work it can count: expect `--ops 0` and `--duration-s 0` refused.
#[test]
fn a_run_of_no_operations_or_no_time_is_refused() {
    let args = |stop: &[&str]| {
        let mut a = vec!["--amphora-bin", "a", "--data", "d"];
        a.extend_from_slice(stop);
        a.into_iter().map(str::to_owned).collect::<Vec<_>>()
    };
    assert!(wire::parse_args(&args(&["--ops", "0"])).is_err());
    assert!(wire::parse_args(&args(&["--duration-s", "0"])).is_err());
    assert!(wire::parse_args(&args(&["--duration-s", "-1"])).is_err());
    assert_eq!(
        wire::parse_args(&args(&["--ops", "1"])).unwrap().stop,
        Stop::Ops(1)
    );
}

/// W4-B3 (`T-T1.3.1`): `--protocol v4|v5` parses and negotiates the requested SQL wire version,
/// rejecting unknown protocol values and refusing v5 batch workloads when pinned to `--protocol v4`.
#[test]
fn protocol_v4_and_v5_flags_negotiate_and_reject_v4_batch_workloads() {
    let args = |extra: &[&str]| {
        let mut a = vec!["--amphora-bin", "a", "--data", "d", "--ops", "1"];
        a.extend_from_slice(extra);
        a.into_iter().map(str::to_owned).collect::<Vec<_>>()
    };

    let (_, default_ver) = wire::parse_args_with_protocol(&args(&[])).unwrap();
    assert_eq!(default_ver, amphora::serve::SQL_VERSION);

    let (_, v4) = wire::parse_args_with_protocol(&args(&["--protocol", "v4"])).unwrap();
    assert_eq!(v4, 4);

    let (v5_cfg, v5) = wire::parse_args_with_protocol(&args(&[
        "--protocol",
        "v5",
        "--workloads",
        "select_batch,simple_update_batch",
    ]))
    .unwrap();
    assert_eq!(v5, amphora::serve::SQL_VERSION);
    assert_eq!(
        v5_cfg.workloads,
        vec![Workload::SelectBatch, Workload::SimpleUpdateBatch]
    );

    assert!(wire::parse_args_with_protocol(&args(&["--protocol", "v3"])).is_err());
    assert!(
        wire::parse_args_with_protocol(&args(
            &["--protocol", "v4", "--workloads", "select_batch",]
        ))
        .is_err()
    );
    assert!(
        wire::parse_args_with_protocol(&args(&[
            "--protocol",
            "v4",
            "--workloads",
            "simple_update_batch",
        ]))
        .is_err()
    );

    let dir = tempfile::tempdir().unwrap();
    let (server, _admin, scale) = loaded(&dir.path().join("data"));
    let v4_res = wire::run_one_with_protocol(
        &server,
        RunSpec {
            workload: Workload::SelectOnly,
            transport: Transport::Tcp,
            clients: 1,
            pipeline: 2,
            stop: Stop::Ops(10),
            scale,
            seed: 13,
        },
        4,
    )
    .unwrap();
    assert_eq!(v4_res.errors, 0, "{:?}", v4_res.first_error);
    assert_eq!(v4_res.ops, 10);
    assert_eq!(v4_res.protocol_version, 4);

    let v5_res = wire::run_one_with_protocol(
        &server,
        RunSpec {
            workload: Workload::SelectBatch,
            transport: Transport::Tcp,
            clients: 1,
            pipeline: 2,
            stop: Stop::Ops(10),
            scale,
            seed: 17,
        },
        amphora::serve::SQL_VERSION,
    )
    .unwrap();
    assert_eq!(v5_res.errors, 0, "{:?}", v5_res.first_error);
    assert_eq!(v5_res.ops, 10);
    assert_eq!(v5_res.protocol_version, amphora::serve::SQL_VERSION);
}
