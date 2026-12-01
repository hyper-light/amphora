//! Integration tests for W3F-3:
//! - top-level `total_rss_max_mb` and `total_footprint_peak_mb` in K0 and `--suite` reports
//!   (both embedded targets and `--server-pids` external server targets);
//! - explicit CLI discovery of `clickhouse-tuned` and `clickhouse-durable-tuned`.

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

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn round_tenth(v: f64) -> f64 {
    (v * 10.0).round() / 10.0
}

fn run_bench_env(args: &[&str], storage_env: Option<&str>, groups_env: Option<&str>) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_amphora-bench"));
    cmd.args(args);
    match storage_env {
        Some(v) => {
            cmd.env("AMPHORA_STORAGE", v);
        }
        None => {
            cmd.env_remove("AMPHORA_STORAGE");
        }
    }
    match groups_env {
        Some(v) => {
            cmd.env("AMPHORA_GROUPS", v);
        }
        None => {
            cmd.env_remove("AMPHORA_GROUPS");
        }
    }
    cmd.output().unwrap()
}

fn run_bench(args: &[&str]) -> Output {
    run_bench_env(args, None, None)
}

fn parse_report(stdout: &[u8]) -> serde_json::Value {
    let text = std::str::from_utf8(stdout).unwrap();
    let line = text
        .lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .expect("bench printed no JSON report line");
    serde_json::from_str(line).unwrap()
}

#[test]
fn k0_emits_total_memory_fields_for_embedded_and_server_pids() {
    let embedded_out = run_bench(&[
        "--target",
        "null",
        "--sessions",
        "2",
        "--preload",
        "1",
        "--writers",
        "1",
        "--readers",
        "0",
        "--seconds",
        "0",
        "--searches",
        "0",
    ]);
    assert!(
        embedded_out.status.success(),
        "K0 embedded run failed: {}",
        String::from_utf8_lossy(&embedded_out.stderr)
    );
    let rep = parse_report(&embedded_out.stdout);
    let obj = rep.as_object().unwrap();
    assert!(
        obj.contains_key("total_rss_max_mb"),
        "K0 report missing total_rss_max_mb: {rep}"
    );
    assert!(
        obj.contains_key("total_footprint_peak_mb"),
        "K0 report missing total_footprint_peak_mb: {rep}"
    );
    assert_eq!(rep["total_rss_max_mb"], rep["rss_max_mb"]);
    assert_eq!(rep["total_footprint_peak_mb"], rep["footprint_peak_mb"]);

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        let pid = std::process::id().to_string();
        let server_out = run_bench(&[
            "--target",
            "null",
            "--sessions",
            "2",
            "--preload",
            "1",
            "--writers",
            "1",
            "--readers",
            "0",
            "--seconds",
            "0",
            "--searches",
            "0",
            "--server-pids",
            &pid,
        ]);
        assert!(
            server_out.status.success(),
            "K0 --server-pids run failed: {}",
            String::from_utf8_lossy(&server_out.stderr)
        );
        let srep = parse_report(&server_out.stdout);
        let client_rss = srep["rss_max_mb"].as_f64().unwrap();
        let server_rss = srep["server_memory"]["server_rss_max_mb"].as_f64().unwrap();
        let total_rss = srep["total_rss_max_mb"].as_f64().unwrap();
        assert_eq!(total_rss, round_tenth(client_rss + server_rss));

        if cfg!(target_os = "macos") {
            let client_fp = srep["footprint_peak_mb"].as_f64().unwrap();
            let server_fp = srep["server_memory"]["server_footprint_peak_mb"]
                .as_f64()
                .unwrap();
            let total_fp = srep["total_footprint_peak_mb"].as_f64().unwrap();
            assert_eq!(total_fp, round_tenth(client_fp + server_fp));
        } else {
            assert!(srep["total_footprint_peak_mb"].is_null());
        }
    }
}

#[test]
fn suite_emits_total_memory_fields_for_embedded_and_server_pids() {
    let dir = tempfile::tempdir().unwrap();
    let dir_str = dir.path().to_str().unwrap();

    let embedded_out = run_bench(&[
        "--suite",
        "--target",
        "sqlite",
        "--dir",
        dir_str,
        "--items",
        "20",
        "--clients",
        "1",
        "--seconds",
        "0.05",
        "--warmup",
        "0.0",
        "--only",
        "table_count$",
    ]);
    assert!(
        embedded_out.status.success(),
        "suite embedded run failed: {}",
        String::from_utf8_lossy(&embedded_out.stderr)
    );
    let rep = parse_report(&embedded_out.stdout);
    let obj = rep.as_object().unwrap();
    assert!(
        obj.contains_key("total_rss_max_mb"),
        "suite report missing total_rss_max_mb: {rep}"
    );
    assert!(
        obj.contains_key("total_footprint_peak_mb"),
        "suite report missing total_footprint_peak_mb: {rep}"
    );
    assert_eq!(rep["total_rss_max_mb"], rep["rss_max_mb"]);
    assert_eq!(rep["total_footprint_peak_mb"], rep["footprint_peak_mb"]);

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        let pid = std::process::id().to_string();
        let server_out = run_bench(&[
            "--suite",
            "--target",
            "sqlite",
            "--reuse",
            "--dir",
            dir_str,
            "--items",
            "20",
            "--clients",
            "1",
            "--seconds",
            "0.05",
            "--warmup",
            "0.0",
            "--only",
            "table_count$",
            "--server-pids",
            &pid,
        ]);
        assert!(
            server_out.status.success(),
            "suite --server-pids run failed: {}",
            String::from_utf8_lossy(&server_out.stderr)
        );
        let srep = parse_report(&server_out.stdout);
        let client_rss = srep["rss_max_mb"].as_f64().unwrap();
        let server_rss = srep["server_memory"]["server_rss_max_mb"].as_f64().unwrap();
        let total_rss = srep["total_rss_max_mb"].as_f64().unwrap();
        assert_eq!(total_rss, round_tenth(client_rss + server_rss));

        if cfg!(target_os = "macos") {
            let client_fp = srep["footprint_peak_mb"].as_f64().unwrap();
            let server_fp = srep["server_memory"]["server_footprint_peak_mb"]
                .as_f64()
                .unwrap();
            let total_fp = srep["total_footprint_peak_mb"].as_f64().unwrap();
            assert_eq!(total_fp, round_tenth(client_fp + server_fp));
        } else {
            assert!(srep["total_footprint_peak_mb"].is_null());
        }
    }
}

#[test]
fn unknown_k0_target_error_lists_tuned_clickhouse_targets() {
    let out = run_bench(&["--target", "definitely-unknown-target"]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("clickhouse-tuned"),
        "unknown target error must list clickhouse-tuned: {stderr}"
    );
    assert!(
        stderr.contains("clickhouse-durable-tuned"),
        "unknown target error must list clickhouse-durable-tuned: {stderr}"
    );
}

/// Minimal loopback HTTP 200 responder capturing request lines so `amphora-bench --target
/// clickhouse*` runs end-to-end without requiring an external server daemon.
struct StubHttpServer {
    addr: std::net::SocketAddr,
    stop: Arc<AtomicBool>,
    requests: Arc<Mutex<Vec<String>>>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl StubHttpServer {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let stop_bg = stop.clone();
        let reqs_bg = requests.clone();
        let handle = std::thread::spawn(move || {
            for incoming in listener.incoming() {
                if stop_bg.load(Ordering::Acquire) {
                    break;
                }
                let Ok(mut stream) = incoming else {
                    break;
                };
                let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut content_len: usize = 0;
                let mut line = String::new();
                let mut first = true;
                loop {
                    line.clear();
                    match reader.read_line(&mut line) {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {
                            if first {
                                first = false;
                                reqs_bg.lock().unwrap().push(line.trim().to_owned());
                            }
                            if line == "\r\n" || line == "\n" {
                                break;
                            }
                            if let Some((name, val)) = line.split_once(':')
                                && name.eq_ignore_ascii_case("content-length")
                            {
                                content_len = val.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                }
                if content_len > 0 {
                    let mut body = vec![0u8; content_len];
                    let _ = reader.read_exact(&mut body);
                }
                let _ = stream.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                );
                let _ = stream.flush();
            }
        });
        Self {
            addr,
            stop,
            requests,
            handle: Some(handle),
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn take_requests(&self) -> Vec<String> {
        std::mem::take(&mut *self.requests.lock().unwrap())
    }
}

impl Drop for StubHttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = std::net::TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

#[test]
fn external_k0_target_without_server_pids_fails_closed_and_stock_vs_tuned_clickhouse_diverge() {
    let server = StubHttpServer::start();
    let url = server.url();

    // Stock `clickhouse` with multi-row preload (4 events) and NO `--server-pids`:
    // 1. total_rss_max_mb and total_footprint_peak_mb must fail closed to null.
    // 2. HTTP insert requests must keep ClickHouse's shipped defaults (no `async_insert=0`).
    let stock_out = run_bench(&[
        "--target",
        "clickhouse",
        "--dsn",
        &url,
        "--sessions",
        "1",
        "--preload",
        "4",
        "--writers",
        "1",
        "--readers",
        "0",
        "--seconds",
        "0",
        "--searches",
        "0",
        "--batch",
        "4",
    ]);
    assert!(
        stock_out.status.success(),
        "external stock clickhouse run failed: {}",
        String::from_utf8_lossy(&stock_out.stderr)
    );
    let rep = parse_report(&stock_out.stdout);
    assert!(rep["server_memory"].is_null());
    assert!(
        rep["total_rss_max_mb"].is_null(),
        "external target without --server-pids must not report client-only total_rss_max_mb: {rep}"
    );
    assert!(
        rep["total_footprint_peak_mb"].is_null(),
        "external target without --server-pids must not report client-only total_footprint_peak_mb: {rep}"
    );
    let stock_reqs = server.take_requests();
    let stock_inserts: Vec<&String> = stock_reqs.iter().filter(|r| r.contains("INSERT")).collect();
    assert!(!stock_inserts.is_empty(), "expected at least one INSERT");
    assert!(
        stock_inserts.iter().all(|r| !r.contains("async_insert=0")),
        "stock clickhouse must not override multi-row writes with async_insert=0: {stock_inserts:?}"
    );

    // Tuned `clickhouse-tuned` with multi-row preload (4 events): sends `async_insert=0`,
    // and with `--server-pids` reports exact client + server totals.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        assert!(rep["rss_max_mb"].as_f64().is_some_and(|v| v > 0.0));
        let pid = std::process::id().to_string();
        let tuned_out = run_bench(&[
            "--target",
            "clickhouse-tuned",
            "--dsn",
            &url,
            "--sessions",
            "1",
            "--preload",
            "4",
            "--writers",
            "1",
            "--readers",
            "0",
            "--seconds",
            "0",
            "--searches",
            "0",
            "--batch",
            "4",
            "--server-pids",
            &pid,
        ]);
        assert!(
            tuned_out.status.success(),
            "external tuned clickhouse run with --server-pids failed: {}",
            String::from_utf8_lossy(&tuned_out.stderr)
        );
        let srep = parse_report(&tuned_out.stdout);
        let client_rss = srep["rss_max_mb"].as_f64().unwrap();
        let server_rss = srep["server_memory"]["server_rss_max_mb"].as_f64().unwrap();
        assert_eq!(
            srep["total_rss_max_mb"].as_f64().unwrap(),
            round_tenth(client_rss + server_rss)
        );
        if cfg!(target_os = "macos") {
            let client_fp = srep["footprint_peak_mb"].as_f64().unwrap();
            let server_fp = srep["server_memory"]["server_footprint_peak_mb"]
                .as_f64()
                .unwrap();
            assert_eq!(
                srep["total_footprint_peak_mb"].as_f64().unwrap(),
                round_tenth(client_fp + server_fp)
            );
        } else {
            assert!(srep["total_footprint_peak_mb"].is_null());
        }
        let tuned_reqs = server.take_requests();
        let tuned_inserts: Vec<&String> =
            tuned_reqs.iter().filter(|r| r.contains("INSERT")).collect();
        assert!(!tuned_inserts.is_empty(), "expected at least one INSERT");
        assert!(
            tuned_inserts.iter().all(|r| r.contains("async_insert=0")),
            "clickhouse-tuned multi-row writes must send async_insert=0: {tuned_inserts:?}"
        );
    }
}

#[test]
fn k0_cli_supports_help_groups_storage_and_server_tree_guards() {
    let help = run_bench(&["--help"]);
    assert!(
        help.status.success(),
        "--help must succeed, stderr={}",
        String::from_utf8_lossy(&help.stderr)
    );
    let help_text = String::from_utf8_lossy(&help.stdout);
    for needle in [
        "--groups",
        "--storage",
        "--server-pids",
        "--server-tree",
        "AMPHORA_GROUPS",
        "AMPHORA_STORAGE",
        "clickhouse-durable-tuned",
        "sqlite-tuned",
    ] {
        assert!(
            help_text.contains(needle),
            "--help missing {needle:?}:\n{help_text}"
        );
    }

    let suite_help = run_bench(&["--suite", "--help"]);
    assert!(
        suite_help.status.success(),
        "--suite --help must succeed, stderr={}",
        String::from_utf8_lossy(&suite_help.stderr)
    );
    let suite_help_text = String::from_utf8_lossy(&suite_help.stdout);
    for needle in [
        "--storage",
        "--server-pids",
        "--server-tree",
        "AMPHORA_STORAGE",
        "amphora-pg",
    ] {
        assert!(
            suite_help_text.contains(needle),
            "--suite --help missing {needle:?}:\n{suite_help_text}"
        );
    }

    // Invalid --groups, non-Amphora --groups, storage/env conflicts, and mutual exclusion of
    // --server-pids and --server-tree must fail closed at the CLI boundary.
    let bad_groups = run_bench(&["--target", "amphora", "--groups", "0"]);
    assert!(!bad_groups.status.success());

    let non_amphora_groups = run_bench(&["--target", "sqlite", "--groups", "2"]);
    assert!(!non_amphora_groups.status.success());

    let bad_env_groups = run_bench_env(&["--target", "amphora"], None, Some("not-a-number"));
    assert!(!bad_env_groups.status.success());

    let storage_missing_env = run_bench(&["--target", "amphora", "--storage", "versioned"]);
    assert!(!storage_missing_env.status.success());
    assert!(
        String::from_utf8_lossy(&storage_missing_env.stderr).contains("AMPHORA_STORAGE=versioned")
    );

    let storage_conflict = run_bench_env(
        &["--target", "amphora", "--storage", "row"],
        Some("versioned"),
        None,
    );
    assert!(!storage_conflict.status.success());

    let pid = std::process::id().to_string();
    let both_server_flags = run_bench(&[
        "--target",
        "null",
        "--server-pids",
        &pid,
        "--server-tree",
        &pid,
    ]);
    assert!(!both_server_flags.status.success());
}

#[test]
fn k0_amphora_runs_multi_group_arbitrary_batch_and_versioned_storage() {
    for (storage_arg, storage_env, expected_storage, batch) in [
        ("row", None, "row", "7"),
        ("versioned", Some("versioned"), "versioned", "11"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let dir_str = dir.path().to_str().unwrap();
        let out = run_bench_env(
            &[
                "--target",
                "amphora",
                "--dir",
                dir_str,
                "--groups",
                "2",
                "--storage",
                storage_arg,
                "--sessions",
                "4",
                "--preload",
                "7",
                "--writers",
                "2",
                "--batch",
                batch,
                "--readers",
                "1",
                "--seconds",
                "1",
                "--searches",
                "1",
            ],
            storage_env,
            None,
        );
        assert!(
            out.status.success(),
            "K0 amphora storage={storage_arg} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let rep = parse_report(&out.stdout);
        assert_eq!(rep["target"], "amphora");
        assert_eq!(rep["storage"], expected_storage);
        assert_eq!(rep["groups"], 2);
        assert_eq!(rep["stats_after_mixed"]["groups"], 2);
        assert_eq!(rep["stats_after_mixed"]["storage"], expected_storage);
        assert_eq!(rep["failures"], 0);
        assert!(rep["writes"].as_u64().unwrap() > 0);
        if expected_storage == "versioned" {
            assert!(dir.path().join("bench-0.db-versioned").is_dir());
            assert!(dir.path().join("bench-1.db-versioned").is_dir());
        }
    }
}

#[test]
fn versioned_suite_settle_truncates_redo_logs_without_warnings_for_amphora_and_amphora_pg() {
    for target in ["amphora", "amphora-pg"] {
        let dir = tempfile::tempdir().unwrap();
        let dir_str = dir.path().to_str().unwrap();
        let out = run_bench_env(
            &[
                "--suite",
                "--target",
                target,
                "--storage",
                "versioned",
                "--dir",
                dir_str,
                "--items",
                "60",
                "--clients",
                "1",
                "--seconds",
                "0.05",
                "--warmup",
                "0.0",
                "--only",
                "table_count$",
            ],
            Some("versioned"),
            None,
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success(),
            "versioned suite {target} failed; stderr={stderr}"
        );
        assert!(
            !stderr.contains("settle:"),
            "versioned suite {target} emitted settle warning: {stderr}"
        );
        let rep = parse_report(&out.stdout);
        assert_eq!(rep["storage"], "versioned");
        assert_eq!(rep["answers"][0]["answer"]["rows"][0][0], "60");

        let vdir = dir.path().join("suite.db-versioned");
        assert!(vdir.is_dir(), "expected {}", vdir.display());
        let data_len = std::fs::metadata(vdir.join("data")).unwrap().len();
        assert!(
            data_len > 0,
            "settled versioned data file for {target} must hold checkpointed load pages"
        );
        // After settle() truncates the ~50 KiB load redo log to 0 bytes, ready() writes only the
        // small group holding row (`__suite_holding`, < 512 bytes) before running read ops.
        let mut total_redo_bytes = 0u64;
        for entry in std::fs::read_dir(&vdir).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name();
            if name.to_string_lossy().starts_with("redo-") {
                total_redo_bytes += entry.metadata().unwrap().len();
            }
        }
        assert!(
            total_redo_bytes < 512,
            "settled versioned redo logs for {target} must not retain the ~50 KiB load (got {total_redo_bytes} B)"
        );
    }
}
