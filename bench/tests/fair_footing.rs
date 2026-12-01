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

use std::process::{Command, Output};

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn round_tenth(v: f64) -> f64 {
    (v * 10.0).round() / 10.0
}

fn run_bench(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_amphora-bench"))
        .args(args)
        .output()
        .unwrap()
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
