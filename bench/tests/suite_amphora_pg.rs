//! End-to-end integration tests for `--suite --target amphora-pg` and fail-closed `--columnar`
//! storage guards through the real `amphora-bench` binary.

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

use std::path::Path;
use std::process::{Command, Output};

fn run_suite(args: &[&str], storage_env: Option<&str>) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_amphora-bench"));
    cmd.arg("--suite").args(args);
    match storage_env {
        Some(v) => {
            cmd.env("AMPHORA_STORAGE", v);
        }
        None => {
            cmd.env_remove("AMPHORA_STORAGE");
        }
    }
    cmd.output().unwrap()
}

fn parse_report(stdout: &[u8]) -> serde_json::Value {
    let text = std::str::from_utf8(stdout).unwrap();
    let line = text
        .lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .expect("suite printed no JSON report line");
    serde_json::from_str(line).unwrap()
}

#[test]
fn columnar_fails_closed_without_versioned_storage_for_amphora_and_amphora_pg() {
    for target in ["amphora", "amphora-pg"] {
        for storage_env in [
            None,
            Some(""),
            Some("row"),
            Some("pager"),
            Some("VERSIONED"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let dir_str = dir.path().to_str().unwrap();
            let out = run_suite(
                &[
                    "--target",
                    target,
                    "--columnar",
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
                ],
                storage_env,
            );
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(
                !out.status.success(),
                "expected refusal for target={target} AMPHORA_STORAGE={storage_env:?}, got stdout={}",
                String::from_utf8_lossy(&out.stdout)
            );
            assert!(
                stderr.contains("AMPHORA_STORAGE=versioned"),
                "refusal for target={target} AMPHORA_STORAGE={storage_env:?} must name AMPHORA_STORAGE=versioned, got: {stderr}"
            );
            assert!(
                !dir.path().join("suite.db").exists(),
                "fail-closed refusal must happen before setup creates suite.db (target={target}, env={storage_env:?})"
            );
        }
    }
}

#[test]
fn columnar_succeeds_with_versioned_storage_and_reports_versioned() {
    for target in ["amphora", "amphora-pg"] {
        let dir = tempfile::tempdir().unwrap();
        let dir_str = dir.path().to_str().unwrap();
        let out = run_suite(
            &[
                "--target",
                target,
                "--columnar",
                "--dir",
                dir_str,
                "--items",
                "50",
                "--clients",
                "1",
                "--seconds",
                "0.05",
                "--warmup",
                "0.0",
                "--only",
                "table_count$,group_by_range$",
            ],
            Some("versioned"),
        );
        assert!(
            out.status.success(),
            "expected success for {target} --columnar with AMPHORA_STORAGE=versioned; stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let report = parse_report(&out.stdout);
        assert_eq!(report["target"], target);
        assert_eq!(report["storage"], "versioned");
        assert_eq!(report["columnar"], true);
        assert_eq!(report["stats"]["storage"], "versioned");
        assert!(
            Path::new(&format!("{dir_str}/suite.db-versioned")).is_dir(),
            "versioned storage directory must exist on disk for {target}"
        );
        let results = report["results"].as_array().unwrap();
        assert_eq!(results.len(), 2);
        for res in results {
            assert_eq!(res["errors"], 0, "unexpected errors in {target}: {res}");
        }
        assert!(!report["answers"].as_array().unwrap().is_empty());
    }
}

#[test]
fn amphora_pg_runs_row_storage_reports_storage_and_reuses_db() {
    let dir = tempfile::tempdir().unwrap();
    let dir_str = dir.path().to_str().unwrap();
    let out = run_suite(
        &[
            "--target",
            "amphora-pg",
            "--dir",
            dir_str,
            "--items",
            "50",
            "--clients",
            "1",
            "--seconds",
            "0.05",
            "--warmup",
            "0.0",
            "--only",
            "point_pk$,json_field$,json_filter$,upsert$",
        ],
        None,
    );
    assert!(
        out.status.success(),
        "amphora-pg row run failed; stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report = parse_report(&out.stdout);
    assert_eq!(report["target"], "amphora-pg");
    assert_eq!(report["storage"], "row");
    assert_eq!(report["columnar"], false);
    assert_eq!(report["reused"], false);
    assert_eq!(report["stats"]["storage"], "row");
    assert!(!Path::new(&format!("{dir_str}/suite.db-versioned")).exists());
    for res in report["results"].as_array().unwrap() {
        assert_eq!(res["errors"], 0, "unexpected errors in amphora-pg: {res}");
    }
    assert!(!report["answers"].as_array().unwrap().is_empty());

    let reused = run_suite(
        &[
            "--target",
            "amphora-pg",
            "--reuse",
            "--dir",
            dir_str,
            "--items",
            "50",
            "--clients",
            "1",
            "--seconds",
            "0.05",
            "--warmup",
            "0.0",
            "--only",
            "point_pk$,json_field$",
        ],
        None,
    );
    assert!(
        reused.status.success(),
        "amphora-pg --reuse failed; stderr={}",
        String::from_utf8_lossy(&reused.stderr)
    );
    let reused_report = parse_report(&reused.stdout);
    assert_eq!(reused_report["reused"], true);
    assert_eq!(reused_report["storage"], "row");
    assert_eq!(reused_report["stats"]["storage"], "row");
    for res in reused_report["results"].as_array().unwrap() {
        assert_eq!(res["errors"], 0, "unexpected errors on reuse: {res}");
    }

    let mismatch = run_suite(
        &[
            "--target",
            "amphora-pg",
            "--reuse",
            "--dir",
            dir_str,
            "--items",
            "50",
            "--clients",
            "1",
            "--seconds",
            "0.05",
            "--warmup",
            "0.0",
            "--only",
            "point_pk$",
        ],
        Some("versioned"),
    );
    assert!(!mismatch.status.success());
    assert!(
        String::from_utf8_lossy(&mismatch.stderr).contains("AMPHORA_STORAGE=versioned"),
        "expected storage mismatch error naming AMPHORA_STORAGE=versioned, got: {}",
        String::from_utf8_lossy(&mismatch.stderr)
    );
}

#[test]
fn amphora_pg_versioned_reuse_succeeds_and_row_reopen_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let dir_str = dir.path().to_str().unwrap();

    let first = run_suite(
        &[
            "--target",
            "amphora-pg",
            "--columnar",
            "--dir",
            dir_str,
            "--items",
            "30",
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
    );
    assert!(
        first.status.success(),
        "initial versioned run failed: {}",
        String::from_utf8_lossy(&first.stderr)
    );

    let mismatch = run_suite(
        &[
            "--target",
            "amphora-pg",
            "--reuse",
            "--dir",
            dir_str,
            "--items",
            "30",
            "--clients",
            "1",
            "--seconds",
            "0.05",
            "--warmup",
            "0.0",
            "--only",
            "table_count$",
        ],
        None,
    );
    assert!(!mismatch.status.success());
    assert!(
        String::from_utf8_lossy(&mismatch.stderr).contains("AMPHORA_STORAGE=versioned"),
        "expected mismatch error naming AMPHORA_STORAGE=versioned, got: {}",
        String::from_utf8_lossy(&mismatch.stderr)
    );

    let reused = run_suite(
        &[
            "--target",
            "amphora-pg",
            "--columnar",
            "--reuse",
            "--dir",
            dir_str,
            "--items",
            "30",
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
    );
    assert!(
        reused.status.success(),
        "versioned reuse failed: {}",
        String::from_utf8_lossy(&reused.stderr)
    );
    let report = parse_report(&reused.stdout);
    assert_eq!(report["reused"], true);
    assert_eq!(report["storage"], "versioned");
    assert_eq!(report["columnar"], true);
    assert_eq!(report["stats"]["storage"], "versioned");
    assert_eq!(report["answers"][0]["answer"]["rows"][0][0], "30");
}

#[test]
fn non_amphora_target_refuses_columnar_even_with_versioned_env() {
    let dir = tempfile::tempdir().unwrap();
    let out = run_suite(
        &[
            "--target",
            "sqlite",
            "--columnar",
            "--dir",
            dir.path().to_str().unwrap(),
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
        ],
        Some("versioned"),
    );
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("no such option"),
        "expected non-Amphora --columnar refusal, got: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}
