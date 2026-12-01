"""Behavior tests for bench/suite_table.py and bench/best_of.py.

Verifies that `amphora-pg` is classified alongside `amphora` as an Amphora target
(never counted as a competitor in best-competitor ratios, places, or loss lists)
and that native `--server-pids` total memory fields are reported.

Run: python3 -m unittest discover -s bench/tests
"""

import json
import os
import subprocess
import sys
import tempfile
import unittest

BENCH_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SUITE_TABLE = os.path.join(BENCH_DIR, "suite_table.py")
BEST_OF = os.path.join(BENCH_DIR, "best_of.py")


def suite_record(target, results, **extra):
    report = {
        "suite": 1,
        "target": target,
        "items": 1000,
        "load_s": 0.5,
        "index_s": 0.1,
        "rss_max_mb": 20.0,
        "results": results,
    }
    report.update(extra.pop("report_extra", {}))
    rec = {
        "date": "2026-12-01T00:00:00Z",
        "host": "test-host",
        "cpu": "test-cpu",
        "cores": 8,
        "disk": "nvme",
        "fs": "apfs",
        "kernel": "Darwin",
        "commit": "abcdef1234567890",
        "load_before": "0.5",
        "load_after": "0.6",
        "report": report,
    }
    rec.update(extra)
    return rec


def op_result(op, ops_per_s, clients=1, p99=0.2, kind="Read", what="test op"):
    return {
        "op": op,
        "clients": clients,
        "ops_per_s": ops_per_s,
        "ms": {"p50": p99 / 2, "p99": p99},
        "kind": kind,
        "what": what,
    }


def k0_record(target, writes, **report_extra):
    report = {
        "target": target,
        "write_events_per_s": writes,
        "write_ms": {"p99": 1.0, "p999": 2.0},
        "read_ms": {"p99": 0.5},
        "search_ms": {"p50": 3.0},
        "rss_max_mb": 15.0,
    }
    report.update(report_extra)
    return {
        "date": "2026-12-01T00:00:00Z",
        "host": "test-host",
        "cpu": "test-cpu",
        "cores": 8,
        "disk": "nvme",
        "fs": "apfs",
        "kernel": "Darwin",
        "commit": "abcdef1234567890",
        "report": report,
    }


class SuiteTableAndBestOfAmphoraPgTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()

    def write_jsonl(self, name, records):
        path = os.path.join(self.tmp.name, name)
        with open(path, "w", encoding="utf-8") as f:
            for r in records:
                f.write(json.dumps(r) + "\n")
        return path

    def run_script(self, script, args):
        proc = subprocess.run(
            [sys.executable, script, *args],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, f"stderr:\n{proc.stderr}\nstdout:\n{proc.stdout}")
        return proc.stdout

    def test_suite_table_never_treats_amphora_pg_as_competitor(self):
        path = self.write_jsonl(
            "mixed.jsonl",
            [
                suite_record(
                    "amphora",
                    [
                        op_result("point_pk", 100.0),
                        op_result("json_filter", 60.0),
                    ],
                ),
                suite_record(
                    "amphora-pg",
                    [
                        op_result("point_pk", 200.0),
                        op_result("json_filter", 80.0),
                    ],
                ),
                suite_record(
                    "postgres",
                    [
                        op_result("point_pk", 80.0),
                        op_result("json_filter", 100.0),
                    ],
                ),
                suite_record(
                    "sqlite",
                    [
                        op_result("point_pk", 50.0),
                        op_result("json_filter", 50.0),
                    ],
                ),
            ],
        )
        out = self.run_script(SUITE_TABLE, [path])
        self.assertIn("| statement | amphora | amphora-pg | postgres | sqlite | Amphora / best other |", out)
        self.assertNotIn("(amphora-pg)", out)
        self.assertNotIn("of amphora-pg", out)
        self.assertIn("2.50x (postgres)", out)
        self.assertIn("0.80x (postgres)", out)
        self.assertIn("- json_filter (Read, 1 clients): 0.80x of postgres", out)
        self.assertNotIn("- point_pk", out)

    def test_suite_table_amphora_pg_only_vs_competitor(self):
        path = self.write_jsonl(
            "pg_only.jsonl",
            [
                suite_record("amphora-pg", [op_result("point_pk", 150.0)]),
                suite_record("postgres", [op_result("point_pk", 100.0)]),
            ],
        )
        out = self.run_script(SUITE_TABLE, [path])
        self.assertNotIn("Amphora can't", out)
        self.assertIn("1.50x (postgres)", out)
        self.assertNotIn("- point_pk", out)

    def test_suite_table_only_amphora_targets_has_no_competitor_ratio(self):
        path = self.write_jsonl(
            "amphora_only.jsonl",
            [
                suite_record("amphora", [op_result("point_pk", 100.0)]),
                suite_record("amphora-pg", [op_result("point_pk", 200.0)]),
            ],
        )
        out = self.run_script(SUITE_TABLE, [path])
        self.assertNotIn("(amphora-pg)", out)
        self.assertNotIn("of amphora-pg", out)
        self.assertNotIn("- point_pk", out)

    def test_best_of_never_treats_amphora_pg_as_competitor(self):
        path = self.write_jsonl(
            "best_mixed.jsonl",
            [
                suite_record(
                    "amphora",
                    [
                        op_result("point_pk", 100.0),
                        op_result("json_filter", 60.0),
                    ],
                ),
                suite_record(
                    "amphora-pg",
                    [
                        op_result("point_pk", 200.0),
                        op_result("json_filter", 80.0),
                    ],
                ),
                suite_record(
                    "postgres",
                    [
                        op_result("point_pk", 80.0),
                        op_result("json_filter", 100.0),
                    ],
                ),
                suite_record(
                    "sqlite",
                    [
                        op_result("point_pk", 50.0),
                        op_result("json_filter", 50.0),
                    ],
                ),
            ],
        )
        out = self.run_script(BEST_OF, ["--suite", path])
        self.assertIn("2 cells: Amphora first in 1, ahead of every row store in 1.", out)
        self.assertNotIn("| amphora-pg |", out)
        self.assertIn("| point_pk | 1 | 200 | 0.200 | 1/3 | postgres | 80.0 | 2.500 | 2.50 |", out)
        self.assertIn("| json_filter | 1 | 80.0 | 0.200 | 2/3 | postgres | 100 | 0.800 | 0.80 |", out)

    def test_best_of_amphora_pg_only_vs_competitor(self):
        path = self.write_jsonl(
            "best_pg_only.jsonl",
            [
                suite_record("amphora-pg", [op_result("point_pk", 150.0)]),
                suite_record("postgres", [op_result("point_pk", 100.0)]),
            ],
        )
        out = self.run_script(BEST_OF, ["--suite", path])
        self.assertIn("1 cells: Amphora first in 1, ahead of every row store in 1.", out)
        self.assertIn("| point_pk | 1 | 150 | 0.200 | 1/2 | postgres | 100 | 1.500 | 1.50 |", out)

    def test_best_of_only_amphora_targets_reports_zero_competitor_cells(self):
        path = self.write_jsonl(
            "best_amphora_only.jsonl",
            [
                suite_record("amphora", [op_result("point_pk", 100.0)]),
                suite_record("amphora-pg", [op_result("point_pk", 200.0)]),
            ],
        )
        out = self.run_script(BEST_OF, ["--suite", path])
        self.assertIn("0 cells: Amphora first in 0, ahead of every row store in 0.", out)
        self.assertNotIn("| amphora-pg |", out)

    def test_memory_summary_prefers_total_footprint_for_native_server_runs(self):
        suite_path = self.write_jsonl(
            "suite_mem.jsonl",
            [
                suite_record(
                    "postgres",
                    [op_result("point_pk", 100.0)],
                    report_extra={
                        "rss_max_mb": 12.0,
                        "total_rss_max_mb": 145.0,
                        "total_footprint_peak_mb": 162.4,
                    },
                ),
            ],
        )
        suite_out = self.run_script(SUITE_TABLE, [suite_path])
        self.assertIn("memory 162.4 MB", suite_out)

        k0_path = self.write_jsonl(
            "k0_mem.jsonl",
            [
                k0_record(
                    "postgres",
                    5000.0,
                    rss_max_mb=15.0,
                    total_rss_max_mb=150.0,
                    total_footprint_peak_mb=172.0,
                ),
            ],
        )
        k0_out = self.run_script(BEST_OF, ["--k0", k0_path])
        self.assertIn("| postgres | 1 | 5,000 | 1.00 | 2.00 | 0.500 | 3.00 | 172 |", k0_out)

    def test_memory_summary_linux_total_rss_and_legacy_docker_cgroup(self):
        linux_suite = self.write_jsonl(
            "suite_linux.jsonl",
            [
                suite_record(
                    "postgres",
                    [op_result("point_pk", 100.0)],
                    report_extra={
                        "rss_max_mb": 12.0,
                        "total_rss_max_mb": 145.5,
                        "total_footprint_peak_mb": None,
                    },
                ),
                suite_record(
                    "mysql",
                    [op_result("point_pk", 90.0)],
                    server_mem_held_peak_mb=250.0,
                    report_extra={
                        "rss_max_mb": 10.0,
                        "total_rss_max_mb": 10.0,
                        "total_footprint_peak_mb": None,
                    },
                ),
            ],
        )
        suite_out = self.run_script(SUITE_TABLE, [linux_suite])
        self.assertIn("- postgres: ", suite_out)
        self.assertIn("memory 145.5 MB", suite_out)
        self.assertIn("memory 250.0 MB", suite_out)

        k0_path = self.write_jsonl(
            "k0_linux_docker.jsonl",
            [
                k0_record(
                    "postgres",
                    5000.0,
                    rss_max_mb=15.0,
                    total_rss_max_mb=150.0,
                    total_footprint_peak_mb=None,
                ),
                {
                    **k0_record("mysql", 4000.0, rss_max_mb=10.0),
                    "server_mem_held_peak_mb": 300.0,
                },
            ],
        )
        k0_out = self.run_script(BEST_OF, ["--k0", k0_path])
        self.assertIn("| postgres | 1 | 5,000 | 1.00 | 2.00 | 0.500 | 3.00 | 150 |", k0_out)
        self.assertIn("| mysql | 1 | 4,000 | 1.00 | 2.00 | 0.500 | 3.00 | 310 |", k0_out)

    def test_suite_table_amphora_pg_answered_none_vs_both_unsupported(self):
        path = self.write_jsonl(
            "none_vs_unsupported.jsonl",
            [
                suite_record(
                    "amphora",
                    [
                        {"op": "pg_only_op", "clients": 1, "unsupported": True, "kind": "Read", "what": "pg op"},
                        {"op": "cant_op", "clients": 1, "unsupported": True, "kind": "Read", "what": "cant op"},
                    ],
                ),
                suite_record(
                    "amphora-pg",
                    [
                        {"op": "pg_only_op", "clients": 1, "ops_per_s": 0.0, "ms": None, "longest_ms": 5000.0, "kind": "Read", "what": "pg op"},
                        {"op": "cant_op", "clients": 1, "unsupported": True, "kind": "Read", "what": "cant op"},
                    ],
                ),
                suite_record(
                    "postgres",
                    [
                        op_result("pg_only_op", 100.0),
                        op_result("cant_op", 100.0),
                    ],
                ),
            ],
        )
        out = self.run_script(SUITE_TABLE, [path])
        self.assertIn("| pg_only_op | unsupported | 0/s (longest 5.0 s) | 100/s p99 0.2 | 0x (none answered in the window) |", out)
        self.assertIn("| cant_op | unsupported | unsupported | 100/s p99 0.2 | Amphora can't |", out)


if __name__ == "__main__":
    unittest.main()
