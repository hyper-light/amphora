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
TABLE = os.path.join(BENCH_DIR, "table.py")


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
        self.assertIn("footprint 162.4 MB", suite_out)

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
        self.assertIn("footprint MB", k0_out)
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
                        "total_rss_max_mb": None,
                        "total_footprint_peak_mb": None,
                    },
                ),
            ],
        )
        suite_out = self.run_script(SUITE_TABLE, [linux_suite])
        self.assertIn("- postgres: ", suite_out)
        self.assertIn("RSS 145.5 MB", suite_out)
        self.assertIn("RSS 260.0 MB", suite_out)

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
        self.assertIn("RSS MB", k0_out)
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

    def test_best_of_and_suite_table_never_mix_footprint_and_container_rss(self):
        # Mirrors rev-w3f3-claude/best_of_mixed_metric.py: the exact same client process
        # (footprint_peak_mb=13.7, rss_max_mb=49.8) emitted as a native run and as a container
        # run with server_mem_held_peak_mb=0.0 must report the same RSS measure in one table.
        k0_native = k0_record(
            "native-embedded",
            9577.0,
            rss_max_mb=49.8,
            footprint_peak_mb=13.7,
            total_rss_max_mb=49.8,
            total_footprint_peak_mb=13.7,
        )
        k0_container = {
            **k0_record(
                "container-server",
                9577.0,
                rss_max_mb=49.8,
                footprint_peak_mb=13.7,
                total_rss_max_mb=None,
                total_footprint_peak_mb=None,
            ),
            "server_mem_held_peak_mb": 0.0,
        }
        k0_path = self.write_jsonl("k0_mixed_metric.jsonl", [k0_native, k0_container])
        k0_out = self.run_script(BEST_OF, ["--k0", k0_path])
        self.assertIn("RSS MB", k0_out)
        self.assertNotIn("footprint MB", k0_out)
        k0_mem = {
            line.split("|")[1].strip(): line.split("|")[-2].strip()
            for line in k0_out.splitlines()
            if line.startswith("| native-embedded") or line.startswith("| container-server")
        }
        self.assertEqual(k0_mem, {"native-embedded": "50", "container-server": "50"})

        # Exact shape of rev-w3f3-claude/best_of_mixed_metric.py: unwrapped native report
        # paired with a wrapped container record whose inner report also has total_footprint_peak_mb.
        raw_rep = {
            "target": "native-embedded",
            "write_events_per_s": 9577.0,
            "write_ms": {"p99": 0.896, "p999": 12.032},
            "read_ms": {"p99": 2.56},
            "search_ms": {"p50": 8.96},
            "rss_max_mb": 49.8,
            "footprint_peak_mb": 13.7,
            "total_rss_max_mb": 49.8,
            "total_footprint_peak_mb": 13.7,
        }
        unwrapped_mixed_path = self.write_jsonl(
            "k0_mixed_unwrapped.jsonl",
            [
                raw_rep,
                {
                    "report": {**raw_rep, "target": "container-server"},
                    "server_mem_held_peak_mb": 0.0,
                },
            ],
        )
        unwrapped_out = self.run_script(BEST_OF, ["--k0", unwrapped_mixed_path])
        self.assertIn("RSS MB", unwrapped_out)
        unwrapped_mem = {
            line.split("|")[1].strip(): line.split("|")[-2].strip()
            for line in unwrapped_out.splitlines()
            if line.startswith("| native-embedded") or line.startswith("| container-server")
        }
        self.assertEqual(unwrapped_mem, {"native-embedded": "50", "container-server": "50"})

        suite_mixed = self.write_jsonl(
            "suite_mixed_metric.jsonl",
            [
                suite_record(
                    "native-embedded",
                    [op_result("point_pk", 100.0)],
                    report_extra={
                        "rss_max_mb": 49.8,
                        "footprint_peak_mb": 13.7,
                        "total_rss_max_mb": 49.8,
                        "total_footprint_peak_mb": 13.7,
                    },
                ),
                suite_record(
                    "container-server",
                    [op_result("point_pk", 100.0)],
                    server_mem_held_peak_mb=0.0,
                    report_extra={
                        "rss_max_mb": 49.8,
                        "footprint_peak_mb": 13.7,
                        "total_rss_max_mb": None,
                        "total_footprint_peak_mb": None,
                    },
                ),
            ],
        )
        suite_out = self.run_script(SUITE_TABLE, [suite_mixed])
        self.assertIn("- native-embedded: ", suite_out)
        self.assertIn("- container-server: ", suite_out)
        native_line = next(l for l in suite_out.splitlines() if l.startswith("- native-embedded:"))
        container_line = next(l for l in suite_out.splitlines() if l.startswith("- container-server:"))
        self.assertIn("RSS 49.8 MB", native_line)
        self.assertIn("RSS 49.8 MB", container_line)

    def test_best_of_and_suite_table_unmeasured_external_server_fails_closed(self):
        # External server run without --server-pids emits total_* = null while keeping client
        # rss_max_mb; table scripts must never misreport that client-only figure as total memory.
        k0_path = self.write_jsonl(
            "k0_unmeasured_server.jsonl",
            [
                k0_record(
                    "amphora",
                    10000.0,
                    rss_max_mb=40.0,
                    total_rss_max_mb=40.0,
                    total_footprint_peak_mb=14.0,
                ),
                k0_record(
                    "postgres",
                    9000.0,
                    rss_max_mb=49.8,
                    footprint_peak_mb=13.7,
                    total_rss_max_mb=None,
                    total_footprint_peak_mb=None,
                ),
            ],
        )
        k0_out = self.run_script(BEST_OF, ["--k0", k0_path])
        self.assertIn("footprint MB", k0_out)
        self.assertIn("| amphora | 1 | 10,000 | 1.00 | 2.00 | 0.500 | 3.00 | 14 |", k0_out)
        self.assertIn("| postgres | 1 | 9,000 | 1.00 | 2.00 | 0.500 | 3.00 | - |", k0_out)

        suite_path = self.write_jsonl(
            "suite_unmeasured_server.jsonl",
            [
                suite_record(
                    "amphora",
                    [op_result("point_pk", 100.0)],
                    report_extra={
                        "rss_max_mb": 40.0,
                        "total_rss_max_mb": 40.0,
                        "total_footprint_peak_mb": 14.0,
                    },
                ),
                suite_record(
                    "postgres",
                    [op_result("point_pk", 90.0)],
                    report_extra={
                        "rss_max_mb": 49.8,
                        "footprint_peak_mb": 13.7,
                        "total_rss_max_mb": None,
                        "total_footprint_peak_mb": None,
                    },
                ),
            ],
        )
        suite_out = self.run_script(SUITE_TABLE, [suite_path])
        amphora_line = next(l for l in suite_out.splitlines() if l.startswith("- amphora:"))
        pg_line = next(l for l in suite_out.splitlines() if l.startswith("- postgres:"))
        self.assertIn("footprint 14.0 MB", amphora_line)
        self.assertIn("footprint –", pg_line)
        self.assertNotIn("49.8", pg_line)
        self.assertNotIn("13.7", pg_line)

    def test_best_of_and_suite_table_mixed_macos_and_linux_rows_use_rss(self):
        # Mixing a macOS run (total_footprint_peak_mb present) with a Linux run
        # (total_footprint_peak_mb = None, total_rss_max_mb present) must pick RSS for every row.
        k0_path = self.write_jsonl(
            "k0_macos_linux.jsonl",
            [
                k0_record(
                    "amphora",
                    10000.0,
                    rss_max_mb=49.8,
                    total_rss_max_mb=49.8,
                    total_footprint_peak_mb=13.7,
                ),
                k0_record(
                    "postgres",
                    9000.0,
                    rss_max_mb=12.0,
                    total_rss_max_mb=150.0,
                    total_footprint_peak_mb=None,
                ),
            ],
        )
        k0_out = self.run_script(BEST_OF, ["--k0", k0_path])
        self.assertIn("RSS MB", k0_out)
        self.assertIn("| amphora | 1 | 10,000 | 1.00 | 2.00 | 0.500 | 3.00 | 50 |", k0_out)
        self.assertIn("| postgres | 1 | 9,000 | 1.00 | 2.00 | 0.500 | 3.00 | 150 |", k0_out)

        suite_path = self.write_jsonl(
            "suite_macos_linux.jsonl",
            [
                suite_record(
                    "amphora",
                    [op_result("point_pk", 100.0)],
                    report_extra={
                        "rss_max_mb": 49.8,
                        "total_rss_max_mb": 49.8,
                        "total_footprint_peak_mb": 13.7,
                    },
                ),
                suite_record(
                    "postgres",
                    [op_result("point_pk", 90.0)],
                    report_extra={
                        "rss_max_mb": 12.0,
                        "total_rss_max_mb": 150.0,
                        "total_footprint_peak_mb": None,
                    },
                ),
            ],
        )
        suite_out = self.run_script(SUITE_TABLE, [suite_path])
        amphora_line = next(l for l in suite_out.splitlines() if l.startswith("- amphora:"))
        pg_line = next(l for l in suite_out.splitlines() if l.startswith("- postgres:"))
        self.assertIn("RSS 49.8 MB", amphora_line)
        self.assertIn("RSS 150.0 MB", pg_line)

    def test_table_py_classifies_amphora_pg_and_uses_total_os_memory(self):
        # Unwrapped raw K0 JSONL plus wrapped records, including amphora-pg, multi-group amphora,
        # and native external servers with total_footprint_peak_mb / total_rss_max_mb.
        raw_amphora_4g = {
            "target": "amphora",
            "writers": 32,
            "write_events_per_s": 12000.0,
            "write_ms": {"p50": 1.0, "p99": 2.0, "p999": 4.0, "max": 8.0},
            "read_ms": {"p50": 0.2, "p99": 0.5},
            "rss_max_mb": 42.0,
            "footprint_peak_mb": 12.0,
            "total_rss_max_mb": 42.0,
            "total_footprint_peak_mb": 12.0,
            "stats_after_mixed": {"groups": 4},
        }
        wrapped_amphora_pg = {
            "load_before": "0.5",
            "report": {
                "target": "amphora-pg",
                "writers": 32,
                "write_events_per_s": 15000.0,
                "write_ms": {"p50": 0.8, "p99": 1.5, "p999": 3.0, "max": 6.0},
                "read_ms": {"p50": 0.2, "p99": 0.4},
                "rss_max_mb": 45.0,
                "footprint_peak_mb": 15.0,
                "total_rss_max_mb": 45.0,
                "total_footprint_peak_mb": 15.0,
            },
        }
        wrapped_pg = {
            "load_before": "0.6",
            "report": {
                "target": "postgres",
                "writers": 32,
                "write_events_per_s": 5000.0,
                "write_ms": {"p50": 2.0, "p99": 6.0, "p999": 12.0, "max": 24.0},
                "read_ms": {"p50": 0.5, "p99": 1.0},
                "rss_max_mb": 14.0,
                "footprint_peak_mb": 9.0,
                "total_rss_max_mb": 210.0,
                "total_footprint_peak_mb": 180.0,
            },
        }
        path = self.write_jsonl(
            "table_native.jsonl",
            [raw_amphora_4g, wrapped_amphora_pg, wrapped_pg],
        )
        out = self.run_script(TABLE, [path])
        self.assertIn("footprint MB", out)
        pg_row = next(l for l in out.splitlines() if l.startswith("| postgres |"))
        amph_pg_row = next(l for l in out.splitlines() if l.startswith("| amphora-pg |"))
        # amphora-pg must not have competitor ratios computed against it.
        amph_pg_cells = [c.strip() for c in amph_pg_row.strip("|").split("|")]
        self.assertEqual(amph_pg_cells[-5:], ["", "", "", "", ""])
        # postgres uses total_footprint_peak_mb (180.0, never client-only 14.0) and is compared
        # against the best Amphora target (amphora-pg at 15,000 w/s -> 3.0x throughput, 12.0x memory).
        pg_cells = [c.strip() for c in pg_row.strip("|").split("|")]
        self.assertEqual(pg_cells[10], "180.0")
        self.assertEqual(pg_cells[11], "3.0x")
        self.assertEqual(pg_cells[15], "12.0x")

    def test_table_py_unmeasured_external_server_fails_closed_and_container_zero_preserved(self):
        unmeasured_path = self.write_jsonl(
            "table_unmeasured.jsonl",
            [
                {
                    "load_before": "0.5",
                    "report": {
                        "target": "amphora",
                        "writers": 32,
                        "write_events_per_s": 10000.0,
                        "write_ms": {"p50": 1.0, "p99": 2.0, "p999": 4.0, "max": 8.0},
                        "read_ms": {"p50": 0.2, "p99": 0.5},
                        "rss_max_mb": 40.0,
                        "total_rss_max_mb": 40.0,
                        "total_footprint_peak_mb": 14.0,
                    },
                },
                {
                    "load_before": "0.5",
                    "report": {
                        "target": "postgres",
                        "writers": 32,
                        "write_events_per_s": 8000.0,
                        "write_ms": {"p50": 1.2, "p99": 3.0, "p999": 6.0, "max": 10.0},
                        "read_ms": {"p50": 0.3, "p99": 0.7},
                        "rss_max_mb": 49.8,
                        "footprint_peak_mb": 13.7,
                        "total_rss_max_mb": None,
                        "total_footprint_peak_mb": None,
                    },
                },
            ],
        )
        out = self.run_script(TABLE, [unmeasured_path])
        pg_row = next(l for l in out.splitlines() if l.startswith("| postgres |"))
        pg_cells = [c.strip() for c in pg_row.strip("|").split("|")]
        self.assertEqual(pg_cells[10], "-")
        self.assertEqual(pg_cells[15], "")
        self.assertNotIn("None", pg_row)
        self.assertNotIn("49.8", pg_row)

        # Container record with server_mem_held_peak_mb = 0.0 mixed with native footprint record
        # must switch table.py uniformly to RSS MB and report client RSS + 0.0 = 49.8 for both.
        mixed_path = self.write_jsonl(
            "table_mixed_container.jsonl",
            [
                {
                    "load_before": "0.5",
                    "report": {
                        "target": "amphora",
                        "writers": 32,
                        "write_events_per_s": 10000.0,
                        "write_ms": {"p50": 1.0, "p99": 2.0, "p999": 4.0, "max": 8.0},
                        "read_ms": {"p50": 0.2, "p99": 0.5},
                        "rss_max_mb": 49.8,
                        "footprint_peak_mb": 13.7,
                        "total_rss_max_mb": 49.8,
                        "total_footprint_peak_mb": 13.7,
                    },
                },
                {
                    "load_before": "0.5",
                    "server_mem_held_peak_mb": 0.0,
                    "report": {
                        "target": "postgres",
                        "writers": 32,
                        "write_events_per_s": 8000.0,
                        "write_ms": {"p50": 1.2, "p99": 3.0, "p999": 6.0, "max": 10.0},
                        "read_ms": {"p50": 0.3, "p99": 0.7},
                        "rss_max_mb": 49.8,
                        "footprint_peak_mb": 13.7,
                        "total_rss_max_mb": None,
                        "total_footprint_peak_mb": None,
                    },
                },
            ],
        )
        mixed_out = self.run_script(TABLE, [mixed_path])
        self.assertIn("RSS MB", mixed_out)
        self.assertNotIn("footprint MB", mixed_out)
        amp_cells = [
            c.strip()
            for c in next(l for l in mixed_out.splitlines() if l.startswith("| amphora |"))
            .strip("|")
            .split("|")
        ]
        pg_cells = [
            c.strip()
            for c in next(l for l in mixed_out.splitlines() if l.startswith("| postgres |"))
            .strip("|")
            .split("|")
        ]
        self.assertEqual(amp_cells[10], "49.8")
        self.assertEqual(pg_cells[10], "49.8")

    def test_best_of_includes_sqlite_tuned_in_row_stores(self):
        path = self.write_jsonl(
            "best_sqlite_tuned.jsonl",
            [
                suite_record("amphora", [op_result("point_pk", 200.0)]),
                suite_record("sqlite", [op_result("point_pk", 50.0)]),
                suite_record("sqlite-tuned", [op_result("point_pk", 100.0)]),
                suite_record("clickhouse", [op_result("point_pk", 400.0)]),
            ],
        )
        out = self.run_script(BEST_OF, ["--suite", path])
        # Best overall competitor is clickhouse (400 -> ratio 0.500), while best row store must be
        # sqlite-tuned (100 -> ratio 2.00, NOT sqlite 50 -> 4.00).
        self.assertIn("| point_pk | 1 | 200 | 0.200 | 2/4 | clickhouse | 400 | 0.500 | 2.00 |", out)

    def test_legacy_w3f1_server_memory_fallback_across_all_three_scripts(self):
        # Old records emitted before total_rss_max_mb/total_footprint_peak_mb existed carry
        # client rss_max_mb/footprint_peak_mb plus nested server_memory.
        legacy_suite = self.write_jsonl(
            "legacy_suite.jsonl",
            [
                suite_record(
                    "amphora",
                    [op_result("point_pk", 100.0)],
                    report_extra={
                        "rss_max_mb": 30.0,
                        "footprint_peak_mb": 12.5,
                    },
                ),
                suite_record(
                    "postgres",
                    [op_result("point_pk", 80.0)],
                    report_extra={
                        "rss_max_mb": 10.0,
                        "footprint_peak_mb": 8.0,
                        "server_memory": {
                            "server_pids_sampled": [101, 102],
                            "server_rss_max_mb": 140.0,
                            "server_footprint_peak_mb": 120.0,
                            "server_pids_unread_at_end": [],
                        },
                    },
                ),
            ],
        )
        suite_out = self.run_script(SUITE_TABLE, [legacy_suite])
        amp_line = next(l for l in suite_out.splitlines() if l.startswith("- amphora:"))
        pg_line = next(l for l in suite_out.splitlines() if l.startswith("- postgres:"))
        self.assertIn("footprint 12.5 MB", amp_line)
        self.assertIn("footprint 128.0 MB", pg_line)

        legacy_k0 = self.write_jsonl(
            "legacy_k0.jsonl",
            [
                {
                    "load_before": "0.4",
                    "report": {
                        "target": "amphora",
                        "writers": 32,
                        "write_events_per_s": 10000.0,
                        "write_ms": {"p50": 1.0, "p99": 2.0, "p999": 4.0, "max": 8.0},
                        "read_ms": {"p50": 0.2, "p99": 0.5},
                        "search_ms": {"p50": 3.0},
                        "rss_max_mb": 30.0,
                        "footprint_peak_mb": 12.5,
                    },
                },
                {
                    "load_before": "0.5",
                    "report": {
                        "target": "postgres",
                        "writers": 32,
                        "write_events_per_s": 5000.0,
                        "write_ms": {"p50": 2.0, "p99": 4.0, "p999": 8.0, "max": 16.0},
                        "read_ms": {"p50": 0.4, "p99": 1.0},
                        "search_ms": {"p50": 5.0},
                        "rss_max_mb": 10.0,
                        "footprint_peak_mb": 8.0,
                        "server_memory": {
                            "server_pids_sampled": [101, 102],
                            "server_rss_max_mb": 140.0,
                            "server_footprint_peak_mb": 120.0,
                            "server_pids_unread_at_end": [],
                        },
                    },
                },
            ],
        )
        best_out = self.run_script(BEST_OF, ["--k0", legacy_k0])
        self.assertIn("footprint MB", best_out)
        self.assertIn("| amphora | 1 | 10,000 | 2.00 | 4.00 | 0.500 | 3.00 | 12 |", best_out)
        self.assertIn("| postgres | 1 | 5,000 | 4.00 | 8.00 | 1.000 | 5.00 | 128 |", best_out)

        table_out = self.run_script(TABLE, [legacy_k0])
        self.assertIn("footprint MB", table_out)
        pg_cells = [
            c.strip()
            for c in next(l for l in table_out.splitlines() if l.startswith("| postgres |"))
            .strip("|")
            .split("|")
        ]
        self.assertEqual(pg_cells[10], "128.0")

    def test_legacy_cgroup_peak_only_is_never_labeled_rss_across_all_three_renderers(self):
        # Historical records carrying only `server_mem_peak_mb` (cgroup v2 memory.peak including
        # page cache) and no `server_mem_held_peak_mb` cannot establish combined RSS. None of the
        # three renderers may add `server_mem_peak_mb` to client RSS or fall back to client-only RSS.
        k0_legacy = {
            "date": "2026-10-20T00:00:00Z",
            "host": "fedora",
            "server_mem_peak_mb": 909.9,
            "server_mem_source": "cgroup v2 memory.peak of the container",
            "report": {
                "target": "postgres",
                "writers": 32,
                "write_events_per_s": 5000.0,
                "write_ms": {"p50": 1.0, "p99": 2.0, "p999": 4.0, "max": 8.0},
                "read_ms": {"p50": 0.2, "p99": 0.5},
                "search_ms": {"p50": 3.0},
                "rss_max_mb": 18.0,
            },
        }
        k0_path = self.write_jsonl("legacy_cgroup_k0.jsonl", [k0_legacy])
        table_out = self.run_script(TABLE, [k0_path])
        table_pg = next(l for l in table_out.splitlines() if l.startswith("| postgres |"))
        table_cells = [c.strip() for c in table_pg.strip("|").split("|")]
        self.assertEqual(table_cells[10], "-")
        self.assertNotIn("927.9", table_pg)
        self.assertNotIn("18.0", table_pg)

        best_out = self.run_script(BEST_OF, ["--k0", k0_path])
        best_pg = next(l for l in best_out.splitlines() if l.startswith("| postgres |"))
        best_cells = [c.strip() for c in best_pg.strip("|").split("|")]
        self.assertEqual(best_cells[7], "-")
        self.assertNotIn("928", best_pg)
        self.assertNotIn("| 18 |", best_pg)

        suite_legacy = suite_record(
            "postgres",
            [op_result("point_pk", 100.0)],
            server_mem_peak_mb=909.9,
            report_extra={"rss_max_mb": 18.0},
        )
        suite_path = self.write_jsonl("legacy_cgroup_suite.jsonl", [suite_legacy])
        suite_out = self.run_script(SUITE_TABLE, [suite_path])
        pg_line = next(l for l in suite_out.splitlines() if l.startswith("- postgres:"))
        self.assertIn("RSS –", pg_line)
        self.assertNotIn("927.9", pg_line)
        self.assertNotIn("18.0", pg_line)

    def test_missing_client_rss_with_server_held_peak_leaves_combined_rss_unavailable(self):
        # Present server held peak with missing client RSS must never substitute 0 for client RSS
        # and publish 120.0 MB as combined RSS in any of the three renderers.
        k0_missing_client = {
            "server_mem_held_peak_mb": 120.0,
            "report": {
                "target": "postgres",
                "writers": 1,
                "write_events_per_s": 1.0,
                "write_ms": {"p50": 0.1, "p99": 0.1, "p999": 0.1, "max": 0.1},
                "read_ms": {"p50": 0.1, "p99": 0.1},
                "search_ms": {"p50": 0.1},
                "rss_max_mb": None,
                "total_rss_max_mb": None,
                "total_footprint_peak_mb": None,
            },
        }
        suite_missing_client = {
            "server_mem_held_peak_mb": 120.0,
            "report": {
                "suite": 1,
                "target": "postgres",
                "items": 1,
                "load_s": 0.0,
                "results": [],
                "rss_max_mb": None,
                "total_rss_max_mb": None,
                "total_footprint_peak_mb": None,
            },
        }
        k0_path = self.write_jsonl("missing_client_k0.jsonl", [k0_missing_client])
        suite_path = self.write_jsonl("missing_client_suite.jsonl", [suite_missing_client])

        table_out = self.run_script(TABLE, [k0_path])
        table_pg = next(l for l in table_out.splitlines() if l.startswith("| postgres |"))
        self.assertEqual([c.strip() for c in table_pg.strip("|").split("|")][10], "-")
        self.assertNotIn("120.0", table_pg)

        best_out = self.run_script(BEST_OF, ["--k0", k0_path])
        best_pg = next(l for l in best_out.splitlines() if l.startswith("| postgres |"))
        self.assertEqual([c.strip() for c in best_pg.strip("|").split("|")][7], "-")
        self.assertNotIn("| 120 |", best_pg)

        suite_out = self.run_script(SUITE_TABLE, [suite_path])
        suite_pg = next(l for l in suite_out.splitlines() if l.startswith("- postgres:"))
        self.assertIn("RSS –", suite_pg)
        self.assertNotIn("120.0", suite_pg)

    def test_best_of_handles_mixed_raw_and_wrapped_records_and_write_only_k0(self):
        wrapped = k0_record("sqlite", 2500.0, rss_max_mb=22.0, total_rss_max_mb=22.0)
        raw = dict(wrapped["report"])
        mixed_path = self.write_jsonl("mixed_raw_wrapped.jsonl", [wrapped, raw])
        mixed_out = self.run_script(BEST_OF, ["--k0", mixed_path])
        self.assertIn("| sqlite | 2 | 2,500 |", mixed_out)

        write_only = {
            "target": "sqlite",
            "writers": 1,
            "write_events_per_s": 400.0,
            "write_ms": {"p50": 1.0, "p99": 2.5, "p999": 5.0, "max": 8.0},
            "read_ms": None,
            "search_ms": None,
            "rss_max_mb": 19.0,
            "total_rss_max_mb": 19.0,
            "total_footprint_peak_mb": 11.0,
        }
        wo_path = self.write_jsonl("write_only_k0.jsonl", [write_only])
        wo_out = self.run_script(BEST_OF, ["--k0", wo_path])
        self.assertIn("| sqlite | 1 | 400 | 2.50 | 5.00 | - | - | 11 |", wo_out)

    def test_windows_non_dedup_working_set_sum_is_labeled_across_all_three_renderers(self):
        # Windows multi-PID memory (`windows_working_set_sum`) is a plain non-deduplicated sum of
        # WorkingSetSize; tables must label it `(sum)` + footnote and never equate it with
        # deduplicated Linux PSS or compute inflated Amphora memory ratios against it.
        k0_records = [
            {
                "load_before": "0.4",
                "report": {
                    "target": "amphora",
                    "writers": 32,
                    "write_events_per_s": 12000.0,
                    "write_ms": {"p50": 1.0, "p99": 2.0, "p999": 4.0, "max": 8.0},
                    "read_ms": {"p50": 0.2, "p99": 0.5},
                    "search_ms": {"p50": 2.0},
                    "rss_max_mb": 40.0,
                    "total_rss_max_mb": 40.0,
                    "total_footprint_peak_mb": None,
                },
            },
            {
                "load_before": "0.5",
                "report": {
                    "target": "postgres",
                    "writers": 32,
                    "write_events_per_s": 4000.0,
                    "write_ms": {"p50": 2.0, "p99": 5.0, "p999": 10.0, "max": 20.0},
                    "read_ms": {"p50": 0.4, "p99": 1.0},
                    "search_ms": {"p50": 4.0},
                    "rss_max_mb": 12.0,
                    "total_rss_max_mb": 640.0,
                    "total_footprint_peak_mb": None,
                    "server_memory": {
                        "server_pids_sampled": [100, 101, 102, 103],
                        "server_rss_max_mb": 628.0,
                        "server_footprint_peak_mb": None,
                        "accounting": "windows_working_set_sum",
                    },
                },
            },
            {
                "load_before": "0.5",
                "report": {
                    "target": "mysql",
                    "writers": 32,
                    "write_events_per_s": 3000.0,
                    "write_ms": {"p50": 3.0, "p99": 6.0, "p999": 12.0, "max": 24.0},
                    "read_ms": {"p50": 0.5, "p99": 1.2},
                    "search_ms": {"p50": 5.0},
                    "rss_max_mb": 12.0,
                    "total_rss_max_mb": 200.0,
                    "total_footprint_peak_mb": None,
                    "server_memory": {
                        "server_pids_sampled": [200, 201],
                        "server_rss_max_mb": 188.0,
                        "server_footprint_peak_mb": None,
                        "accounting": "windows_working_set_pss",
                    },
                },
            },
        ]
        k0_path = self.write_jsonl("win_sum_k0.jsonl", k0_records)

        table_out = self.run_script(TABLE, [k0_path])
        pg_row = next(l for l in table_out.splitlines() if l.startswith("| postgres |"))
        mysql_row = next(l for l in table_out.splitlines() if l.startswith("| mysql |"))
        pg_cells = [c.strip() for c in pg_row.strip("|").split("|")]
        mysql_cells = [c.strip() for c in mysql_row.strip("|").split("|")]
        self.assertEqual(pg_cells[10], "640.0 (sum)")
        # Non-deduplicated Windows sum must not produce a misleading Amphora memory ratio.
        self.assertEqual(pg_cells[15], "")
        # Deduplicated Windows PSS row stays unlabeled and keeps its valid ratio (200 / 40 = 5.0x).
        self.assertEqual(mysql_cells[10], "200.0")
        self.assertEqual(mysql_cells[15], "5.0x")
        self.assertIn("non-deduplicated", table_out)

        best_out = self.run_script(BEST_OF, ["--k0", k0_path])
        best_pg = next(l for l in best_out.splitlines() if l.startswith("| postgres |"))
        best_mysql = next(l for l in best_out.splitlines() if l.startswith("| mysql |"))
        self.assertEqual([c.strip() for c in best_pg.strip("|").split("|")][7], "640 (sum)")
        self.assertEqual([c.strip() for c in best_mysql.strip("|").split("|")][7], "200")
        self.assertIn("non-deduplicated", best_out)

        suite_path = self.write_jsonl(
            "win_sum_suite.jsonl",
            [
                suite_record(
                    "postgres",
                    [op_result("point_pk", 100.0)],
                    report_extra={
                        "rss_max_mb": 12.0,
                        "total_rss_max_mb": 640.0,
                        "total_footprint_peak_mb": None,
                        "server_memory": {
                            "server_pids_sampled": [100, 101],
                            "server_rss_max_mb": 628.0,
                            "server_footprint_peak_mb": None,
                            "accounting": "windows_working_set_sum",
                        },
                    },
                ),
                suite_record(
                    "mysql",
                    [op_result("point_pk", 90.0)],
                    report_extra={
                        "rss_max_mb": 12.0,
                        "total_rss_max_mb": 200.0,
                        "total_footprint_peak_mb": None,
                        "server_memory": {
                            "server_pids_sampled": [200, 201],
                            "server_rss_max_mb": 188.0,
                            "server_footprint_peak_mb": None,
                            "accounting": "windows_working_set_pss",
                        },
                    },
                ),
                suite_record(
                    "mariadb",
                    [op_result("point_pk", 80.0)],
                    report_extra={
                        "rss_max_mb": 12.0,
                        "total_rss_max_mb": 180.0,
                        "total_footprint_peak_mb": None,
                        "server_memory": {
                            "server_pids_sampled": [300, 301],
                            "server_rss_max_mb": 168.0,
                            "server_footprint_peak_mb": None,
                            "accounting": "linux_smaps_rollup_pss",
                        },
                    },
                ),
            ],
        )
        suite_out = self.run_script(SUITE_TABLE, [suite_path])
        pg_line = next(l for l in suite_out.splitlines() if l.startswith("- postgres:"))
        mysql_line = next(l for l in suite_out.splitlines() if l.startswith("- mysql:"))
        maria_line = next(l for l in suite_out.splitlines() if l.startswith("- mariadb:"))
        self.assertIn("RSS 640.0 MB (sum, non-dedup)", pg_line)
        self.assertIn("RSS 200.0 MB", mysql_line)
        self.assertNotIn("sum", mysql_line)
        self.assertIn("RSS 180.0 MB", maria_line)
        self.assertNotIn("sum", maria_line)
        self.assertIn("non-deduplicated", suite_out)

    def test_macos_rss_bounds_is_labeled_as_non_dedup_sum_across_all_three_renderers(self):
        # macOS multi-PID (`macos_rss_bounds`) reports proven upper-bound sums (never undercounting
        # idle sharers or kernel page tables) alongside lower bounds; scoreboards must mark it
        # `(sum)` and suppress inflated Amphora memory ratios against it.
        k0_records = [
            {
                "load_before": "0.4",
                "report": {
                    "target": "amphora",
                    "writers": 32,
                    "write_events_per_s": 12000.0,
                    "write_ms": {"p50": 1.0, "p99": 2.0, "p999": 4.0, "max": 8.0},
                    "read_ms": {"p50": 0.2, "p99": 0.5},
                    "search_ms": {"p50": 2.0},
                    "rss_max_mb": 40.0,
                    "footprint_peak_mb": 14.0,
                    "total_rss_max_mb": 40.0,
                    "total_footprint_peak_mb": 14.0,
                },
            },
            {
                "load_before": "0.5",
                "report": {
                    "target": "postgres",
                    "writers": 32,
                    "write_events_per_s": 4000.0,
                    "write_ms": {"p50": 2.0, "p99": 5.0, "p999": 10.0, "max": 20.0},
                    "read_ms": {"p50": 0.4, "p99": 1.0},
                    "search_ms": {"p50": 4.0},
                    "rss_max_mb": 12.0,
                    "footprint_peak_mb": 8.0,
                    "total_rss_max_mb": 272.0,
                    "total_footprint_peak_mb": 266.0,
                    "server_memory": {
                        "server_pids_sampled": [100, 101, 102, 103],
                        "server_rss_max_mb": 260.0,
                        "server_footprint_peak_mb": 258.0,
                        "server_rss_lower_bound_mb": 68.0,
                        "server_footprint_lower_bound_mb": 67.0,
                        "accounting": "macos_rss_bounds",
                    },
                },
            },
        ]
        k0_path = self.write_jsonl("mac_bounds_k0.jsonl", k0_records)

        table_out = self.run_script(TABLE, [k0_path])
        pg_row = next(l for l in table_out.splitlines() if l.startswith("| postgres |"))
        pg_cells = [c.strip() for c in pg_row.strip("|").split("|")]
        self.assertEqual(pg_cells[10], "266.0 (sum)")
        self.assertEqual(pg_cells[15], "")
        self.assertIn("macos_rss_bounds", table_out)

        best_out = self.run_script(BEST_OF, ["--k0", k0_path])
        best_pg = next(l for l in best_out.splitlines() if l.startswith("| postgres |"))
        self.assertEqual([c.strip() for c in best_pg.strip("|").split("|")][7], "266 (sum)")
        self.assertIn("macos_rss_bounds", best_out)

        suite_path = self.write_jsonl(
            "mac_bounds_suite.jsonl",
            [
                suite_record(
                    "postgres",
                    [op_result("point_pk", 100.0)],
                    report_extra={
                        "rss_max_mb": 12.0,
                        "footprint_peak_mb": 8.0,
                        "total_rss_max_mb": 272.0,
                        "total_footprint_peak_mb": 266.0,
                        "server_memory": {
                            "server_pids_sampled": [100, 101, 102, 103],
                            "server_rss_max_mb": 260.0,
                            "server_footprint_peak_mb": 258.0,
                            "server_rss_lower_bound_mb": 68.0,
                            "server_footprint_lower_bound_mb": 67.0,
                            "accounting": "macos_rss_bounds",
                        },
                    },
                ),
            ],
        )
        suite_out = self.run_script(SUITE_TABLE, [suite_path])
        pg_line = next(l for l in suite_out.splitlines() if l.startswith("- postgres:"))
        self.assertIn("footprint 266.0 MB (sum, non-dedup)", pg_line)
        self.assertIn("macos_rss_bounds", suite_out)


if __name__ == "__main__":
    unittest.main()
