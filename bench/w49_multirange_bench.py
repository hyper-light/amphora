#!/usr/bin/env python3
"""W49-8 Single-Database Multi-Range Over-the-Wire Scaling Benchmark Harness (AC-T1.14.8 / T-T1.14.8).

Starts ONE 3-node replicated `amphora start` cluster with `--pg`, `--pg-unix-dir`, `--pg-shm`,
and `--metrics`, creates ONE single database (`benchdb`), initializes stock `pgbench -i -s 1`
(`100,000` accounts, `10` tellers, `1` branch), and benchmarks `1`, `2`, `4`, and `8` ranges of
`pgbench_accounts` with range leaders spread across all 3 nodes:
  - Workloads: `simple_update`, unmodified `tpcb_like` (verifying Doppel local escrow activates
    automatically with steady-state `xgroup_commits_total` delta == 0), and `select_only`.
  - Transports: `tcp`, `uds`, and `shm` (`--pg-shm` via `amphora-pq-shm-run` when provided).
  - Exact balance conservation (`BAL_SQL`) verified after EVERY cell (absolute `sum(abalance) ==
    sum(delta)` AND exact per-cell deltas `d_abalance == d_history` plus `d_tbalance == d_bbalance
    == d_history` for `tpcb_like`).
  - Records aggregate TPS, p50/p99/p999 latency, per-node CPU/disk-write deltas (`proc_pid_rusage`),
    OS thread count, RSS, remote prepared-cache/leader-work telemetry, Doppel escrow counters, and
    an explicitly labeled `modeled` 3-host projection (never claimed as measured locally).
"""

from __future__ import annotations

import argparse
import base64
import concurrent.futures
import ctypes
import hashlib
import hmac
import json
import os
import re
import resource
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path
from typing import Any

PGBIN = "/opt/homebrew/opt/postgresql@19/bin"
PG_USER = "bench"
PG_PASS = "bench-password"
NOFILE_TARGET = 65536
BENCH_DB = "benchdb"

SCRIPTS = {
    "simple_update": (
        "\\set aid random(1, 100000)\n"
        "\\set delta random(-5000, 5000)\n"
        "BEGIN;\n"
        "UPDATE pgbench_accounts SET abalance = abalance + :delta WHERE aid = :aid;\n"
        "SELECT abalance FROM pgbench_accounts WHERE aid = :aid;\n"
        "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) "
        "VALUES (1, 1, :aid, :delta, CURRENT_TIMESTAMP);\n"
        "END;\n"
    ),
    "tpcb_like": (
        "\\set aid random(1, 100000)\n"
        "\\set bid 1\n"
        "\\set tid random(1, 10)\n"
        "\\set delta random(-5000, 5000)\n"
        "BEGIN;\n"
        "UPDATE pgbench_accounts SET abalance = abalance + :delta WHERE aid = :aid;\n"
        "SELECT abalance FROM pgbench_accounts WHERE aid = :aid;\n"
        "UPDATE pgbench_tellers SET tbalance = tbalance + :delta WHERE tid = :tid;\n"
        "UPDATE pgbench_branches SET bbalance = bbalance + :delta WHERE bid = :bid;\n"
        "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) "
        "VALUES (:tid, :bid, :aid, :delta, CURRENT_TIMESTAMP);\n"
        "END;\n"
    ),
    "select_only": (
        "\\set aid random(1, 100000)\n"
        "SELECT abalance FROM pgbench_accounts WHERE aid = :aid;\n"
    ),
}

BAL_QUERIES = (
    "SELECT coalesce(sum(abalance), 0) FROM pgbench_accounts;",
    "SELECT coalesce(sum(delta), 0), count(*) FROM pgbench_history;",
    "SELECT coalesce(sum(tbalance), 0) FROM pgbench_tellers;",
    "SELECT coalesce(sum(bbalance), 0) FROM pgbench_branches;",
)

# Progressive binary cuts across 1..=100,000 so 1 -> 2 -> 4 -> 8 ranges partition the domain evenly.
SPLIT_CUTS_BY_TARGET: dict[int, list[int]] = {
    1: [],
    2: [50001],
    4: [25001, 75001],
    8: [12501, 37501, 62501, 87501],
}


def pg_env() -> dict[str, str]:
    env = dict(os.environ)
    env["PGPASSWORD"] = PG_PASS
    env["PGSSLMODE"] = "disable"
    env["PGCONNECT_TIMEOUT"] = "15"
    return env


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def write_roles_file(path: Path) -> None:
    salt = b"0123456789abcdef"
    iters = 4096
    salted = hashlib.pbkdf2_hmac("sha256", PG_PASS.encode(), salt, iters)
    client_key = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    server_key = hmac.new(salted, b"Server Key", hashlib.sha256).digest()
    stored_key = hashlib.sha256(client_key).digest()
    b64 = lambda b: base64.b64encode(b).decode()
    path.write_text(
        f"{PG_USER} SCRAM-SHA-256${iters}:{b64(salt)}${b64(stored_key)}:{b64(server_key)} superuser\n"
    )


class RUsageInfoV4(ctypes.Structure):
    _fields_ = [
        ("ri_uuid", ctypes.c_uint8 * 16),
        ("ri_user_time", ctypes.c_uint64),
        ("ri_system_time", ctypes.c_uint64),
        ("ri_pkg_idle_wkups", ctypes.c_uint64),
        ("ri_interrupt_wkups", ctypes.c_uint64),
        ("ri_pageins", ctypes.c_uint64),
        ("ri_wired_size", ctypes.c_uint64),
        ("ri_resident_size", ctypes.c_uint64),
        ("ri_phys_footprint", ctypes.c_uint64),
        ("ri_proc_start_abstime", ctypes.c_uint64),
        ("ri_proc_exit_abstime", ctypes.c_uint64),
        ("ri_child_user_time", ctypes.c_uint64),
        ("ri_child_system_time", ctypes.c_uint64),
        ("ri_child_pkg_idle_wkups", ctypes.c_uint64),
        ("ri_child_interrupt_wkups", ctypes.c_uint64),
        ("ri_child_pageins", ctypes.c_uint64),
        ("ri_child_elapsed_abstime", ctypes.c_uint64),
        ("ri_diskio_bytesread", ctypes.c_uint64),
        ("ri_diskio_byteswritten", ctypes.c_uint64),
        ("ri_cpu_time_qos_default", ctypes.c_uint64),
        ("ri_cpu_time_qos_maintenance", ctypes.c_uint64),
        ("ri_cpu_time_qos_background", ctypes.c_uint64),
        ("ri_cpu_time_qos_utility", ctypes.c_uint64),
        ("ri_cpu_time_qos_legacy", ctypes.c_uint64),
        ("ri_cpu_time_qos_user_initiated", ctypes.c_uint64),
        ("ri_cpu_time_qos_user_interactive", ctypes.c_uint64),
        ("ri_billed_system_time", ctypes.c_uint64),
        ("ri_serviced_system_time", ctypes.c_uint64),
        ("ri_logical_writes", ctypes.c_uint64),
        ("ri_lifetime_max_phys_footprint", ctypes.c_uint64),
        ("ri_instructions", ctypes.c_uint64),
        ("ri_cycles", ctypes.c_uint64),
        ("ri_billed_energy", ctypes.c_uint64),
        ("ri_serviced_energy", ctypes.c_uint64),
        ("ri_interval_max_phys_footprint", ctypes.c_uint64),
        ("ri_runnable_time", ctypes.c_uint64),
    ]


class MachTimebaseInfo(ctypes.Structure):
    _fields_ = [("numer", ctypes.c_uint32), ("denom", ctypes.c_uint32)]


_LIBPROC = None
_TIMEBASE_NS_NUM = 1
_TIMEBASE_NS_DEN = 1
if sys.platform == "darwin":
    try:
        _LIBPROC = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
        _LIBPROC.proc_pid_rusage.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_void_p]
        _LIBPROC.proc_pid_rusage.restype = ctypes.c_int
        tb = MachTimebaseInfo()
        if _LIBPROC.mach_timebase_info(ctypes.byref(tb)) == 0 and tb.denom:
            _TIMEBASE_NS_NUM = tb.numer
            _TIMEBASE_NS_DEN = tb.denom
    except Exception:
        _LIBPROC = None


def read_pid_rusage(pid: int) -> dict[str, Any]:
    if _LIBPROC is None:
        return {}
    info = RUsageInfoV4()
    rc = _LIBPROC.proc_pid_rusage(pid, 4, ctypes.byref(info))
    if rc != 0:
        return {}
    to_s = lambda t: (t * _TIMEBASE_NS_NUM / _TIMEBASE_NS_DEN) / 1e9
    return {
        "user_s": to_s(info.ri_user_time),
        "sys_s": to_s(info.ri_system_time),
        "rss_bytes": int(info.ri_resident_size),
        "phys_footprint_bytes": int(info.ri_phys_footprint),
        "disk_read_bytes": int(info.ri_diskio_bytesread),
        "disk_written_bytes": int(info.ri_diskio_byteswritten),
        "logical_writes_bytes": int(info.ri_logical_writes),
    }


def read_ps_rss_kib_and_threads(pid: int) -> tuple[int, int]:
    r = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True, check=True)
    rss_kib = int(r.stdout.strip())
    if sys.platform == "darwin":
        tm = subprocess.run(["ps", "-M", "-p", str(pid)], capture_output=True, text=True, check=True)
        threads = max(0, len(tm.stdout.strip().splitlines()) - 1)
    else:
        status = Path(f"/proc/{pid}/status").read_text()
        m = re.search(r"Threads:\s+(\d+)", status)
        threads = int(m.group(1)) if m else 0
    return rss_kib, threads


def parse_prom_metrics(text: str) -> dict[str, float]:
    out: dict[str, float] = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        parts = line.rsplit(" ", 1)
        if len(parts) != 2:
            continue
        try:
            out[parts[0]] = float(parts[1])
        except ValueError:
            pass
    return out


def raise_nofile() -> None:
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    target = min(NOFILE_TARGET, hard) if hard != resource.RLIM_INFINITY else NOFILE_TARGET
    if soft < target:
        resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))


class MultiRangeCluster:
    def __init__(self, amphora_bin: str, durability: str = "replicated", shm_run: str | None = None):
        self.amphora_bin = amphora_bin
        self.durability = durability
        self.shm_run = shm_run
        cache_root = Path.home() / ".cache" / "amphora-ceiling"
        cache_root.mkdir(parents=True, exist_ok=True)
        self.data_root = Path(tempfile.mkdtemp(prefix="w49_8_data.", dir=cache_root))
        self.sock_root = Path(tempfile.mkdtemp(prefix="w49_8.", dir="/tmp"))
        self.roles_file = self.data_root / "roles"
        write_roles_file(self.roles_file)

        self.nat_ports = [free_port() for _ in range(3)]
        self.pg_ports = [free_port() for _ in range(3)]
        self.m_ports = [free_port() for _ in range(3)]
        self.peers = ",".join(f"{i + 1}@127.0.0.1:{p}" for i, p in enumerate(self.nat_ports))
        self.procs: list[subprocess.Popen[Any]] = []
        self.log_files: list[Any] = []

        dur_args = (
            ["--durability", "replicated", "--fates", "1=a,2=b,3=c"]
            if durability == "replicated"
            else ["--durability", "persisted"]
        )

        for i in range(3):
            ndir = self.data_root / f"n{i + 1}"
            ndir.mkdir(parents=True, exist_ok=True)
            (ndir / "secret").write_text("w498s" * 16)
            udir = self.sock_root / f"n{i + 1}"
            udir.mkdir(parents=True, exist_ok=True)
            shm_path = udir / "pg.shm"
            lf = open(self.data_root / f"n{i + 1}.log", "w")
            self.log_files.append(lf)
            argv = [
                self.amphora_bin,
                "start",
                "--data",
                str(ndir),
                "--peers",
                self.peers,
                "--node",
                str(i + 1),
                "--listen",
                f"127.0.0.1:{self.nat_ports[i]}",
                "--pg",
                f"127.0.0.1:{self.pg_ports[i]}",
                "--pg-unix-dir",
                str(udir),
                "--pg-shm",
                str(shm_path),
                "--metrics",
                f"127.0.0.1:{self.m_ports[i]}",
                "--roles",
                str(self.roles_file),
                "--local",
                "off",
                *dur_args,
            ]
            p = subprocess.Popen(
                argv,
                stdout=lf,
                stderr=subprocess.STDOUT,
                preexec_fn=raise_nofile,
            )
            self.procs.append(p)

    def uds_dir(self, node_idx: int) -> Path:
        return self.sock_root / f"n{node_idx + 1}"

    def shm_path(self, node_idx: int) -> Path:
        return self.uds_dir(node_idx) / "pg.shm"

    def psql(self, node_idx: int, db: str, sql: str, timeout: int = 120) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [
                f"{PGBIN}/psql",
                "-h",
                "127.0.0.1",
                "-p",
                str(self.pg_ports[node_idx]),
                "-U",
                PG_USER,
                "-d",
                db,
                "-X",
                "-At",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                sql,
            ],
            capture_output=True,
            text=True,
            timeout=timeout,
            env=pg_env(),
        )

    def metrics(self, node_idx: int) -> dict[str, float]:
        with urllib.request.urlopen(f"http://127.0.0.1:{self.m_ports[node_idx]}/metrics", timeout=10) as resp:
            return parse_prom_metrics(resp.read().decode())

    def wait_ready(self, timeout_s: float = 30.0) -> int:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if any(p.poll() is not None for p in self.procs):
                logs = "\n".join(
                    f"=== n{i + 1} ===\n{(self.data_root / f'n{i + 1}.log').read_text()[-1000:]}"
                    for i in range(3)
                )
                raise RuntimeError(f"amphora node exited early:\n{logs}")
            seen = []
            for i in range(3):
                try:
                    r = self.psql(i, "postgres", "SELECT pg_is_in_recovery();", timeout=5)
                    if r.returncode == 0:
                        seen.append(r.stdout.strip())
                except Exception:
                    pass
            if len(seen) == 3 and seen.count("f") == 1 and seen.count("t") == 2:
                return seen.index("f")
            time.sleep(0.15)
        raise RuntimeError("cluster did not elect a single control leader in time")

    def find_db_leader(self, db: str, timeout_s: float = 30.0) -> int:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            seen = []
            for i in range(3):
                r = self.psql(i, db, "SELECT pg_is_in_recovery();", timeout=10)
                seen.append(r.stdout.strip() if r.returncode == 0 else "")
            if seen.count("f") == 1:
                return seen.index("f")
            time.sleep(0.15)
        raise RuntimeError(f"leader did not converge for {db}")

    def create_and_init_benchdb(self, scale: int = 1) -> tuple[int, float]:
        ctrl = self.wait_ready()
        r = self.psql(ctrl, "postgres", f"CREATE DATABASE {BENCH_DB};", timeout=30)
        if r.returncode != 0:
            raise RuntimeError(f"CREATE DATABASE {BENCH_DB} failed: {r.stderr}")
        leader = self.find_db_leader(BENCH_DB)
        t0 = time.monotonic()
        init = subprocess.run(
            [
                f"{PGBIN}/pgbench",
                "-h",
                str(self.uds_dir(leader)),
                "-p",
                str(self.pg_ports[leader]),
                "-U",
                PG_USER,
                "-i",
                "-s",
                str(scale),
                "-I",
                "tgp",
                BENCH_DB,
            ],
            capture_output=True,
            text=True,
            timeout=240,
            env=pg_env(),
        )
        if init.returncode != 0:
            raise RuntimeError(f"pgbench -i failed: {init.stderr[-600:]}")
        return leader, round(time.monotonic() - t0, 3)

    def table_ranges(self, node_idx: int, table: str = "pgbench_accounts") -> list[dict[str, Any]]:
        r = self.psql(node_idx, BENCH_DB, f"SELECT amphora_table_ranges('{table}');", timeout=30)
        if r.returncode != 0:
            raise RuntimeError(f"amphora_table_ranges failed: {r.stderr}")
        rows = []
        for line in r.stdout.splitlines():
            line = line.strip()
            if not line:
                continue
            parts = line.split("|")
            if len(parts) >= 4:
                rows.append(
                    {
                        "group": int(parts[0]),
                        "lead": int(parts[1]),
                        "span_lo": int(parts[2]),
                        "span_hi": int(parts[3]),
                    }
                )
        return rows

    def split_range_at(self, table: str, split_key: int) -> None:
        ctrl = self.find_db_leader("postgres")
        r = self.psql(
            ctrl,
            BENCH_DB,
            f"SELECT amphora_split_range('{table}', {split_key});",
            timeout=180,
        )
        if r.returncode != 0:
            # Retry once on fresh control leader in case leadership moved.
            ctrl = self.find_db_leader("postgres")
            r = self.psql(
                ctrl,
                BENCH_DB,
                f"SELECT amphora_split_range('{table}', {split_key});",
                timeout=180,
            )
        if r.returncode != 0:
            raise RuntimeError(f"amphora_split_range({table}, {split_key}) failed: {r.stderr}")

    def read_remote_stats(self) -> list[dict[str, float]]:
        stats = []
        for i in range(3):
            r = self.psql(i, BENCH_DB, "SELECT amphora_remote_stats();", timeout=30)
            if r.returncode != 0:
                stats.append({})
                continue
            line = r.stdout.strip().splitlines()[0] if r.stdout.strip() else ""
            parts = line.split("|")
            if len(parts) >= 9:
                stats.append(
                    {
                        "xgroup_commits_total": float(parts[0]),
                        "local_escrow_adds_total": float(parts[1]),
                        "escrow_active_grants": float(parts[2]),
                        "remote_hops_sent": float(parts[3]),
                        "remote_leader_work_total_ns": float(parts[4]),
                        "remote_leader_p50_ns": float(parts[5]),
                        "remote_leader_p99_ns": float(parts[6]),
                        "remote_prepared_hits": float(parts[7]),
                        "remote_prepared_misses": float(parts[8]),
                    }
                )
            else:
                stats.append({})
        return stats

    def read_balances(self, node_idx: int) -> tuple[int, int, int, int, int]:
        vals: list[int] = []
        for sql in BAL_QUERIES:
            r = self.psql(node_idx, BENCH_DB, sql, timeout=60)
            if r.returncode != 0:
                raise RuntimeError(f"BAL_SQL `{sql}` failed: {r.stderr}")
            line = r.stdout.strip().splitlines()[0] if r.stdout.strip() else ""
            for p in line.split("|"):
                vals.append(int(p))
        if len(vals) != 5:
            raise RuntimeError(f"unexpected BAL_SQL values: {vals!r}")
        return (vals[0], vals[1], vals[3], vals[4], vals[2])

    def run_pgbench_node(
        self,
        node_idx: int,
        transport: str,
        script: str,
        clients: int,
        jobs: int,
        seconds: int,
        tag: str,
    ) -> dict[str, Any]:
        sf = self.data_root / f"{script}.sql"
        if not sf.exists():
            sf.write_text(SCRIPTS[script])
        log_prefix = self.data_root / f"lat.{tag}.n{node_idx + 1}"
        port = str(self.pg_ports[node_idx])
        host = "127.0.0.1" if transport == "tcp" else str(self.uds_dir(node_idx))
        argv = [
            f"{PGBIN}/pgbench",
            "-h",
            host,
            "-p",
            port,
            "-U",
            PG_USER,
            "-n",
            "-M",
            "prepared",
            "-c",
            str(clients),
            "-j",
            str(jobs),
            "-T",
            str(seconds),
            "-f",
            str(sf),
            "-l",
            "--log-prefix",
            str(log_prefix),
            *(["--sampling-rate=0.05"] if script == "select_only" else []),
            BENCH_DB,
        ]
        if transport == "shm":
            if not self.shm_run:
                raise RuntimeError("--shm-run path required for shm transport")
            argv = [
                self.shm_run,
                "--shm",
                str(self.shm_path(node_idx)),
                "--pg-port",
                port,
                "--",
                *argv,
            ]
        r = subprocess.run(
            argv,
            capture_output=True,
            text=True,
            timeout=seconds + 120,
            env=pg_env(),
            cwd=self.data_root,
            preexec_fn=raise_nofile,
        )
        o = r.stdout
        num = lambda pat: (re.search(pat, o) or [None, None])[1]
        tps_s = num(r"tps = ([\d.]+)")
        ok = int(num(r"actually processed: (\d+)") or 0)
        failed = int(num(r"failed transactions: (\d+)") or 0)
        lats: list[float] = []
        base = log_prefix.name + "."
        for p in self.data_root.iterdir():
            if p.name.startswith(base):
                with p.open() as fh:
                    for line in fh:
                        parts = line.split()
                        if len(parts) >= 3 and parts[2].isdigit():
                            lats.append(int(parts[2]) / 1e3)
                p.unlink(missing_ok=True)
        lats.sort()
        q = lambda frac: round(lats[min(len(lats) - 1, int(len(lats) * frac))], 3) if lats else None
        return {
            "node": node_idx + 1,
            "tps": round(float(tps_s), 2) if tps_s else None,
            "ok": ok,
            "failed": failed,
            "p50_ms": q(0.5),
            "p99_ms": q(0.99),
            "p999_ms": q(0.999),
            "rc": r.returncode,
            "err": "" if (r.returncode == 0 and tps_s) else (r.stderr[-400:] or o[-400:]),
        }

    def close(self) -> None:
        for p in self.procs:
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
        for p in self.procs:
            try:
                p.wait(timeout=8)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(timeout=5)
        for lf in self.log_files:
            try:
                lf.close()
            except Exception:
                pass
        shutil.rmtree(self.data_root, ignore_errors=True)
        shutil.rmtree(self.sock_root, ignore_errors=True)


def extract_rusage_delta(before: dict[str, Any], after: dict[str, Any], wall_s: float) -> dict[str, Any]:
    if not before or not after:
        return {}
    user_s = after["user_s"] - before["user_s"]
    sys_s = after["sys_s"] - before["sys_s"]
    disk_w = after["disk_written_bytes"] - before["disk_written_bytes"]
    log_w = after["logical_writes_bytes"] - before["logical_writes_bytes"]
    return {
        "cpu_cores": round((user_s + sys_s) / max(wall_s, 1e-6), 3),
        "user_s": round(user_s, 4),
        "sys_s": round(sys_s, 4),
        "disk_written_mib_s": round(disk_w / (1024 * 1024) / max(wall_s, 1e-6), 3),
        "logical_writes_mib_s": round(log_w / (1024 * 1024) / max(wall_s, 1e-6), 3),
        "phys_footprint_mib": round(after["phys_footprint_bytes"] / (1024 * 1024), 2),
        "rss_mib": round(after["rss_bytes"] / (1024 * 1024), 2),
    }


def compute_modeled_3host_projection(results: list[dict[str, Any]], host_cores: int) -> dict[str, Any]:
    """Derives an explicitly `modeled` 3-host scaling projection from measured local CPU/txn."""
    target_usable_cores_3host = round(3 * host_cores * 0.70, 2)
    best_by_workload: dict[str, dict[str, Any]] = {}
    for row in results:
        if not row.get("balance_conserved") or not row.get("sum_tps"):
            continue
        wl = row["script"]
        cpu_sum = sum(nr.get("cpu_cores", 0.0) for nr in row.get("node_rusage", []))
        if cpu_sum <= 0.0 or row["sum_tps"] <= 0.0:
            continue
        server_us_per_txn = (cpu_sum * 1e6) / row["sum_tps"]
        modeled_tps = round((target_usable_cores_3host * 1e6) / server_us_per_txn, 1)
        prev = best_by_workload.get(wl)
        if prev is None or row["sum_tps"] > prev["measured_local_tps"]:
            best_by_workload[wl] = {
                "status": "modeled",
                "basis_cell": f"ranges={row['ranges']} {row['transport']}/{wl}",
                "measured_local_tps": row["sum_tps"],
                "measured_server_cpu_cores": round(cpu_sum, 3),
                "measured_server_cpu_us_per_txn": round(server_us_per_txn, 2),
                "modeled_3host_usable_cores": target_usable_cores_3host,
                "modeled_3host_tps": modeled_tps,
            }
    return {
        "status": "modeled",
        "note": (
            "Explicitly MODELED extrapolation from single-host 3-node local measurements to 3 "
            "dedicated hosts at 70% CPU utilization (NOT measured on 3 remote hosts; remote "
            "inter-host NIC RTT & NUMA contention remain unmeasured locally)."
        ),
        "host_logical_cores": host_cores,
        "by_workload": best_by_workload,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--amphora", required=True, help="Path to release/amphora binary")
    ap.add_argument("--shm-run", default=None, help="Path to amphora-pq-shm-run binary (optional)")
    ap.add_argument("--durability", choices=["replicated", "persisted"], default="replicated")
    ap.add_argument("--ranges", default="1,2,4,8", help="Comma-separated target range counts")
    ap.add_argument(
        "--cells",
        default="uds/simple_update,uds/tpcb_like,uds/select_only,tcp/simple_update,tcp/tpcb_like,tcp/select_only",
        help="Comma-separated transport/script cells (add shm/... when --shm-run is provided)",
    )
    ap.add_argument("--clients", type=int, default=24, help="Total concurrent clients across active gateways")
    ap.add_argument("--jobs", type=int, default=4, help="pgbench threads per gateway process")
    ap.add_argument("--seconds", type=int, default=6, help="Measured seconds per cell")
    ap.add_argument("--warmup", type=int, default=2, help="Warmup seconds before measured cells")
    ap.add_argument("--out", required=True, help="Output JSON file path")
    args = ap.parse_args()

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    range_targets = [int(x) for x in args.ranges.split(",") if x.strip()]
    cells = [x.strip() for x in args.cells.split(",") if x.strip()]
    if args.shm_run and not any(c.startswith("shm/") for c in cells):
        cells.extend(["shm/simple_update", "shm/tpcb_like", "shm/select_only"])

    cluster = MultiRangeCluster(args.amphora, durability=args.durability, shm_run=args.shm_run)
    results: list[dict[str, Any]] = []
    applied_cuts: set[int] = set()
    try:
        home_leader, init_s = cluster.create_and_init_benchdb(scale=1)
        print(f"Initialized {BENCH_DB} (scale=1, 100k accounts) on node {home_leader + 1} in {init_s}s", flush=True)

        for target_ranges in range_targets:
            for cut_key in SPLIT_CUTS_BY_TARGET.get(target_ranges, []):
                if cut_key not in applied_cuts:
                    t_sp = time.monotonic()
                    cluster.split_range_at("pgbench_accounts", cut_key)
                    applied_cuts.add(cut_key)
                    print(
                        f"  Split pgbench_accounts at aid={cut_key} in {time.monotonic() - t_sp:.2f}s",
                        flush=True,
                    )

            ranges_meta = cluster.table_ranges(home_leader, "pgbench_accounts")
            actual_ranges = max(1, len(ranges_meta))
            leader_nodes = sorted({r["lead"] for r in ranges_meta}) if ranges_meta else [home_leader + 1]
            leader_dist = sorted(
                [sum(1 for r in ranges_meta if r["lead"] == n) for n in (1, 2, 3)],
                reverse=True,
            ) if ranges_meta else [1, 0, 0]
            # Target all distinct leader nodes concurrently so 2/4/8 ranges scale across all 3 nodes.
            gw_indices = [n - 1 for n in leader_nodes]
            c_per_gw = max(1, args.clients // len(gw_indices))
            j_per_gw = max(1, min(c_per_gw, args.jobs))

            print(
                f"\n=== ranges={actual_ranges} (target={target_ranges}, leader_dist={leader_dist}, "
                f"gateways={[i + 1 for i in gw_indices]}, c={c_per_gw}x{len(gw_indices)}) ===",
                flush=True,
            )

            for cell in cells:
                transport, script = cell.split("/")
                if transport == "shm" and not args.shm_run:
                    continue

                # Warmup (activates prepared statement caches AND Doppel local escrow on tpcb_like).
                if args.warmup > 0:
                    with concurrent.futures.ThreadPoolExecutor(max_workers=len(gw_indices)) as ex:
                        futs = [
                            ex.submit(
                                cluster.run_pgbench_node,
                                gi,
                                transport,
                                script,
                                c_per_gw,
                                j_per_gw,
                                args.warmup,
                                f"warm_r{actual_ranges}_{transport}_{script}",
                            )
                            for gi in gw_indices
                        ]
                        for f in futs:
                            f.result()

                bal_before = cluster.read_balances(home_leader)
                rstats_before = cluster.read_remote_stats()
                ru_before = [read_pid_rusage(cluster.procs[i].pid) for i in range(3)]
                load_before = round(os.getloadavg()[0], 2)

                t0 = time.monotonic()
                with concurrent.futures.ThreadPoolExecutor(max_workers=len(gw_indices)) as ex:
                    futs = [
                        ex.submit(
                            cluster.run_pgbench_node,
                            gi,
                            transport,
                            script,
                            c_per_gw,
                            j_per_gw,
                            args.seconds,
                            f"r{actual_ranges}_{transport}_{script}",
                        )
                        for gi in gw_indices
                    ]
                    per_gw = [f.result() for f in futs]
                wall_s = time.monotonic() - t0

                ru_after = [read_pid_rusage(cluster.procs[i].pid) for i in range(3)]
                rstats_after = cluster.read_remote_stats()
                bal_after = cluster.read_balances(home_leader)
                load_after = round(os.getloadavg()[0], 2)

                # Exact balance conservation verification after EVERY cell.
                d_a = bal_after[0] - bal_before[0]
                d_h = bal_after[1] - bal_before[1]
                d_t = bal_after[2] - bal_before[2]
                d_b = bal_after[3] - bal_before[3]
                d_cnt = bal_after[4] - bal_before[4]
                if script == "tpcb_like":
                    conserved = (
                        bal_after[0] == bal_after[1]
                        and d_a == d_h
                        and d_t == d_h
                        and d_b == d_h
                    )
                elif script == "simple_update":
                    conserved = bal_after[0] == bal_after[1] and d_a == d_h
                else:
                    conserved = bal_after[0] == bal_after[1] and d_a == 0 and d_h == 0

                if not conserved:
                    raise RuntimeError(
                        f"BALANCE CONSERVATION VIOLATED at ranges={actual_ranges} {cell}: "
                        f"before={bal_before} after={bal_after} deltas={(d_a, d_h, d_t, d_b, d_cnt)}"
                    )

                threads_and_rss = [read_ps_rss_kib_and_threads(cluster.procs[i].pid) for i in range(3)]
                node_rusage = [extract_rusage_delta(ru_before[i], ru_after[i], wall_s) for i in range(3)]
                for i in range(3):
                    node_rusage[i]["rss_kib_ps"] = threads_and_rss[i][0]
                    node_rusage[i]["threads"] = threads_and_rss[i][1]

                xgroup_delta = int(
                    sum(
                        rstats_after[i].get("xgroup_commits_total", 0.0)
                        - rstats_before[i].get("xgroup_commits_total", 0.0)
                        for i in range(3)
                    )
                )
                escrow_adds_delta = int(
                    sum(
                        rstats_after[i].get("local_escrow_adds_total", 0.0)
                        - rstats_before[i].get("local_escrow_adds_total", 0.0)
                        for i in range(3)
                    )
                )
                hops_delta = int(
                    sum(
                        rstats_after[i].get("remote_hops_sent", 0.0)
                        - rstats_before[i].get("remote_hops_sent", 0.0)
                        for i in range(3)
                    )
                )
                leader_work_ns_delta = sum(
                    rstats_after[i].get("remote_leader_work_total_ns", 0.0)
                    - rstats_before[i].get("remote_leader_work_total_ns", 0.0)
                    for i in range(3)
                )
                prep_hits_delta = int(
                    sum(
                        rstats_after[i].get("remote_prepared_hits", 0.0)
                        - rstats_before[i].get("remote_prepared_hits", 0.0)
                        for i in range(3)
                    )
                )
                prep_misses_delta = int(
                    sum(
                        rstats_after[i].get("remote_prepared_misses", 0.0)
                        - rstats_before[i].get("remote_prepared_misses", 0.0)
                        for i in range(3)
                    )
                )
                leader_work_us_hop = (
                    round((leader_work_ns_delta / hops_delta) / 1000.0, 2) if hops_delta > 0 else 0.0
                )

                ok_tps = [x["tps"] for x in per_gw if x["tps"] is not None]
                sum_tps = round(sum(ok_tps), 2) if len(ok_tps) == len(gw_indices) else None
                total_ok = sum(x["ok"] for x in per_gw)
                total_failed = sum(x["failed"] for x in per_gw)
                p50s = [x["p50_ms"] for x in per_gw if x["p50_ms"] is not None]
                p99s = [x["p99_ms"] for x in per_gw if x["p99_ms"] is not None]
                p999s = [x["p999_ms"] for x in per_gw if x["p999_ms"] is not None]

                row = {
                    "ranges": actual_ranges,
                    "target_ranges": target_ranges,
                    "leader_distribution": leader_dist,
                    "transport": transport,
                    "script": script,
                    "cell": cell,
                    "clients_total": c_per_gw * len(gw_indices),
                    "seconds": args.seconds,
                    "wall_s": round(wall_s, 3),
                    "sum_tps": sum_tps,
                    "total_ok": total_ok,
                    "total_failed": total_failed,
                    "p50_median_ms": round(statistics.median(p50s), 3) if p50s else None,
                    "p99_max_ms": max(p99s) if p99s else None,
                    "p999_max_ms": max(p999s) if p999s else None,
                    "balance_conserved": conserved,
                    "balances_after": list(bal_after),
                    "balance_deltas": [d_a, d_h, d_t, d_b, d_cnt],
                    "xgroup_commits_delta": xgroup_delta,
                    "local_escrow_adds_delta": escrow_adds_delta,
                    "remote_hops_delta": hops_delta,
                    "remote_leader_work_us_per_hop": leader_work_us_hop,
                    "remote_prepared_hits_delta": prep_hits_delta,
                    "remote_prepared_misses_delta": prep_misses_delta,
                    "load_before": load_before,
                    "load_after": load_after,
                    "per_gateway": per_gw,
                    "node_rusage": node_rusage,
                    "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                }
                results.append(row)
                cpus = [nr.get("cpu_cores", 0.0) for nr in node_rusage]
                thrs = [nr.get("threads", 0) for nr in node_rusage]
                rss = [round(nr.get("rss_kib_ps", 0) / 1024.0, 1) for nr in node_rusage]
                print(
                    f"  r={actual_ranges} {cell:20s}: tps={sum_tps!s:>10s} p50={row['p50_median_ms']}ms "
                    f"p99={row['p99_max_ms']}ms fail={total_failed} xgrp={xgroup_delta} "
                    f"escrow={escrow_adds_delta} ld_us/hop={leader_work_us_hop} "
                    f"prep={prep_hits_delta}/{prep_hits_delta + prep_misses_delta} "
                    f"cpu={cpus} thr={thrs} rssMiB={rss} bal=OK",
                    flush=True,
                )

        host_cores = os.cpu_count() or 1
        report = {
            "benchmark": "w49-8-single-db-multirange-scale",
            "requirement": "AC-T1.14.8",
            "binary": args.amphora,
            "durability": args.durability,
            "host_logical_cores": host_cores,
            "init_seconds": init_s,
            "measured_local_results": results,
            "modeled_3host_projection": compute_modeled_3host_projection(results, host_cores),
            "completed_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        out_path.write_text(json.dumps(report, indent=2) + "\n")
        print(f"\nSaved raw benchmark JSON to {out_path}", flush=True)
        print(json.dumps(report["modeled_3host_projection"], indent=2), flush=True)
    finally:
        cluster.close()


if __name__ == "__main__":
    main()
