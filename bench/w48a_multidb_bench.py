#!/usr/bin/env python3
"""W48A-5 Multi-Database Multi-Raft Scaling & Idle-Memory Benchmark Harness.

Starts ONE 3-node replicated `amphora start` cluster with `--pg`, `--pg-unix-dir`, `--pg-shm`,
and `--metrics` (under `ulimit -n 8192`), creates 1/2/4/8 databases (`postgres`, `db1..db7`),
verifies leader spreading via `pg_is_in_recovery()` and `target_session_attrs=read-write`,
and runs:
  - `--mode idle-mem`: per-node `ps RSS`, thread count, `/metrics` memory gauges, and macOS
    `footprint` across 1, 2, 4, and 8 idle databases.
  - `--mode scale`: concurrent PostgreSQL 19 `pgbench -M prepared -n` across all active
    databases over UDS, TCP, and `--pg-shm` (`simple_update`, `tpcb_like`, `select_only`),
    recording aggregate & per-DB TPS, p50/p99/p999, balance parity, per-node `/metrics`
    deltas, and per-node OS CPU/disk-write deltas (`proc_pid_rusage`).
  - `--mode sample`: runs one `uds/simple_update` cell while capturing macOS `sample`
    profiles on all 3 nodes (separate pass from timing, per `benchmarking` / `relentless-ceiling`).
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
NOFILE_TARGET = 8192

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

BAL_SQL = (
    "SELECT "
    "(SELECT sum(abalance) FROM pgbench_accounts), "
    "(SELECT coalesce(sum(delta), 0) FROM pgbench_history), "
    "(SELECT sum(tbalance) FROM pgbench_tellers), "
    "(SELECT sum(bbalance) FROM pgbench_branches), "
    "(SELECT count(*) FROM pgbench_history);"
)


def pg_env() -> dict[str, str]:
    env = dict(os.environ)
    env["PGPASSWORD"] = PG_PASS
    env["PGSSLMODE"] = "disable"
    env["PGCONNECT_TIMEOUT"] = "10"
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


def db_names_for(k: int) -> list[str]:
    return ["postgres"] + [f"db{i}" for i in range(1, k)]


def expected_leader_counts(k: int) -> list[int]:
    q, r = divmod(k, 3)
    return sorted([q + (1 if i < r else 0) for i in range(3)], reverse=True)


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
        "instructions": int(info.ri_instructions),
        "cycles": int(info.ri_cycles),
    }


def read_ps_rss_kib_and_threads(pid: int) -> tuple[int, int]:
    r = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True, check=True)
    rss_kib = int(r.stdout.strip())
    tm = subprocess.run(["ps", "-M", "-p", str(pid)], capture_output=True, text=True, check=True)
    threads = max(0, len(tm.stdout.strip().splitlines()) - 1)
    return rss_kib, threads


def parse_size_to_kib(val: str, unit: str) -> float:
    n = float(val)
    u = unit.upper()
    if u == "B":
        return n / 1024.0
    if u == "KB":
        return n
    if u == "MB":
        return n * 1024.0
    if u == "GB":
        return n * 1024.0 * 1024.0
    return n


def read_footprint(pid: int) -> dict[str, Any]:
    if sys.platform != "darwin":
        return {}
    r = subprocess.run(["footprint", str(pid)], capture_output=True, text=True, timeout=30)
    if r.returncode != 0:
        return {"error": r.stderr.strip()[-300:]}
    txt = r.stdout
    out: dict[str, Any] = {"categories_kib": {}}
    m = re.search(r"phys_footprint:\s+([\d.]+)\s+([KMG]?B)", txt)
    if m:
        out["phys_footprint_kib"] = round(parse_size_to_kib(m.group(1), m.group(2)), 2)
    m = re.search(r"phys_footprint_peak:\s+([\d.]+)\s+([KMG]?B)", txt)
    if m:
        out["phys_footprint_peak_kib"] = round(parse_size_to_kib(m.group(1), m.group(2)), 2)
    for line in txt.splitlines():
        mc = re.match(
            r"^\s*([\d.]+)\s+([KMG]?B)\s+([\d.]+)\s+([KMG]?B)\s+([\d.]+)\s+([KMG]?B)\s+(\d+)\s+(.+?)\s*$",
            line,
        )
        if mc:
            dirty_kib = round(parse_size_to_kib(mc.group(1), mc.group(2)), 2)
            clean_kib = round(parse_size_to_kib(mc.group(3), mc.group(4)), 2)
            recl_kib = round(parse_size_to_kib(mc.group(5), mc.group(6)), 2)
            cat = mc.group(8)
            out["categories_kib"][cat] = {
                "dirty_kib": dirty_kib,
                "clean_kib": clean_kib,
                "reclaimable_kib": recl_kib,
                "regions": int(mc.group(7)),
            }
    return out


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


class MultiDbCluster:
    def __init__(self, amphora_bin: str, durability: str = "replicated", shm_run: str | None = None):
        self.amphora_bin = amphora_bin
        self.durability = durability
        self.shm_run = shm_run
        cache_root = Path.home() / ".cache" / "amphora-ceiling"
        cache_root.mkdir(parents=True, exist_ok=True)
        self.data_root = Path(tempfile.mkdtemp(prefix="w48a5_data.", dir=cache_root))
        self.sock_root = Path(tempfile.mkdtemp(prefix="w48a5.", dir="/tmp"))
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
            (ndir / "secret").write_text("w48a5" * 16)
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

    def psql(self, node_idx: int, db: str, sql: str, timeout: int = 60) -> subprocess.CompletedProcess[str]:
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

    def psql_multi_host(self, db: str, tsa: str, args: list[str], timeout: int = 30) -> subprocess.CompletedProcess[str]:
        hosts = ",".join(["127.0.0.1"] * 3)
        ports = ",".join(str(p) for p in self.pg_ports)
        conninfo = f"host={hosts} port={ports} user={PG_USER} dbname={db} target_session_attrs={tsa} connect_timeout=10"
        return subprocess.run(
            [f"{PGBIN}/psql", "-X", "-q", "-t", "-A", "-v", "ON_ERROR_STOP=1", conninfo, *args],
            capture_output=True,
            text=True,
            timeout=timeout,
            env=pg_env(),
        )

    def metrics_text(self, node_idx: int) -> str:
        with urllib.request.urlopen(f"http://127.0.0.1:{self.m_ports[node_idx]}/metrics", timeout=10) as resp:
            return resp.read().decode()

    def metrics(self, node_idx: int) -> dict[str, float]:
        return parse_prom_metrics(self.metrics_text(node_idx))

    def wait_ready(self, timeout_s: float = 30.0) -> int:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if any(p.poll() is not None for p in self.procs):
                logs = "\n".join(
                    f"=== n{i+1} ===\n{(self.data_root / f'n{i+1}.log').read_text()[-1000:]}"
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

    def find_leaders(self, dbs: list[str], wait_spread: bool = True, timeout_s: float = 30.0) -> dict[str, int]:
        want = expected_leader_counts(len(dbs))
        deadline = time.monotonic() + timeout_s
        last: dict[str, list[str]] = {}
        while time.monotonic() < deadline:
            leaders: dict[str, int] = {}
            counts = [0, 0, 0]
            ok = True
            for db in dbs:
                seen = []
                for i in range(3):
                    r = self.psql(i, db, "SELECT pg_is_in_recovery();", timeout=10)
                    seen.append(r.stdout.strip() if r.returncode == 0 else f"ERR:{r.stderr.strip()[:40]}")
                last[db] = seen
                if seen.count("f") == 1 and seen.count("t") == 2:
                    li = seen.index("f")
                    leaders[db] = li
                    counts[li] += 1
                else:
                    ok = False
                    break
            if ok and (not wait_spread or sorted(counts, reverse=True) == want):
                return leaders
            time.sleep(0.2)
        raise RuntimeError(f"leaders did not converge to spread {want}: {last}")

    def create_databases(self, target_dbs: list[str], existing: set[str]) -> None:
        ctrl = self.find_leaders(["postgres"], wait_spread=False)["postgres"]
        for db in target_dbs:
            if db in existing:
                continue
            r = self.psql(ctrl, "postgres", f"CREATE DATABASE {db};", timeout=30)
            if r.returncode != 0:
                # Control leader may have moved; retry once on current control leader.
                ctrl = self.find_leaders(["postgres"], wait_spread=False)["postgres"]
                r = self.psql(ctrl, "postgres", f"CREATE DATABASE {db};", timeout=30)
            if r.returncode != 0:
                raise RuntimeError(f"CREATE DATABASE {db} failed: {r.stderr}")
            existing.add(db)

    def verify_tsa_routing(self, dbs: list[str], leaders: dict[str, int]) -> None:
        for db in dbs:
            want_port = str(self.pg_ports[leaders[db]])
            r = self.psql_multi_host(db, "read-write", ["-c", "\\echo :PORT", "-c", "SELECT pg_is_in_recovery(), current_database();"])
            if r.returncode != 0:
                raise RuntimeError(f"TSA read-write failed for {db}: {r.stderr}")
            lines = [ln.strip() for ln in r.stdout.splitlines() if ln.strip()]
            if not lines or lines[0] != want_port or lines[-1] != f"f|{db}":
                raise RuntimeError(f"TSA read-write mismatch for {db}: want port {want_port}, got {lines}")

    def init_pgbench(self, dbs: list[str], leaders: dict[str, int], initialized: set[str]) -> float:
        todo = [db for db in dbs if db not in initialized]
        if not todo:
            return 0.0
        t0 = time.monotonic()

        def init_one(db: str) -> None:
            li = leaders[db]
            r = subprocess.run(
                [
                    f"{PGBIN}/pgbench",
                    "-h",
                    str(self.uds_dir(li)),
                    "-p",
                    str(self.pg_ports[li]),
                    "-U",
                    PG_USER,
                    "-i",
                    "-s",
                    "1",
                    "-I",
                    "tgp",
                    db,
                ],
                capture_output=True,
                text=True,
                timeout=240,
                env=pg_env(),
            )
            if r.returncode != 0:
                raise RuntimeError(f"pgbench -i failed on {db}: {r.stderr[-500:]}")

        # Run up to 3 initializations in parallel (one per leader or safely serialized).
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(len(todo), 3)) as ex:
            futs = [ex.submit(init_one, db) for db in todo]
            for f in futs:
                f.result()
        for db in todo:
            initialized.add(db)
        return round(time.monotonic() - t0, 3)

    def wait_zero_pg_sessions(self, timeout_s: float = 10.0) -> None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            vals = [self.metrics(i).get('amphora_daemon_sessions_active{protocol="pg"}', 0.0) for i in range(3)]
            if all(v == 0.0 for v in vals):
                return
            time.sleep(0.05)

    def run_pgbench_one(
        self,
        db: str,
        leader_idx: int,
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
        log_prefix = self.data_root / f"lat.{tag}.{db}"
        port = str(self.pg_ports[leader_idx])
        host = "127.0.0.1" if transport == "tcp" else str(self.uds_dir(leader_idx))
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
            *(["--sampling-rate=0.01"] if script == "select_only" else []),
            db,
        ]
        if transport == "shm":
            if not self.shm_run:
                raise RuntimeError("--shm-run path required for shm transport")
            argv = [
                self.shm_run,
                "--shm",
                str(self.shm_path(leader_idx)),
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
            "db": db,
            "leader": leader_idx + 1,
            "tps": round(float(tps_s), 2) if tps_s else None,
            "ok": ok,
            "failed": failed,
            "abort_pct": round(100.0 * failed / max(1, ok + failed), 4),
            "p50_ms": q(0.5),
            "p99_ms": q(0.99),
            "p999_ms": q(0.999),
            "rc": r.returncode,
            "err": "" if (r.returncode == 0 and tps_s) else (r.stderr[-400:] or o[-400:]),
        }

    def check_tpcb_parity(self, dbs: list[str]) -> dict[str, Any]:
        all_ok = True
        per_db: dict[str, Any] = {}
        for db in dbs:
            rows = []
            for i in range(3):
                r = self.psql(i, db, BAL_SQL, timeout=30)
                rows.append(r.stdout.strip() if r.returncode == 0 else f"ERR:{r.stderr.strip()[:80]}")
            parts = rows[0].split("|")
            conserved = (
                len(set(rows)) == 1
                and len(parts) == 5
                and parts[0] == parts[1]
                and parts[2] == parts[3]
            )
            if not conserved:
                all_ok = False
            per_db[db] = {"conserved": conserved, "row": rows[0], "nodes_agree": len(set(rows)) == 1}
        return {"all_ok": all_ok, "per_db": per_db}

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


def extract_node_metric_delta(before: dict[str, float], after: dict[str, float], wall_s: float) -> dict[str, Any]:
    def delta(key: str) -> float:
        return after.get(key, 0.0) - before.get(key, 0.0)

    pg_db_flushes = delta('amphora_replica_flush_seconds_count{db="postgres"}')
    other_db_flushes = delta('amphora_replica_flush_seconds_count{db="other"}')
    shared_wal_flushes = delta('amphora_daemon_pg_shared_log_flushes_total')
    shared_wal_frames = delta('amphora_daemon_pg_shared_log_frames_total')
    pg_commits = (
        delta('amphora_replica_commits_total{db="postgres",quorum="held"}')
        + delta('amphora_replica_commits_total{db="postgres",quorum="classic"}')
    )
    other_commits = (
        delta('amphora_replica_commits_total{db="other",quorum="held"}')
        + delta('amphora_replica_commits_total{db="other",quorum="classic"}')
    )
    stalled_pg = delta('amphora_replica_raft_log_stalled_seconds_total{db="postgres"}')
    stalled_other = delta('amphora_replica_raft_log_stalled_seconds_total{db="other"}')
    pg_queries_ok = delta('amphora_daemon_queries_total{protocol="pg",outcome="ok"}')
    pg_queries_err = delta('amphora_daemon_queries_total{protocol="pg",outcome="error"}')
    shed = delta("amphora_daemon_peer_records_shed_total")
    apply_yields = delta('amphora_replica_apply_yields_total{db="postgres"}')
    rss_bytes = after.get("amphora_daemon_memory_resident_bytes", 0.0)

    out: dict[str, Any] = {
        "pg_db_flushes": pg_db_flushes,
        "pg_db_flushes_per_s": round(pg_db_flushes / max(wall_s, 1e-6), 2),
        "other_db_flushes": other_db_flushes,
        "pg_commits": pg_commits,
        "other_commits": other_commits,
        "stalled_s": round(stalled_pg + stalled_other, 6),
        "pg_queries_ok": pg_queries_ok,
        "pg_queries_err": pg_queries_err,
        "peer_records_shed": shed,
        "apply_yields_pg": apply_yields,
        "rss_mib": round(rss_bytes / (1024 * 1024), 2),
    }
    if "amphora_daemon_pg_shared_log_flushes_total" in after:
        out["shared_wal_flushes"] = shared_wal_flushes
        out["shared_wal_flushes_per_s"] = round(shared_wal_flushes / max(wall_s, 1e-6), 2)
        out["shared_wal_frames"] = shared_wal_frames
    return out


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


def run_idle_mem(args: argparse.Namespace) -> None:
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    counts = [int(x) for x in args.dbs.split(",")]
    cluster = MultiDbCluster(args.amphora, durability=args.durability, shm_run=args.shm_run)
    existing = {"postgres"}
    records: list[dict[str, Any]] = []
    try:
        cluster.wait_ready()
        for k in counts:
            dbs = db_names_for(k)
            cluster.create_databases(dbs, existing)
            leaders = cluster.find_leaders(dbs, wait_spread=True, timeout_s=30.0)
            cluster.verify_tsa_routing(dbs, leaders)
            cluster.wait_zero_pg_sessions()
            time.sleep(0.5)
            nodes = []
            for i in range(3):
                pid = cluster.procs[i].pid
                rss_kib, threads = read_ps_rss_kib_and_threads(pid)
                m = cluster.metrics(i)
                fp = read_footprint(pid)
                ru = read_pid_rusage(pid)
                nodes.append(
                    {
                        "node": i + 1,
                        "pid": pid,
                        "rss_kib": rss_kib,
                        "rss_mib": round(rss_kib / 1024.0, 3),
                        "threads": threads,
                        "phys_footprint_kib": fp.get("phys_footprint_kib"),
                        "rusage_phys_footprint_kib": round(ru.get("phys_footprint_bytes", 0) / 1024.0, 2) if ru else None,
                        "held_caches_kib": round(m.get('amphora_daemon_memory_held_bytes{use="caches"}', 0.0) / 1024.0, 2),
                        "held_queues_kib": round(m.get('amphora_daemon_memory_held_bytes{use="queues"}', 0.0) / 1024.0, 2),
                        "held_sessions_kib": round(m.get('amphora_daemon_memory_held_bytes{use="sessions"}', 0.0) / 1024.0, 2),
                        "footprint": fp,
                    }
                )
            rec = {
                "mode": "idle_mem",
                "durability": args.durability,
                "db_count": k,
                "leaders": leaders,
                "leader_distribution": sorted([list(leaders.values()).count(i) for i in range(3)], reverse=True),
                "loadavg": [round(x, 2) for x in os.getloadavg()],
                "nodes": nodes,
                "mean_rss_kib": round(statistics.mean(n["rss_kib"] for n in nodes), 2),
                "mean_phys_footprint_kib": round(
                    statistics.mean(n["phys_footprint_kib"] for n in nodes if n["phys_footprint_kib"] is not None), 2
                ),
                "mean_threads": round(statistics.mean(n["threads"] for n in nodes), 2),
            }
            records.append(rec)
            print(
                f"IDLE k={k} dist={rec['leader_distribution']} mean_rss={rec['mean_rss_kib']/1024:.3f} MiB "
                f"mean_dirty={rec['mean_phys_footprint_kib']/1024:.3f} MiB threads={rec['mean_threads']}",
                flush=True,
            )

        summary: dict[str, Any] = {
            "binary": args.amphora,
            "durability": args.durability,
            "records": records,
        }
        if len(records) >= 2:
            r1 = records[0]
            r_last = records[-1]
            dk = r_last["db_count"] - r1["db_count"]
            if dk > 0:
                summary["marginal_per_db"] = {
                    "from_k": r1["db_count"],
                    "to_k": r_last["db_count"],
                    "rss_kib_per_db": round((r_last["mean_rss_kib"] - r1["mean_rss_kib"]) / dk, 2),
                    "rss_mib_per_db": round((r_last["mean_rss_kib"] - r1["mean_rss_kib"]) / dk / 1024.0, 3),
                    "dirty_kib_per_db": round((r_last["mean_phys_footprint_kib"] - r1["mean_phys_footprint_kib"]) / dk, 2),
                    "dirty_mib_per_db": round((r_last["mean_phys_footprint_kib"] - r1["mean_phys_footprint_kib"]) / dk / 1024.0, 3),
                    "threads_per_db_per_node": round((r_last["mean_threads"] - r1["mean_threads"]) / dk, 2),
                }
        out_path.write_text(json.dumps(summary, indent=2) + "\n")
        if "marginal_per_db" in summary:
            mp = summary["marginal_per_db"]
            print(
                f"MARGINAL ({mp['from_k']}->{mp['to_k']} DBs): "
                f"RSS={mp['rss_kib_per_db']} KiB ({mp['rss_mib_per_db']} MiB)/DB, "
                f"Dirty={mp['dirty_kib_per_db']} KiB ({mp['dirty_mib_per_db']} MiB)/DB, "
                f"Threads={mp['threads_per_db_per_node']}/DB/node",
                flush=True,
            )
    finally:
        cluster.close()


def parse_clients_map(spec: str) -> dict[int, tuple[int, int]]:
    out: dict[int, tuple[int, int]] = {}
    for item in spec.split(","):
        k_s, rest = item.split(":")
        if "/" in rest:
            c_s, j_s = rest.split("/")
            c, j = int(c_s), int(j_s)
        else:
            c = int(rest)
            j = min(c, 8)
        out[int(k_s)] = (c, j)
    return out


def run_scale(args: argparse.Namespace) -> None:
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    db_counts = [int(x) for x in args.dbs.split(",")]
    cells = [x.strip() for x in args.cells.split(",") if x.strip()]
    cmap = parse_clients_map(args.clients_map)

    cluster = MultiDbCluster(args.amphora, durability=args.durability, shm_run=args.shm_run)
    existing = {"postgres"}
    initialized: set[str] = set()
    try:
        cluster.wait_ready()
        with out_path.open("a") as out:
            for k in db_counts:
                dbs = db_names_for(k)
                cluster.create_databases(dbs, existing)
                leaders = cluster.find_leaders(dbs, wait_spread=True, timeout_s=45.0)
                cluster.verify_tsa_routing(dbs, leaders)
                init_s = cluster.init_pgbench(dbs, leaders, initialized)
                dist = sorted([list(leaders.values()).count(i) for i in range(3)], reverse=True)
                print(
                    f"\n=== k={k} DBs ready (leaders={dist}, map={ {d: leaders[d]+1 for d in dbs} }, init={init_s}s) ===",
                    flush=True,
                )

                c_per_db, j_per_db = cmap.get(k, (32, 8))
                # Brief warmup on the first cell to populate caches & prepared plans.
                first_tr, first_sc = cells[0].split("/")
                if args.warmup > 0:
                    with concurrent.futures.ThreadPoolExecutor(max_workers=k) as ex:
                        futs = [
                            ex.submit(
                                cluster.run_pgbench_one,
                                db,
                                leaders[db],
                                first_tr,
                                first_sc,
                                c_per_db,
                                j_per_db,
                                args.warmup,
                                f"warm_k{k}",
                            )
                            for db in dbs
                        ]
                        for f in futs:
                            f.result()

                for cell in cells:
                    transport, script = cell.split("/")
                    for r_idx in range(args.rounds):
                        m_before = [cluster.metrics(i) for i in range(3)]
                        ru_before = [read_pid_rusage(cluster.procs[i].pid) for i in range(3)]
                        load_before = round(os.getloadavg()[0], 2)
                        t0 = time.monotonic()
                        with concurrent.futures.ThreadPoolExecutor(max_workers=k) as ex:
                            futs = [
                                ex.submit(
                                    cluster.run_pgbench_one,
                                    db,
                                    leaders[db],
                                    transport,
                                    script,
                                    c_per_db,
                                    j_per_db,
                                    args.seconds,
                                    f"k{k}_{transport}_{script}_r{r_idx}",
                                )
                                for db in dbs
                            ]
                            per_db = [f.result() for f in futs]
                        wall_s = time.monotonic() - t0
                        m_after = [cluster.metrics(i) for i in range(3)]
                        ru_after = [read_pid_rusage(cluster.procs[i].pid) for i in range(3)]
                        load_after = round(os.getloadavg()[0], 2)

                        ok_tps = [x["tps"] for x in per_db if x["tps"] is not None]
                        sum_tps = round(sum(ok_tps), 2) if len(ok_tps) == k else None
                        total_ok = sum(x["ok"] for x in per_db)
                        total_failed = sum(x["failed"] for x in per_db)
                        p50s = [x["p50_ms"] for x in per_db if x["p50_ms"] is not None]
                        p99s = [x["p99_ms"] for x in per_db if x["p99_ms"] is not None]
                        p999s = [x["p999_ms"] for x in per_db if x["p999_ms"] is not None]

                        node_metrics = [
                            extract_node_metric_delta(m_before[i], m_after[i], wall_s) for i in range(3)
                        ]
                        node_rusage = [
                            extract_rusage_delta(ru_before[i], ru_after[i], wall_s) for i in range(3)
                        ]

                        parity = None
                        if script == "tpcb_like" and r_idx == args.rounds - 1:
                            parity = cluster.check_tpcb_parity(dbs)

                        row = {
                            "mode": "scale",
                            "durability": args.durability,
                            "db_count": k,
                            "cell": cell,
                            "round": r_idx,
                            "clients_per_db": c_per_db,
                            "jobs_per_db": j_per_db,
                            "total_clients": c_per_db * k,
                            "seconds": args.seconds,
                            "wall_s": round(wall_s, 3),
                            "leader_distribution": dist,
                            "sum_tps": sum_tps,
                            "total_ok": total_ok,
                            "total_failed": total_failed,
                            "abort_pct": round(100.0 * total_failed / max(1, total_ok + total_failed), 4),
                            "p50_median_ms": round(statistics.median(p50s), 3) if p50s else None,
                            "p99_median_ms": round(statistics.median(p99s), 3) if p99s else None,
                            "p99_max_ms": max(p99s) if p99s else None,
                            "p999_max_ms": max(p999s) if p999s else None,
                            "load_before": load_before,
                            "load_after": load_after,
                            "per_db": per_db,
                            "node_metrics": node_metrics,
                            "node_rusage": node_rusage,
                            "parity": parity,
                            "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                        }
                        out.write(json.dumps(row) + "\n")
                        out.flush()

                        flushes_str = [nm.get("shared_wal_flushes_per_s", nm["pg_db_flushes_per_s"]) for nm in node_metrics]
                        cpus_str = [nr.get("cpu_cores", 0.0) for nr in node_rusage]
                        disk_str = [nr.get("disk_written_mib_s", 0.0) for nr in node_rusage]
                        print(
                            f"  k={k} {cell:20s} r={r_idx} c={c_per_db}x{k}: sum_tps={sum_tps!s:>10s} "
                            f"p50={row['p50_median_ms']}ms p99={row['p99_median_ms']}ms "
                            f"fail={total_failed} flush/s={flushes_str} cpu={cpus_str} diskMB/s={disk_str} "
                            f"load={load_before}->{load_after}"
                            + (f" parity={parity['all_ok']}" if parity else ""),
                            flush=True,
                        )
    finally:
        cluster.close()


def run_sample_profile(args: argparse.Namespace) -> None:
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    k = int(args.dbs.split(",")[-1])
    transport, script = args.cells.split(",")[0].split("/")
    cmap = parse_clients_map(args.clients_map)
    c_per_db, j_per_db = cmap.get(k, (32, 8))

    cluster = MultiDbCluster(args.amphora, durability=args.durability, shm_run=args.shm_run)
    existing = {"postgres"}
    initialized: set[str] = set()
    try:
        cluster.wait_ready()
        dbs = db_names_for(k)
        cluster.create_databases(dbs, existing)
        leaders = cluster.find_leaders(dbs, wait_spread=True, timeout_s=45.0)
        cluster.init_pgbench(dbs, leaders, initialized)

        def run_load() -> list[dict[str, Any]]:
            with concurrent.futures.ThreadPoolExecutor(max_workers=k) as ex:
                futs = [
                    ex.submit(
                        cluster.run_pgbench_one,
                        db,
                        leaders[db],
                        transport,
                        script,
                        c_per_db,
                        j_per_db,
                        args.seconds,
                        f"prof_k{k}",
                    )
                    for db in dbs
                ]
                return [f.result() for f in futs]

        m_before = [cluster.metrics(i) for i in range(3)]
        base_q = sum(m.get('amphora_daemon_queries_total{protocol="pg",outcome="ok"}', 0.0) for m in m_before)
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as ex:
            load_fut = ex.submit(run_load)
            # Wait until pgbench is actively executing queries before sampling.
            wait_end = time.monotonic() + 10.0
            while time.monotonic() < wait_end:
                cur_q = sum(
                    cluster.metrics(i).get('amphora_daemon_queries_total{protocol="pg",outcome="ok"}', 0.0)
                    for i in range(3)
                )
                if cur_q - base_q >= 5000:
                    break
                time.sleep(0.05)
            sample_start_q = sum(
                cluster.metrics(i).get('amphora_daemon_queries_total{protocol="pg",outcome="ok"}', 0.0)
                for i in range(3)
            )
            sample_futs = []
            for i in range(3):
                pid = cluster.procs[i].pid
                sf = out_dir / f"sample_k{k}_node{i + 1}.txt"
                sample_futs.append(
                    ex.submit(
                        subprocess.run,
                        ["sample", str(pid), str(max(2, min(4, args.seconds - 2))), "1", "-mayDie", "-file", str(sf)],
                        capture_output=True,
                        text=True,
                    )
                )
            for f in sample_futs:
                f.result()
            sample_end_q = sum(
                cluster.metrics(i).get('amphora_daemon_queries_total{protocol="pg",outcome="ok"}', 0.0)
                for i in range(3)
            )
            per_db = load_fut.result()
        print(
            f"Sampled while queries rose {sample_start_q - base_q:.0f} -> {sample_end_q - base_q:.0f} "
            f"(delta={sample_end_q - sample_start_q:.0f})",
            flush=True,
        )
        m_after = [cluster.metrics(i) for i in range(3)]
        (out_dir / f"profile_k{k}_summary.json").write_text(
            json.dumps(
                {
                    "k": k,
                    "cell": f"{transport}/{script}",
                    "sum_tps": round(sum(x["tps"] for x in per_db if x["tps"]), 2),
                    "leaders": {d: leaders[d] + 1 for d in dbs},
                    "per_db": per_db,
                    "metrics_delta": [extract_node_metric_delta(m_before[i], m_after[i], args.seconds) for i in range(3)],
                },
                indent=2,
            )
            + "\n"
        )
        for i in range(3):
            (out_dir / f"metrics_k{k}_node{i + 1}.prom").write_text(cluster.metrics_text(i))
        print(f"Profile saved to {out_dir} (sum_tps={sum(x['tps'] for x in per_db if x['tps']):.1f})", flush=True)
    finally:
        cluster.close()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["idle-mem", "scale", "sample"], required=True)
    ap.add_argument("--amphora", required=True, help="Path to release/amphora binary")
    ap.add_argument("--shm-run", default=None, help="Path to amphora-pq-shm-run binary")
    ap.add_argument("--durability", choices=["replicated", "persisted"], default="replicated")
    ap.add_argument("--dbs", default="1,2,4,8", help="Comma-separated database counts")
    ap.add_argument("--cells", default="uds/simple_update", help="Comma-separated transport/script cells")
    ap.add_argument("--clients-map", default="1:32/8,2:32/8,4:32/8,8:16/4", help="k:clients/jobs per DB")
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--seconds", type=int, default=8)
    ap.add_argument("--warmup", type=int, default=2)
    ap.add_argument("--out", required=True, help="Output file (or dir for --mode sample)")
    args = ap.parse_args()

    if args.mode == "idle-mem":
        run_idle_mem(args)
    elif args.mode == "scale":
        run_scale(args)
    elif args.mode == "sample":
        run_sample_profile(args)


if __name__ == "__main__":
    main()
