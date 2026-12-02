#!/usr/bin/env python3
"""Best of N for a matrix of runs (CLAUDE.md §7): for the suite, each cell's (statement, clients,
target) highest throughput across the runs given, with that run's p99; for K0, each target's best
write rate and its lowest write, read and search latencies across its runs. Amphora's place in
every cell, its ratio to the best competitor and to the best row store, losses first. Prints
markdown; the same records always print the same table.

usage: python3 bench/best_of.py --suite runs.jsonl [more.jsonl ...] [--k0 k0.jsonl ...]
"""
import json
import os
import sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from memory_metrics import (
    AMPHORA_BASE_TARGETS as AMPHORA_TARGETS,
    NON_DEDUP_FOOTNOTE,
    choose_memory_measure,
    is_amphora_target,
    memory_readings as k0_memory_readings,
)

ROW_STORES = {"turso", "sqlite", "sqlite-tuned", "postgres", "orioledb", "mysql"}


def args():
    groups, cur = {"--suite": [], "--k0": []}, None
    for a in sys.argv[1:]:
        if a in groups:
            cur = a
        elif cur:
            groups[cur].append(a)
        else:
            raise SystemExit(__doc__)
    return groups["--suite"], groups["--k0"]


def runs(paths):
    out = []
    for p in paths:
        with open(p, encoding="utf-8") as f:
            for line in f:
                if not line.strip():
                    continue
                r = json.loads(line)
                if not r.get("failed"):
                    out.append(r)
    return out


def fmt(x):
    return f"{x:,.0f}" if x >= 100 else f"{x:,.1f}"


def _host_tuple(r):
    return tuple(
        "" if r.get(k) is None else str(r.get(k))
        for k in ("host", "cpu", "cores", "disk", "fs", "kernel")
    )


def header(rs):
    hosts = sorted(
        {
            _host_tuple(r)
            for r in rs
            if any(r.get(k) is not None for k in ("host", "cpu", "cores", "disk", "fs", "kernel"))
        }
    )
    dates = sorted(str(r.get("date")) for r in rs if r.get("date"))
    loads = sorted(
        float(str(r.get(k, "0")).split()[0])
        for r in rs
        for k in ("load_before", "load_after")
        if r.get(k)
    )
    commits = sorted(
        {
            f"{str(r.get('commit') or '')[:10]}{' +' + str(r.get('dirty_files')) + ' dirty' if r.get('dirty_files') else ''}"
            for r in rs
            if r.get("commit") or r.get("dirty_files")
        }
    )
    lines = [
        f"- host: {h[0] or 'unknown'}, {h[1] or 'unknown'} ({h[2] or '?'} threads), disk {h[3] or 'unknown'} ({h[4] or 'unknown'}), kernel {h[5] or 'unknown'}"
        for h in hosts
    ]
    lines.append(f"- runs: {len(rs)}, {dates[0]} to {dates[-1]}" if dates else f"- runs: {len(rs)}")
    if loads:
        lines.append(f"- load average around the runs: {loads[0]:.1f} to {loads[-1]:.1f} (not a quiet machine: CLAUDE.md §7 asks under 2)")
    lines.append(f"- commits: {', '.join(commits)}")
    return lines


def suite(rs):
    best = defaultdict(dict)
    passes = defaultdict(int)
    for r in rs:
        rep = r.get("report", r)
        if not rep.get("suite"):
            continue
        passes[rep["target"]] += 1
        for x in rep["results"]:
            if x.get("unsupported") or not x.get("ops_per_s"):
                continue
            cell = best[(x["op"], x["clients"])]
            old = cell.get(rep["target"])
            if old is None or x["ops_per_s"] > old["ops_per_s"]:
                cell[rep["target"]] = {"ops_per_s": x["ops_per_s"], "p99": (x.get("ms") or {}).get("p99")}
    rows = []
    for (op, clients), cell in best.items():
        amph_entries = [(t, v) for t, v in cell.items() if is_amphora_target(t)]
        a = max(amph_entries, key=lambda kv: (kv[1]["ops_per_s"], kv[0]))[1] if amph_entries else None
        rest = {t: v for t, v in cell.items() if not is_amphora_target(t)}
        if a is None or not rest:
            continue
        top_t, top = max(rest.items(), key=lambda kv: (kv[1]["ops_per_s"], kv[0]))
        row = {t: v for t, v in rest.items() if t in ROW_STORES}
        row_t, rbest = max(row.items(), key=lambda kv: (kv[1]["ops_per_s"], kv[0])) if row else (None, None)
        rows.append((a["ops_per_s"] / top["ops_per_s"], op, clients, a, 1 + sum(v["ops_per_s"] > a["ops_per_s"] for v in rest.values()), 1 + len(rest), top_t, top, (a["ops_per_s"] / rbest["ops_per_s"]) if rbest else None))
    rows.sort(key=lambda r: (r[0], r[1], r[2]))
    out = ["## Suite: best of each cell, losses first", ""]
    out.append("passes per target: " + ", ".join(f"{t} {n}" for t, n in sorted(passes.items())))
    first = sum(r[4] == 1 for r in rows)
    ahead_rows = sum(r[8] is not None and r[8] > 1 for r in rows)
    out += ["", f"{len(rows)} cells: Amphora first in {first}, ahead of every row store in {ahead_rows}.", ""]
    out.append("| statement | clients | Amphora /s | Amphora p99 ms | place | best other | its /s | Amphora / best | Amphora / best row store |")
    out.append("|---|---:|---:|---:|---|---|---:|---:|---:|")
    for ratio, op, clients, a, place, of, top_t, top, vr in rows:
        p99 = f"{a['p99']:.3f}" if a.get("p99") is not None else "-"
        out.append(f"| {op} | {clients} | {fmt(a['ops_per_s'])} | {p99} | {place}/{of} | {top_t} | {fmt(top['ops_per_s'])} | {ratio:.3f} | {vr:.2f} |" if vr is not None else
                   f"| {op} | {clients} | {fmt(a['ops_per_s'])} | {p99} | {place}/{of} | {top_t} | {fmt(top['ops_per_s'])} | {ratio:.3f} | - |")
    return out, passes


def _metric(hist, key):
    val = (hist or {}).get(key)
    return val if isinstance(val, (int, float)) else None


def _fmt_ms(val, decimals):
    return "-" if val == float("inf") else f"{val:.{decimals}f}"


def k0(rs):
    best = {}
    readings = []
    for r in rs:
        rep = r.get("report", r)
        t = rep.get("target")
        if not t or "write_events_per_s" not in rep:
            continue
        b = best.setdefault(
            t,
            {
                "n": 0,
                "writes": 0.0,
                "write_p99": float("inf"),
                "write_p999": float("inf"),
                "read_p99": float("inf"),
                "search_p50": float("inf"),
                "rss": float("inf"),
                "footprint": float("inf"),
                "footprint_non_dedup": False,
                "total_rss": float("inf"),
                "total_rss_non_dedup": False,
                "mem": float("inf"),
            },
        )
        b["n"] += 1
        b["writes"] = max(b["writes"], rep["write_events_per_s"] or 0.0)
        for field, hist_key, q in (
            ("write_p99", "write_ms", "p99"),
            ("write_p999", "write_ms", "p999"),
            ("read_p99", "read_ms", "p99"),
            ("search_p50", "search_ms", "p50"),
        ):
            val = _metric(rep.get(hist_key), q)
            if val is not None:
                b[field] = min(b[field], val)
        rss_val = rep.get("rss_max_mb")
        if rss_val is not None:
            b["rss"] = min(b["rss"], rss_val)
        reading = k0_memory_readings(r, rep)
        readings.append(reading)
        if reading.footprint_mb is not None:
            if reading.footprint_mb < b["footprint"] or (
                reading.footprint_mb == b["footprint"] and not reading.is_non_dedup_sum
            ):
                b["footprint"] = reading.footprint_mb
                b["footprint_non_dedup"] = reading.is_non_dedup_sum
        if reading.rss_mb is not None:
            if reading.rss_mb < b["total_rss"] or (
                reading.rss_mb == b["total_rss"] and not reading.is_non_dedup_sum
            ):
                b["total_rss"] = reading.rss_mb
                b["total_rss_non_dedup"] = reading.is_non_dedup_sum
    measure = choose_memory_measure(readings)
    mem_header = (
        "footprint MB (process + server)"
        if measure == "footprint"
        else "RSS MB (process + server held)"
    )
    out = ["## K0: kiln's conversation workload (1,000 sessions, 32 durable writers, 4 readers, 30 s), best of each metric", ""]
    out.append(f"| target | runs | writes /s | write p99 ms | write p99.9 ms | history read p99 ms | search p50 ms | {mem_header} |")
    out.append("|---|---:|---:|---:|---:|---:|---:|---:|")
    any_non_dedup = False
    for t, b in sorted(best.items(), key=lambda kv: -kv[1]["writes"]):
        mem = b["footprint"] if measure == "footprint" else b["total_rss"]
        mem_non_dedup = (
            b["footprint_non_dedup"] if measure == "footprint" else b["total_rss_non_dedup"]
        )
        b["mem"] = mem
        if mem == float("inf"):
            mem_cell = "-"
        elif mem_non_dedup:
            mem_cell = f"{mem:.0f} (sum)"
            any_non_dedup = True
        else:
            mem_cell = f"{mem:.0f}"
        out.append(
            f"| {t} | {b['n']} | {fmt(b['writes'])} | {_fmt_ms(b['write_p99'], 2)} | {_fmt_ms(b['write_p999'], 2)} | {_fmt_ms(b['read_p99'], 3)} | {_fmt_ms(b['search_p50'], 2)} | {mem_cell} |"
        )
    if any_non_dedup:
        out += ["", NON_DEDUP_FOOTNOTE]
    return out, best


def main():
    sp, kp = args()
    s, k = runs(sp), runs(kp)
    out = ["# Matrix: best of the runs given", ""] + header(s + k) + [""]
    if s:
        lines, _ = suite(s)
        out += lines + [""]
    if k:
        lines, _ = k0(k)
        out += lines + [""]
    print("\n".join(out))


if __name__ == "__main__":
    main()
