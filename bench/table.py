#!/usr/bin/env python3
"""Reads K0 bench records (bench/records/*.jsonl or raw amphora-bench JSONL) and prints one
markdown table per writer count: each target's writes/s, write latency, read latency, and total OS
memory, plus Amphora's ratio to every non-Amphora competitor.

usage: python3 bench/table.py <records.jsonl> [more.jsonl ...]
"""
import collections
import json
import sys

AMPHORA_BASE_TARGETS = frozenset({"amphora", "amphora-pg", "amphora-serve"})
AMPHORA_GROUPED_TARGETS = frozenset({"amphora", "amphora-pg"})


def is_amphora_target(target):
    base = target.split(" (", 1)[0]
    return base in AMPHORA_BASE_TARGETS


def memory_readings(r, d):
    """Return `(footprint_mb, rss_mb, is_container)` for one K0 record.

    Container-measured runs (`server_mem_held_peak_mb` or legacy `server_mem_peak_mb`) report
    client RSS + container held peak (never macOS `phys_footprint`). Native runs report
    `total_footprint_peak_mb` / `total_rss_max_mb` when present; an explicit `null` fails closed
    to `None`. Legacy records predating `total_*` sum client + nested `server_memory` when
    present, else fall back to client `footprint_peak_mb` / `rss_max_mb` / `rss_anon_max_mb`.
    """
    held = r.get("server_mem_held_peak_mb")
    if held is not None:
        return None, round((d.get("rss_max_mb") or 0.0) + held, 1), True
    peak = r.get("server_mem_peak_mb")
    if peak is not None:
        return None, round((d.get("rss_max_mb") or 0.0) + peak, 1), True
    if "total_rss_max_mb" in d or "total_footprint_peak_mb" in d:
        return d.get("total_footprint_peak_mb"), d.get("total_rss_max_mb"), False
    srv = d.get("server_memory")
    if isinstance(srv, dict):
        c_fp, s_fp = d.get("footprint_peak_mb"), srv.get("server_footprint_peak_mb")
        c_rss, s_rss = d.get("rss_max_mb"), srv.get("server_rss_max_mb")
        fp = round(c_fp + s_fp, 1) if (c_fp is not None and s_fp is not None) else None
        rss = round(c_rss + s_rss, 1) if (c_rss is not None and s_rss is not None) else None
        return fp, rss, False
    rss = d.get("rss_max_mb")
    if rss is None:
        rss = d.get("rss_anon_max_mb")
    return d.get("footprint_peak_mb"), rss, False


def choose_memory_measure(readings):
    """Select one consistent OS memory measure across all rows in a table."""
    any_container = any(is_container for _, _, is_container in readings)
    with_mem = [(fp, rss) for fp, rss, _ in readings if fp is not None or rss is not None]
    if not any_container and with_mem and all(fp is not None for fp, _ in with_mem):
        return "footprint"
    return "rss"


def ms(h, q):
    v = (h or {}).get(q)
    return "-" if v is None else (f"{v:.3f}" if v < 10 else f"{v:.0f}")


def ratio(a, b, higher_better):
    if not a or not b:
        return ""
    x = (a / b) if higher_better else (b / a)
    return f"{x:.1f}x"


def fmt_mem(v):
    return "-" if v is None else f"{v:.1f}"


def main(argv=None):
    paths = sys.argv[1:] if argv is None else argv
    rows = collections.defaultdict(dict)
    for path in paths:
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line.startswith("{"):
                    continue
                r = json.loads(line)
                if r.get("failed"):
                    rows[r["writers"]].setdefault(
                        r["target"], {"failed": r.get("error", "")[-120:], "runs": 0}
                    )
                    continue
                d = r.get("report", r)
                groups = (d.get("stats_after_mixed") or {}).get("groups")
                if d["target"] in AMPHORA_GROUPED_TARGETS and groups:
                    target = f"{d['target']} ({groups} group{'' if groups == 1 else 's'})"
                else:
                    target = d["target"]
                fp_mb, rss_mb, is_container = memory_readings(r, d)
                run = {
                    "load": r.get("load_before"),
                    "w/s": d.get("write_events_per_s") or 0,
                    "w": d.get("write_ms") or {},
                    "r": d.get("read_ms") or {},
                    "mem_reading": (fp_mb, rss_mb, is_container),
                }
                have = rows[d["writers"]].get(target)
                runs = (have or {}).get("runs", 0) + 1
                if have is None or "failed" in have or run["w/s"] > have["w/s"]:
                    have = run
                rows[d["writers"]][target] = dict(have, runs=runs)

    for writers in sorted(rows):
        targets = rows[writers]
        live_readings = [
            v["mem_reading"] for v in targets.values() if "failed" not in v
        ]
        measure = choose_memory_measure(live_readings)
        mem_header = "footprint MB" if measure == "footprint" else "RSS MB"
        mem_of = lambda v: v["mem_reading"][0] if measure == "footprint" else v["mem_reading"][1]

        amps = [
            v
            for t, v in targets.items()
            if is_amphora_target(t) and "failed" not in v
        ]
        amp = max(amps, key=lambda v: v["w/s"], default={})
        amp_mem = mem_of(amp) if amp else None

        print(f"\n### {writers:,} writers\n")
        print(
            f"| target | runs | load | writes/s | write p50 | p99 | p99.9 | max | read p50 | read p99 | {mem_header} | Amphora: throughput | p99 | p99.9 | max | memory |"
        )
        print("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
        for t, v in sorted(
            targets.items(), key=lambda kv: (not is_amphora_target(kv[0]), kv[0])
        ):
            if "failed" in v:
                print(
                    f"| {t} | | | failed: {v['failed']} | | | | | | | | | | | | |"
                )
                continue
            w, r = v["w"], v["r"]
            v_mem = mem_of(v)
            load = "-" if v["load"] is None else f"{v['load']}"
            cells = [
                t,
                f"{v['runs']}",
                load,
                f"{v['w/s']:,.0f}",
                ms(w, "p50"),
                ms(w, "p99"),
                ms(w, "p999"),
                ms(w, "max"),
                ms(r, "p50"),
                ms(r, "p99"),
                fmt_mem(v_mem),
            ]
            if not is_amphora_target(t) and amp:
                aw = amp["w"]
                cells += [
                    ratio(amp["w/s"], v["w/s"], True),
                    ratio(aw.get("p99"), w.get("p99"), False),
                    ratio(aw.get("p999"), w.get("p999"), False),
                    ratio(aw.get("max"), w.get("max"), False),
                    ratio(amp_mem, v_mem, False),
                ]
            else:
                cells += ["", "", "", "", ""]
            print("| " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
