#!/usr/bin/env python3
"""Reads K0 bench records (bench/records/*.jsonl or raw amphora-bench JSONL) and prints one
markdown table per writer count: each target's writes/s, write latency, read latency, and total OS
memory, plus Amphora's ratio to every non-Amphora competitor.

usage: python3 bench/table.py <records.jsonl> [more.jsonl ...]
"""
import collections
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from memory_metrics import (
    AMPHORA_BASE_TARGETS,
    AMPHORA_GROUPED_TARGETS,
    NON_DEDUP_FOOTNOTE,
    choose_memory_measure,
    is_amphora_target,
    memory_readings,
)


def ms(h, q):
    v = (h or {}).get(q)
    return "-" if v is None else (f"{v:.3f}" if v < 10 else f"{v:.0f}")


def ratio(a, b, higher_better):
    if not a or not b:
        return ""
    x = (a / b) if higher_better else (b / a)
    return f"{x:.1f}x"


def fmt_mem(v, non_dedup=False):
    if v is None:
        return "-"
    return f"{v:.1f} (sum)" if non_dedup else f"{v:.1f}"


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
                reading = memory_readings(r, d)
                run = {
                    "load": r.get("load_before"),
                    "w/s": d.get("write_events_per_s") or 0,
                    "w": d.get("write_ms") or {},
                    "r": d.get("read_ms") or {},
                    "mem_reading": reading,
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
        mem_of = lambda v: (
            v["mem_reading"].footprint_mb
            if measure == "footprint"
            else v["mem_reading"].rss_mb
        )

        amps = [
            v
            for t, v in targets.items()
            if is_amphora_target(t) and "failed" not in v
        ]
        amp = max(amps, key=lambda v: v["w/s"], default={})
        amp_mem = mem_of(amp) if amp else None
        amp_non_dedup = bool(amp and amp["mem_reading"].is_non_dedup_sum and amp_mem is not None)
        any_non_dedup = False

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
            v_non_dedup = v["mem_reading"].is_non_dedup_sum and v_mem is not None
            if v_non_dedup:
                any_non_dedup = True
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
                fmt_mem(v_mem, v_non_dedup),
            ]
            if not is_amphora_target(t) and amp:
                aw = amp["w"]
                mem_ratio = (
                    ""
                    if (v_non_dedup or amp_non_dedup)
                    else ratio(amp_mem, v_mem, False)
                )
                cells += [
                    ratio(amp["w/s"], v["w/s"], True),
                    ratio(aw.get("p99"), w.get("p99"), False),
                    ratio(aw.get("p999"), w.get("p999"), False),
                    ratio(aw.get("max"), w.get("max"), False),
                    mem_ratio,
                ]
            else:
                cells += ["", "", "", "", ""]
            print("| " + " | ".join(cells) + " |")
        if any_non_dedup:
            print(f"\n{NON_DEDUP_FOOTNOTE}")


if __name__ == "__main__":
    main()
