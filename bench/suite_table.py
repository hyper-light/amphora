#!/usr/bin/env python3
"""The suite's records (bench/suite.sh) as tables: each statement's throughput and p99 at each
client count for every target, Amphora's ratio to the best of the rest, and its losses first.

usage: python3 bench/suite_table.py records/<date>-<host>-suite.jsonl [more.jsonl...]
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
    memory_readings,
)


def value(x):
    if x is None:
        return None, "–"
    if x.get("unsupported"):
        return None, "unsupported"
    if x.get("errors") and not x.get("ms"):
        return None, "failed: " + (x.get("error") or "")[:40]
    ms = x.get("ms") or {}
    rate = x.get("ops_per_s") or 0
    if not ms:
        # Nothing answered within the window: how long its longest run took (records before
        # longest_ms have none to say).
        longest = x.get("longest_ms")
        return None, f"0/s (longest {longest / 1000:,.1f} s)" if longest else "0/s"
    shown = f"{rate:,.1f}" if rate < 10 else f"{rate:,.0f}"
    return rate, f"{shown}/s p99 {ms.get('p99', '–')}"


def main(argv=None):
    paths = sys.argv[1:] if argv is None else argv
    runs = {}
    for path in paths:
        with open(path, encoding="utf-8") as f:
            for line in f:
                r = json.loads(line)
                rep = r.get("report", r)
                if r.get("failed") or not rep.get("suite"):
                    print(f"failed: {r.get('target')}: {r.get('error', '')[:200]}")
                    continue
                runs[rep["target"]] = (r, rep)

    cells = defaultdict(dict)  # (op, clients) -> target -> result
    kinds, whats = {}, {}
    for target, (_r, rep) in runs.items():
        for x in rep["results"]:
            cells[(x["op"], x["clients"])][target] = x
            kinds[x["op"]], whats[x["op"]] = x["kind"], x["what"]

    targets = sorted(runs, key=lambda t: (not is_amphora_target(t), t))
    ops = list(dict.fromkeys(op for op, _ in cells))
    clients = sorted({c for _, c in cells})

    readings = {t: memory_readings(r, rep) for t, (r, rep) in runs.items()}
    measure = choose_memory_measure(readings.values())
    measure_label = "footprint" if measure == "footprint" else "RSS"
    any_non_dedup = False
    for t, (r, rep) in runs.items():
        reading = readings[t]
        mem = reading.footprint_mb if measure == "footprint" else reading.rss_mb
        if mem is not None and reading.is_non_dedup_sum:
            mem_text = f"{measure_label} {mem} MB (sum, non-dedup)"
            any_non_dedup = True
        elif mem is not None:
            mem_text = f"{measure_label} {mem} MB"
        else:
            mem_text = f"{measure_label} –"
        settle = f" + settle {rep['settle_s']:.1f} s" if "settle_s" in rep else ""
        print(f"- {t}: load {r.get('load_before')}–{r.get('load_after')}, items {rep['items']}, load {rep['load_s']:.1f} s + index {rep.get('index_s', 0):.1f} s{settle}, {mem_text}, commit {str(r.get('commit'))[:7]}")
    if any_non_dedup:
        print(f"- {NON_DEDUP_FOOTNOTE}")
    print()
    losses = []
    for c in clients:
        print(f"### {c} client{'s' if c != 1 else ''}\n")
        print("| statement | " + " | ".join(targets) + " | Amphora / best other |")
        print("|---" * (len(targets) + 2) + "|")
        for op in ops:
            row = cells.get((op, c), {})
            vals = {t: value(row.get(t)) for t in targets}
            amph_vals = [(v[0], t) for t, v in vals.items() if is_amphora_target(t) and v[0]]
            amph = max(amph_vals)[0] if amph_vals else None
            others = [(v[0], t) for t, v in vals.items() if not is_amphora_target(t) and v[0]]
            ratio = ""
            if amph and others:
                best, who = max(others)
                ratio = f"{amph / best:.2f}x ({who})"
                losses.append((amph / best, op, c, who))
            elif others and not amph:
                amph_rows = [row[t] for t in targets if is_amphora_target(t) and row.get(t)]
                answered_none = any(
                    not a.get("unsupported") and not (a.get("errors") and not a.get("ms"))
                    for a in amph_rows
                )
                ratio = "0x (none answered in the window)" if answered_none else "Amphora can't"
                losses.append((0.0, op, c, max(others)[1]))
            print(f"| {op} | " + " | ".join(vals[t][1] for t in targets) + f" | {ratio} |")
        print()

    print("### Where Amphora loses, worst first (its throughput over the best other's)\n")
    for ratio, op, c, who in sorted(losses):
        if ratio >= 1.0:
            break
        print(f"- {op} ({kinds[op]}, {c} clients): {ratio:.2f}x of {who} — {whats[op]}")


if __name__ == "__main__":
    main()
