#!/usr/bin/env python3
"""The suite's records (bench/suite.sh) as tables: each statement's throughput and p99 at each
client count for every target, Amphora's ratio to the best of the rest, and its losses first.

usage: python3 bench/suite_table.py records/<date>-<host>-suite.jsonl [more.jsonl...]
"""
import json
import sys
from collections import defaultdict

AMPHORA_TARGETS = frozenset({"amphora", "amphora-pg", "amphora-serve"})


def is_amphora_target(target):
    return target in AMPHORA_TARGETS


def memory_readings(r, rep):
    """Return `(footprint_mb, rss_mb, is_container)` for one suite run record.

    Container-measured runs (`server_mem_held_peak_mb` present) report RSS + cgroup anon/shmem,
    never macOS `phys_footprint`. Native runs report `total_footprint_peak_mb` / `total_rss_max_mb`
    when emitted; an explicit `"total_rss_max_mb": null` (external server without `--server-pids`)
    fails closed to `None` instead of falling back to client-only `rss_max_mb`. Legacy records
    predating `total_*` fields sum client + nested `server_memory` when present, else fall back to
    client `footprint_peak_mb` / `rss_max_mb`.
    """
    held = r.get("server_mem_held_peak_mb")
    if held is not None:
        return None, round((rep.get("rss_max_mb") or 0.0) + held, 1), True
    if "total_rss_max_mb" in rep or "total_footprint_peak_mb" in rep:
        return rep.get("total_footprint_peak_mb"), rep.get("total_rss_max_mb"), False
    srv = rep.get("server_memory")
    if isinstance(srv, dict):
        c_fp, s_fp = rep.get("footprint_peak_mb"), srv.get("server_footprint_peak_mb")
        c_rss, s_rss = rep.get("rss_max_mb"), srv.get("server_rss_max_mb")
        fp = round(c_fp + s_fp, 1) if (c_fp is not None and s_fp is not None) else None
        rss = round(c_rss + s_rss, 1) if (c_rss is not None and s_rss is not None) else None
        return fp, rss, False
    return rep.get("footprint_peak_mb"), rep.get("rss_max_mb"), False


def choose_memory_measure(readings):
    """Select one consistent memory measure across all rows in a summary."""
    any_container = any(is_container for _, _, is_container in readings)
    with_mem = [(fp, rss) for fp, rss, _ in readings if fp is not None or rss is not None]
    if not any_container and with_mem and all(fp is not None for fp, _ in with_mem):
        return "footprint"
    return "rss"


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
    for t, (r, rep) in runs.items():
        fp_mb, rss_mb, _ = readings[t]
        mem = fp_mb if measure == "footprint" else rss_mb
        mem_text = f"{measure_label} {mem} MB" if mem is not None else f"{measure_label} –"
        settle = f" + settle {rep['settle_s']:.1f} s" if "settle_s" in rep else ""
        print(f"- {t}: load {r.get('load_before')}–{r.get('load_after')}, items {rep['items']}, load {rep['load_s']:.1f} s + index {rep.get('index_s', 0):.1f} s{settle}, {mem_text}, commit {str(r.get('commit'))[:7]}")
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
