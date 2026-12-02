"""Shared OS memory-metric selection for K0 and suite scoreboard renderers.

All three renderers (`table.py`, `best_of.py`, `suite_table.py`) share this module so identical
records always select the same measure and preserve provenance:
- Container runs with `server_mem_held_peak_mb` (cgroup anon + shmem, excluding page cache) sum
  client RSS + server held peak; if client RSS is missing, combined RSS fails closed to `None`.
- Historical container runs with only `server_mem_peak_mb` (cgroup v2 `memory.peak`, which includes
  page cache) cannot establish combined RSS and fail closed to `None` rather than mixing page cache
  into RSS or substituting client-only RSS.
- Native runs with `total_footprint_peak_mb` / `total_rss_max_mb` use those fields verbatim (an
  explicit `null` fails closed to `None`) and preserve `server_memory.accounting` so non-deduplicated
  multi-process sums (`windows_working_set_sum`, `sum_fallback`, `macos_rss_bounds`) are explicitly
  labelled in tables.
- Legacy pre-`total_*` runs with nested `server_memory` sum client + server only when both sides
  are present; pure embedded legacy runs fall back to client `footprint_peak_mb` / `rss_max_mb` /
  `rss_anon_max_mb`.
"""

from typing import NamedTuple, Optional

AMPHORA_BASE_TARGETS = frozenset({"amphora", "amphora-pg", "amphora-serve"})
AMPHORA_GROUPED_TARGETS = frozenset({"amphora", "amphora-pg"})
NON_DEDUP_ACCOUNTING = frozenset(
    {"windows_working_set_sum", "sum_fallback", "macos_rss_bounds"}
)
NON_DEDUP_FOOTNOTE = (
    "Note: `(sum)` marks a non-deduplicated multi-process working-set/RSS sum or macOS "
    "multi-PID upper bound (`macos_rss_bounds`, where XNU denies unentitled per-PID pmap "
    "residency; proven lower bounds are recorded in `server_rss_lower_bound_mb` / "
    "`server_footprint_lower_bound_mb`), not comparable to deduplicated Linux/Windows PSS."
)


class MemoryReading(NamedTuple):
    footprint_mb: Optional[float]
    rss_mb: Optional[float]
    is_container: bool
    accounting: Optional[str] = None

    @property
    def is_non_dedup_sum(self):
        return self.accounting in NON_DEDUP_ACCOUNTING


def is_amphora_target(target):
    base = target.split(" (", 1)[0]
    return base in AMPHORA_BASE_TARGETS


def _client_rss(report):
    rss = report.get("rss_max_mb")
    if rss is None:
        rss = report.get("rss_anon_max_mb")
    return rss


def _server_accounting(report):
    srv = report.get("server_memory")
    if isinstance(srv, dict):
        acc = srv.get("accounting")
        if isinstance(acc, str) and acc:
            return acc
    return None


def memory_readings(record, report):
    """Return `MemoryReading(footprint_mb, rss_mb, is_container, accounting)` for one record."""
    held = record.get("server_mem_held_peak_mb")
    if held is not None:
        client_rss = _client_rss(report)
        if client_rss is None:
            return MemoryReading(None, None, True, None)
        return MemoryReading(None, round(client_rss + held, 1), True, None)

    # `server_mem_peak_mb` (cgroup v2 memory.peak) includes Linux page cache and is incomparable
    # with process RSS; fail closed rather than adding page cache to RSS or reporting client-only.
    if record.get("server_mem_peak_mb") is not None or record.get("server_container"):
        return MemoryReading(None, None, True, None)

    accounting = _server_accounting(report)

    if "total_rss_max_mb" in report or "total_footprint_peak_mb" in report:
        return MemoryReading(
            report.get("total_footprint_peak_mb"),
            report.get("total_rss_max_mb"),
            False,
            accounting,
        )

    srv = report.get("server_memory")
    if isinstance(srv, dict):
        c_fp, s_fp = report.get("footprint_peak_mb"), srv.get("server_footprint_peak_mb")
        c_rss, s_rss = report.get("rss_max_mb"), srv.get("server_rss_max_mb")
        fp = round(c_fp + s_fp, 1) if (c_fp is not None and s_fp is not None) else None
        rss = round(c_rss + s_rss, 1) if (c_rss is not None and s_rss is not None) else None
        return MemoryReading(fp, rss, False, accounting)

    return MemoryReading(report.get("footprint_peak_mb"), _client_rss(report), False, accounting)


def choose_memory_measure(readings):
    """Select one consistent OS memory measure (`"footprint"` or `"rss"`) across all rows."""
    readings = list(readings)
    any_container = any(r.is_container for r in readings)
    with_mem = [
        (r.footprint_mb, r.rss_mb)
        for r in readings
        if r.footprint_mb is not None or r.rss_mb is not None
    ]
    if not any_container and with_mem and all(fp is not None for fp, _ in with_mem):
        return "footprint"
    return "rss"
