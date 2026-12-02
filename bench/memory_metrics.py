"""Shared OS memory-metric selection for K0 and suite scoreboard renderers.

All three renderers (`table.py`, `best_of.py`, `suite_table.py`) share this module so identical
records always select the same measure and preserve provenance:
- Container runs with `server_mem_held_peak_mb` (cgroup anon + shmem, excluding page cache) sum
  client RSS + server held peak; if client RSS is missing, combined RSS fails closed to `None`.
- Historical container runs with only `server_mem_peak_mb` (cgroup v2 `memory.peak`, which includes
  page cache) cannot establish combined RSS and fail closed to `None` rather than mixing page cache
  into RSS or substituting client-only RSS.
- Native runs with `total_footprint_peak_mb` / `total_rss_max_mb` use those fields verbatim (an
  explicit `null` fails closed to `None`).
- Legacy pre-`total_*` runs with nested `server_memory` sum client + server only when both sides
  are present; pure embedded legacy runs fall back to client `footprint_peak_mb` / `rss_max_mb` /
  `rss_anon_max_mb`.
"""

AMPHORA_BASE_TARGETS = frozenset({"amphora", "amphora-pg", "amphora-serve"})
AMPHORA_GROUPED_TARGETS = frozenset({"amphora", "amphora-pg"})


def is_amphora_target(target):
    base = target.split(" (", 1)[0]
    return base in AMPHORA_BASE_TARGETS


def _client_rss(report):
    rss = report.get("rss_max_mb")
    if rss is None:
        rss = report.get("rss_anon_max_mb")
    return rss


def memory_readings(record, report):
    """Return `(footprint_mb, rss_mb, is_container)` for one K0 or suite record."""
    held = record.get("server_mem_held_peak_mb")
    if held is not None:
        client_rss = _client_rss(report)
        if client_rss is None:
            return None, None, True
        return None, round(client_rss + held, 1), True

    # `server_mem_peak_mb` (cgroup v2 memory.peak) includes Linux page cache and is incomparable
    # with process RSS; fail closed rather than adding page cache to RSS or reporting client-only.
    if record.get("server_mem_peak_mb") is not None or record.get("server_container"):
        return None, None, True

    if "total_rss_max_mb" in report or "total_footprint_peak_mb" in report:
        return report.get("total_footprint_peak_mb"), report.get("total_rss_max_mb"), False

    srv = report.get("server_memory")
    if isinstance(srv, dict):
        c_fp, s_fp = report.get("footprint_peak_mb"), srv.get("server_footprint_peak_mb")
        c_rss, s_rss = report.get("rss_max_mb"), srv.get("server_rss_max_mb")
        fp = round(c_fp + s_fp, 1) if (c_fp is not None and s_fp is not None) else None
        rss = round(c_rss + s_rss, 1) if (c_rss is not None and s_rss is not None) else None
        return fp, rss, False

    return report.get("footprint_peak_mb"), _client_rss(report), False


def choose_memory_measure(readings):
    """Select one consistent OS memory measure (`"footprint"` or `"rss"`) across all rows."""
    any_container = any(is_container for _, _, is_container in readings)
    with_mem = [(fp, rss) for fp, rss, _ in readings if fp is not None or rss is not None]
    if not any_container and with_mem and all(fp is not None for fp, _ in with_mem):
        return "footprint"
    return "rss"
