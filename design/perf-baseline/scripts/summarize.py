#!/usr/bin/env python3
"""Summarize the raw results of run_baseline.sh into Markdown tables (medians and spread).

Usage: summarize.py <results directory>  > summary.md
"""

import csv
import math
import os
import statistics
import sys
from collections import defaultdict

CONFIGS = ["mt_local", "rmt_s3"]


def read_tsv(path, header=True):
    if not os.path.exists(path):
        return []
    with open(path, newline="") as f:
        rows = list(csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE))
    if not header:
        return rows
    names = rows[0]
    return [dict(zip(names, r)) for r in rows[1:] if r]


def fnum(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def spread(values):
    """(median, min, max, relative spread (max - min) / median in percent)."""
    values = [v for v in values if v is not None]
    if not values:
        return None
    m = statistics.median(values)
    rel = (max(values) - min(values)) / m * 100 if m else 0.0
    return m, min(values), max(values), rel


def fmt(v, digits=1):
    if v is None:
        return "n/a"
    if abs(v) >= 1000:
        return f"{v:,.0f}"
    return f"{v:.{digits}f}"


def geomean(values):
    values = [v for v in values if v and v > 0]
    if not values:
        return None
    return math.exp(sum(math.log(v) for v in values) / len(values))


def query_set(out, name, title):
    runs = read_tsv(os.path.join(out, f"{name}_runs.tsv"))
    # A query of several statements (TPC-H Q15: CREATE VIEW, SELECT, DROP VIEW) shares one query_id:
    # its time and bytes are the sums over the statements.
    log = {}
    for r in read_tsv(os.path.join(out, f"{name}_query_log.tsv")):
        acc = log.setdefault(r["query_id"], {"query_duration_ms": 0.0, "s3_bytes": 0.0})
        acc["query_duration_ms"] += fnum(r["query_duration_ms"]) or 0.0
        acc["s3_bytes"] += fnum(r.get("s3_bytes")) or 0.0
    if not runs:
        return
    # (config, query) -> {"cold": ms, "hot": [ms...], "error": str}
    data = defaultdict(lambda: {"cold": None, "hot": [], "error": None, "cold_s3_mib": None})
    queries = set()
    for r in runs:
        key = (r["config"], int(r["query"]))
        queries.add(int(r["query"]))
        if r["status"] != "ok":
            data[key]["error"] = r["status"]
            continue
        entry = log.get(r["query_id"])
        if entry is None:
            continue
        ms = fnum(entry["query_duration_ms"])
        if r["kind"] == "cold":
            data[key]["cold"] = ms
            s3 = fnum(entry.get("s3_bytes"))
            data[key]["cold_s3_mib"] = s3 / 1048576 if s3 is not None else None
        else:
            data[key]["hot"].append(ms)

    print(f"### {title} {{#{name}-per-query}}\n")
    print("Server-side `query_duration_ms` from `system.query_log`. Cold: one run after dropping the ClickHouse caches "
          "(mark, uncompressed, primary index, query condition, query, page, and filesystem cache). "
          "Hot: median and min-max of the following runs.\n")
    header = "| Query |"
    sep = "|---|"
    for c in CONFIGS:
        header += f" {c} cold ms | {c} hot median ms | {c} hot min-max ms | {c} hot spread % |"
        sep += "---|---|---|---|"
    header += " rmt_s3 / mt_local hot |"
    sep += "---|"
    print(header)
    print(sep)
    totals = {c: {"cold": 0.0, "hot": 0.0, "hot_list": []} for c in CONFIGS}
    errors = []
    for q in sorted(queries):
        row = f"| Q{q} |"
        hot_medians = {}
        for c in CONFIGS:
            d = data[(c, q)]
            if d["error"]:
                errors.append(f"- Q{q} on `{c}`: {d['error'][:160]}")
                row += " error | error | | |"
                continue
            s = spread(d["hot"])
            if s is None:
                row += " n/a | n/a | | |"
                continue
            hot_medians[c] = s[0]
            totals[c]["hot"] += s[0]
            totals[c]["hot_list"].append(s[0])
            totals[c]["cold"] += d["cold"] or 0
            row += f" {fmt(d['cold'], 0)} | {fmt(s[0], 0)} | {fmt(s[1], 0)}-{fmt(s[2], 0)} | {fmt(s[3])} |"
        ratio = hot_medians["rmt_s3"] / hot_medians["mt_local"] if len(hot_medians) == 2 and hot_medians["mt_local"] else None
        row += f" {fmt(ratio, 2)} |"
        print(row)
    print()
    print(f"Totals ({title}):\n")
    print("| Configuration | Sum of cold runs, s | Sum of hot medians, s | Geometric mean of hot medians, ms |")
    print("|---|---|---|---|")
    for c in CONFIGS:
        print(f"| `{c}` | {fmt(totals[c]['cold'] / 1000, 2)} | {fmt(totals[c]['hot'] / 1000, 2)} | {fmt(geomean(totals[c]['hot_list']), 1)} |")
    print()
    if errors:
        print("Queries that failed (excluded from the totals):\n")
        print("\n".join(errors))
        print()


def load(out):
    rows = read_tsv(os.path.join(out, "load.tsv"))
    if not rows:
        return
    print("### Bulk load {#bulk-load}\n")
    print("One `INSERT ... SELECT` per table from local files (Parquet for `hits`, CSV for TPC-H).\n")
    print("| Configuration | Table | Rows | Seconds | Rows/s | Compressed MiB | Uncompressed MiB |")
    print("|---|---|---|---|---|---|---|")
    for r in rows:
        print(f"| `{r['config']}` | `{r['table']}` | {fmt(fnum(r['rows']), 0)} | {fmt(fnum(r['seconds']), 2)} | "
              f"{fmt(fnum(r['rows_per_second']), 0)} | {fmt(fnum(r['bytes_on_disk']) / 1048576, 0)} | "
              f"{fmt(fnum(r['bytes_uncompressed']) / 1048576, 0)} |")
    print()


def insert(out):
    rows = read_tsv(os.path.join(out, "insert.tsv"))
    if not rows:
        return
    print("### Insert throughput {#insert-throughput}\n")
    print("`clickhouse-benchmark` with a file of distinct `INSERT ... VALUES` statements; latency percentiles are "
          "server-side `query_duration_ms`. `sync_*` workloads are batched by the server (`async_insert` is on by default), "
          "`strictsync_*` run with `async_insert = 0`. Median over the repetitions, with min-max of rows/s.\n")
    print("| Configuration | Workload | Reps | INSERTs/s | Rows/s (median) | Rows/s (min-max) | Spread % | p50 ms | p95 ms | p99 ms | Failed |")
    print("|---|---|---|---|---|---|---|---|---|---|---|")
    groups = defaultdict(list)
    for r in rows:
        groups[(r["config"], r["workload"])].append(r)
    for (c, w), rs in groups.items():
        ips = spread([fnum(r["inserts_per_second"]) for r in rs])
        rps = spread([fnum(r["rows_per_second"]) for r in rs])
        p50 = statistics.median(fnum(r["p50_ms"]) for r in rs)
        p95 = statistics.median(fnum(r["p95_ms"]) for r in rs)
        p99 = statistics.median(fnum(r["p99_ms"]) for r in rs)
        failed = sum(int(fnum(r["failed"]) or 0) for r in rs)
        print(f"| `{c}` | `{w}` | {len(rs)} | {fmt(ips[0])} | {fmt(rps[0], 0)} | {fmt(rps[1], 0)}-{fmt(rps[2], 0)} | "
              f"{fmt(rps[3])} | {fmt(p50, 0)} | {fmt(p95, 0)} | {fmt(p99, 0)} | {failed} |")
    print()


def merge(out):
    rows = read_tsv(os.path.join(out, "merge.tsv"))
    if not rows:
        return
    print("### Merge throughput {#merge-throughput}\n")
    print("`OPTIMIZE TABLE ... FINAL` of a `hits` table built from separate `INSERT`s that background merges cannot "
          "combine (`max_bytes_to_merge_at_max_space_in_pool = 1`); "
          "duration, rows and read bytes from `system.part_log` (`MergeParts`).\n")
    print("| Configuration | Reps | Parts merged | Rows | Merge s (median, min-max) | Rows/s (median) | Uncompressed MiB/s (median, min-max) | Spread % |")
    print("|---|---|---|---|---|---|---|---|")
    groups = defaultdict(list)
    for r in rows:
        groups[r["config"]].append(r)
    for c, rs in groups.items():
        dur = spread([fnum(r["merge_duration_ms"]) / 1000 for r in rs])
        rps = spread([fnum(r["rows_per_second"]) for r in rs])
        mibs = spread([fnum(r["uncompressed_mib_per_second"]) for r in rs])
        print(f"| `{c}` | {len(rs)} | {rs[0]['parts_before']} | {fmt(fnum(rs[0]['rows']), 0)} | "
              f"{fmt(dur[0], 2)} ({fmt(dur[1], 2)}-{fmt(dur[2], 2)}) | {fmt(rps[0], 0)} | "
              f"{fmt(mibs[0])} ({fmt(mibs[1])}-{fmt(mibs[2])}) | {fmt(mibs[3])} |")
    print()


def startup(out):
    rows = read_tsv(os.path.join(out, "startup.tsv"))
    if not rows:
        return
    print("### Startup with many parts {#startup-many-parts}\n")
    print("Restart of the whole server. Ready: from process start until `SELECT 1` answers. "
          "Tables loaded: until `SELECT count()` of every startup table answers (databases load asynchronously). "
          "Table load: the `Loaded data parts (N items) took X seconds` line of `MergeTreeData::loadDataParts` in the server log (debug level during this phase). "
          "Cold: the filesystem cache was dropped before the restart, so `rmt_s3` reads part metadata from MinIO.\n")
    print("| Mode | Configuration | Parts | Reps | Ready s (median, min-max) | All startup tables loaded s (median, min-max) | Table load s (median, min-max) |")
    print("|---|---|---|---|---|---|---|")
    groups = defaultdict(list)
    for r in rows:
        groups[(r["mode"], r["config"])].append(r)
    for (m, c), rs in sorted(groups.items()):
        ready = spread([fnum(r["ready_seconds"]) for r in rs])
        loaded = spread([fnum(r["startup_tables_loaded_seconds"]) for r in rs])
        table = spread([fnum(r["table_load_seconds"]) for r in rs])

        def cell(s):
            return "n/a" if s is None else f"{fmt(s[0], 2)} ({fmt(s[1], 2)}-{fmt(s[2], 2)})"

        print(f"| {m} | `{c}` | {rs[0]['parts']} | {len(rs)} | {cell(ready)} | {cell(loaded)} | {cell(table)} |")
    print()


def main():
    out = sys.argv[1]
    load(out)
    query_set(out, "clickbench", "ClickBench")
    query_set(out, "tpch", "TPC-H SF1")
    insert(out)
    merge(out)
    startup(out)


if __name__ == "__main__":
    main()
