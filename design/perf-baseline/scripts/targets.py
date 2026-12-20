#!/usr/bin/env python3
"""Derive the thresholds of the `P0.12` performance targets (plan section 7) from the raw result sets.

Usage: targets.py  > targets.md   (the result sets are found relative to this script)
"""

import os
import statistics
from collections import defaultdict

from summarize import fmt, geomean, read_tsv

DESIGN = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..")
BASELINE = os.path.join(DESIGN, "perf-baseline", "results", "2026-12-06-gcp-n2-standard-16-nvme")
INSERT = os.path.join(DESIGN, "perf-baseline", "results", "2026-12-20-gcp-n2-standard-16-nvme-insert")
RADOS = os.path.join(DESIGN, "rados-vs-rgw", "results", "2026-12-07-gcp-n2-standard-16-nvme")


def query_times(directory, name):
    """(config, query) -> {"cold": [ms], "hot": [ms]}, server-side durations; statements of one query are summed."""
    log = defaultdict(float)
    for r in read_tsv(os.path.join(directory, f"{name}_query_log.tsv")):
        log[r["query_id"]] += float(r["query_duration_ms"])
    times = defaultdict(lambda: {"cold": [], "hot": []})
    for r in read_tsv(os.path.join(directory, f"{name}_runs.tsv")):
        if r["status"] != "ok":
            raise SystemExit(f"{directory}: {name} query {r['query']} of {r['config']} failed")
        times[(r["config"], int(r["query"]))]["cold" if r["kind"] == "cold" else "hot"].append(log[r["query_id"]])
    return times


def aggregates(times, config, kind):
    """(sum in seconds, geometric mean in ms) of the per-query medians."""
    medians = [statistics.median(v[kind]) for (c, _), v in times.items() if c == config]
    return sum(medians) / 1000, geomean(medians)


def values(rows, config, column, **match):
    return [float(r[column]) for r in rows
            if r["config"] == config and all(r[k] == v for k, v in match.items())]


def main():
    print("| Target | Reference (measured) | Reference value | Threshold |")
    print("|---|---|---|---|")

    for name, title in (("clickbench", "ClickBench"), ("tpch", "TPC-H SF1")):
        total, mean = aggregates(query_times(BASELINE, name), "rmt_s3", "hot")
        print(f"| T1 warm `SELECT`, {title} | `rmt_s3`, `P0.11`: sum of hot medians, s | {fmt(total, 2)} | <= {fmt(1.10 * total, 2)} |")
        print(f"| T1 warm `SELECT`, {title} | `rmt_s3`, `P0.11`: geometric mean, ms | {fmt(mean)} | <= {fmt(1.10 * mean)} |")

    times = query_times(RADOS, "clickbench")
    rados, rgw = aggregates(times, "rados", "cold"), aggregates(times, "rgw_s3", "cold")
    print(f"| T2 cold reads | `rgw_s3` `MergeTree`, `P1R.15`: ClickBench cold sum, s (`rados`: {fmt(rados[0], 2)}) | {fmt(rgw[0], 2)} | ratio `rados` / `rgw_s3` <= 1.00 |")
    print(f"| T2 cold reads | `rgw_s3` `MergeTree`, `P1R.15`: ClickBench cold geometric mean, ms (`rados`: {fmt(rados[1])}) | {fmt(rgw[1])} | ratio `rados` / `rgw_s3` <= 1.00 |")

    rows = read_tsv(os.path.join(INSERT, "insert.tsv"))
    for workload in ("sync_10rows", "strictsync_10rows", "strictsync_1000rows"):
        p99 = values(rows, "rmt_s3", "p99_ms", workload=workload)
        print(f"| T3 insert, `{workload}` | `rmt_s3`, `P0.12`: p99 ms, median (min-max) | {fmt(statistics.median(p99), 0)} ({fmt(min(p99), 0)}-{fmt(max(p99), 0)}) | <= {fmt(max(p99), 0)} |")

    rate = values(read_tsv(os.path.join(BASELINE, "merge.tsv")), "rmt_s3", "uncompressed_mib_per_second")
    print(f"| T4 merge | `rmt_s3`, `P0.11`: uncompressed MiB/s, median (min-max) | {fmt(statistics.median(rate))} ({fmt(min(rate))}-{fmt(max(rate))}) | >= {fmt(min(rate))} |")

    load = values(read_tsv(os.path.join(BASELINE, "startup.tsv")), "rmt_s3", "table_load_seconds", mode="cold")
    print(f"| T5 load 10,000 parts, cold | `rmt_s3`, `P0.11`: s, median (min-max) | {fmt(statistics.median(load), 2)} ({fmt(min(load), 2)}-{fmt(max(load), 2)}) | <= {fmt(max(load), 2)} |")
    print(f"| T6 rebalance, 10,000 parts | the T5 reference | {fmt(statistics.median(load), 2)} | <= {fmt(max(load), 2)} |")


if __name__ == "__main__":
    main()
