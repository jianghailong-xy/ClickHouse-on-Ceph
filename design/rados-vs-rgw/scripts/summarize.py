#!/usr/bin/env python3
"""Summary tables (Markdown) of a run of run_rados_bench.sh: python3 summarize.py <results directory>."""

import csv
import math
import os
import statistics
import sys

RESULTS = sys.argv[1]
CONFIGS = ["rados", "rgw_s3"]


def read_tsv(name):
    path = os.path.join(RESULTS, name)
    if not os.path.exists(path):
        return []
    with open(path) as f:
        return list(csv.DictReader(f, delimiter="\t"))


def num(value):
    return float(value) if value not in ("", "\\N", "nan", None) else math.nan


def median(values):
    values = [v for v in values if not math.isnan(v)]
    return statistics.median(values) if values else math.nan


def spread(values):
    """`median (min-max)`."""
    values = [v for v in values if not math.isnan(v)]
    if not values:
        return "n/a"
    return f"{fmt(statistics.median(values))} ({fmt(min(values))}-{fmt(max(values))})"


def fmt(value):
    if isinstance(value, str):
        return value
    if isinstance(value, int):
        return f"{value:,}"
    if math.isnan(value):
        return "n/a"
    if abs(value) >= 100:
        return f"{value:,.0f}"
    if abs(value) >= 10:
        return f"{value:.1f}"
    return f"{value:.2f}"


def ratio(a, b):
    return fmt(a / b) if b and not math.isnan(a) and not math.isnan(b) else "n/a"


def geomean(values):
    values = [v for v in values if v > 0 and not math.isnan(v)]
    return math.exp(sum(math.log(v) for v in values) / len(values)) if values else math.nan


def table(header, rows):
    out = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    out += ["| " + " | ".join(fmt(c) for c in row) + " |" for row in rows]
    return "\n".join(out) + "\n"


def by_config(rows, key="config"):
    groups = {}
    for row in rows:
        groups.setdefault(row[key], []).append(row)
    return groups


def requests(row, kind):
    """Requests to the storage of the row's configuration: `write`, `read` or `remove`."""
    if row["config"].startswith("rados"):
        return num(row[f"rados_{kind}_req"])
    return num(row[{"write": "s3_write_req", "read": "s3_get", "remove": "s3_delete_objects"}[kind]])


def storage_bytes(row, kind):
    prefix = "rados" if row.get("config", "rados").startswith("rados") else "s3"
    return num(row[f"{prefix}_{kind}_bytes"])


out = []

load = by_config(read_tsv("load.tsv"))
if load:
    out.append("## Bulk load {#bulk-load}\n")
    out.append("`INSERT INTO hits SELECT * FROM file('hits.native', Native)`, 10 M rows; median (min-max) of the repetitions.\n")
    rows = []
    for config in CONFIGS:
        r = load.get(config, [])
        rows.append([f"`{config}`", spread([num(x["rows_per_second"]) for x in r]), spread([num(x["compressed_mib_per_second"]) for x in r]),
                     spread([num(x["seconds"]) for x in r]), median([requests(x, "write") for x in r]),
                     median([num(x["bytes_on_disk"]) / 1048576 for x in r])])
    out.append(table(["config", "rows/s", "compressed MiB/s", "seconds", "write requests", "bytes on disk, MiB"], rows))


def query_times(set_name):
    """{(config, query): {"cold": ms, "warm": [ms...], "cold_row": log row}}."""
    log = {r["query_id"]: r for r in read_tsv(f"{set_name}_query_log.tsv")}
    result = {}
    for run in read_tsv(f"{set_name}_runs.tsv"):
        if run["status"] != "ok" or run["query_id"] not in log:
            continue
        entry = result.setdefault((run["config"], int(run["query"])), {"cold": math.nan, "warm": [], "cold_row": None, "warm_rows": []})
        row = log[run["query_id"]]
        row["config"] = run["config"]
        if run["kind"] == "cold":
            entry["cold"] = num(row["query_duration_ms"])
            entry["cold_row"] = row
        else:
            entry["warm"].append(num(row["query_duration_ms"]))
            entry["warm_rows"].append(row)
    return result


scan = query_times("scan")
if scan:
    out.append("## Full scans {#full-scans}\n")
    out.append("Cold: ClickHouse caches, OS page cache and the OSD's BlueStore cache dropped; warm: median of the warm runs "
               "(no filesystem cache on either disk, so warm runs read from Ceph too, from a warm OSD cache). "
               "MiB/s is the compressed data read from the storage per second of query time.\n")
    rows = []
    names = {1: "`SELECT * FROM hits`", 2: "`SELECT URL FROM hits`"}
    for q in sorted({q for _, q in scan}):
        for config in CONFIGS:
            e = scan.get((config, q))
            if not e:
                continue
            cold_mib = storage_bytes(e["cold_row"], "read") / 1048576 if e["cold_row"] else math.nan
            warm_ms = median(e["warm"])
            warm_mib = median([storage_bytes(r, "read") / 1048576 for r in e["warm_rows"]])
            rows.append([names.get(q, str(q)), f"`{config}`", e["cold"] / 1000, cold_mib / (e["cold"] / 1000), warm_ms / 1000,
                         warm_mib / (warm_ms / 1000), requests(e["cold_row"], "read") if e["cold_row"] else math.nan])
    out.append(table(["query", "config", "cold s", "cold MiB/s", "warm s", "warm MiB/s", "read requests (cold)"], rows))

cb = query_times("clickbench")
if cb:
    out.append("## ClickBench {#clickbench}\n")
    queries = sorted({q for _, q in cb})
    summary = []
    for config in CONFIGS:
        cold = [cb[(config, q)]["cold"] for q in queries if (config, q) in cb]
        warm = [median(cb[(config, q)]["warm"]) for q in queries if (config, q) in cb]
        summary.append([f"`{config}`", str(len(cold)), sum(cold) / 1000, geomean(cold), sum(warm) / 1000, geomean(warm)])
    if len(summary) == 2:
        summary.append(["`rados` / `rgw_s3`", "", ratio(summary[0][2], summary[1][2]), ratio(summary[0][3], summary[1][3]),
                        ratio(summary[0][4], summary[1][4]), ratio(summary[0][5], summary[1][5])])
    out.append(table(["config", "queries", "cold: sum, s", "cold: geomean, ms", "warm: sum of medians, s", "warm: geomean, ms"], summary))
    out.append("\nPer query (ms):\n")
    rows = []
    for q in queries:
        a, b = cb.get(("rados", q)), cb.get(("rgw_s3", q))
        if not a or not b:
            continue
        rows.append([str(q), a["cold"], b["cold"], ratio(a["cold"], b["cold"]), median(a["warm"]), median(b["warm"]), ratio(median(a["warm"]), median(b["warm"]))])
    out.append(table(["query", "`rados` cold", "`rgw_s3` cold", "cold ratio", "`rados` warm", "`rgw_s3` warm", "warm ratio"], rows))

insert = read_tsv("insert.tsv")
if insert:
    out.append("## Small inserts {#small-inserts}\n")
    out.append("`clickhouse-benchmark` replaying distinct `INSERT ... VALUES` (as `P0.11`); median (min-max) of the repetitions.\n")
    rows = []
    for workload in dict.fromkeys(r["workload"] for r in insert):
        for config in CONFIGS:
            r = [x for x in insert if x["workload"] == workload and x["config"] == config]
            if not r:
                continue
            rows.append([f"`{workload}`", f"`{config}`", spread([num(x["rows_per_second"]) for x in r]), spread([num(x["inserts_per_second"]) for x in r]),
                         median([num(x["p50_ms"]) for x in r]), median([num(x["p99_ms"]) for x in r]),
                         median([requests(x, "write") / num(x["inserts"]) for x in r]), int(sum(num(x["failed"]) for x in r))])
    out.append(table(["workload", "config", "rows/s", "INSERTs/s", "p50 ms", "p99 ms", "write requests per INSERT", "failed"], rows))

merge = by_config(read_tsv("merge.tsv"))
if merge:
    out.append("## Merge {#merge}\n")
    out.append("`OPTIMIZE TABLE ... FINAL` of 10 parts (5.0 M hits rows), caches dropped before; duration from `system.part_log`; median (min-max).\n")
    rows = []
    for config in CONFIGS:
        r = merge.get(config, [])
        rows.append([f"`{config}`", spread([num(x["merge_duration_ms"]) / 1000 for x in r]), spread([num(x["rows_per_second"]) for x in r]),
                     spread([num(x["uncompressed_mib_per_second"]) for x in r]), spread([num(x["compressed_mib_written_per_second"]) for x in r]),
                     median([requests(x, "read") for x in r]), median([requests(x, "write") for x in r])])
    out.append(table(["config", "seconds", "rows/s", "uncompressed MiB/s read", "compressed MiB/s written", "read requests", "write requests"], rows))

removal = read_tsv("removal.tsv")
if removal:
    out.append("## Removal {#removal}\n")
    out.append("`DROP TABLE ... SYNC` (waits for the blob removal, `disk_transaction_wait_for_blob_removal`); objects are the "
               "blobs of the table, RADOS objects one per 4 MiB stripe (RGW stores S3 objects in 4 MiB RADOS objects too); "
               "median (min-max).\n")
    rows = []
    for kind in dict.fromkeys(r["kind"] for r in removal):
        for config in dict.fromkeys(r["config"] for r in removal):
            r = [x for x in removal if x["kind"] == kind and x["config"] == config]
            if not r:
                continue
            rows.append([f"`{kind}`", f"`{config}`", int(median([num(x["parts"]) for x in r])), int(median([num(x["objects"]) for x in r])),
                         int(median([num(x["rados_objects"]) for x in r])), spread([num(x["drop_seconds"]) for x in r]),
                         spread([num(x["objects_per_second"]) for x in r]), int(median([requests(x, "remove") for x in r])),
                         median([num(x["rados_req_us"]) / max(num(x["rados_remove_req"]), 1) / 1000 for x in r]) if config.startswith("rados") else "n/a"])
    out.append(table(["table", "config", "parts", "objects", "RADOS objects", "DROP seconds", "objects/s", "remove requests",
                      "mean RADOS request ms"], rows))

print("\n".join(out))
