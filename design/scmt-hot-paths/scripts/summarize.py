#!/usr/bin/env python3
"""Summarize P1.27 hot-path performance tests and benchmark TSVs (medians and min-max spread)."""

import csv
import glob
import os
import statistics
import sys


def median_spread(values):
    return statistics.median(values), min(values), max(values)


def summarize_perf_tsv(path):
    names = {}
    samples = {}
    with open(path, newline="") as f:
        for line in f:
            parts = line.rstrip("\n").split("\t")
            if not parts:
                continue
            if parts[0] == "display-name":
                idx = int(parts[1])
                names[idx] = parts[2].replace("\\n", " ")
            elif parts[0] == "query":
                idx = int(parts[1])
                t = float(parts[4]) * 1000.0
                samples.setdefault(idx, []).append(t)
    rows = []
    for idx in sorted(samples):
        med, lo, hi = median_spread(samples[idx])
        rows.append((idx, names.get(idx, f"query_{idx}"), len(samples[idx]), med, lo, hi))
    return rows


def summarize_insert_tsv(path):
    groups = {}
    with open(path, newline="") as f:
        reader = csv.DictReader(f, delimiter="\t")
        for r in reader:
            key = (int(r["nodes"]), r["engine"], int(r["async_insert"]), int(r["concurrency"]))
            groups.setdefault(key, []).append(r)
    rows = []
    for key in sorted(groups):
        items = groups[key]
        qps = median_spread([float(x["qps"]) for x in items])
        p50 = median_spread([float(x["p50_ms"]) for x in items])
        p95 = median_spread([float(x["p95_ms"]) for x in items])
        p99 = median_spread([float(x["p99_ms"]) for x in items])
        mx = median_spread([float(x["max_ms"]) for x in items])
        fs_cnt = statistics.median([float(x["file_sync_mean"]) for x in items])
        fs_p50 = median_spread([float(x["file_sync_p50_ms"]) for x in items])
        fs_p99 = median_spread([float(x["file_sync_p99_ms"]) for x in items])
        # Absent from the results of `P1.27`, and 0 for a binary without the profile event.
        journal = statistics.median([float(x.get("journal_writes_mean") or 0) for x in items])
        rows.append((key, len(items), qps, p50, p95, p99, mx, fs_cnt, fs_p50, fs_p99, journal))
    return rows


def summarize_gc_tsv(path):
    groups = {}
    with open(path, newline="") as f:
        reader = csv.DictReader(f, delimiter="\t")
        for r in reader:
            key = int(r["parts"])
            groups.setdefault(key, []).append(r)
    rows = []
    for key in sorted(groups):
        items = groups[key]
        dur = median_spread([float(x["duration_ms"]) for x in items])
        pps = median_spread([float(x["parts_per_sec"]) for x in items])
        ops = median_spread([float(x["objects_per_sec"]) for x in items])
        bs = int(statistics.median([int(x["blobsets_deleted"]) for x in items]))
        ob = int(statistics.median([int(x["objects_deleted"]) for x in items]))
        lg = int(statistics.median([int(x["log_entries_deleted"]) for x in items]))
        rows.append((key, len(items), dur, pps, ops, bs, ob, lg))
    return rows


def summarize_orphan_tsv(path):
    groups = {}
    with open(path, newline="") as f:
        reader = csv.DictReader(f, delimiter="\t")
        for r in reader:
            key = int(r["orphan_objects"])
            groups.setdefault(key, []).append(r)
    rows = []
    for key in sorted(groups):
        items = groups[key]
        scan_ms = median_spread([float(x["scan_ms"]) for x in items])
        del_ms = median_spread([float(x["delete_ms"]) for x in items])
        scan_ops = median_spread([float(x["scan_objs_per_sec"]) for x in items])
        del_ops = median_spread([float(x["delete_objs_per_sec"]) for x in items])
        rows.append((key, len(items), scan_ms, del_ms, scan_ops, del_ops))
    return rows


def summarize_large_orphan_tsv(path):
    groups = {}
    with open(path, newline="") as f:
        reader = csv.DictReader(f, delimiter="\t")
        for r in reader:
            key = int(r["target_objects"])
            groups.setdefault(key, []).append(r)
    rows = []
    for key in sorted(groups):
        items = groups[key]
        scan_ms = median_spread([float(x["scan_ms"]) for x in items])
        scanned = int(statistics.median([int(x["scanned_objects"]) for x in items]))
        scan_ops = median_spread([float(x["scan_objs_per_sec"]) for x in items])
        rows.append((key, len(items), scanned, scan_ms, scan_ops))
    return rows


def main():
    if len(sys.argv) != 2:
        print(f"Usage: {sys.argv[0]} <results_dir>", file=sys.stderr)
        sys.exit(2)
    rdir = sys.argv[1]

    print("## `tests/performance/scmt_*.xml` (`perf.py`)\n")
    for p in sorted(glob.glob(os.path.join(rdir, "scmt_*.tsv"))):
        name = os.path.basename(p)
        print(f"### `{name}`\n")
        print("| # | Query | Runs | Median (ms) | Min–Max (ms) |")
        print("|---|---|---:|---:|---:|")
        for idx, qname, n, med, lo, hi in summarize_perf_tsv(p):
            print(f"| {idx} | `{qname}` | {n} | {med:.2f} | {lo:.2f}–{hi:.2f} |")
        print()

    for name, title in (("insert_concurrency.tsv", "two columns"), ("insert_wide_concurrency.tsv", "101 columns, wide parts")):
        ins = os.path.join(rdir, name)
        if not os.path.exists(ins):
            continue
        print(f"## Insert commit latency under concurrency ({title})\n")
        print("| Nodes | Engine | `async_insert` | Clients | Reps | QPS median (min–max) | p50 ms | p99 ms | FileSync count | FileSync p50 ms | Journal writes |")
        print("|---:|---|---:|---:|---:|---|---:|---:|---:|---:|---:|")
        for (nodes, eng, async_ins, conc), n, qps, p50, p95, p99, mx, fs_cnt, fs_p50, fs_p99, journal in summarize_insert_tsv(ins):
            print(
                f"| {nodes} | `{eng}` | {async_ins} | {conc} | {n} | "
                f"{qps[0]:.1f} ({qps[1]:.1f}–{qps[2]:.1f}) | "
                f"{p50[0]:.2f} ({p50[1]:.2f}–{p50[2]:.2f}) | "
                f"{p99[0]:.2f} ({p99[1]:.2f}–{p99[2]:.2f}) | "
                f"{fs_cnt:.1f} | {fs_p50[0]:.2f} | {journal:.1f} |"
            )
        print()

    gc = os.path.join(rdir, "gc_throughput.tsv")
    if os.path.exists(gc):
        print("## GC throughput (`SYSTEM SCMT GC`)\n")
        print("| Parts | Reps | Duration median ms (min–max) | Parts/s median (min–max) | Objects/s median (min–max) | Blobsets | Objects | Log entries |")
        print("|---:|---:|---:|---|---|---:|---:|---:|")
        for parts, n, dur, pps, ops, bs, ob, lg in summarize_gc_tsv(gc):
            print(
                f"| {parts} | {n} | {dur[0]:.0f} ({dur[1]:.0f}–{dur[2]:.0f}) | "
                f"{pps[0]:.1f} ({pps[1]:.1f}–{pps[2]:.1f}) | "
                f"{ops[0]:.1f} ({ops[1]:.1f}–{ops[2]:.1f}) | {bs} | {ob} | {lg} |"
            )
        print()

    orph = os.path.join(rdir, "orphan_scan_throughput.tsv")
    if os.path.exists(orph):
        print("## Orphan-scan throughput (`SYSTEM SCMT GC`)\n")
        print("| Orphan objects | Reps | Scan median ms (min–max) | Scan obj/s (min–max) | Recheck+Delete median ms (min–max) | Delete obj/s (min–max) |")
        print("|---:|---:|---:|---|---:|---|")
        for n_objs, n, scan_ms, del_ms, scan_ops, del_ops in summarize_orphan_tsv(orph):
            print(
                f"| {n_objs} | {n} | {scan_ms[0]:.0f} ({scan_ms[1]:.0f}–{scan_ms[2]:.0f}) | "
                f"{scan_ops[0]:.1f} ({scan_ops[1]:.1f}–{scan_ops[2]:.1f}) | "
                f"{del_ms[0]:.0f} ({del_ms[1]:.0f}–{del_ms[2]:.0f}) | "
                f"{del_ops[0]:.1f} ({del_ops[1]:.1f}–{del_ops[2]:.1f}) |"
            )
        print()

    large = os.path.join(rdir, "orphan_scan_large.tsv")
    if os.path.exists(large):
        print("## Large-storage orphan scan (>= 100,000 objects)\n")
        print("| Target objects | Scanned objects | Reps | Scan median ms (min–max) | Scan obj/s (min–max) |")
        print("|---:|---:|---:|---:|---|")
        for tgt, n, scanned, scan_ms, scan_ops in summarize_large_orphan_tsv(large):
            print(
                f"| {tgt} | {scanned} | {n} | {scan_ms[0]:.0f} ({scan_ms[1]:.0f}–{scan_ms[2]:.0f}) | "
                f"{scan_ops[0]:.1f} ({scan_ops[1]:.1f}–{scan_ops[2]:.1f}) |"
            )
        print()


if __name__ == "__main__":
    main()
