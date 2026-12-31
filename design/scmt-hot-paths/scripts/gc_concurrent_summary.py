#!/usr/bin/env python3
"""Summarizes the `gc_concurrent_*` files of one result directory: rates of inserts, removed and collected parts while the inserts
ran, and the course of the backlog of removed parts.

Usage: gc_concurrent_summary.py <result directory>
"""
import csv
import sys

out = sys.argv[1]


def read(name):
    with open(f"{out}/{name}", encoding="utf-8") as f:
        return [{k: float(v) for k, v in row.items()} for row in csv.DictReader(f, delimiter="\t")]


samples = read("gc_concurrent_samples.tsv")
rounds = [r for r in read("gc_concurrent_rounds.tsv") if r["parts_collected"] > 0]
parts = read("gc_concurrent_parts.tsv")

load = [s for s in samples if s["inserting"]]
start, stop = load[0]["observed_ms"], load[-1]["observed_ms"]
seconds = (stop - start) / 1000
in_load = [p for p in parts if start <= p["second"] * 1000 < stop]
removed = sum(p["removed_parts"] for p in in_load)
inserted = sum(p["inserted_parts"] for p in in_load)
during = [r for r in rounds if start < r["ended_ms"] <= stop]

print(f"inserts for                      {seconds:.0f} s")
print(f"inserted parts/s                 {inserted / seconds:.1f}")
print(f"removed parts/s                  {removed / seconds:.1f}   ({removed / max(1, inserted):.3f} per inserted part)")
# From the backlog, because a long round can end after the inserts.
print(f"collected parts/s                {(removed - (load[-1]['backlog'] - load[0]['backlog'])) / seconds:.1f}")
in_round = sum(max(0, min(stop, r["ended_ms"]) - max(start, r["ended_ms"] - r["round_ms"])) for r in rounds) / 1000
print(f"a round is running for           {100 * in_round / seconds:.0f}% of the time")
for r in rounds:
    if r["ended_ms"] - r["round_ms"] < stop:
        print(
            f"  round {r['generation']:.0f}: {r['parts_collected']:.0f} parts in {r['round_ms'] / 1000:.1f} s, {r['parts_collected'] / r['round_ms'] * 1000:.0f} parts/s"
            f" ({r['parts_collected'] / max(1, r['object_deletion_ms']) * 1000:.0f} parts/s in the object deletion)"
            + (f", and {r['blobsets_deleted'] - r['parts_collected']:.0f} blobsets of abandoned attempts" if r["blobsets_deleted"] > r["parts_collected"] else "")
            + (", ended after the inserts" if r["ended_ms"] > stop else "")
        )
print(f"GC errors                        {sum(r['errors'] for r in rounds):.0f}, part errors {sum(p['errors'] for p in parts):.0f}")
print("backlog of removed parts, by tenth of the insert time (minimum / mean / maximum), and active parts:")
for i in range(10):
    chunk = [s for s in load if start + (stop - start) * i / 10 <= s["observed_ms"] <= start + (stop - start) * (i + 1) / 10]
    backlog = [s["backlog"] for s in chunk]
    print(f"  {seconds * i / 10:5.0f} s  {min(backlog):7.0f} / {sum(backlog) / len(backlog):7.0f} / {max(backlog):7.0f}   active {chunk[-1]['active_parts']:.0f}")
# The slope over the second half, after the first rounds.
half = [s for s in load if s["observed_ms"] >= (start + stop) / 2]
xs, ys = [s["observed_ms"] / 1000 for s in half], [s["backlog"] for s in half]
mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
slope = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sum((x - mx) ** 2 for x in xs)
print(f"slope of the backlog, second half {slope:+.1f} parts/s")
drain = [s for s in samples if not s["inserting"]]
if drain:
    print(f"after the inserts: backlog {drain[0]['backlog']:.0f} -> {drain[-1]['backlog']:.0f} in {(drain[-1]['observed_ms'] - drain[0]['observed_ms']) / 1000:.0f} s")
phases = [k for k in rounds[0] if k.endswith("_ms") and k not in ("ended_ms",)]
print("phase totals of the rounds that ended during the inserts, ms: " + ", ".join(f"{p[:-3]} {sum(r[p] for r in during):.0f}" for p in phases))
