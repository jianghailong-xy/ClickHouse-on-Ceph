#!/usr/bin/env python3
"""Tables of the bucket benchmark and the decision rule of ../README.md, from the TSV files of bench.py.

Usage: summarize.py <results directory> [<directory for the files that the first one does not have>]"""
import collections
import csv
import math
import os
import statistics
import sys

directories = sys.argv[1:]
A, B = "logical", "buckets"


def path(name):
    return next((p for p in (f"{d}/{name}.tsv" for d in directories) if os.path.exists(p)), None)


def read(name):
    with open(path(name)) as f:
        return list(csv.DictReader(f, delimiter="\t"))


def geomean(values):
    return math.exp(statistics.fmean(math.log(v) for v in values))


def median(values):
    return statistics.median(values)


def table(header, lines):
    print("| " + " | ".join(header) + " |\n|" + "---|" * len(header))
    for line in lines:
        print("| " + " | ".join(str(v) for v in line) + " |")
    print()


def spread(values, digits=1):
    return f"{median(values):,.{digits}f} ({min(values):,.{digits}f}-{max(values):,.{digits}f})"


class Set:
    """The runs of one query set: times[kind][layout][query][rep] in ms."""

    def __init__(self, name, shards):
        self.times = collections.defaultdict(lambda: collections.defaultdict(lambda: collections.defaultdict(dict)))
        self.counters = collections.defaultdict(dict)
        for row in read(f"{name}_runs"):
            if int(row["shards"]) == shards:
                self.times[row["kind"]][row["layout"]][int(row["query"])][int(row["rep"])] = int(row["microseconds"]) / 1000
                self.counters[row["kind"], row["layout"], int(row["query"])] = row

    def medians(self, kind, layout):
        return {q: median(list(reps.values())) for q, reps in self.times[kind][layout].items()}

    def ratios(self, kind):
        """buckets / logical: of the sums and the geometric mean of the per-query medians."""
        a, b = self.medians(kind, A), self.medians(kind, B)
        assert a.keys() == b.keys()
        return sum(b.values()) / sum(a.values()), geomean([b[q] / a[q] for q in a])

    def round_ratios(self, kind):
        a, b = self.times[kind][A], self.times[kind][B]
        return [(sum(b[q][r] for q in b) / sum(a[q][r] for q in a), geomean([b[q][r] / a[q][r] for q in a])) for r in sorted(next(iter(a.values())))]

    def layouts(self, kind):
        return list(self.times[kind])


click, tpch = Set("clickbench", 4), Set("tpch", 1)

print("## Reads\n")
lines = []
for title, data in (("ClickBench, 4 shards", click), ("TPC-H SF1, one node", tpch)):
    for kind in ("hot", "cold"):
        for layout in data.layouts(kind):
            m = data.medians(kind, layout)
            a = data.medians(kind, A)
            lines.append((title, kind, layout, f"{sum(m.values()) / 1000:.2f}", f"{geomean(m.values()):.1f}",
                          f"{sum(m.values()) / sum(a.values()):.2f}", f"{geomean([m[q] / a[q] for q in m]):.2f}"))
table(("Set", "Runs", "Layout", "Sum of medians, s", "Geometric mean, ms", "Sum / logical", "Geometric mean / logical"), lines)
print("`buckets` / `logical` in every round (sum, geometric mean):\n")
table(("Set", "Runs", "Rounds"), [(t, k, "; ".join(f"{s:.2f}, {g:.2f}" for s, g in d.round_ratios(k)))
                                  for t, d in (("ClickBench", click), ("TPC-H", tpch)) for k in ("hot", "cold")])

lines = []
for shards in (1, 2, 3, 4) if path("shards_runs") else (4,):
    data = click if shards == 4 else Set("shards", shards)
    for layout in data.layouts("hot"):
        m = data.medians("hot", layout)
        lines.append((shards, layout, f"{sum(m.values()) / 1000:.2f}", f"{geomean(m.values()):.1f}"))
print("### ClickBench by number of shards, hot\n")
table(("Shards", "Layout", "Sum of medians, s", "Geometric mean, ms"), lines)

print("### Table layout\n")
table(("Table", "Layout", "Parts", "Rows", "MiB on disk", "Primary key in memory, KiB"),
      [(r["table"], r["layout"], r["parts"], f"{int(r['rows']):,}", f"{int(r['bytes_on_disk']) / 1048576:,.1f}", f"{int(r['primary_key_bytes_in_memory']) / 1024:,.0f}") for r in read("layout")])
print("Rows of `hits` per shard:\n")
table(("Layout", "Shards", "Rows", "Largest / mean"), [
    (r["layout"], r["shards"], r["rows_per_shard"].replace(",", ", "), f"{max(c) / statistics.fmean(c):.3f}")
    for r in read("shard_rows") for c in [[int(v) for v in r["rows_per_shard"].split(",")]]])


def grouped(name, *key):
    result = collections.defaultdict(list)
    for row in read(name):
        result[tuple(row[k] for k in key)].append(row)
    return result


def values(group, column):
    return [float(row[column]) for row in group]


print("## Writes\n")
load, merge, insert = grouped("load", "layout"), grouped("merge", "layout"), grouped("insert", "workload", "layout")
print("Medians (min-max).\n")
table(("Bulk load of hits", "Rows/s", "CPU, s", "Parts written", "RADOS write requests"),
      [(k[0], spread(values(g, "rows_per_second"), 0), spread(values(g, "cpu_seconds")), g[0]["parts_written"], g[0]["rados_write_requests"]) for k, g in load.items()])
table(("Merge", "Parts", "`OPTIMIZE FINAL`, s", "Sum of the merges, s", "Uncompressed MiB per second of merge", "CPU, s"),
      [(k[0], f"{g[0]['parts_before']} -> {g[0]['parts_after']}", spread(values(g, "optimize_seconds")), spread(values(g, "merge_seconds_total")),
        spread(values(g, "mib_per_merge_second")), spread(values(g, "cpu_seconds"))) for k, g in merge.items()])
table(("INSERT", "Layout", "p50, ms", "p99, ms", "Parts per INSERT", "RADOS writes per INSERT"),
      [(*k, spread(values(g, "p50_ms")), spread(values(g, "p99_ms")), f"{median(values(g, 'parts_written')) / float(g[0]['inserts']):.2f}",
        f"{median(values(g, 'rados_write_requests')) / float(g[0]['inserts']):.1f}") for k, g in insert.items()])

print("## Decision rule\n")
WIN, LOSS = 0.90, 1.05


def judge(data):
    """1: buckets win, -1: logical ranges win, 0: neither. Sum and geometric mean must agree, in the medians and in every round."""
    ratios, rounds = data.ratios("hot"), [r for pair in data.round_ratios("hot") for r in pair]
    if max(ratios) <= WIN and max(rounds) < 1:
        return 1
    if min(ratios) >= 1 / WIN and min(rounds) > 1:
        return -1
    return 0


verdicts = {"ClickBench": judge(click), "TPC-H": judge(tpch)}
lines = []
for name, data in (("ClickBench", click), ("TPC-H", tpch)):
    s, g = data.ratios("hot")
    lines.append((f"{name} hot, sum / geometric mean", f"{s:.2f} / {g:.2f}", {1: "buckets win", -1: "logical wins", 0: "neither wins"}[verdicts[name]]))
not_worse = all(max(d.ratios("hot")) <= LOSS for d in (click, tpch))
reads = not_worse and max(verdicts.values()) == 1

guards = []


def guard(name, value, bound):
    guards.append(value <= bound)
    lines.append((f"Guard: {name}", f"{value:.2f} (at most {bound})", "pass" if value <= bound else "FAIL"))


guard("ClickBench cold, sum", click.ratios("cold")[0], 1.10)
guard("ClickBench cold, geometric mean", click.ratios("cold")[1], 1.10)
guard("bulk load, time", median(values(load[A,], "rows_per_second")) / median(values(load[B,], "rows_per_second")), 1.25)
guard("merge, time per MiB", median(values(merge[A,], "mib_per_merge_second")) / median(values(merge[B,], "mib_per_merge_second")), 1.25)
for workload in dict.fromkeys(k[0] for k in insert):
    guard(f"{workload} p99", median(values(insert[workload, B], "p99_ms")) / median(values(insert[workload, A], "p99_ms")), 1.25)
table(("Criterion, `buckets` / `logical`", "Value", "Result"), lines)
if reads and all(guards):
    outcome = "1: buckets win"
elif reads:
    outcome = "2: buckets win the reads, a write or cold-read guard fails"
else:
    outcome = "3: buckets do not win"
print(f"**Outcome {outcome}.**\n")

print("## Per query\n\nMedians in ms; rows and MiB from RADOS of the last run of the kind, all shards.\n")
for title, data in (("ClickBench, 4 shards", click), ("TPC-H SF1, one node", tpch)):
    print(f"### {title}\n")
    hot, cold = ({layout: data.medians(kind, layout) for layout in data.layouts(kind)} for kind in ("hot", "cold"))
    header = ["Query"] + [f"hot {l}" for l in hot] + ["hot buckets / logical"] + [f"cold {l}" for l in cold] + ["cold buckets / logical"] + \
        [f"rows read {l}" for l in hot] + [f"cold MiB {l}" for l in cold]
    lines = []
    for q in hot[A]:
        lines.append([q, *(f"{hot[l][q]:.1f}" for l in hot), f"{hot[B][q] / hot[A][q]:.2f}", *(f"{cold[l][q]:.0f}" for l in cold), f"{cold[B][q] / cold[A][q]:.2f}",
                      *(f"{int(data.counters['cold', l, q]['selected_rows']):,}" for l in hot),
                      *(f"{int(data.counters['cold', l, q]['rados_read_bytes']) / 1048576:.1f}" for l in cold)])
    table(header, lines)
