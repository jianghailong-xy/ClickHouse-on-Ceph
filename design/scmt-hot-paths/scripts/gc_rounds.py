#!/usr/bin/env python3
"""Prints every GC round in a server log as TSV: `ended_ms` (Unix milliseconds) and the counters and phase times of
`GarbageCollectorRoundStats`. Unlike `system.scmt_gc`, which has only the last round, no round is missed.

Usage: gc_rounds.py <clickhouse-server.log>
"""
import re
import sys
from datetime import datetime

FIELDS = [
    ("generation", "generation"),
    ("parts_collected", "parts collected"),
    ("backlog", "backlog"),
    ("blobsets_deleted", "blobsets deleted"),
    ("blobsets_still_referenced", "blobsets still referenced"),
    ("objects_deleted", "objects deleted"),
    ("log_entries_deleted", "log entries deleted"),
    ("errors", "errors"),
    ("selection_ms", "selection ms"),
    ("collect_ms", "collect ms"),
    ("object_deletion_ms", "object deletion ms"),
    ("node_removal_ms", "node removal ms"),
    ("snapshot_truncation_ms", "snapshot/truncation ms"),
    ("preparation_ms", "preparation ms"),
    ("horizon_ms", "horizon ms"),
    ("global_cleanup_ms", "global cleanup ms"),
    ("orphan_scan_ms", "orphan scan ms"),
    ("round_ms", "round ms"),
]

print("\t".join(["ended_ms"] + [name for name, _ in FIELDS]))
with open(sys.argv[1], encoding="utf-8", errors="replace") as log:
    for line in log:
        if "GC round done: " not in line:
            continue
        ended = datetime.strptime(line[:26], "%Y.%m.%d %H:%M:%S.%f")
        stats = {}
        for item in line.rstrip("\n").split("GC round done: ", 1)[1].split(", "):
            match = re.fullmatch(r"(.+) (\S+)", item)
            stats[match[1]] = {"true": "1", "false": "0"}.get(match[2], match[2])
        print("\t".join([str(int(ended.timestamp() * 1000))] + [stats[key] for _, key in FIELDS]))
