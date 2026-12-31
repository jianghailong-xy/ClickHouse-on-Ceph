# Keeper sizing at 500 thousand parts (`P1.25`)

Run of 2026-12-24, 20:20–21:59 UTC, on a dedicated machine. Raw rows: [`sizing.jsonl`](sizing.jsonl). Driver and load
generator: `utils/keeper-bench/scmt/` (`sizing.py`, `scmt_keeper_bench.cpp`). It answers the questions that the prototype
`P0.9` ([`report.md`](report.md)) left open.

## Summary

| Question | Result |
|----------|--------|
| Memory per active part, log truncated, one part per insert | **2.1 KB** in a running Keeper (2.7 KB with its deduplication hash); 1.5 KB (2.1 KB) after a restart. The R3 trigger of 1.5 KB is met |
| The target state in one Keeper: 500,000 parts, 10,000 tables, 50 nodes | **2.4 GB** resident, 3.3 GB at the peak |
| Commit latency (`M-INSERT`) at 500 inserts/s | median **1.0 ms**, unchanged from 0 to 1,000,000 parts |
| Longest commits | **grow with the number of parts**, up to 0.5 s at 1,000,000: Keeper's own snapshots. Without snapshots the longest commit is below 6 ms |
| Capacity, one server | about **3,000 inserts/s** with their whole life cycle (92,000 write operations/s) at 500,000 parts; 12% less at 1,000,000 parts than at 0 |
| Capacity, three servers on one host | about 2,200 inserts/s (68,000 write operations/s) at 100,000 parts |
| Reader updates at 10,000 tables × 50 nodes, every 60 s | 1,667 operations/s, 1.8–2.4% of the capacity: the 10% rule passes. Every 30 s would pass too (3.6–4.9%) |
| Idle tables | about 0.05 requests/s per table and node, about 25,000/s at 10,000 tables × 50 nodes. One server answered 655,000/s at most. It was 2.6 per table, 1.3 million/s, when this report was written (fixed on 2026-12-26) |
| Garbage collection by one thread | about **170 removed parts/s**, enough for about 155 one-part inserts/s |
| Real GC after the follow-up, 16 workers | **340.9–366.5 removed parts/s** on local NVMe; **835.4 parts/s** with only the object store on tmpfs, above the current roughly 790 removals/s but below the 1,000 parts/s target |
| Real GC on RADOS (2026-12-31), one OSD | **702–770 removed parts/s** with 16 workers, 1,001–1,036 with 64, when nothing else runs. Next to about 590 inserts/s it falls behind with the defaults |

**Does the 10,000-table, 50-node deployment fit one Keeper cluster?** Yes: its memory, its writes, and since 2026-12-26 also the reads of its
idle tables, by extrapolation from one server with 500 tables.

The design names no target insert rate in numbers. This report therefore gives the latency at 100, 500 and 1,000 inserts per
second and the capacity.

## Conditions

- One `n2-standard-16` virtual machine (16 vCPU Intel Xeon 2.8 GHz, 64 GB), Linux 7.0, no other load, no swap. Keeper data
  on a local NVMe disk, 4 KiB write plus `fdatasync`: 0.30 ms. Linux pressure stall information showed no wait for memory in any row.
- Release build of `6c2c4d4c0d51`. The client runs on the same machine. `P1.16`, merged later, adds no Keeper write to a commit: its
  tombstones are objects of the meta store.
- One Keeper server with `force_sync`, default coordination settings except the timeouts, unless stated.
- The rows of the `pauses` scenario were measured after the others with the same binaries.

## Method

`scmt_keeper_bench` links the engine and calls its own code: `Blobset::create`, `InsertCommit`, `assignMerges`, `claimMergeAssignment`,
`MergeCommit`, `CatalogLogTailer`, `NodeRegistry`. So the expected-version checks, create-if-absent, sequential nodes, watches and
heartbeats that `P0.9` approximated are the real ones. The transactions of the GC, of the readers and of the log truncation are
repeated with real records, versions and `GC-FENCE`.

A load has the whole life of a part: insert (intent and commit), a merge of every 10 parts, collection of the removed parts, deduplication
cleanup, snapshot pointers and log truncation. So the number of parts stays constant during a load, and the capacity is one that lasts. An
insert has one part. "Open loop" sends inserts at a fixed rate and counts the wait of a late one; "closed loop" sends the next insert when the
previous one ends. Numbers are medians of 3 repetitions of 20 s (60 s with reader updates every 60 s), with the range where it matters.

Check against a real server (`engine` scenario): 5,000 inserts made exactly 7.0 znodes per part (part, blobset, `refs`, reference, deduplication
hash, two log entries), the same as the generator.

## Memory

Bytes of resident memory per part, 500,000 parts in 100 tables, minus an empty catalog. "Running" is what an operator sees; "restarted" is after a restart,
which loads a snapshot into fresh memory.

| What is in Keeper | One part per insert, running / restarted | 16 parts per insert | One part per insert, `use_lsmt_storage` |
|---|---|---|---|
| parts, deduplication hashes, whole log | 3,370 / 2,810 | 2,930 / 1,910 | 1,970 / 1,170 |
| parts, deduplication hashes | 2,700 / 2,050 | 1,840 / 1,300 | 1,800 / 1,180 |
| parts only | **2,130 / 1,470** | 1,370 / 930 | 1,470 / 980 |

- `P0.9` measured 2,233 B: confirmed. **Risk R3 fired for memory**, but the consequence is small: 1,000,000 parts with their hashes took 3.0 GB.
- A log entry takes 0.34–0.38 KB (the prototype assumed larger entries: 0.9 KB). A deduplication hash takes about 0.6 KB.
- A table takes 33 KB (18 KB after a restart). A watch takes about 0.16 KB.
- `use_lsmt_storage` saves about a third. It was as fast at 100,000 parts, but a restart took 5–10 s instead of 2–3 s. It is not
  needed at the target.

Target state in one Keeper (`target` scenario):

| State | Resident memory |
|-------|-----------------|
| 10,000 tables | 0.5 GB |
| and 500,000 parts with hashes | 2.1 GB (1.4 GB after a restart) |
| and 500,000 reader nodes, 2,500,000 watches | 2.4 GB |
| after all loads | 2.5 GB, peak 3.3 GB |

**Sizing:** give each Keeper server 8 GB for the target. The restart of a server with 1,000,000 parts took 3.4 s.

## Commit latency and capacity against the number of parts

`M-INSERT`, milliseconds. The range is over the repetitions.

| Parts | 100/s: p50, p99 | 500/s: p50, p99 | 1,000/s: p50, p99 | Longest at 1,000/s | Capacity, inserts/s (128 clients) |
|---|---|---|---|---|---|
| 0 | 0.9, 1.6 | 0.9, 2.8 | 1.1, 3.3 | 73 | 3,330 |
| 100,000 | 0.9, 1.7 | 0.9, 2.9 | 1.1, 3.3 | 86 | 3,260 |
| 250,000 | 0.9, 1.6 | 1.0, 2.8 | 1.1, 4.1 (3.5–7.5) | 103 | 3,130 |
| 500,000 | 0.9, 2.1 | 1.0, 4.5 (2.7–6.7) | 1.1, 7.4 (3.9–12.5) | 132 (104–295) | 3,050 |
| 1,000,000 | 0.9, 2.3 (2.3–86) | 1.0, 2.8 (2.8–7.7) | 1.2, 57 (13–71) | 495 | 2,940 |

A whole insert is an intent and a commit, so twice that: 2.0 ms at the median at 500/s. One client alone gets 510–550 inserts/s at every size.

**The pauses are Keeper snapshots.** The same load at 500,000 parts and 1,000 inserts/s, four times each (`pauses` scenario):

| Setting | p99 of the commit | Longest commit |
|---------|-------------------|----------------|
| default (`snapshot_distance` = 100,000) | 3.5–12.4 ms | 62–266 ms |
| no snapshots | 3.3–3.4 ms | **4.6–5.6 ms** |
| `write_log_entry_version` = 1 (batched log entries) | 3.0–13.0 ms | 4–453 ms |

A Keeper snapshot copies the whole state, so the pause grows with the number of znodes, and at 1,000 inserts/s 100,000 log entries take
only seconds. A larger `snapshot_distance` makes the pauses rarer, not shorter, at the price of a longer log to replay.

The final commit of `ATTACH` with 1,000,000 parts in the catalog: 1,000 parts 54 ms, 10,000 parts 523 ms (`P0.9`: 43 and 500 ms).

### Disk, replication and settings

100,000 parts; median of 3.

| Variant | Commit p50 at 500/s | One client, inserts/s | Capacity, inserts/s |
|---------|--------------------|-----------------------|---------------------|
| one server | 0.9 ms | 550 | 3,250 |
| without `fsync` (not a safe setting; shows the disk's share) | 0.5 ms | 1,070 | 3,280 |
| three servers on one host | 1.5 ms | 360 | 2,170 |
| `use_lsmt_storage` | 0.9 ms | 560 | 3,380 |
| `write_log_entry_version` = 1 | 0.9 ms | 560 | **3,850** |

The disk decides the latency, not the capacity. Batched log entries give 18% more capacity, and are safe once every server of the Keeper cluster knows the format.

## Reader updates (protocol section 10.4.1)

500,000 reader nodes of 50 nodes and 10,000 tables, 500 inserts/s in the background.

| Interval, share of changed tables | Operations/s | Part of the capacity of one server (92,000/s) | of three servers (68,000/s) | Commit p50 |
|---|---|---|---|---|
| none | 0 | | | 0.9 ms |
| 60 s, 0.2 | 1,667 | 1.8% | 2.4% | 0.9 ms |
| 30 s, 0.2 | 3,333 | 3.6% | 4.9% | 1.0 ms |
| 60 s, 1.0 | 8,333 | 9.0% | **12.2%** | 1.0 ms |

- **The default of 60 s stays.** The design's 10,000-table row passes the 10% rule against the capacity of the real commit mix, which `P0.9` could not show. 30 s
  would pass as well, but gives nothing that the design needs, and 60 s leaves room for deployments where most tables change.
- At full load, reader updates every 60 s lowered the insert capacity from 3,110 to 2,820 inserts/s (9%).
- Reader updates alone reach 150,000 operations/s.

## Idle tables

A real server (`engine` scenario), tables without any insert or query, 120 s each:

| Idle tables | Keeper requests/s from one node | per table |
|---|---|---|
| 0 | 0 | |
| 100 | 333 | 3.3 |
| 500 | 1,532 | 3.1 |

This includes a GC round every 30 s, which only one node of an installation does. Without GC (50 tables, a separate run on the development machine that
counted requests by component) it is **2.6 requests/s per table**: `CatalogLogTailer` 1.6, which repeats its reads every 5 s although its watches are armed, and
`StorageSharedCatalogMergeTree::scheduleDataProcessingJob` 1.0, which refreshes the election and lists the merge queue.

At 10,000 tables and 50 nodes this extrapolates to about 1.3 million requests/s. What one Keeper does with such reads beside 500 inserts/s, at the target state:

| Re-checks of tables per second, offered | Keeper requests/s | Commit p50 | Commit p99 |
|---|---|---|---|
| 0 | 6,900 | 0.9 ms | 3–11 ms |
| 2,000 | 23,000 | 1.1 ms | 3–20 ms |
| 10,000 | 87,000 | 1.0 ms | 26 ms |
| 100,000 | 655,000 (81,000 re-checks answered) | **13.9 ms** | 25–54 ms |

With these rates one Keeper server carried about 30,000 pairs of table and node, which is what the 87,000-request row carries.

**After the fix** (2026-12-26). Nodes rely on their watches, and check them with three small requests per table and minute; background GC rounds leave out tables without
changes. The same scenario on the development machine (24 cores, other load), before and after:

| Idle tables | Before, requests/s | per table | After, requests/s | per table |
|---|---|---|---|---|
| 0 | 0 | | 0 | |
| 100 | 319 | 3.19 | 14.2 | 0.142 |
| 500 | 1,425 | 2.85 | 29.6 | 0.059 |

GC makes one complete pass, about 12 requests, over each new table, and in the row of 100 tables this pass falls into the 120 s. Afterwards 100 tables cost 0.054 requests/s each on
average over 4 minutes (0.036 to 0.076 in windows of 30 s), GC included. At 10,000 tables and 50 nodes, 3 requests per minute, table and node make about 25,000 requests/s, less than the 87,000-request row above.
A multi-read counts as one request, as Keeper counts it. The check of the log applier reads four nodes, that of the election one or two, and GC reads four nodes per table and
round, 250 tables in one request.

**Active tables.** Every node that serves a table reads each commit: about 11 requests per insert and node. With 10 nodes, 500 inserts/s made
62,000 requests/s and the median commit took 1.1 ms; the capacity fell from 3,400 to 2,300 inserts/s.

## Garbage collection

One thread, as the engine had before the follow-up (`collector` scenario): the Keeper steps of a removed part take 5.4 ms at the median. At 100 inserts/s it kept up; at 200 inserts/s
(about 220 removed parts/s) it reached 171 parts/s and fell behind. The real GC also deletes the objects and writes tombstones, so its limit is lower.
With 128 collectors the same Keeper collected over 3,000 parts/s, so Keeper is not the limit. A follow-up task covers it.

The final follow-up measured the real collector on the `P1.27` harness on the dedicated `ch-ceph-bench` machine at commit
`a0295f737037`, including project tip `abfe04810aef`. It used the default 16 workers, batches of 100, one blobset per part, local object
storage and embedded Keeper, and no profiler. Sixteen clients prepared 22,000 parts per run; collection started after `loadavg_1m` fell below
4. Every run removed every part, blobset and nine objects per part, including journals, commit records and tombstones, with zero errors.
The measured path retained the per-table `PASS-CHECK`s in the fenced writes.

Three low-load repetitions on local NVMe collected the 12,000 parts of two continuation rounds in **35,205, 32,829 and 32,739 ms**:
**340.9, 365.5 and 366.5 parts/s**. Object deletion took **31,308, 29,008 and 29,110 ms**, respectively; selection took 39, 40 and 35 ms,
collection 301, 271 and 277 ms, and node removal 112, 106 and 100 ms. This misses the 1,000 parts/s target and the current insert path's
roughly 790 removals/s.

Moving only the object store to tmpfs, with the same collector and Keeper, collected 12,000 continuation parts in **14,365 ms**: **835.4
parts/s**, about **759.5 one-part inserts/s** at 1.1 removed parts per insert. Object deletion fell to 10,711 ms, while selection, collection
and node removal took 41, 277 and 108 ms. This exceeds the current roughly 790 removals/s and isolates the remaining gap to local object
deletion. It does not show that the default configuration reaches 1,000 parts/s.

On a `rados` disk (2026-12-31, the same machine, one BlueStore OSD without replication) three low-load repetitions sustained **747.2, 770.4 and 701.8
parts/s** with the default 16 workers, and 1,035.5, 1,001.0 and 1,022.7 with 64. Object deletion is again the limit (77–82% of the rounds with 16 workers), not
Keeper. Next to about 590 one-part inserts/s on eight tables GC collected 181 parts/s with 16 workers while 651 were removed, and the backlog grew to 113,161 parts
in 240 s; at 211 inserts/s on one table it stayed below 16,500. The backlog matters for Keeper: its blobsets and removal records stay
there until they are collected. The [follow-up](orbit-task:35O4k7DtKIulzGncOznGk) covers it.

Complete phase totals, per-round timestamps, raw rows and environments: `design/scmt-hot-paths/README.md`, section "Concurrent GC and its
measured limit" and "GC on RADOS", and its result directories `2026-12-28-gc-phase-*` and `2026-12-31-gc-rados-*`.

An insert costs about 32 write operations over its life: 12 for the insert itself, 14 for the collection of the parts, the rest for merges, truncation and
deduplication cleanup.

## The follow-ups of `P0.9`

| Follow-up | Answer |
|-----------|--------|
| Memory per part on dedicated hardware with the real znodes | 2.1 KB: confirmed, above the trigger |
| Does commit latency grow with the number of parts? | The median does not. Pauses during Keeper snapshots do |
| The combined target state, and 1,000,000 parts | Both ran in one Keeper: 2.4 GB, and 3.0 GB for 1,000,000 parts in 100 tables |
| Does the 10,000-table, 50-node deployment need several Keeper clusters? | No. The reads of idle tables were too many until 2026-12-26 |
| Approximations of the prototype | Replaced by the engine's own transactions |

## What this does not show

- Three Keeper servers on separate hosts. The three-server rows share one machine and one disk and have no network between them; the numbers of a real cluster differ
  in both directions.
- 50 real servers. The reader nodes, watches and re-checks of 50 nodes come from one client process. The requests of idle tables at 50 nodes are extrapolated from one
  server with at most 500 tables.
- Reads spread over followers. All sessions were on the leader, or on the only server.
- Object storage. No blobs, manifests or snapshot objects were written, and no object was deleted.
- Snapshot pauses with `use_lsmt_storage` at 500,000 parts, or with a larger `snapshot_distance`.
- The combined state with 1,000,000 parts: that run had 200 tables and no reader nodes.
