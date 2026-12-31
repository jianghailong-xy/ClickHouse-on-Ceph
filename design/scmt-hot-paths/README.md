# `SharedCatalogMergeTree` hot-path performance tests and benchmarks (`P1.27`) {#scmt-hot-paths}

Measurements of the `SharedCatalogMergeTree` engine's hot paths for work item `P1.27` (`design/clickhouse-on-ceph-plan.md` section 3), taken on 2026-12-26.

## Hardware and software {#hardware}

Recorded in [`results/2026-12-26-workstation/env.txt`](results/2026-12-26-workstation/env.txt):

- Host: `workstation`, Linux `7.2.12+deb13-amd64`, 24-core Intel(R) Core(TM) Ultra 7 270K Plus, 79.8 GiB RAM.
  A resident `VLLM::Worker_TP` service ran on the host during measurements (`loadavg_1m` is recorded per repetition in every TSV: 10.58–22.58 across runs).
- Binary: in-tree Release build (`build/programs/clickhouse`, version `27.1.1.1`, `clang-23`, `USE_MUSL=ON`, `ENABLE_THINLTO=0`, `ENABLE_RUST=OFF`), built at commit `0cfa7c3cc9ecb1fb23e31bf754fd4b1ccb8e7992`. This is the original baseline below; follow-up sections name their own commits and build options.
- Storage: `local_blob_storage` (`scmt_local_disk`, `scmt_shared_disk`, `scmt_gc_disk`, `scmt_orph_disk`) and embedded ClickHouse Keeper on loopback.

## Single-server `tests/performance/*.xml` suites {#perf-xml}

Run via `tests/performance/scripts/perf.py` (`--min-runs 7 --cap 7 --cap-fast 7`, job `bgj_661b581aba7d`) against a single `clickhouse-server` with embedded Keeper (`scmt_local_disk`).

| Test | Workload | Runs | Median (ms) | Min–Max (ms) | Raw TSV |
|---|---|---:|---:|---:|---|
| [`scmt_many_small_parts.xml`](../../tests/performance/scmt_many_small_parts.xml) | 512 wide parts, 2,097,152 rows (after `DETACH`/`ATTACH`): `MergeTree` vs `SharedCatalogMergeTree` | 7 | | | [`scmt_many_small_parts.tsv`](results/2026-12-26-workstation/scmt_many_small_parts.tsv) |
| — Q0 (`MergeTree`, `p < 64`) | Partition-pruned subset | 7 | 4.02 | 3.46–24.22 | |
| — Q1 (`SharedCatalogMergeTree`, `p < 64`) | Partition-pruned subset (manifests) | 7 | 3.79 | 3.63–4.85 | |
| — Q2 (`MergeTree`, full scan) | Full scan over 512 parts | 7 | 11.43 | 10.44–29.57 | |
| — Q3 (`SharedCatalogMergeTree`, full scan) | Full scan over 512 parts (manifests) | 7 | 15.77 | 14.63–16.63 | |
| — Q4 (`MergeTree`, `k % 17 = 0`) | Selective filter over 512 parts | 7 | 16.81 | 16.12–18.73 | |
| — Q5 (`SharedCatalogMergeTree`, `k % 17 = 0`) | Selective filter over 512 parts (manifests) | 7 | 20.23 | 20.13–21.62 | |
| [`scmt_catalog_log_apply.xml`](../../tests/performance/scmt_catalog_log_apply.xml) | `DETACH`/`ATTACH` replaying ~2,016 log entries (2,000 parts inserted + `TRUNCATE`, 10 active parts loaded, no snapshot) | 7 | 60.73 | 54.09–70.34 | [`scmt_catalog_log_apply.tsv`](results/2026-12-26-workstation/scmt_catalog_log_apply.tsv) |
| [`scmt_snapshot_load_parts.xml`](../../tests/performance/scmt_snapshot_load_parts.xml) | `DETACH`/`ATTACH` loading 1,100 parts from a published catalog snapshot | 7 | 221.03 | 200.90–238.69 | [`scmt_snapshot_load_parts.tsv`](results/2026-12-26-workstation/scmt_snapshot_load_parts.tsv) |

Observations:

- Manifest-based part storage (`SharedCatalogMergeTree`) matches `MergeTree` on partition-pruned queries (3.79 ms vs 4.02 ms) and is ~20–38% slower on full scans and selective filters over 512 small parts on `local_blob_storage` (15.77 ms vs 11.43 ms; 20.23 ms vs 16.81 ms), with tighter run-to-run spread.
- Catalog log apply on attach replays ~2,016 log entries (with 10 active parts) in 60.73 ms median (~33,200 log entries/s).
- Loading 1,100 parts from a published catalog snapshot on attach takes 221.03 ms median (~4,977 parts/s).

## Insert commit latency under concurrency {#insert-concurrency}

Measured with `clickhouse benchmark` (`--async_insert 0`, 200–400 distinct single-row `INSERT`s per repetition, 3 repetitions per configuration, job `bgj_317c3ee6ce8d`) on 1-node and 3-node clusters sharing embedded Keeper on node 1 and `scmt_shared_disk` (`local_blob_storage`). Server-side `query_duration_ms`, `ProfileEvents`, and `loadavg_1m` are recorded in [`insert_concurrency.tsv`](results/2026-12-26-workstation/insert_concurrency.tsv).

| Nodes | Engine | Clients | QPS median (min–max) | p50 ms (min–max) | p99 ms (min–max) | `FileSync` count | `FileSync` p50 ms |
|---:|---|---:|---|---:|---:|---:|---:|
| 1 | `ReplicatedMergeTree` | 1 | 79.3 (68.3–79.8) | 10.0 (10.0–12.0) | 40.0 (37.0–47.0) | 0.0 | 0.00 |
| 1 | `ReplicatedMergeTree` | 4 | 246.9 (244.7–255.7) | 12.0 (11.0–12.0) | 45.0 (21.0–49.0) | 0.0 | 0.00 |
| 1 | `ReplicatedMergeTree` | 16 | 761.6 (758.5–768.8) | 12.0 (12.0–13.0) | 56.0 (48.0–58.0) | 0.0 | 0.00 |
| 1 | `ReplicatedMergeTree` | 32 | 1254.5 (1117.5–1288.7) | 12.0 (11.0–15.0) | 31.0 (30.0–32.0) | 0.0 | 0.00 |
| 1 | `SharedCatalogMergeTree` | 1 | 17.4 (16.6–17.5) | 52.0 (52.0–54.0) | 112.0 (109.0–116.0) | 8.0 | 27.21 |
| 1 | `SharedCatalogMergeTree` | 4 | 16.6 (12.8–50.3) | 73.0 (71.0–81.0) | 866.0 (133.0–1283.0) | 8.0 | 44.21 |
| 1 | `SharedCatalogMergeTree` | 16 | 103.2 (96.1–113.2) | 145.0 (129.0–156.0) | 227.0 (205.0–240.0) | 8.0 | 43.34 |
| 1 | `SharedCatalogMergeTree` | 32 | 82.3 (78.7–85.8) | 383.0 (332.0–398.0) | 555.0 (498.0–569.0) | 8.0 | 44.49 |
| 3 | `ReplicatedMergeTree` | 1 | 70.5 (68.9–77.5) | 11.0 (11.0–11.0) | 47.0 (41.0–50.0) | 0.0 | 0.00 |
| 3 | `ReplicatedMergeTree` | 4 | 247.4 (241.9–268.1) | 11.0 (10.0–12.0) | 46.0 (32.0–50.0) | 0.0 | 0.00 |
| 3 | `ReplicatedMergeTree` | 16 | 733.4 (729.6–744.5) | 12.0 (11.0–15.0) | 59.0 (39.0–72.0) | 0.0 | 0.00 |
| 3 | `ReplicatedMergeTree` | 32 | 1261.7 (984.1–1313.9) | 13.0 (12.0–15.0) | 23.0 (20.0–49.0) | 0.0 | 0.00 |
| 3 | `SharedCatalogMergeTree` | 1 | 17.5 (12.1–17.6) | 52.0 (52.0–52.0) | 120.0 (118.0–530.0) | 8.0 | 29.19 |
| 3 | `SharedCatalogMergeTree` | 4 | 54.4 (52.4–54.9) | 64.0 (64.0–67.0) | 138.0 (130.0–158.0) | 8.0 | 41.59 |
| 3 | `SharedCatalogMergeTree` | 16 | 99.2 (30.2–142.3) | 112.0 (72.0–341.0) | 394.0 (275.0–2094.0) | 8.0 | 53.05 |
| 3 | `SharedCatalogMergeTree` | 32 | 136.8 (135.9–140.5) | 79.0 (76.0–89.0) | 602.0 (580.0–627.0) | 8.0 | 43.09 |

Where the time goes (200 single-client `SharedCatalogMergeTree` inserts with 1 ms `Real` `system.trace_log`, job `bgj_10e3038ad5a0`; raw outputs in [`insert_profile_summary.txt`](results/2026-12-26-workstation/insert_profile_summary.txt) and [`insert_profile_stacks.txt`](results/2026-12-26-workstation/insert_profile_stacks.txt)):

- **Keeper requests**: `400` `ZooKeeperTransactions` (`400` `ZooKeeperMulti` / `ZooKeeperMultiWrite`, `0` `ZooKeeperSync`, `0` `ZooKeeperGet`, `0` `ZooKeeperExists`, `0` `ZooKeeperCreate`) — exactly 2 `multi` writes per insert (`M-INTENT` and `M-INSERT`).
- **`fsync` in `CatalogMetaStorePlain`**: `1,600` `FileSync` calls, `8` per insert: 6 records of the blobset journal for the blobs of the part, 1 record for its manifest, and the manifest itself, one after another. `LocalObjectStorage` does not sync the part files here. They took `45,766.79 ms` of `73,655 ms` total query duration (**62.1%**).
- **The two Keeper `multi`**: about **28%** of the time (`12,731` + `7,919` samples of 1 ms: 17.3% waits in `catalogMulti` and 10.8% in `catalogTryMulti`).
- **`CatalogLogTailer::waitForPosition`**: about **4%** (`3,059` samples): the insert waits until its own log entry is applied.
- **The rest, about 6%**: `open`, `mkdir` and `link` of the objects, `syncWorkingSet`, compression.
- **The profiler distorts this**: `p50` rose from 52 ms to 245 ms, because the `Real` profiler sampled every thread of the query each 1 ms. The next section has profiles with a period of 20 ms.
- **Scope of comparison**: the 8 `fsync`s belong to `CatalogMetaStorePlain` on `local_blob_storage`, so this comparison with `ReplicatedMergeTree` (0 `fsync`s on local disk) does not predict S3 or Ceph/RADOS. The number of sequential round trips to the storage does: each is a `PUT` on S3 and an omap write on RADOS.

## Batched journal writes {#batched-journal-writes}

The profile above led to a change: `BlobsetJournal` records the keys of new blobs in blocks, with the keys of the manifests in the first block (`design/clickhouse-on-ceph.md`, section 5.6), instead of one by one.

### Size of the blocks {#journal-block-size}

Writes to the journal / recorded keys that are never used, by the number of files of a part (simulated; the write of the key of the manifest, which every part needed before, is left out of the first row):

| Blocks | 6 files | 9 | 28 | 206 | 2,000 | 10,000 |
|---|---:|---:|---:|---:|---:|---:|
| 1 (before) | 6 / 0 | 9 / 0 | 28 / 0 | 206 / 0 | 2,000 / 0 | 10,000 / 0 |
| 8 | 1 / 2 | 2 / 7 | 4 / 4 | 26 / 2 | 250 / 0 | 1,250 / 0 |
| 64 | 1 / 58 | 1 / 55 | 1 / 36 | 4 / 50 | 32 / 48 | 157 / 48 |
| 512 | 1 / 506 | 1 / 503 | 1 / 484 | 1 / 306 | 4 / 48 | 20 / 240 |
| **8, doubled up to 512** | **1 / 2** | **2 / 15** | **3 / 28** | **5 / 42** | **9 / 40** | **25 / 232** |
| 16, doubled up to 512 | 1 / 10 | 1 / 7 | 2 / 20 | 4 / 34 | 8 / 32 | 24 / 224 |
| 8, multiplied by 4 up to 512 | 1 / 2 | 2 / 31 | 2 / 12 | 4 / 474 | 7 / 216 | 23 / 408 |
| 8, doubled up to 4,096 | 1 / 2 | 2 / 15 | 3 / 28 | 5 / 42 | 8 / 40 | 11 / 2,280 |

GC sends a deletion for every recorded key, and small parts are the most frequent, so the first block is 8 and not 16: GC deletes 9 keys for a part with 6 files instead of 17. A block of 512 keys is a journal value of about 50 KB, and fits into one omap operation of the RADOS layout (at most 1,000 entries).

### Before and after {#journal-before-after}

Host and commands as above; `env.txt` of each directory has the binaries: before is commit `069cc65ed150`, after is `d6ab3ca314ed`, both with the same build options. Three rounds, in which the two binaries alternate, with 2 repetitions each, so 6 per row (job `bgj_c65acdfa7d8e`): median (min–max). `ReplicatedMergeTree` does not use the changed code, and shows the noise. Raw rows: [`before`](results/2026-12-26-workstation-journal/before), [`after`](results/2026-12-26-workstation-journal/after).

An insert of one row into two columns writes 6 blobs and a manifest. Writes to the journal per insert: **7 before, 1 after**.

| Nodes | Engine | Clients | Inserts/s before | Inserts/s after | p50 ms before | p50 ms after | p99 ms before | p99 ms after | `fsync` before → after | `fsync` ms (p50) before → after |
|---:|---|---:|---|---|---|---|---:|---:|---:|---:|
| 1 | `SharedCatalogMergeTree` | 1 | 18.1 (17.6–18.7) | 39.7 (10.4–45.2) | 52 (51–54) | 23 (20–49) | 78 | 41 | 8 → 2 | 24.4 → 7.0 |
| 1 | `SharedCatalogMergeTree` | 4 | 58.1 (24.4–59.9) | 107.2 (102.5–114.4) | 63 (60–77) | 34 (31–35) | 92 | 50 | 8 → 2 | 37.9 → 8.9 |
| 1 | `SharedCatalogMergeTree` | 16 | 129.8 (120.3–138.7) | 142.8 (22.4–146.9) | 116 (111–128) | 108 (100–702) | 162 | 158 | 8 → 2 | 36.9 → 9.1 |
| 1 | `SharedCatalogMergeTree` | 32 | 120.4 (29.6–137.7) | 146.8 (130.8–162.4) | 260 (223–1002) | 210 (189–237) | 334 | 276 | 8 → 2 | 39.5 → 9.0 |
| 1 | `ReplicatedMergeTree` | 1 | 84.5 (78.7–93.6) | 86.5 (77.6–91.1) | 10 (9–10) | 10 (9–11) | 17 | 20 | 0 → 0 | 0.0 → 0.0 |
| 1 | `ReplicatedMergeTree` | 4 | 287.3 (250.7–296.8) | 303.9 (289.3–327.1) | 10 (10–12) | 9 (8–10) | 24 | 31 | 0 → 0 | 0.0 → 0.0 |
| 1 | `ReplicatedMergeTree` | 16 | 930.0 (837.9–975.7) | 954.8 (854.0–1019.4) | 10 (9–12) | 10 (9–12) | 23 | 29 | 0 → 0 | 0.0 → 0.0 |
| 1 | `ReplicatedMergeTree` | 32 | 1333.3 (1169.8–1427.7) | 1388.5 (1347.0–1415.4) | 10 (9–13) | 10 (9–11) | 34 | 20 | 0 → 0 | 0.0 → 0.0 |
| 3 | `SharedCatalogMergeTree` | 1 | 19.6 (19.4–19.8) | 44.3 (43.4–49.5) | 50 (49–50) | 20 (18–21) | 74 | 36 | 8 → 2 | 24.6 → 7.5 |
| 3 | `SharedCatalogMergeTree` | 4 | 61.0 (36.1–62.1) | 127.7 (121.1–130.4) | 60 (58–72) | 25 (24–28) | 90 | 49 | 8 → 2 | 39.0 → 8.6 |
| 3 | `SharedCatalogMergeTree` | 16 | 160.3 (51.9–169.8) | 184.9 (95.2–196.9) | 68 (61–150) | 31 (29–44) | 208 | 268 | 8 → 2 | 38.0 → 9.1 |
| 3 | `SharedCatalogMergeTree` | 32 | 155.8 (47.4–160.4) | 175.3 (51.3–202.2) | 73 (71–295) | 41 (34–216) | 620 | 592 | 8 → 2 | 39.5 → 9.8 |
| 3 | `ReplicatedMergeTree` | 1 | 84.4 (28.5–93.2) | 86.4 (19.0–91.0) | 9 (9–17) | 10 (9–12) | 26 | 22 | 0 → 0 | 0.0 → 0.0 |
| 3 | `ReplicatedMergeTree` | 4 | 281.6 (244.4–300.9) | 281.0 (247.4–293.9) | 10 (9–12) | 10 (10–12) | 26 | 31 | 0 → 0 | 0.0 → 0.0 |
| 3 | `ReplicatedMergeTree` | 16 | 918.9 (800.7–932.3) | 910.9 (898.9–953.8) | 10 (10–12) | 10 (10–11) | 28 | 30 | 0 → 0 | 0.0 → 0.0 |
| 3 | `ReplicatedMergeTree` | 32 | 1313.0 (1246.3–1351.5) | 1371.1 (1176.8–1383.0) | 11 (11–12) | 10 (9–12) | 28 | 25 | 0 → 0 | 0.0 → 0.0 |

An insert of one row into a wide part with 101 columns writes 305 blobs (three per column and two more) and a manifest. Writes to the journal per insert: **306 before, 6 after**.

| Nodes | Engine | Clients | Inserts/s before | Inserts/s after | p50 ms before | p50 ms after | p99 ms before | p99 ms after | `fsync` before → after | `fsync` ms (p50) before → after |
|---:|---|---:|---|---|---|---|---:|---:|---:|---:|
| 1 | `SharedCatalogMergeTree` | 1 | 0.8 (0.5–0.8) | 11.3 (7.7–11.5) | 994 (956–1301) | 86 (81–89) | 6008 | 115 | 307 → 7 | 859.0 → 19.7 |
| 1 | `SharedCatalogMergeTree` | 4 | 2.1 (1.6–2.4) | 39.4 (38.2–41.5) | 1606 (1596–1676) | 86 (80–88) | 3054 | 108 | 307 → 7 | 1468.2 → 27.6 |
| 1 | `SharedCatalogMergeTree` | 16 | 7.5 (3.4–7.9) | 93.2 (90.5–99.3) | 1928 (1669–2145) | 146 (136–149) | 2420 | 204 | 307 → 7 | 1570.9 → 30.8 |
| 1 | `SharedCatalogMergeTree` | 32 | 11.4 (5.4–12.8) | 102.3 (90.5–114.5) | 2286 (1813–4534) | 276 (232–326) | 2562 | 374 | 307 → 7 | 1675.8 → 30.8 |
| 1 | `ReplicatedMergeTree` | 1 | 21.1 (20.7–21.6) | 21.3 (20.9–22.2) | 45 (44–46) | 45 (42–46) | 60 | 57 | 0 → 0 | 0.0 → 0.0 |
| 1 | `ReplicatedMergeTree` | 4 | 72.2 (66.2–75.7) | 72.7 (70.6–80.2) | 40 (38–47) | 39 (36–44) | 56 | 56 | 0 → 0 | 0.0 → 0.0 |
| 1 | `ReplicatedMergeTree` | 16 | 235.0 (207.6–256.2) | 246.8 (240.4–262.1) | 44 (37–49) | 39 (35–43) | 62 | 59 | 0 → 0 | 0.0 → 0.0 |
| 1 | `ReplicatedMergeTree` | 32 | 332.9 (317.7–382.6) | 350.9 (290.3–382.3) | 39 (28–53) | 34 (27–73) | 98 | 94 | 0 → 0 | 0.0 → 0.0 |

### What limits the rate now {#insert-limit-after-batching}

Where the thread that writes and commits a part spends its time, in ms per insert of two columns (`profile_insert.sh`, `Real` profiler with a period of 20 ms, job `bgj_d1d4db43e59e`; `insert_profile_c<clients>_breakdown.txt` in the directories above). The profiler does not distort these: `p50` with it / without it was 52 / 54 ms and 202 / 199 ms before, 21 / 21 ms and 151 / 161 ms after, with 1 and 32 clients.

| Step | 1 client before | 1 client after | 32 clients before | 32 clients after |
|---|---:|---:|---:|---:|
| Journal | 24.2 (47%) | 3.9 (18%) | 38.6 (16%) | 4.9 (3%) |
| Manifest | 3.4 (7%) | 3.5 (17%) | 5.2 (2%) | 5.2 (3%) |
| Keeper `multi` of `M-INTENT` | 4.7 (9%) | 5.1 (24%) | 9.7 (4%) | 6.5 (4%) |
| Keeper `multi` of `M-INSERT` | 14.6 (28%) | 4.5 (21%) | 9.6 (4%) | 5.9 (4%) |
| `CatalogLogTailer::waitForPosition` | 3.2 (6%) | 2.5 (12%) | **173.5 (73%)** | **131.2 (85%)** |
| Blobs, `syncWorkingSet`, other | 1.6 (3%) | 1.7 (8%) | 2.0 (1%) | 1.5 (1%) |

- **With one client**, the insert is a chain of four round trips of 4 to 5 ms: intent, journal, manifest, commit.
- **With 16 and more clients, the log tailer of the table limits the rate**, before the change too: an insert returns when the tailer of its node has applied its log entry, and the tailer applies one entry after another, with two sequential reads from Keeper for each: the header, then the parts. Of the samples of its thread, 96% wait for these two reads (`profile_insert.sh` with `TAILER_PERIOD_NS`: [`insert_tailer_c32_tailer.txt`](results/2026-12-26-workstation-journal/after/insert_tailer_c32_tailer.txt)). At 6 to 7 ms per entry, one table gets about 150 inserts/s, however fast its objects are written. That is why the batching doubles the rate with 1 to 4 clients, but adds only 10–22% with 16 and 32. Reading several entries with one request raises this limit: see [the next section](#log-read-ahead).
- **A wide part** gains at every number of clients (9 to 19 times the rate), because its 306 sequential writes to the journal were slower than the tailer.

## Reading the catalog log ahead {#log-read-ahead}

The profile above led to the next change: `CatalogLogTailer` reads a window of log entries with one multi-read, applies all complete groups in it under one
lock, and wakes the waiting inserts once (protocol, section 10.6). The window has 4 entries at the tip, and doubles up to 512 entries or
about 1 MB while the applier is behind.

Host as above. Before is commit `c9a3d0d723b0`, after is `55a2acc172cf`, with the same build options (`env.txt`). Three rounds, in which the two binaries alternate, with
2 repetitions each, so 6 per row (job `bgj_68d1bba79df8`): median (min–max). With 16 and 32 clients a repetition has 800 inserts, and not 400 as
in the sections above, because 400 now take only half a second. Raw rows, with the number of the round: [`before`](results/2026-12-26-workstation-tailer/before),
[`after`](results/2026-12-26-workstation-tailer/after).

### Inserts {#log-read-ahead-inserts}

| Nodes | Engine | Clients | Inserts/s before | Inserts/s after | p50 ms before | p50 ms after | p99 ms before | p99 ms after |
|---:|---|---:|---|---|---|---|---:|---:|
| 1 | `SharedCatalogMergeTree` | 1 | 41.7 (4.3–46.7) | 46.2 (39.1–50.0) | 22 (19–193) | 19 (17–22) | 39 | 32 |
| 1 | `SharedCatalogMergeTree` | 4 | 102.0 (91.7–111.9) | 131.1 (120.0–137.8) | 34 (31–39) | 26 (25–28) | 56 | 42 |
| 1 | `SharedCatalogMergeTree` | 16 | 158.7 (146.8–176.1) | 401.5 (84.6–427.7) | 98 (89–107) | 35 (32–191) | 146 | 61 |
| 1 | `SharedCatalogMergeTree` | 32 | 159.5 (139.3–172.4) | 726.0 (154.2–798.1) | 188 (176–203) | 38 (34–172) | 280 | 62 |
| 2 | `SharedCatalogMergeTree` | 1 | 40.4 (21.4–48.4) | 40.8 (13.7–48.1) | 22 (18–24) | 22 (18–29) | 38 | 59 |
| 2 | `SharedCatalogMergeTree` | 4 | 109.9 (91.4–118.1) | 125.7 (117.7–130.9) | 30 (28–32) | 26 (25–29) | 60 | 44 |
| 2 | `SharedCatalogMergeTree` | 16 | 173.5 (141.2–175.3) | 426.1 (408.6–457.6) | 58 (49–119) | 31 (29–32) | 205 | 60 |
| 2 | `SharedCatalogMergeTree` | 32 | 162.5 (150.3–182.7) | 719.0 (668.3–798.4) | 62 (43–80) | 36 (31–39) | 468 | 62 |
| 1 | `ReplicatedMergeTree` | 1 | 79.7 (26.8–87.9) | 91.2 (82.2–98.5) | 10 (10–13) | 9 (9–10) | 22 | 15 |
| 1 | `ReplicatedMergeTree` | 4 | 295.3 (217.4–312.0) | 278.1 (256.2–305.3) | 10 (9–11) | 10 (9–11) | 30 | 28 |
| 1 | `ReplicatedMergeTree` | 16 | 1054.2 (195.7–1190.3) | 1162.1 (1090.8–1172.9) | 11 (9–70) | 10 (9–11) | 30 | 29 |
| 1 | `ReplicatedMergeTree` | 32 | 1870.5 (271.9–1915.7) | 1835.5 (1785.4–1907.2) | 10 (10–102) | 10 (10–10) | 26 | 26 |
| 2 | `ReplicatedMergeTree` | 1 | 85.3 (76.9–92.8) | 85.0 (79.3–93.8) | 10 (9–11) | 10 (9–10) | 18 | 18 |
| 2 | `ReplicatedMergeTree` | 4 | 266.0 (81.1–301.0) | 285.9 (256.9–294.1) | 11 (9–40) | 10 (9–11) | 31 | 29 |
| 2 | `ReplicatedMergeTree` | 16 | 1141.6 (1000.3–1215.5) | 1125.4 (968.0–1165.0) | 10 (9–12) | 10 (9–12) | 23 | 30 |
| 2 | `ReplicatedMergeTree` | 32 | 1736.5 (1620.0–1766.2) | 1634.6 (1470.7–1805.0) | 11 (10–12) | 12 (10–13) | 28 | 32 |

- **With 32 clients the rate is 4.4 to 4.6 times the rate before, on one node and on two**, and with 16 clients 2.5 times. The inserts of all nodes go through one log, so
  the limit of about 160 inserts/s was one of the table, not of a node.
- **With one client the difference is within the noise**: the insert is a chain of round trips to Keeper and the storage, and the wait for the log applier was a small part of it.
- **The minima are stalls of the disk of this shared host**, which hit both binaries and `ReplicatedMergeTree`: in the repetition with 154 inserts/s (after, one
  node, 32 clients) the `fsync` calls of an insert took 42 ms (median) instead of 8 to 17 ms. No row was left out.

### Catching up {#log-read-ahead-catch-up}

Node 1 writes 5,000 parts with 5,000 inserts and truncates the table; then node 2, which had detached the table, attaches it. `ATTACH` returns after the
log is applied: 10,002 entries in 5,002 groups. The table has no parts to load.

| | Before | After |
|---|---|---|
| `ATTACH TABLE` | 2,542 ms (2,311–2,733) | 68 ms (57–75) |
| The same query with an empty log | 39 ms (28–47) | 36 ms (32–47) |
| Requests to Keeper of the query | 10,026 | 49 |

This Keeper is on the same host and idle. The time before is that of 10,000 sequential reads, so the latency of a real network is added about 10,000 times before the change, and about 50 times after it.

### What limits the rate now {#insert-limit-after-read-ahead}

As in the section above: ms per insert of the thread that writes and commits a part, `Real` profiler with a period of 20 ms.

| Step | 32 clients before | 32 clients after |
|---|---:|---:|
| `CatalogLogTailer::waitForPosition` | **164.7 (85%)** | 7.7 (20%) |
| Keeper `multi` of `M-INSERT` | 5.4 (3%) | 7.3 (19%) |
| Keeper `multi` of `M-INTENT` | 6.5 (3%) | 6.4 (17%) |
| Manifest | 4.5 (2%) | 5.1 (13%) |
| Journal | 5.6 (3%) | 4.7 (12%) |
| Blobs, `syncWorkingSet`, the commit record, other | 6.2 (3%) | 7.2 (19%) |

- **No single step limits the rate any more.** An insert is a chain of round trips of 5 to 8 ms, to Keeper and to the storage, and 32 clients that wait about 40 ms
  for each insert cannot make more than about 800 inserts/s. The rate with more clients was not measured.
- **What is left of the wait** is the cycle of the applier. Of the samples of its thread, 59% are in the `exists` and `get` requests that set the watches and check
  `T/snapshot`, `T/dropped` and `T/log`, one after another, 21% in the multi-read of the entries, and 20% wait for work ([`insert_tailer_c32_tailer.txt`](results/2026-12-26-workstation-tailer/after/insert_tailer_c32_tailer.txt)).
  Sending these checks together would shorten the cycle, by at most the 20% that the inserts still wait.

## GC and orphan-scan throughput {#gc-orphan}

Measured with `shared_catalog.gc.interval_ms = 0`, `old_parts_lifetime_ms = 0`, `drop_delay_sec = 0`, and `reader_position_update_interval_ms = 100`, driving explicit `SYSTEM SCMT GC` rounds (3 repetitions per size).

### GC throughput (`TRUNCATE TABLE`, `orphan_scan_interval_ms = 86400000`, job `bgj_32faeb7ce713`)

Each repetition drained GC before starting, timed from the first collecting round until all `parts` were collected (`parts_collected == parts` verified). Raw rows: [`gc_throughput.tsv`](results/2026-12-26-workstation/gc_throughput.tsv).

| Parts | Reps | Rounds | Duration median ms (min–max) | Parts/s median (min–max) | Objects/s median (min–max) | Blobsets | Objects |
|---:|---:|---:|---:|---|---|---:|---:|
| 500 | 3 | 2 | 18692 (8045–19406) | 26.7 (25.8–62.2) | 187.2 (180.4–435.1) | 1 | 3500 |
| 1000 | 3 | 2 | 19914 (17185–26964) | 50.2 (37.1–58.2) | 351.5 (259.6–407.3) | 2 | 7000 |
| 2000 | 3 | 2 | 32050 (30577–47175) | 62.4 (42.4–65.4) | 436.8 (296.8–457.9) | 4 | 14000 |

Comparison with `P1.25` and bottleneck: `P1.25` measured ~170 removed parts/s for Keeper-only GC. On the full engine (`26.7–62.4` parts/s here), the bottleneck is **sequential Keeper round trips**, not object deletion (the orphan benchmark deletes 8,427–13,100 objects/s on the same disk). In the coordinator's repeat of this `gc` phase (500 and 1,000 parts, `query_profiler_real_time_period_ns = 10 ms`, 21.9–69.9 parts/s), one round over 1,000 parts issued `8,108` Keeper requests (`3,023` `multi` of which `2,018` write, `2,021` `sync`, `1,018` `exists`, `1,030` `get`, `1,016` `list`, ~8 per part) and `4` `FileSync` calls (`15 ms` total); of ~11,300 wall-clock samples, at least `5,400` (48%) were in `ZooKeeperWithFaultInjection::sync` and `3,900` (35%) in `tryMulti` called from `collectPart` and `deleteUnreferencedBlobset`, with no object-deletion stack among the most frequent. The 2–3× duration variance at the same part count (e.g. `8,045` vs `19,406 ms` for 500 parts) is not explained from the available data.

### Concurrent GC and its measured limit (`P1.25` follow-up)

The final real collector at commit `a0295f737037d5e0a5ef925acefb5a4f8e4bafc5`, including project tip `abfe04810aefcb7e2271d39fc704fe2391b46f0e`, ran on the dedicated `ch-ceph-bench` machine (`n2-standard-16`, 16 vCPU, 64 GB). It used the defaults `collection_threads = 16`, `remove_batch = 100` and `max_parts_per_table = 10000`, one blobset per part, and no profiler. The measured path includes fenced Keeper writes and per-table `PASS-CHECK`s, actual object, journal and commit-record removals, and tombstones. Sixteen clients prepared the parts; collection started only after `loadavg_1m` fell below 4. Every run removed all 22,000 requested parts and blobsets and all nine objects per part, with zero errors.

Each run had rounds of 10,000, 10,000 and 2,000 parts. The measurements below cover the 12,000 parts in the two continuation rounds after the first cap. Equivalent insert rate uses 1.1 removed parts per inserted part.

| Object store | Run | Duration ms | Parts/s | Equivalent inserts/s | Final `loadavg_1m` | Raw rows |
|---|---:|---:|---:|---:|---:|---|
| Local NVMe | 1 | 35,205 | **340.9** | 309.9 | 4.55 | [`nvme-2`](results/2026-12-28-gc-phase-nvme-2) |
| Local NVMe | 2 | 32,829 | **365.5** | 332.3 | 4.73 | [`nvme-3`](results/2026-12-28-gc-phase-nvme-3) |
| Local NVMe | 3 | 32,739 | **366.5** | 333.2 | 4.21 | [`nvme-4`](results/2026-12-28-gc-phase-nvme-4) |
| tmpfs, same Keeper and collector | 1 | 14,365 | **835.4** | 759.5 | 3.67 | [`tmpfs-map-fix`](results/2026-12-28-gc-phase-tmpfs-map-fix) |

Wall-clock phase totals for those continuation rounds, in milliseconds. Orphan scanning was zero in every run; each directory contains the per-round rows and environment as well as the summary.

| Run | Selection | Collection | Object deletion | Node removal | Snapshot / truncation | Preparation | Horizon | Global cleanup | Whole rounds |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| NVMe 1 | 39 | 301 | **31,308** | 112 | 5 | 14 | 20 | 9 | 35,310 |
| NVMe 2 | 40 | 271 | **29,008** | 106 | 6 | 14 | 19 | 12 | 32,706 |
| NVMe 3 | 35 | 277 | **29,110** | 100 | 4 | 15 | 18 | 8 | 32,855 |
| tmpfs | 41 | 277 | **10,711** | 108 | 5 | 11 | 19 | 8 | 14,398 |

**The default local-NVMe configuration misses the 1,000 parts/s target and the current insert path.** One table reaches about 720 one-part inserts/s with 32 clients, approximately 790 removed parts/s. Object deletion accounts for 29.0–31.3 s of each 32.7–35.3 s NVMe measurement, while selection, collection, node removal and the other phases are small and nearly unchanged on tmpfs.

Moving only the object store to tmpfs raises sustained collection to **835.4 parts/s**, above those 790 removals/s. This isolates the remaining gap to local object deletion and shows that the current insert rate is sustainable without that storage cost. RADOS was measured later: section [GC on RADOS](#gc-rados).

The earlier global profile (`bgj_1928a801889c`) agrees with this attribution: its largest sampled costs were the leader waiting for the worker pool, tombstone finalization and `fsync`, and the exclusive local object-removal lock. Profiling every worker itself slowed collection, so no throughput from that run is used here. Raw stacks: [`gc_profile_stacks.txt`](results/2026-12-26-gc-profile-final-16/gc_profile_stacks.txt).

### GC on RADOS (`P1.25` follow-up, 2026-12-31) {#gc-rados}

The real `GarbageCollector` on a `rados` disk, with everything it deletes: blobs in `clickhouse-data`, manifests, journals and commit records in
`clickhouse-meta`, then the tombstones and the Keeper nodes. Machine `ch-ceph-bench` (`n2-standard-16`), Ceph Squid 19.2.3 with **one BlueStore OSD on
local NVMe and no replication**, server, embedded Keeper and Ceph on the same host, so there is no network latency. The binary is a Release build of
`f25db361b266`; the product code is that of the project branch at `05714db7e158`. No product code was changed for these runs. Details of the cluster:
[`2026-12-31-gc-rados-ceph.txt`](results/2026-12-31-gc-rados-ceph.txt).

**Alone, at low load.** The same workload as above: 22,000 parts with one blobset each, rounds of 10,000, 10,000 and 2,000 parts, `remove_batch = 100`,
`max_parts_per_table = 10000`. The numbers cover the 12,000 parts of the two continuation rounds. Every run removed all 22,000 parts and blobsets and all
198,000 objects with zero errors. A listing of the pools afterwards found no object of a collected part, only the 22,000 tombstones and the state of the catalog.

| Workers | Run | Duration ms | Parts/s | Inserts/s at 1.1 | `loadavg_1m` | Raw rows |
|---:|---:|---:|---:|---:|---:|---|
| 16 (default) | 1 | 16,060 | **747.2** | 679 | 2.63 | [`gc-rados-1`](results/2026-12-31-gc-rados-1) |
| 16 (default) | 2 | 15,577 | **770.4** | 700 | 3.10 | [`gc-rados-2`](results/2026-12-31-gc-rados-2) |
| 16 (default) | 3 | 17,098 | **701.8** | 638 | 2.70 | [`gc-rados-3`](results/2026-12-31-gc-rados-3) |
| 64 | 1 | 11,589 | **1,035.5** | 941 | 2.97 | [`gc-rados-64-workers`](results/2026-12-31-gc-rados-64-workers) |
| 64 | 2 | 11,988 | **1,001.0** | 910 | 2.67 | [`gc-rados-64-workers-2`](results/2026-12-31-gc-rados-64-workers-2) |
| 64 | 3 | 11,734 | **1,022.7** | 930 | 2.97 | [`gc-rados-64-workers-3`](results/2026-12-31-gc-rados-64-workers-3) |

Phase totals of the continuation rounds, in milliseconds:

| Run | Selection | Collection | Object deletion | Node removal | Snapshot / truncation | Preparation | Horizon | Global cleanup | Orphan scan | Whole rounds |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 16 workers, 1 | 29 | 163 | **12,262** | 90 | 4 | 10 | 13 | 3 | 0 | 15,905 |
| 16 workers, 2 | 29 | 153 | **12,574** | 67 | 2 | 10 | 10 | 4 | 0 | 15,635 |
| 16 workers, 3 | 31 | 167 | **13,944** | 96 | 2 | 9 | 10 | 4 | 0 | 17,041 |
| 64 workers, 1 | 30 | 237 | **8,603** | 69 | 2 | 10 | 11 | 3 | 0 | 11,657 |
| 64 workers, 2 | 26 | 237 | **8,646** | 74 | 2 | 9 | 13 | 4 | 0 | 11,815 |
| 64 workers, 3 | 30 | 226 | **8,507** | 75 | 2 | 10 | 11 | 4 | 0 | 11,631 |

- **With its defaults GC misses both rates**: 702–770 parts/s against about 790 removed parts/s of the insert path and the goal of 1,000. It is about
  twice as fast as on local NVMe. With 64 workers, which is only a setting (`shared_catalog.gc.collection_threads`), it reaches 1,001–1,036 when nothing else runs.
- **Object deletion is the limiting phase**: 77–82% of the rounds with 16 workers, 73–74% with 64. A part costs the OSD 10 writes (9 removals and the tombstone),
  and the server 8 requests for metadata and 1 read. With 16 workers the single `kv_sync` thread of BlueStore was busy for a time equal to 99% of the
  object deletion, with about 10 transactions per commit of 1.0–1.1 ms. More workers put 15–17 transactions into a commit, which is why they help.
- **Where the workers wait** ([profile](results/2026-12-31-gc-rados-profile), wall-clock samples every 10 ms, 745.9 parts/s): removal of the manifest and the journal 29%,
  reads of the xattr `ch.count` before a removal 24%, creation of the tombstone 17%, removal of the commit record 14%, of the blobs 13%, the read of the journal 4%.
  These steps of a blobset run one after the other.
- **2.2–2.9 s of the second round are in no phase.** The profile shows the leader in `DropCommit::clearDeduplication` (`M-DEDUP-CLEAR`), which runs after the workers
  and has no timer. The workload has one partition per part, so it is the worst case for this step.

**Next to inserts.** `clickhouse benchmark` inserts one part per query for 240 s, with ordinary merges, `old_parts_lifetime_ms = 0` and `interval_ms = 30000`.
The backlog is the number of blobsets in Keeper minus the active parts. "Collected" is the mean over the time of the inserts, and object deletion the rate inside that phase.
There were no GC errors, and after the inserts every backlog drained to 0.

| Tables × clients | Workers | Inserts/s, mean | Removed parts/s | Collected parts/s | Parts/s in object deletion | Largest backlog | Trend in the second half | Drained in |
|---|---:|---:|---:|---:|---|---:|---:|---:|
| [1 × 32](results/2026-12-31-gc-rados-inserts-32) | 16 | 211 | 218 | 204 | 767–867 | 16,473 | **−30 parts/s: bounded** | 12 s |
| [8 × 16](results/2026-12-31-gc-rados-inserts-8x16) | 16 | 594 (806 → 462) | 651 | 181 | 408–569 | 113,161 | **+357 parts/s: grows** | 123 s |
| [8 × 16](results/2026-12-31-gc-rados-inserts-8x16-64-workers) | 64 | 583 (785 → 447) | 638 | 351 | 601–649 | 78,248 | −7 parts/s, see below | 86 s |

- **At the highest rate that this setup held, about 590 inserts/s, the backlog grows with the defaults.** 720 inserts/s were reached only at the beginning of a run
  (about 800/s, falling to about 450/s) and in [pilots of 45 s](results/2026-12-31-gc-rados-pilots): 740/s with 8 × 16. One table got only 211/s,
  because its merges on RADOS did not keep up and more than 1,000 active parts delay the inserts.
- **With 64 workers the backlog stopped growing at 68–78 thousand parts**, but during one long round and while the insert rate had fallen to about 450–525/s.
  This does not show that it stays bounded at 720 inserts/s.
- **Why GC falls behind.** (1) Inserts, merges and GC share the commits of one OSD: a write took 5–6 ms instead of 2 ms, and object deletion fell to 408–649 parts/s.
  (2) The leader deletes the blobsets of abandoned attempts one by one: 1,600–2,000 of them took 23–30 s of the second round.
  (3) After a round that did not reach `max_parts_per_table`, GC waits the whole `interval_ms`, although parts were removed during the round: no round ran for 25% of the time.

**What would close the gap**, without a change of a commit check, a fence, the `refs` rule, a horizon rule, the tombstone order or a durability rule:

1. More workers. Measured: 1,001–1,036 parts/s alone, not enough next to inserts.
2. No separate read of `ch.count` before a removal, or parallel reads; and the independent removals of a blobset in one window, still objects, then journal and commit record, then tombstone, then node.
3. Blobsets of abandoned attempts through the worker pool instead of the leader.
4. The next round at once when much is pending, not only after a full one.
5. More than one OSD: here one `kv_sync` thread commits everything, and it was busy for 80–91% of the time in the runs with eight tables (inserts and drain).

Only the first was measured. The others are the [follow-up task](orbit-task:35O4k7DtKIulzGncOznGk).

### Orphan-scan throughput (`orphan_scan_interval_ms = 1`, job `bgj_0e0909e130bd`)

Verified table purge in Keeper and deletion of all `bench_orph` objects before restoring `1500` / `3000` orphan objects with tombstones; verified `orphan_candidates == orphan_objects_deleted == orphan_objects`. Raw rows: [`orphan_scan_throughput.tsv`](results/2026-12-26-workstation/orphan_scan_throughput.tsv).

| Orphan objects | Scanned objects | Reps | Scan median ms (min–max) | Scan obj/s (min–max) | Recheck+Delete median ms (min–max) | Delete obj/s (min–max) |
|---:|---:|---:|---:|---|---:|---|
| 1500 | 1512 | 3 | 114 (106–134) | 13,263.2 (11,283.6–14,264.2) | 178 (163–185) | 8,427.0 (8,108.1–9,202.5) |
| 3000 | 3012 | 3 | 117 (116–147) | 25,743.6 (20,489.8–25,965.5) | 229 (218–234) | 13,100.4 (12,820.5–13,761.5) |

### Large-storage orphan scan (>= 100,000 objects, job `bgj_0e0909e130bd`)

100,000 `<uuid>/<object>` files plus anchor table objects (`100,012` scanned objects per pass). Raw rows: [`orphan_scan_large.tsv`](results/2026-12-26-workstation/orphan_scan_large.tsv).

| Target objects | Scanned objects | Reps | Scan median ms (min–max) | Scan obj/s (min–max) |
|---:|---:|---:|---:|---|
| 100000 | 100012 | 3 | 1996 (1985–2009) | 50,106.2 (49,782.0–50,383.9) |

## A commit record in the meta store {#commit-record}

What an `INSERT` pays if every commit also writes one small object to the meta store before it is acknowledged (option B in section 14 of
[the protocol specification](../clickhouse-on-ceph-protocol.md)). Measured on 2026-12-26 on the fixed benchmark machine `ch-ceph-bench`
(`n2-standard-16`, job `bgj_c575c701e002`), commit `d99c89331b06` with [`measurement.patch`](results/2026-12-26-gcp-commit-record/measurement.patch),
which is not a part of the product: one server with an embedded Keeper, `async_insert = 0`, one row of two columns per insert. MinIO,
the Ceph cluster (Squid 19.2.3, one OSD, no replication, RGW) and the server are on one host, so there is no network latency.

The record is written with `putIfAbsent` after the `multi` of `M-INSERT` applied, in sequence before the wait for the own log entry
(`m1`), or in parallel with that wait (`m2`). `m3` writes it in the background after the acknowledgement. In `m0` there is none. One client: 400 inserts per mode in
one shuffled stream. More clients: 8 short rounds per mode, in random order. "Added" is the median over the rounds of the difference of the medians, with quartiles.

| Storage | Clients | Insert p50 without, ms | p50 with (`m1`), ms | Added, ms (quartiles) | p99 without / with, ms | The PUT itself p50 / p99, ms |
|---|---:|---:|---:|---|---|---|
| MinIO | 1 | 21.7 | 21.3 | +0.4 (-1.0..+2.0) | 144 / 152 | 2.5 / 24.5 |
| MinIO | 4 | 66.5 | 61.5 | -1.2 (-8.7..+6.8) | 83 / 81 | 2.7 / 8.1 |
| MinIO | 16 | 123.5 | 123.2 | -0.3 (-2.2..+1.0) | 351 / 183 | 3.8 / 8.2 |
| Ceph RGW | 1 | 96.0 | 95.9 | -0.1 (-0.2..+0.1) | 101 / 99 | 3.8 / 5.9 |
| Ceph RGW | 4 | 118.8 | 121.3 | +1.2 (+0.8..+7.0) | 148 / 169 | 5.0 / 8.6 |
| Ceph RGW | 16 | 213.1 | 216.2 | -0.1 (-5.0..+15.3) | 306 / 267 | 8.9 / 23.2 |

- **The added latency is within the noise, although the PUT takes 2.5 to 9 ms.** After its commit an insert waits until its node applied the
  log entry and loaded the new part. The background thread of the node does this during the PUT, also in `m1`: without the record an
  insert of one client issued 3.8 read requests for the manifest itself (3 to 5 ms), with it none.
- **The upper bound is the PUT itself.** It would show if the wait after the commit became shorter than the PUT. A real network and
  replicated pools make both longer.
- **`m2` is not better than `m1`** for the same reason, so the simple sequence is enough.
- **RADOS without RGW**: a write of 64 bytes with `rados bench` took 1.4 ms on average (maximum 15.4 ms). The engine did not run on a `rados` disk
  when this was measured (it does since `P3.1`, 2026-12-30), so the insert itself was not measured there.
- **Not explained here**: an insert on RGW takes 96 ms with almost no spread, of which its storage requests are about 33 ms. The record does not change it.
- The same benchmark on the shared workstation (job `bgj_9a0f0d04192d`) gave +0.2 ms (-1.9..+0.9) on MinIO with one client. Its RGW numbers were
  too noisy to use (with one client, the medians of the rounds were between 0.1 and 0.8 s).

Medians per round: [`rounds.tsv`](results/2026-12-26-gcp-commit-record/rounds.tsv); all modes: [`summary.txt`](results/2026-12-26-gcp-commit-record/summary.txt).
Scripts: [`commit_record.py`](scripts/commit_record.py), [`commit_record_summary.py`](scripts/commit_record_summary.py).

## Reproduce {#reproduce}

```bash
bash design/scmt-hot-paths/scripts/run_benchmarks.sh all
python3 design/scmt-hot-paths/scripts/summarize.py design/scmt-hot-paths/results/2026-12-26-workstation
```

Individual phases: `env`, `perf`, `insert`, `insert_wide`, `catchup`, `gc`, `orphan`. `INSERT_NODES`, `INSERT_ENGINES`, `INSERT_CONCURRENCY`, `INSERT_ITERATIONS` and `REPS` select what `insert` runs. `CH` is the binary and `OUT` the directory of the results. `profile_insert.sh` takes the sampling period (`PERIOD_NS`), `CLIENTS` and `ITERATIONS` from the environment.

The `gc` phase takes `GC_THREADS` (default 16), `GC_MAX_PARTS_PER_TABLE` (default 10,000), `GC_REMOVE_BATCH` (default 100), and `GC_INSERT_BATCH` (default 500; use 1 for one blobset per part), and records them in every row of `gc_throughput.tsv`. `GC_BLOBS_DIR` relocates only the GC object store (default `$WORK/gc_blobs`), while the server and embedded Keeper stay under `$WORK`; `env.txt` records its path and filesystem type. `GC_PROFILE_PERIOD_NS` sets `query_profiler_real_time_period_ns` in the server's default user profile (default 0, disabled; use 10000000 for 10 ms wall-clock sampling) and writes `gc_profile_stacks.txt`.

For a background measurement, set `GC_SUSTAINED=1`, `GC_INTERVAL_MS=30000`, and `GC_SUSTAINED_PARTS` (default 22,000), above twice `GC_MAX_PARTS_PER_TABLE`. `GC_INSERT_CLIENTS` (default 1) splits only the insert setup over that many independent clients, preserving one blobset per part when `GC_INSERT_BATCH=1`; `GC_MAX_LOAD` (default 0, disabled) waits after insertion until the one-minute load average is below the given bound before `TRUNCATE`. The run writes every observed round to `gc_sustained_rounds.tsv`, including load and the wall time of selection, part collection, object deletion, node removal, snapshot/truncation, preparation, horizon confirmation, global cleanup, orphan scanning and the whole round. `gc_sustained.tsv` measures from the first capped round's completion through at least two continuation rounds, reports the largest gap and the phase totals of those continuations, and fails if the parts, blobsets and objects do not match. `GC_SIZES` selects the explicit-round sizes (default `500 1000 2000`; set it empty for a sustained-only run).

`GC_OBJECT_STORAGE=rados` puts the tables on a `rados` disk. It needs a Ceph cluster with the pools and users of `setup_ceph.sh`; `start_bench_ceph.sh` starts one on a dedicated machine, as root (it overwrites `/etc/ceph`).
Every start of the servers gets its own namespace `GC_RADOS_PREFIX/GC_RADOS_TENANT-<number>`. `GC_CONCURRENT=1` collects while one-part inserts continue: `GC_CONCURRENT_TABLES`, `GC_CONCURRENT_CLIENTS` per table, `GC_CONCURRENT_SECONDS`. The runs of 2026-12-31:

```bash
export GC_OBJECT_STORAGE=rados GC_SIZES="" GC_INTERVAL_MS=30000 GC_MAX_LOAD=4 CH=<binary> OUT=<directory>
# Alone; GC_THREADS=64 for more workers, GC_PROFILE_PERIOD_NS=10000000 and a binary with symbols for the profile
GC_SUSTAINED=1 GC_SUSTAINED_PARTS=22000 GC_INSERT_BATCH=1 GC_INSERT_CLIENTS=16 bash design/scmt-hot-paths/scripts/run_benchmarks.sh gc
# Next to inserts
GC_SUSTAINED=0 GC_CONCURRENT=1 GC_CONCURRENT_TABLES=8 GC_CONCURRENT_CLIENTS=16 GC_CONCURRENT_SECONDS=240 bash design/scmt-hot-paths/scripts/run_benchmarks.sh gc
```

`gc_concurrent_summary.py <directory>` prints the rates, the rounds and the backlog of a run next to inserts from its raw rows.

## Gaps {#gaps}

- **Sustained GC throughput**: three final NVMe repetitions sustained 340.9–366.5 removed parts/s, below the current roughly 790 removals/s and the 1,000 parts/s target. Moving only the object store to tmpfs reached 835.4 parts/s, above the current insert path's removal rate; object deletion accounts for the difference. The default-storage target remains unmet.
- **GC on RADOS next to inserts**: with its defaults GC falls behind at about 590 one-part inserts/s ([GC on RADOS](#gc-rados), [follow-up](orbit-task:35O4k7DtKIulzGncOznGk)). Measured on one OSD without replication and without a network; replicated pools and several OSDs were not measured. A steady 720 inserts/s was not reached.
- **Batched `async_insert = 1` under concurrency**: `SharedCatalogMergeTree` rejected flushes with multiple sub-inserts per part when this was measured; since `P1.10` (2026-12-29) it commits them. Only `async_insert = 0` was measured.
- **`rados` / Ceph storage**: `SharedCatalogMergeTree` did not support the `rados` disk when this was measured (it does since `P3.1`, 2026-12-30); measurements used `local_blob_storage`, except those of [GC on RADOS](#gc-rados).
- **Host background load**: a resident `VLLM::Worker_TP` service ran on `workstation` during measurements (`loadavg_1m` 10.58–22.58, recorded per row).
