# `SharedCatalogMergeTree` hot-path performance tests and benchmarks (`P1.27`) {#scmt-hot-paths}

Measurements of the `SharedCatalogMergeTree` engine's hot paths for work item `P1.27` (`design/clickhouse-on-ceph-plan.md` section 3), taken on 2026-12-26.

## Hardware and software {#hardware}

Recorded in [`results/2026-12-26-workstation/env.txt`](results/2026-12-26-workstation/env.txt):

- Host: `workstation`, Linux `7.2.12+deb13-amd64`, 24-core Intel(R) Core(TM) Ultra 7 270K Plus, 79.8 GiB RAM.
  A resident `VLLM::Worker_TP` service ran on the host during measurements (`loadavg_1m` is recorded per repetition in every TSV: 10.58–22.58 across runs).
- Binary: in-tree Release build (`build/programs/clickhouse`, version `27.1.1.1`, `clang-23`, `USE_MUSL=ON`, `ENABLE_THINLTO=0`, `ENABLE_RUST=OFF`), built at commit `0cfa7c3cc9ecb1fb23e31bf754fd4b1ccb8e7992`. Later commits on the branch add tests, scripts, and this report without changing product code of the binary.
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
- **`fsync` (`local_blob_storage` and `CatalogMetaStorePlain`)**: `1,600` `FileSync` calls (`8` per insert: 6 part files, 1 manifest, 1 blobset journal) took `45,766.79 ms` out of `73,655 ms` total query duration (**62.1%**).
- **Remaining ~37.9% (`27,888 ms`)**: 2 Keeper `multi` commits, `open`/`mkdir`/`link` in `WriteBufferToConditionallyPublishedFile` / `LocalObjectStorage`, `CatalogLogTailer` apply (`syncWorkingSet`, 51 samples in the top-25 stacks), and 1 ms profiler overhead (`p50` rose from 52 ms unprofiled to 245 ms under 1 ms `Real` sampling across all threads).
- **Scope of comparison**: the 8 `fsync`s belong to `local_blob_storage` and `CatalogMetaStorePlain`, so this comparison with `ReplicatedMergeTree` (0 `fsync`s on local disk) does not predict S3 or Ceph/RADOS.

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

## Reproduce {#reproduce}

```bash
bash design/scmt-hot-paths/scripts/run_benchmarks.sh all
python3 design/scmt-hot-paths/scripts/summarize.py design/scmt-hot-paths/results/2026-12-26-workstation
```

Individual phases: `env`, `perf`, `insert`, `gc`, `orphan`.

## Gaps {#gaps}

- **Batched `async_insert = 1` under concurrency**: `SharedCatalogMergeTree` currently rejects flushes with multiple sub-inserts per part (`NOT_IMPLEMENTED`, gated on open work item `P1.10`). Only `async_insert = 0` was measured.
- **`rados` / Ceph storage**: `SharedCatalogMergeTree` does not yet support the `rados` disk (`P3.1` is open); measurements used `local_blob_storage`.
- **Host background load**: a resident `VLLM::Worker_TP` service ran on `workstation` during measurements (`loadavg_1m` 10.58–22.58, recorded per row).
