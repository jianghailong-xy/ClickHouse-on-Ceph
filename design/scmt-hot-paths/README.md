# `SharedCatalogMergeTree` hot-path performance tests and benchmarks (`P1.27`) {#scmt-hot-paths}

Measurements of the `SharedCatalogMergeTree` engine's hot paths for work item `P1.27` (`design/clickhouse-on-ceph-plan.md` section 3), taken on 2026-12-26.

## Hardware and software {#hardware}

Recorded in [`results/2026-12-26-workstation/env.txt`](results/2026-12-26-workstation/env.txt):

- Host: `workstation`, Linux `7.2.12+deb13-amd64`, 24-core Intel(R) Core(TM) Ultra 7 270K Plus, 79.8 GiB RAM.
- Commit: `0cfa7c3cc9ecb1fb23e31bf754fd4b1ccb8e7992`.
- Binary: in-tree Release build (`build/programs/clickhouse`, version `27.1.1.1`, `clang-23`, `USE_MUSL=ON`, `ENABLE_THINLTO=0`, `ENABLE_RUST=OFF`).
- Storage: `local_blob_storage` (`scmt_local_disk`, `scmt_shared_disk`, `scmt_gc_disk`, `scmt_orph_disk`) and embedded ClickHouse Keeper on loopback.

## Single-server `tests/performance/*.xml` suites {#perf-xml}

Run via `tests/performance/scripts/perf.py` (`--min-runs 7 --cap 7 --cap-fast 7`) against a single `clickhouse-server` with embedded Keeper (`scmt_local_disk`).

| Test | Workload | Runs | Median (ms) | Min–Max (ms) | Raw TSV |
|---|---|---:|---:|---:|---|
| [`scmt_many_small_parts.xml`](../../tests/performance/scmt_many_small_parts.xml) | 512 wide parts, 2,097,152 rows (after `DETACH`/`ATTACH`): `MergeTree` vs `SharedCatalogMergeTree` | 7 | | | [`scmt_many_small_parts.tsv`](results/2026-12-26-workstation/scmt_many_small_parts.tsv) |
| — Q0 (`MergeTree`, `p < 64`) | Partition-pruned subset | 7 | 3.65 | 3.18–22.61 | |
| — Q1 (`SharedCatalogMergeTree`, `p < 64`) | Partition-pruned subset (manifests) | 7 | 3.51 | 3.43–3.98 | |
| — Q2 (`MergeTree`, full scan) | Full scan over 512 parts | 7 | 12.10 | 11.75–30.02 | |
| — Q3 (`SharedCatalogMergeTree`, full scan) | Full scan over 512 parts (manifests) | 7 | 15.31 | 15.04–15.63 | |
| — Q4 (`MergeTree`, `k % 17 = 0`) | Selective filter over 512 parts | 7 | 17.92 | 17.50–18.71 | |
| — Q5 (`SharedCatalogMergeTree`, `k % 17 = 0`) | Selective filter over 512 parts (manifests) | 7 | 21.55 | 21.04–22.04 | |
| [`scmt_catalog_log_apply.xml`](../../tests/performance/scmt_catalog_log_apply.xml) | `DETACH`/`ATTACH` replaying 900 parts (902 log entries, no snapshot) | 7 | 179.09 | 175.17–183.77 | [`scmt_catalog_log_apply.tsv`](results/2026-12-26-workstation/scmt_catalog_log_apply.tsv) |
| [`scmt_snapshot_load_parts.xml`](../../tests/performance/scmt_snapshot_load_parts.xml) | `DETACH`/`ATTACH` loading 1,100 parts from a published catalog snapshot | 7 | 227.89 | 224.05–240.64 | [`scmt_snapshot_load_parts.tsv`](results/2026-12-26-workstation/scmt_snapshot_load_parts.tsv) |

Observations:

- Manifest-based part storage (`SharedCatalogMergeTree`) matches `MergeTree` on partition-pruned queries (3.51 ms vs 3.65 ms) and is ~20–27% slower on full scans and selective filters over 512 small parts on `local_blob_storage` (15.31 ms vs 12.10 ms; 21.55 ms vs 17.92 ms), with tighter run-to-run spread.
- Catalog log apply on attach processes ~5,036 log entries/s (902 entries in 179.09 ms median).
- Loading 1,100 parts from a published catalog snapshot on attach takes 227.89 ms median (~4,827 parts/s).

## Insert commit latency under concurrency {#insert-concurrency}

Measured with `clickhouse benchmark` (`--async_insert 0`, 200–400 distinct single-row `INSERT`s per repetition, 3 repetitions per configuration) on 1-node and 3-node clusters sharing embedded Keeper on node 1 and `scmt_shared_disk` (`local_blob_storage`). Server-side `query_duration_ms` and `ProfileEvents` come from `system.query_log`. Raw rows: [`insert_concurrency.tsv`](results/2026-12-26-workstation/insert_concurrency.tsv).

| Nodes | Engine | Clients | QPS median (min–max) | p50 ms (min–max) | p95 ms | p99 ms (min–max) | max ms |
|---:|---|---:|---|---:|---:|---:|---:|
| 1 | `ReplicatedMergeTree` | 1 | 93.8 (88.8–96.1) | 9.0 (9.0–9.0) | 12.0 | 17.0 (16.0–18.0) | 19.0 |
| 1 | `ReplicatedMergeTree` | 4 | 295.3 (292.2–295.5) | 10.0 (10.0–10.0) | 12.0 | 19.0 (14.0–41.0) | 22.0 |
| 1 | `ReplicatedMergeTree` | 16 | 904.0 (851.9–908.1) | 11.0 (10.0–11.0) | 15.0 | 20.0 (18.0–33.0) | 21.0 |
| 1 | `ReplicatedMergeTree` | 32 | 1355.9 (1233.5–1416.1) | 10.0 (10.0–12.0) | 29.0 | 31.0 (19.0–31.0) | 32.0 |
| 1 | `SharedCatalogMergeTree` | 1 | 18.7 (13.5–18.7) | 50.0 (50.0–50.0) | 65.0 | 80.0 (77.0–558.0) | 94.0 |
| 1 | `SharedCatalogMergeTree` | 4 | 59.4 (15.6–60.6) | 62.0 (60.0–189.0) | 79.0 | 92.0 (86.0–723.0) | 95.0 |
| 1 | `SharedCatalogMergeTree` | 16 | 128.9 (125.9–131.5) | 116.0 (115.0–118.0) | 155.0 | 165.0 (160.0–181.0) | 175.0 |
| 1 | `SharedCatalogMergeTree` | 32 | 128.4 (127.1–138.3) | 239.0 (222.0–250.0) | 297.0 | 311.0 (275.0–326.0) | 319.0 |
| 3 | `ReplicatedMergeTree` | 1 | 33.4 (27.1–82.6) | 12.0 (10.0–13.0) | 86.0 | 160.0 (25.0–167.0) | 194.0 |
| 3 | `ReplicatedMergeTree` | 4 | 268.2 (255.6–274.7) | 11.0 (10.0–12.0) | 15.0 | 24.0 (22.0–34.0) | 25.0 |
| 3 | `ReplicatedMergeTree` | 16 | 873.4 (864.0–936.3) | 12.0 (10.0–12.0) | 16.0 | 22.0 (19.0–26.0) | 23.0 |
| 3 | `ReplicatedMergeTree` | 32 | 1200.2 (1149.3–1246.3) | 13.0 (12.0–13.0) | 31.0 | 35.0 (32.0–35.0) | 37.0 |
| 3 | `SharedCatalogMergeTree` | 1 | 19.0 (10.2–19.0) | 50.0 (50.0–50.0) | 64.0 | 77.0 (74.0–525.0) | 82.0 |
| 3 | `SharedCatalogMergeTree` | 4 | 62.2 (61.1–62.4) | 59.0 (59.0–61.0) | 79.0 | 87.0 (79.0–92.0) | 88.0 |
| 3 | `SharedCatalogMergeTree` | 16 | 164.3 (162.9–170.4) | 65.0 (62.0–69.0) | 184.0 | 217.0 (183.0–226.0) | 221.0 |
| 3 | `SharedCatalogMergeTree` | 32 | 166.8 (162.6–167.0) | 77.0 (71.0–79.0) | 486.0 | 508.0 (472.0–559.0) | 516.0 |

`SharedCatalogMergeTree` executes 2 Keeper transactions (`2` `multi`s: blobset intent and insert commit) per unbatched insert, matching the `P0.12` expectation.

## GC and orphan-scan throughput {#gc-orphan}

Measured with `shared_catalog.gc.interval_ms = 0` and `old_parts_lifetime_ms = 0`, driving explicit `SYSTEM SCMT GC` rounds (3 repetitions per size).

### GC throughput (`TRUNCATE TABLE`, `orphan_scan_interval_ms = 86400000`)

Raw rows: [`gc_throughput.tsv`](results/2026-12-26-workstation/gc_throughput.tsv).

| Parts | Reps | Duration median ms (min–max) | Parts/s median (min–max) | Objects/s median (min–max) |
|---:|---:|---:|---|---|
| 500 | 3 | 7753 (7354–8009) | 64.5 (62.4–68.0) | 451.4 (0.0–475.9) |
| 1000 | 3 | 34203 (18570–35293) | 29.2 (28.3–53.9) | 297.5 (204.7–377.0) |
| 2000 | 3 | 51896 (20898–63512) | 38.5 (31.5–95.7) | 269.8 (0.0–440.9) |

### Orphan-scan throughput (`orphan_scan_interval_ms = 1`)

Raw rows: [`orphan_scan_throughput.tsv`](results/2026-12-26-workstation/orphan_scan_throughput.tsv).

| Restored objects | Scanned objects | Reps | Scan median ms (min–max) | Scan obj/s median (min–max) | Recheck+Delete median ms (min–max) |
|---:|---:|---:|---:|---|---:|
| 1505 | 3512 | 3 | 142 (133–145) | 24,732.4 (24,220.7–26,406.0) | 150 (147–158) |
| 3005 | 7012 | 3 | 179 (169–187) | 39,173.2 (37,497.3–41,491.1) | 181 (177–210) |

## Reproduce {#reproduce}

```bash
bash design/scmt-hot-paths/scripts/run_benchmarks.sh all
python3 design/scmt-hot-paths/scripts/summarize.py design/scmt-hot-paths/results/2026-12-26-workstation
```

Individual phases: `env`, `perf`, `insert`, `gc`, `orphan`.

## Gaps {#gaps}

- **Batched `async_insert = 1` under concurrency**: `SharedCatalogMergeTree` currently rejects flushes with multiple sub-inserts per part (`NOT_IMPLEMENTED`, gated on open work item `P1.10`). Only `async_insert = 0` was measured.
- **`rados` / Ceph storage**: `SharedCatalogMergeTree` does not yet support the `rados` disk (`P3.1` is open); measurements used `local_blob_storage`.
- **Orphan-scan candidate deletion**: `orphan_objects_scanned` reached 24.7k–39.2k objects/s, but `orphan_candidates` and `orphan_objects_deleted` remained 0 in the single-round `SYSTEM SCMT GC` harness.
