# Performance baseline (`P0.11`) {#performance-baseline}

Baseline of the existing engines before any `SharedCatalogMergeTree` code, for the targets of `P0.12`, the CI
guard of `P1.26`, and the final comparison of `P6.6` (plan section 3, design section 10).

- Result set: [`results/2026-12-06-gcp-n2-standard-16-nvme/`](results/2026-12-06-gcp-n2-standard-16-nvme/), with the
  summary tables in [`summary.md`](results/2026-12-06-gcp-n2-standard-16-nvme/summary.md) and every raw file next to
  it. All phases are measured, on both configurations, on the project's fixed benchmark machine.
- Insert latency with `async_insert = 0` (`P0.12`, `2026-12-20`):
  [`results/2026-12-20-gcp-n2-standard-16-nvme-insert/`](results/2026-12-20-gcp-n2-standard-16-nvme-insert/summary.md),
  same machine and binary. `async_insert` is on by default, so the `sync_*` workloads below were batched by the server
  and their latency includes the wait in the async insert queue; `strictsync_*` are the unbatched ones. Reproduce with
  `INSERT_ONLY="sync_10rows strictsync_10rows strictsync_1000rows"`, phases `env start`, then
  `CREATE DATABASE mt_local` and `rmt_s3`, then `insert`. The targets derived from both sets are in plan section 7.
- An earlier, partial result set from a shared Orbit Cloud sandbox is kept in
  [`results/2026-12-05-orbit-sandbox-4c16g/`](results/2026-12-05-orbit-sandbox-4c16g/); it is a different machine
  class, so its absolute numbers are not comparable with the GCP set (see [Gaps](#gaps)).
- Harness: [`scripts/run_baseline.sh`](scripts/run_baseline.sh) (measurement) and
  [`scripts/summarize.py`](scripts/summarize.py) (medians and spread).

## Pinned commit and binary {#pinned-commit}

| Item | Value |
|---|---|
| Code commit | `f13004719e490fbc448d3e444ed897abe149ffdd` (upstream `master`, 2026-11-30) |
| Fork base | `bfb561c0b6a232e21be59b42e3c925e3d47ea002` = `f13004719` plus `design/` documents only (`git diff --name-only f13004719 bfb561c0` lists two files under `design/`) |
| Binary | `programs/clickhouse` of a Release build of `f13004719` in this repository (clang-23, `USE_MUSL=ON`, `ENABLE_THINLTO=0`, `ENABLE_RUST=OFF`), sha256 `ff6a03097e6337d4b2fb42017bcab6ba1714c7639f70170b40b68c30bfed1448`; `system.build_options` reports `GIT_HASH` `f13004719…` |
| MinIO | `RELEASE.2026-08-04T00-00-00Z` from `clickhouse/minio-minio` (the mirror the integration tests use) |

The baseline is therefore the code of the fork base: nothing of the fork is in it. `P1.26` and `P6.6` compare against
this commit.

## Hardware {#hardware}

All numbers of the main result set come from the project's fixed benchmark machine, recorded in
[`env.txt`](results/2026-12-06-gcp-n2-standard-16-nvme/env.txt):

- GCP VM `ch-ceph-bench` (project `celtic-list-479906-a4`, zone `us-central1-a`), machine type `n2-standard-16`:
  16 vCPU (8 cores, Intel Xeon 2.80 GHz, KVM), 64 GiB memory, Ubuntu 24.04, kernel `7.0.0-1021-gcp`.
- Disk: ext4 on one 375 GB local NVMe SSD (`/dev/nvme0n1`), holding both the ClickHouse data and the MinIO data;
  1 GiB `O_DIRECT` write 320 MB/s, read 738 MB/s (`dd`). A second local NVMe (`/dev/nvme0n2`) is unformatted and
  unused. The boot disk (200 GB pd-balanced) holds only the OS.
- The OS page cache can be dropped (`os_page_cache_drop: yes`), so "cold" means both the ClickHouse caches and the
  OS page cache dropped.

This meets the plan's "fixed hardware, local NVMe" requirement: the machine is dedicated, kept stopped while idle,
and every benchmark task of the project reruns on this machine type. Absolute numbers (not only ratios between
configurations) are therefore meaningful for `P0.12` targets, for the `P1.26` CI guard and for the `P6.6` comparison
— as long as those run on the same machine type.

The earlier result set (`2026-12-05-orbit-sandbox-4c16g`) came from a shared Orbit Cloud sandbox (gVisor, 4 cores
allotted, 16 GiB, no droppable page cache, four Keeper stalls over 30 s during the run). Its absolute numbers are
valid only against re-runs on the same sandbox class.

## Configurations {#configurations}

One `clickhouse-server` with an embedded Keeper (`scripts/server/config.d/perf_baseline.xml`), two databases:

| Database | Engine | Storage |
|---|---|---|
| `mt_local` | `MergeTree` | local disk (`default`) |
| `rmt_s3` | `ReplicatedMergeTree('/clickhouse/tables/{database}/{table}', '{replica}')` | policy `s3_cache`: `s3` disk on MinIO (same host) behind a 2 GiB filesystem cache |

Server limits: `max_server_memory_usage` 5 GB, `mark_cache_size` 1 GiB, `old_parts_lifetime` 30 s; everything else is
the repository's `programs/server/config.xml` and `users.xml`.

## Workloads and method {#method}

| Workload | Data and procedure | Runs |
|---|---|---|
| Bulk load | `INSERT ... SELECT` from local files: `hits` (ClickBench schema, partitions `hits_0..9.parquet` = 10,000,000 rows), TPC-H SF1 (`tests/benchmarks/tpc-h/init.sql`) | 1 per table |
| ClickBench | The 43 queries of `tests/performance/clickbench.xml` on `hits` (`Refresh` mapped to the ClickBench column `IsRefresh`) | per query 1 cold + 5 hot |
| TPC-H | All 22 queries of `tests/benchmarks/tpc-h/queries` at SF1, `join_use_nulls = 1` | per query 1 cold + 5 hot |
| ClickBench, `perf.py` | `tests/performance/scripts/perf.py --use-existing-tables --runs 5` on the same tables; output in the format `compare_perf_tsv.py` reads | adaptive, at least 5 |
| Insert | `clickhouse-benchmark` replaying distinct `INSERT ... VALUES` into `ins (ts DateTime, k UInt64, s String, x Float64) ORDER BY (k, ts)`: `sync_1000rows` (1000 rows, 4 clients, 1000 INSERTs), `sync_10rows` (10 rows, 4 clients, 1000 INSERTs), `async_10rows` (10 rows, 16 clients, 10000 INSERTs, `async_insert = 1`, `wait_for_async_insert = 1`); table truncated before each repetition | 3 repetitions |
| Merge | 10 `INSERT`s of `hits` rows (`WatchID % 20 = j`, 4,998,648 rows in all, one part each) into a fresh table that background merges cannot touch (`max_bytes_to_merge_at_max_space_in_pool = 1`), then `OPTIMIZE TABLE ... FINAL`; duration, rows and bytes from `system.part_log` | 3 repetitions |
| Startup | `startup_t (p UInt32, x UInt64) PARTITION BY p` with 10,000 one-row parts per configuration; full server restart; ready = `SELECT 1` answers, loaded = `SELECT count()` of both startup tables answers, table load = `Loaded data parts (N items) took X seconds` from the server log; cold = filesystem cache and OS page cache dropped before the restart | 3 restarts per mode |

Query times are server-side `query_duration_ms` from `system.query_log`, joined by query id; a multi-statement query
(TPC-H Q15) is the sum of its statements. The summary reports the median of the hot runs with min-max and the relative
spread `(max - min) / median`.

## Headline results {#headline-results}

**Status: complete.** All workloads are measured on both configurations in one uninterrupted run on the fixed
benchmark machine (2026-12-06 04:13-05:00 UTC).

Medians of the hot runs, from [`summary.md`](results/2026-12-06-gcp-n2-standard-16-nvme/summary.md):

| Workload | `mt_local` | `rmt_s3` | `rmt_s3` / `mt_local` |
|---|---|---|---|
| ClickBench, 43 queries: sum of hot medians | 4.72 s | 5.23 s | 1.11 |
| ClickBench: geometric mean of hot medians | 37.8 ms | 41.0 ms | 1.08 |
| ClickBench: sum of cold runs | 6.94 s | 8.89 s | 1.28 |
| TPC-H SF1, 22 queries: sum of hot medians | 2.81 s | 2.99 s | 1.06 |
| TPC-H SF1: geometric mean of hot medians | 111.4 ms | 117.5 ms | 1.05 |
| TPC-H SF1: sum of cold runs | 3.91 s | 4.37 s | 1.12 |
| Insert `sync_1000rows` (4 clients): rows/s, median (min-max) | 22,999 (21,931-23,619) | 21,750 (21,709-21,992) | 0.95 |
| Insert `sync_10rows` (4 clients): rows/s; p50 / p99 ms | 232 (232-232); 170 / 176 | 218 (218-219); 211 / 231 | 0.94 |
| Insert `async_10rows` (16 clients): rows/s; p50 / p99 ms | 928 (927-929); 170 / 180 | 771 (754-772); 220 / 236 | 0.83 |
| Merge of 10 parts, 5.0 M `hits` rows: seconds; uncompressed MiB/s | 23.6; 125.3 | 24.6; 120.3 | 0.96 |
| Startup with 10,000 parts, cold: ready / all tables loaded / per-table load, s | 3.69 / 18.60 / 13.86 | 3.69 / 18.60 / 14.47 | |
| Startup with 10,000 parts, warm: ready / all tables loaded / per-table load, s | 4.83 / 9.08 / 3.97 | 4.83 / 9.08 / 4.04 | |
| Bulk load of `hits` (10 M rows, Parquet): rows/s | 292,216 | 262,349 | 0.90 |

Reading the numbers:

- Hot query times on `rmt_s3` are within 5-11% of local `MergeTree` (geometric means), the cold runs are 1.1-1.3
  times slower (part data from MinIO into the filesystem cache).
- Per-query spread is mostly below 10%; the fixed machine shows none of the multi-second outliers of the shared
  sandbox host, and the embedded Keeper had no stalls (compare the insert p99 of seconds on the sandbox set).
- `ReplicatedMergeTree` small inserts pay the Keeper commit: about 6% fewer rows/s synchronously and 17% fewer with
  async inserts, with a p99 of about 230 ms instead of 180 ms.
- Merge throughput on `rmt_s3` is 96% of local: the merge reads from the filesystem cache and writes through to
  MinIO.
- Startup with 10,000 parts per configuration: the server answers in under 5 s; both startup tables answer after
  about 19 s cold (part metadata read from MinIO for `rmt_s3`) and 9 s warm; loading the parts of one table takes
  about 14 s cold and 4 s warm, per table, in the background.
- Absolute numbers on this machine are stable enough for `P0.12` targets (spreads above); they are not comparable
  with the sandbox result set.

Full per-query tables: [`summary.md`](results/2026-12-06-gcp-n2-standard-16-nvme/summary.md).

## Reproduce {#reproduce}

On the fixed benchmark machine (or a Linux machine with at least 4 cores and 16 GiB of memory), with the pinned
binary at `$WORK/bin/clickhouse`, its commit in `$WORK/bin/COMMIT`, and Docker available (`setup` takes MinIO out of an image):

```bash
export WORK=/work/perf REPO=<repository root> CH=$WORK/bin/clickhouse
S=$REPO/design/perf-baseline/scripts/run_baseline.sh
bash $S setup                       # installs MinIO from the image, downloads hits_0..9.parquet and TPC-H SF1, installs clickhouse-driver and scipy
bash $S env start load              # records env.txt, starts MinIO and the server, loads both configurations
rm -rf $WORK/data/hits $WORK/data/tpch   # optional: frees the space of the source files
bash $S queries insert merge perfpy startup
bash $S stop
python3 $REPO/design/perf-baseline/scripts/summarize.py $WORK/results > $WORK/results/summary.md
```

Parameters (`HITS_PARTS`, `RUNS`, `REPS`, `MERGE_PARTS`, `STARTUP_PARTS`, `STARTUP_REPS`, `S3_CACHE_SIZE`,
`MAX_SERVER_MEMORY`) are listed at the top of `run_baseline.sh`; the values of this result set are in `env.txt`.

`setup` obtains the pinned MinIO `RELEASE.2026-08-04T00-00-00Z` (`dl.min.io` no longer serves it, 410 Gone as of
2026-12-06) by copying `/usr/bin/minio` out of the `clickhouse/minio-minio` image with `docker create` and
`docker cp`, then checks `minio --version`; it fails with a clear message if Docker is not available. The phase
`minio` does only this step. An existing executable `$WORK/bin/minio` is kept but its version is still checked.

To compare a later build with the baseline commit query by query, run the `perfpy` phase once with each binary on the
same machine and give both TSVs to `compare_perf_tsv.py`:

```bash
python3 tests/performance/scripts/compare_perf_tsv.py \
    --baseline <baseline results>/perfpy_clickbench_mt_local.tsv --contender <new results>/perfpy_clickbench_mt_local.tsv
```

For the re-run on Ceph through RGW, point the `endpoint` of the `s3` disk in
`scripts/server/config.d/perf_baseline.xml` at the RGW bucket and its credentials, and skip MinIO.

## How the result set was produced {#provenance}

The main result set (`2026-12-06-gcp-n2-standard-16-nvme`) is one uninterrupted run on `ch-ceph-bench`, all phases
with the same binary, configuration and server data directory, as part of the `P0.11` follow-up task:

1. The pinned binary (sha256 verified on the VM), the harness and the repo's query sets were copied to the VM
   (Orbit job `bgj_76794c8d8222` of the follow-up task); the pinned MinIO binary was placed at
   `$WORK/bin/minio` so `setup` did not download a different release.
2. `/work/driver.sh` ran detached under `nohup` (2026-12-06 04:13:24 to 05:00:22 UTC): `setup`, `env start load`,
   `queries insert merge perfpy startup`, `stop`, `summarize.py`. Its log is
   [`run.log`](results/2026-12-06-gcp-n2-standard-16-nvme/run.log) in the results directory; phase transitions were
   observed by Orbit job `bgj_7b45fb5a4e79`.
3. The results were copied back into this directory and checked for completeness (both configurations, 3
   repetitions everywhere, `perf.py` TSVs present, binary and commit pins in `env.txt`) by Orbit job
   `bgj_d55939227e98`.
4. The VM was stopped with `gcloud compute instances stop ch-ceph-bench --discard-local-ssd=false` after the
   results were copied out; it is kept, not deleted, as the project's fixed benchmark hardware.

Files: `load.tsv`, `clickbench_*.tsv`, `tpch_*.tsv` (query runs and the matching `system.query_log` rows),
`insert.tsv`, `merge.tsv`, `startup.tsv`, `perfpy_clickbench_*.tsv`, `env.txt`, `run.log`, and `summary.md`
generated from them by `scripts/summarize.py`.

The earlier sandbox run (`2026-12-05-orbit-sandbox-4c16g`) was interrupted when the platform deleted the sandbox
(2026-12-06, about 03:05 UTC) mid-run; its `merge.tsv` has one `mt_local` repetition only, it has no `startup.tsv`
and no `perf.py` TSVs, and its `rmt_s3` insert rows are incomplete. It is kept for reference; the GCP set supersedes
it.

## Gaps {#gaps}

- Not yet re-run on Ceph through RGW (the plan schedules it later).
- `hits` is 10 of the 100 ClickBench partitions (10,000,000 rows) and TPC-H is SF1; `HITS_PARTS` and the TPC-H scale
  are parameters of the harness.
- The sandbox result set (`2026-12-05-orbit-sandbox-4c16g`) is partial and from a different machine class (shared
  gVisor host, no local NVMe): do not mix its numbers with the GCP set, and do not compare absolute numbers between
  the two sets.
- The binary was built from the pinned commit in this repository by the build task of another worktree of the
  project, not by the `P0.11` session; its `GIT_HASH` and sha256 are recorded in `env.txt` of both result sets.
