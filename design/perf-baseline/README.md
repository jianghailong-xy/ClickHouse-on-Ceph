# Performance baseline (`P0.11`) {#performance-baseline}

Baseline of the existing engines before any `SharedCatalogMergeTree` code, for the targets of `P0.12`, the CI
guard of `P1.26`, and the final comparison of `P6.6` (plan section 3, design section 10).

- Result set: [`results/2026-12-05-orbit-sandbox-4c16g/`](results/2026-12-05-orbit-sandbox-4c16g/), with the
  summary tables in [`summary.md`](results/2026-12-05-orbit-sandbox-4c16g/summary.md) and every raw file next to it.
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

All numbers come from one Orbit Cloud sandbox, recorded in
[`env.txt`](results/2026-12-05-orbit-sandbox-4c16g/env.txt):

- gVisor (`4.19.0-gvisor`), 4 cores allotted (`nproc` reports 8, CPU model hidden), 16 GiB memory, 40 GiB disk,
  Debian 13.
- Disk: the sandbox root file system; 1 GiB `O_DIRECT` write 2.9 GB/s, read 9.0 GB/s (`dd`). It is not a dedicated
  NVMe device, and `fsync`-heavy paths are slow under gVisor (a 10-row `INSERT` into local `MergeTree` takes about
  180 ms).
- The OS page cache cannot be dropped (`/proc/sys` is read-only); "cold" means ClickHouse's own caches dropped.
- Shared host: the embedded Keeper saw four stalls of more than 30 s (session expired) during the run, and some
  queries show single-run outliers (see the spread columns).

This deviates from the plan's "fixed hardware, local NVMe": the build machine of this project has about 3 GB of
free memory (project instruction "Build machine memory"), and Orbit Cloud refused sandboxes of 6 and 8 cores
(`SANDBOX_NO_CAPACITY`, "no room for a sandbox of this size, even with nothing else running"). The absolute numbers
are valid only against re-runs on the same sandbox class (4 cores, 16 GiB); see [Gaps](#gaps).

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
| Startup | `startup_t (p UInt32, x UInt64) PARTITION BY p` with 10,000 one-row parts per configuration; full server restart; ready = `SELECT 1` answers, loaded = `SELECT count()` of both startup tables answers, table load = `Loaded data parts (N items) took X seconds` from the server log; cold = filesystem cache dropped before the restart | 3 restarts per mode |

Query times are server-side `query_duration_ms` from `system.query_log`, joined by query id; a multi-statement query
(TPC-H Q15) is the sum of its statements. The summary reports the median of the hot runs with min-max and the relative
spread `(max - min) / median`.

## Headline results {#headline-results}

**Status: partial.** Bulk load, ClickBench, TPC-H, and insert throughput (except `sync_1000rows` on `rmt_s3`) are
measured on both configurations. Merge throughput has one repetition on `mt_local` only, and startup with many parts
is not measured: the sandbox was deleted by the platform (2026-12-06, about 03:05 UTC) while those phases ran, and
Orbit Cloud then offered no sandboxes. The `perf.py` TSVs were lost with it. See [Gaps](#gaps).

Medians of the hot runs, from [`summary.md`](results/2026-12-05-orbit-sandbox-4c16g/summary.md):

| Workload | `mt_local` | `rmt_s3` | `rmt_s3` / `mt_local` |
|---|---|---|---|
| ClickBench, 43 queries: sum of hot medians | 6.43 s | 7.41 s | 1.15 |
| ClickBench: geometric mean of hot medians | 50.6 ms | 57.6 ms | 1.14 |
| ClickBench: sum of cold runs | 8.23 s | 15.45 s | 1.88 |
| TPC-H SF1, 22 queries: sum of hot medians | 4.21 s | 4.82 s | 1.14 |
| TPC-H SF1: geometric mean of hot medians | 158.7 ms | 185.8 ms | 1.17 |
| TPC-H SF1: sum of cold runs | 5.78 s | 9.37 s | 1.62 |
| Insert `sync_1000rows` (4 clients): rows/s, median (min-max) | 21,499 (21,323-22,111) | not measured | |
| Insert `sync_10rows` (4 clients): rows/s; p50 / p99 ms | 200 (196-220); 179 / 224 | 80 (69-92, 2 reps); 304 / 5,680 | 0.40 |
| Insert `async_10rows` (16 clients): rows/s; p50 / p99 ms | 704 (442-866); 179 / 361 | 269 (260-275); 348 / 4,107 | 0.38 |
| Merge of 10 parts, 5.0 M `hits` rows: seconds; uncompressed MiB/s | 28.5; 103.8 (1 rep) | not measured | |
| Bulk load of `hits` (10 M rows, Parquet): rows/s | 46,409 | 132,607 | |

Reading the numbers:

- Hot query times on `rmt_s3` are within 15-17% of local `MergeTree` (geometric means), the cold runs are 1.6-1.9
  times slower (part data from MinIO into the filesystem cache).
- Per-query spread is mostly below 10%; single-run outliers of the shared host are visible in the min-max columns.
- `ReplicatedMergeTree` small inserts pay the Keeper commit: 2.5 times fewer rows/s and a p99 of seconds, inflated by
  the Keeper stalls described under [Hardware](#hardware).
- The bulk load of `hits` into `mt_local` ran first, while the server was also loading TPC-H; do not read the load
  rows as a comparison of the engines.

Full per-query tables: [`summary.md`](results/2026-12-05-orbit-sandbox-4c16g/summary.md).

## Reproduce {#reproduce}

On a Linux machine with at least 4 cores and 16 GiB of memory, with the pinned binary at `$WORK/bin/clickhouse`, its
commit in `$WORK/bin/COMMIT`, and a MinIO server binary at `$WORK/bin/minio`:

```bash
export WORK=/work/perf REPO=<repository root> CH=$WORK/bin/clickhouse
S=$REPO/design/perf-baseline/scripts/run_baseline.sh
bash $S setup                       # downloads hits_0..9.parquet and TPC-H SF1, installs clickhouse-driver and scipy
bash $S env start load              # records env.txt, starts MinIO and the server, loads both configurations
rm -rf $WORK/data/hits $WORK/data/tpch   # optional: frees the space of the source files
bash $S queries insert merge perfpy startup
bash $S stop
python3 $REPO/design/perf-baseline/scripts/summarize.py $WORK/results > $WORK/results/summary.md
```

Parameters (`HITS_PARTS`, `RUNS`, `REPS`, `MERGE_PARTS`, `STARTUP_PARTS`, `STARTUP_REPS`, `S3_CACHE_SIZE`,
`MAX_SERVER_MEMORY`) are listed at the top of `run_baseline.sh`; the values of this result set are in `env.txt`.

To compare a later build with the baseline commit query by query, run the `perfpy` phase once with each binary on the
same machine and give both TSVs to `compare_perf_tsv.py` (this result set has no `perf.py` TSVs, see [Gaps](#gaps)):

```bash
python3 tests/performance/scripts/compare_perf_tsv.py \
    <baseline results>/perfpy_clickbench_mt_local.tsv <new results>/perfpy_clickbench_mt_local.tsv
```

For the re-run on Ceph through RGW, point the `endpoint` of the `s3` disk in
`scripts/server/config.d/perf_baseline.xml` at the RGW bucket and its credentials, and skip MinIO.

## How the result set was produced {#provenance}

All runs used the same sandbox (Orbit Cloud, 4 cores, 16 GiB), binary, configuration, and server data directory, as
Orbit jobs of task `P0.11`:

1. `env start load queries insert merge perfpy startup` (2026-12-05 23:51 to 2026-12-06 00:26 UTC): `env.txt`, load,
   ClickBench, TPC-H, and the `mt_local` insert workloads are from this run. It stopped when the server process was
   killed by signal 9 during the first `rmt_s3` insert workload; resident memory of the server stayed below 4.7 GB of
   16 GiB, so the cause is not established.
2. `start insert merge perfpy startup` (from 00:36 UTC): the `rmt_s3` insert rows in `insert.tsv` are from this run
   (`sync_10rows` repetitions 2 and 3, `async_10rows` all three; the rows were printed by the job, the file itself was
   lost). Its merge measurement merged at most 5 parts (background merges had combined them first) and is not used.
3. `cleanup start merge startup` with the harness fixes (from 02:52 UTC): one merge repetition on `mt_local`; the
   sandbox was deleted during the second.

Files: `load.tsv`, `clickbench_*.tsv`, `tpch_*.tsv` (query runs and the matching `system.query_log` rows),
`insert.tsv`, `merge.tsv`, `env.txt`, and `summary.md` generated from them by `scripts/summarize.py`.

## Gaps {#gaps}

- **Not measured:** merge throughput on `rmt_s3` and the remaining repetitions on `mt_local`; startup time with
  10,000 parts on both configurations; insert `sync_1000rows` on `rmt_s3` and repetition 1 of `sync_10rows` on
  `rmt_s3`; the `perf.py` TSVs for `compare_perf_tsv.py` (they were measured and lost with the sandbox). The harness
  measures all of them: `bash run_baseline.sh start insert merge perfpy startup` on a server loaded by
  `env start load`.
- Not measured on dedicated hardware with a local NVMe device; the sandbox is shared and runs under gVisor. A re-run
  on a fixed machine is needed before `P6.6` relies on absolute numbers; until then `P0.12` targets should be
  expressed as ratios between configurations measured on the same sandbox class.
- `hits` is 10 of the 100 ClickBench partitions (10,000,000 rows) and TPC-H is SF1, to fit the sandbox; `HITS_PARTS`
  and the TPC-H scale are parameters of the harness.
- Not yet re-run on Ceph through RGW (the plan schedules it later).
- The binary was built from the pinned commit in this repository by the build task of another worktree of the
  project, not by the `P0.11` session; its `GIT_HASH` and sha256 are recorded in `env.txt`.
