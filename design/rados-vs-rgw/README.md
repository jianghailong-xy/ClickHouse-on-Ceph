# `rados` disk against RGW S3: throughput benchmark (`P1R.15`) {#rados-vs-rgw}

Throughput of the `rados` disk (librados in process, design section 4) against an `s3` disk on the RADOS Gateway of the
**same** Ceph cluster: bulk insert, small inserts, cold and warm reads, merge, and object removal. This is the
"Throughput benchmark against RGW S3" exit criterion of P1R (plan section 2).

- Result set: [`results/2026-12-07-gcp-n2-standard-16-nvme/`](results/2026-12-07-gcp-n2-standard-16-nvme/), summary
  tables in [`summary.md`](results/2026-12-07-gcp-n2-standard-16-nvme/summary.md), every raw TSV next to it.
- Harness: [`scripts/run_rados_bench.sh`](scripts/run_rados_bench.sh) (Ceph, server and measurement phases),
  [`scripts/server/config.d/rados_bench.xml`](scripts/server/config.d/rados_bench.xml) (the disks),
  [`scripts/summarize.py`](scripts/summarize.py) (tables), [`scripts/profile_load.sh`](scripts/profile_load.sh)
  (where the bulk load spends its time).

## Summary {#summary}

Medians of 3 repetitions (insert, merge, removal) or of 3 warm runs (queries); `rados` / `rgw_s3` below 1 means
`rados` is faster for times, slower for throughputs.

| Workload | `rados` | `rgw_s3` | `rados` / `rgw_s3` |
|---|---|---|---|
| Bulk load, 10 M hits rows (`INSERT ... SELECT` from a Native file): rows/s | 665,560 | 873,622 | 0.76 |
| Full scan `SELECT * FROM hits`, cold: s; compressed MiB/s from Ceph | 2.08; 483 | 3.92; 250 | 0.53 (time) |
| ClickBench, 43 queries, cold: sum s; geometric mean ms | 5.67; 50.4 | 6.96; 62.3 | 0.82; 0.81 |
| ClickBench, 43 queries, warm: sum of medians s; geometric mean ms | 4.52; 35.3 | 5.06; 40.5 | 0.89; 0.87 |
| Small inserts `sync_10rows` (4 clients): INSERTs/s; p50 / p99 ms | 20.9; 190 / 223 | 21.9; 180 / 220 | 0.95 |
| Small inserts `sync_1000rows` (4 clients): rows/s | 20,777 | 21,784 | 0.95 |
| Small inserts `async_10rows` (16 clients): rows/s; p50 / p99 ms | 832; 190 / 216 | 872; 180 / 237 | 0.95 |
| Merge of 10 parts, 5.0 M hits rows, cold: s; uncompressed MiB/s | 24.7; 119 | 26.0; 114 | 0.95 (time) |
| Removal, `DROP ... SYNC` of 1000 small parts (13,001 objects): s; objects/s | 2.70; 4,817 | 4.32; 3,010 | 0.63 (time) |
| Removal, `DROP ... SYNC` of one 2.5 M-row part (344 objects, 396 RADOS objects): s | 0.22 | 0.18 | 1.2 (time) |

Reading the numbers:

- **Reads** are faster on `rados`: a cold full scan reads 483 MiB/s against 250 MiB/s through RGW, and the cold
  ClickBench run is 18% shorter (geometric mean 0.81). The `P0.12` default target "cold reads on `rados` no slower than
  `s3` through RGW" holds on this machine. Single-column scans that read few large objects (`SELECT URL`) are equal:
  there the OSD, not the access path, is the limit.
- **Merge** is 5% faster on `rados` (cold, same part layout).
- **Small inserts** are 5% slower on `rados` (p50 190 ms against 180 ms; p99 equal). Both are dominated by the part
  commit of ClickHouse itself (the local-disk `MergeTree` of `P0.11` has p50 170 ms on the same machine type); the
  storage requests per `INSERT` are the same (about 3.4 synchronous, 0.9 asynchronous).
- **Bulk load** is 24% slower on `rados`: see [Bulk load](#bulk-load-finding). A known cause, not a hardware limit.
- **Removal** is not slower on `rados` on this cluster: 1.1-1.8 ms per RADOS request, 4,817 objects/s for small
  parts against 3,010 through RGW. The slow removal seen in `P1R.12` comes from serial removal inside a blob-killer
  task and shows when a request takes long: see [Removal](#removal-finding).

## Setup {#setup}

| Item | Value |
|---|---|
| Machine | GCP `ch-ceph-bench`, `n2-standard-16` (16 vCPU, 8 cores Intel Xeon 2.80 GHz, 64 GiB), Ubuntu 24.04, kernel `7.0.0-1021-gcp`: the fixed benchmark machine of [`P0.11`](../perf-baseline/README.md#hardware) |
| Disks | ClickHouse data, local metadata and the source file on local NVMe `nvme0n1` (ext4, `/work`); the Ceph OSD on the second local NVMe `nvme0n2` (ext4, `/var/lib/ceph`, a 300 GB BlueStore block file) |
| Ceph | Squid 19.2.3 (Ubuntu packages; the project's minimum is Reef 18.2), the single-host cluster of `P1R.2` (`ci/jobs/scripts/functional_tests/setup_ceph.sh` with native daemons): one monitor, one manager, one BlueStore OSD, one RADOS Gateway (beast, 64 threads), `CEPH_MEMORY_LIMITED=0` (`osd_memory_target` 4 GiB, BlueStore cache autotuned, `bluestore_default_buffered_read` true), loopback |
| Pools | `clickhouse-data` (the `rados` disk) and `default.rgw.buckets.data` (RGW object data): both replicated, size 1, 32 placement groups, created before the first write; the gateway's other pools keep 8 |
| ClickHouse | the tree of this branch at the start of `P1R.15` (`git rev-parse HEAD^{tree}` `c233927174b2…`), Release, glibc (`-DUSE_MUSL=OFF -DENABLE_RADOS=1 -DENABLE_LIBRARIES=OFF -DENABLE_AWS_S3=1 -DENABLE_JEMALLOC=1 -DENABLE_RUST=OFF -DENABLE_THINLTO=0`, clang-23), built on the machine; binary sha256 `bf9709e2…` in [`env.txt`](results/2026-12-07-gcp-n2-standard-16-nvme/env.txt) |
| Server | one `clickhouse-server`, no Keeper, plain `MergeTree` in both configurations, `max_server_memory_usage` 20 GB, `mark_cache_size` 1 GiB, `old_parts_lifetime` 30 s |
| `rados` disk | `metadata_type` `local`, `stripe_size` 4 MiB (the default; RGW stripes at 4 MiB too), `max_inflight_ops` 64, user `client.clickhouse-query` |
| `rgw_s3` disk | `type` `s3`, endpoint `http://127.0.0.1:18080/clickhouse/p1r15/<run>/`, all `s3` defaults, `metadata_type` `local` |
| Caches | no filesystem cache on either disk, so every read of part data goes to Ceph |

Both configurations share the OSD, the NVMe and the CPU, so the comparison isolates the access path: librados in the
server process against HTTP to the gateway, which then uses librados itself.

## Workloads and method {#method}

| Phase | Procedure | Runs |
|---|---|---|
| `load` | `INSERT INTO hits SELECT * FROM file('hits.native', Native)`: ClickBench `hits_0..9.parquet` (10 M rows) converted once to Native, so no Parquet decoding is measured; the last copy is merged into one part, so that both configurations query the same layout | 3 per configuration |
| `queries` | `SELECT * FROM hits` and `SELECT URL FROM hits` (storage read throughput), then the 43 ClickBench queries of `tests/performance/clickbench.xml`; per query one cold run and 3 warm runs | 1 cold + 3 warm |
| `insert` | `clickhouse-benchmark` replaying distinct `INSERT ... VALUES` into `ins (ts DateTime, k UInt64, s String, x Float64) ORDER BY (k, ts)`: the `P0.11` workloads `sync_1000rows` (4 clients, 1000 INSERTs), `sync_10rows` (4 clients, 1000), `async_10rows` (16 clients, 10,000, `async_insert = 1`, `wait_for_async_insert = 1`) | 3 |
| `merge` | 10 parts of hits (`WatchID % 20 = j`, 5.0 M rows) that background merges cannot touch, caches dropped, `OPTIMIZE TABLE ... FINAL`; duration from `system.part_log` | 3 |
| `removal` | `DROP TABLE ... SYNC` (waits for the blob removal, `disk_transaction_wait_for_blob_removal`) of a table with one 2.5 M-row part written directly as one part, and of a table with 1000 compact parts (`PARTITION BY p`, 100 rows each); also on `rados_par`, the `rados` disk with one blob per blob-killer task | 3 |

"Cold" drops the mark, uncompressed, primary index, query condition, query and page caches of ClickHouse, the OS page
cache, and the BlueStore cache of the OSD (`ceph tell osd.* cache drop`); otherwise a cold read would be served from OSD
memory. Query times are the server's `query_duration_ms`; storage request counts are the `Rados*` and `S3*` profile
events of the query, the merge (`system.part_log`), or — for small inserts and removals, whose storage requests are not
attributed to the query — the difference of the server-wide counters around the workload.

## Bulk load {#bulk-load-finding}

The bulk load writes the same bytes with the same number of storage requests (9,254 against 9,176) but takes 15.0 s on
`rados` against 11.4 s through RGW. A load with the real-time query profiler at 10 ms
([`profile_load.txt`](results/2026-12-07-gcp-n2-standard-16-nvme/profile_load.txt)) shows why:

- On `rados`, the pipeline threads that compress and write the part wait in `RadosAioOperation::wait` (1,884 of
  17,540 samples): `WriteBufferFromRados` waits for the oldest stripe when its window is full and writes the head of
  every file synchronously in `finalize`, on the thread that produced the data.
- On `rgw_s3`, the same threads hand each upload to the `VFSWrite` thread pool and keep compressing (53,948 samples
  of those pool threads waiting on sockets, outside the pipeline).

The difference is where the write completes, not how fast Ceph takes it. Finishing the head write (and the
completion of the last stripes) off the pipeline thread, as the S3 path does, should close the gap. This is a
follow-up for the `rados` write path, not a change of design: the head is still written after every stripe completed
(section 4.4).

## Removal {#removal-finding}

`P1R.12` measured about 0.1-0.2 s per removed object on its test cluster (16.7 s for 87 objects on an erasure-coded
pool in a container on the build machine). On this machine removal is fast, and not slower than RGW:

| Table | Config | Objects | RADOS objects | `DROP` s | Objects/s | Remove requests | Mean RADOS request ms |
|---|---|---|---|---|---|---|---|
| one 2.5 M-row part | `rados` | 344 | 396 | 0.22 | 1,578 | 396 | 1.13 |
| one 2.5 M-row part | `rgw_s3` | 344 | 396 | 0.18 | 1,893 | 5 (`DeleteObjects`) | |
| one 2.5 M-row part | `rados_par` | 344 | 396 | 0.14 | 2,424 | 396 | 1.88 |
| 1000 small parts | `rados` | 13,001 | 13,001 | 2.70 | 4,817 | 13,001 | 1.76 |
| 1000 small parts | `rgw_s3` | 13,001 | 13,001 | 4.32 | 3,010 | 143 (`DeleteObjects`) | |
| 1000 small parts | `rados_par` | 13,001 | 13,001 | 1.70 | 7,665 | 13,001 | 1.84 |

The cause of the `P1R.12` numbers is in the removal path, and it shows when one RADOS request is slow:

1. With `metadata_type = local`, a `DROP` queues the blobs and the `BlobKillerThread` removes them in tasks of
   `blobs_in_task` blobs (default 100) on up to 16 threads (64 for a long queue), and the transaction waits for them.
2. For `s3`, a task is one `DeleteObjects` request of up to 100 keys. For `rados`,
   `RadosObjectStorage::removeObjectsIfExist` removes the blobs of a task one after the other, and
   `RadosStripedObjects::remove` removes the stripes of each blob one after the other, the head last, each with a
   synchronous `rados_write_op_operate` (one request per 4 MiB stripe; no batching, no `aio`).
3. A task therefore takes (RADOS objects in it) × (request latency). A table with at most 100 blobs is one task, so
   its removal is fully serial: 87 objects at the 0.1-0.2 s per request of an erasure-coded pool on the shared build
   machine give the 16.7 s of `P1R.12`, where `s3` sends one request. Here a request takes about 1.1-1.8 ms, so the
   same serial path removes 1,500-4,800 objects per second.
4. `rados_par` (the same disk with `blobs_in_task = 1`, so each blob is its own task on the pool) confirms it: 1.5 to
   1.6 times the removal rate of `rados` with the same request latency.

Fix (follow-up for the `rados` disk): remove the blobs of a task with asynchronous operations through the existing
in-flight window (`max_inflight_ops`): all stripes of a blob in parallel, then its head once they completed, keeping the
head-last order that makes an interrupted removal repeatable. Until then, `data_background_cleanup.blobs_in_task` of a
`rados` disk can be lowered; that only parallelizes across blobs, not across the stripes of one blob.

## Build note: jemalloc {#jemalloc}

The project's glibc `rados` builds have so far used `-DENABLE_LIBRARIES=OFF`, which also turns off jemalloc: the
server and librados then run on glibc `malloc`, unlike design section 4.2, where librados shares ClickHouse's jemalloc.
On such a binary, after one 10 M-row load and `DROP`, resident memory stayed at 8 GiB while the allocations tracked by
ClickHouse were 303 MiB (`MemoryTrackingUncorrected`); the memory tracker is corrected to resident memory, so the next
loads failed with `MEMORY_LIMIT_EXCEEDED` even with a 20 GB limit. This happened on the local disk as well, so it is not
a `rados` defect. All numbers here come from a build with `-DENABLE_JEMALLOC=1`, where memory returns after each load.
Benchmarks and CI build types of `rados` (`P3.3`) should add `-DENABLE_JEMALLOC=1`.

## Gaps {#gaps}

- One OSD on one NVMe, replicated size 1, loopback: the comparison is of the access paths on equal hardware, not of a
  production cluster. Erasure-coded pools, several OSDs and a network between client and OSDs (where `rados` saves a
  hop that RGW adds) are not measured; the removal finding above explains the `P1R.12` erasure-coded observation from
  the code and the `rados_par` measurement rather than from a slow-pool measurement.
- Ceph Squid 19.2.3 from the Ubuntu archive, not the minimum Reef 18.2 of the plan.
- Both disks use `metadata_type = local`; the shared catalog (`P3.1`) is not involved. `P0.11` measured
  `ReplicatedMergeTree` on MinIO with a filesystem cache; those numbers are a different configuration and not compared
  here.

## Reproduce {#reproduce}

On the benchmark machine, as root, with the second NVMe free for Ceph, a glibc build of this tree at
`$WORK/bin/clickhouse` (options in [Setup](#setup)), the Ceph Squid packages (`ceph-mon ceph-mgr ceph-osd radosgw
ceph-common librados2`) and a ClickHouse binary that reads Parquet at `$CH_PARQUET`:

```bash
export WORK=/work/p1r15/bench CH_PARQUET=/work/perf/bin/clickhouse
S=design/rados-vs-rgw/scripts/run_rados_bench.sh
bash $S ceph data env                 # fresh Ceph cluster on /dev/nvme0n2, hits as Native, env.txt
bash $S start smoke load queries insert merge removal stop
bash $S start; bash design/rados-vs-rgw/scripts/profile_load.sh; bash $S stop
python3 design/rados-vs-rgw/scripts/summarize.py $WORK/results > $WORK/results/summary.md
bash $S ceph_stop
```

Parameters (`RUNS`, `REPS`, `PG_NUM`, `CEPH_DEVICE`, `CEPH_OSD_SIZE`, `MAX_SERVER_MEMORY`, `CONFIGS`,
`REMOVAL_CONFIGS`) are listed at the top of `run_rados_bench.sh`; the values of this result set are in `env.txt`.
