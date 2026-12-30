# Logical hash ranges against physical buckets (`P4.1`, decision D3) {#bucket-benchmark}

Can a table of `SharedCatalogMergeTree` be split between shards by a range of the sharding hash alone, or are physical buckets
(design section 7.1) worth their extra parts? This benchmark is the gate of decision D3.

**Result (2026-12-29): the buckets do not win, outcome 3 of the [decision rule](#decision-rule): logical ranges, `bucket_count = 1`.** They are
faster on ClickBench over 4 shards (0.91 of the time of `logical`, just short of the required 0.90), slower on TPC-H (1.17), and every guard
on writes fails: loads take 2.1 times as long, merges 1.8 times, and the p99 of small unbatched inserts is 7 to 9 times as high. The rule was
fixed before the measurement, but by this work item and not together with the owner, so they were asked. They decided on 2026-12-29 for ranges, without
physical buckets as an option (`P4.2`, design section 7.1).

## Layouts {#layouts}

The same rows in three tables. No engine change is needed: the buckets are an explicit partition key, and `bucket_count = 1` everywhere.

| Layout | Definition | Read by shard `i` of `n` |
|---|---|---|
| `logical` | `ORDER BY (sipHash64(key), <sorting key>)` | `sipHash64(key)` in the range `i` of `n`: a prefix of the primary key |
| `buckets` | `PARTITION BY sipHash64(key) % 16 ORDER BY (<sorting key>)` | `_partition_value.1 IN (<list of buckets>)`: whole partitions, as the bucket list of design section 7.4 |
| `plain` | `ORDER BY (<sorting key>)` | as `logical`, but every shard has to read and hash the key of all rows. Reference only, never judged |

`buckets_key` in the results is the table `buckets` read with a range of `sipHash64(key) % 16` instead of the partition list. Not judged.

A query goes to a `Distributed` table over `n` shards; on each shard it reads a view that adds the filter of that shard, and the initiator
merges the partial results, as `P4.4` will. The ranges are those of `parallel_replicas_custom_key` with `parallel_replicas_mode =
'custom_key_range'` (`getCustomKeyFilterForParallelReplica`), but the setting itself cannot run these queries:

- on a `Distributed` table over the replicas of one shard it forces `distributed_group_by_no_merge = 2`, so that `count()` returns one row
  per replica: it is meant for keys that keep every group on one replica;
- on a `SharedCatalogMergeTree` table it is ignored, and one node reads everything, because the engine does not declare
  `supportsReplication`.

The harness fails if a query did not run on every shard.

## Workloads {#workloads}

The target workloads are those of the performance targets of the project (`P0.12`, plan section 7), at their scale:

| Workload | Procedure |
|---|---|
| ClickBench, 4 shards | 43 queries on 10 million rows of `hits`, sharding key `UserID`. The initiator is shard 1 |
| TPC-H SF1, one node | 22 queries. Sharding keys: order key for `lineitem` and `orders`, part key for `part` and `partsupp`, the primary key for `customer` and `supplier`; `nation` and `region` are not split. One node reads everything: this measures the layout, because a view per shard cannot express the plan of a co-located join |
| Bulk load | `INSERT ... SELECT` of `hits` from a Native file |
| Merge | `OPTIMIZE TABLE ... FINAL` of 10 inserts of 0.5 million rows of `hits` each, cold; the time is the sum of the merges in `system.part_log` |
| Inserts | `clickhouse-benchmark`, 4 clients: `sync_10rows` (batched by the server, the default), `strictsync_10rows` and `strictsync_1000rows` (`async_insert = 0`) |

Every table is merged with `OPTIMIZE TABLE ... FINAL` before the queries. A query has 3 cold runs per layout (all caches of ClickHouse with
the filesystem cache, of the OS and of BlueStore dropped), one warm-up and 5 hot rounds that alternate between the layouts. Loads and merges
are repeated 3 times, inserts 5 times. ClickBench on 1, 2 and 3 shards is reported, not judged. Before the measurement, `bench.py verify`
compares the rows and the answers of all queries between the layouts and shard counts.

## Codec {#codec}

Without a codec in the configuration the size of a part chooses it: `LZ4` below 100 MB, `ZSTD(3)` from there on. With 10 million rows of
`hits` the one part of `logical` gets `ZSTD(3)` and the 16 parts of `buckets` get `LZ4`, which is faster to read and larger. A table that is
split between shards is larger than this one, and the parts of its buckets get `ZSTD(3)` too. There are therefore two result sets:

- **Pinned codec, judged by the rule below:** `default_compression_codec = 'ZSTD(3)'` for `hits`, TPC-H and the merged table in every layout.
- **Default codec, reported:** the first run. Its bulk load and inserts are also used by the rule, because all parts they write are
  below 100 MB and get `LZ4` in every layout.

This was found, and written here, after the ClickBench part of the default run (`buckets` / `logical` hot: 0.87 for the sum, 0.84 for the
geometric mean) and before any measurement with the pinned codec. It takes an advantage away from `buckets`.

## Decision rule {#decision-rule}

Fixed before the measurement (risk R6): this section was committed before the first measured run. All values are `buckets` / `logical`, times.

**Reads.** A query set is won if both the sum and the geometric mean of the per-query hot medians are at most 0.90, and both are below 1.00
in every one of the 5 rounds. Buckets win the reads if they win ClickBench or TPC-H and neither value of the other set is above 1.05.

**Guards.** What buckets may cost:

| Guard | Bound |
|---|---|
| ClickBench cold, sum and geometric mean | 1.10 |
| Bulk load, time per row; merge, time per uncompressed MiB | 1.25 |
| p99 of each of the three insert workloads | 1.25 |

**Outcomes.**

1. Buckets win the reads and every guard holds: D3 is confirmed, `bucket_count = 16` stays the default.
2. Buckets win the reads and a guard fails: physical buckets are kept (`P4.2`, `P4.5`, `P4.8` in full scope), and the owner decides the
   default `bucket_count` with the failed guards in view.
3. Otherwise, also if the result is inconclusive: logical ranges, `bucket_count = 1`, and the smaller scope of R6.

## Results {#results}

All tables, per query too: [pinned codec](results/2026-12-29-gcp-n2-standard-16-nvme/zstd/summary.md), judged, and
[default codec](results/2026-12-29-gcp-n2-standard-16-nvme/default-codec/summary.md). `buckets` / `logical`:

| Criterion | Bound | Pinned codec (judged) | Default codec |
|---|---|---|---|
| ClickBench hot, 4 shards, sum / geometric mean | 0.90 to win | 0.914 / 0.884 | 0.869 / 0.837: won |
| TPC-H hot, one node, sum / geometric mean | 0.90 to win, 1.05 not to veto | **1.168 / 1.188** | 1.024 / **1.0509** |
| Guard: ClickBench cold, sum / geometric mean | 1.10 | 0.79 / 0.75 | 0.88 / 0.80 |
| Guard: bulk load, time per row | 1.25 | **2.08** (measured once, `LZ4` parts) | **2.08** |
| Guard: merge, time per MiB | 1.25 | **1.76** | **1.50** |
| Guard: `sync_10rows` p99 | 1.25 | **1.53** (measured once) | **1.53** |
| Guard: `strictsync_10rows` p99 | 1.25 | **6.91** (measured once) | **6.91** |
| Guard: `strictsync_1000rows` p99 | 1.25 | **8.95** (measured once) | **8.95** |
| Outcome | | 3 | 3 |

Two of these are close calls. With the pinned codec the buckets miss the ClickBench win by 0.014 in the sum. With the default codec they win
ClickBench, and only the geometric mean of TPC-H, 1.0509 against a bound of 1.05, separates outcome 3 from outcome 2. Outcome 1, which keeps
`bucket_count = 16` as the default, is not close in either set: five of the guards fail.

`verify` found the same rows in all layouts on 1 and on 4 shards, and no query with a different answer; 11 queries were compared without their
`LIMIT`, because it cuts between equal rows.

## What the numbers say {#findings}

- **The gain on ClickBench is the sort order, not the pruning of shards.** Queries 37 to 43 filter on `CounterID`, the first column of the
  sorting key. `logical` has the hash in front of it and reads all rows of its range, 17.5 million instead of 1.2 million. Their sum is 0.57;
  that of the other 36 queries is 0.99.
- **The hash in front of the key costs a table that is not split, too.** On one node ClickBench takes 8.13 s with `logical`, 5.97 s with
  `buckets`, and 5.57 s with `plain`. The hash prefix must therefore be the user's choice for tables that are to be split, not something the
  engine adds to every table. Without it a shard reads and hashes the key of every row: `plain` takes 1.28 times as long as `logical` on 4 shards.
- **TPC-H loses to the number of parts.** Its tables are small, and 16 parts per table mean more streams and more files: cold runs are 1.25.
- **Small inserts pay for each part.** An `INSERT` of 1,000 rows writes 16 parts with 156 RADOS writes instead of 1 part with 13. This is
  the engine as it is today: an insert that writes its parts in parallel (open follow-up of `P5.7`) would reduce the
  latency, but not the number of requests, parts and merges.
- **More shards do not make ClickBench faster here.** `logical` takes 8.13 s on one node, and 12.58, 10.67 and 9.72 s on 2, 3 and 4 shards. The CPU
  goes into sending and merging aggregation states: query 33 receives 88 MiB, and uses 9.6 s of CPU on 4 shards against 1.1 s on one node. The
  views of the harness are not the reason: [reading a quarter through the view or with the same `WHERE`](results/2026-12-29-gcp-n2-standard-16-nvme/split_overhead.txt)
  costs the same. A single node also answers a few aggregates from column statistics. Both layouts pay this alike, so it
  moves the ClickBench ratio towards 1; TPC-H, which runs on one node, is not affected.
- **16 buckets do not divide evenly by 3:** the largest of 3 shards has 1.12 times the mean number of rows. Hash ranges are even for any number.
- **A filter written on the partition expression did not prune.** `EXPLAIN` showed 16 of 16 partitions for a range of `sipHash64(UserID) % 16`, and 4 of 4
  selected for `_partition_value.1 IN (...)`. A bucket list has to be passed as the latter.

## Limitations {#limitations}

- One machine: four servers with 2 cores each, Keeper, and a Ceph cluster with one OSD and no replication share it, and the network is
  loopback. Absolute times are not those of a real cluster; the ratios of one run are what is compared.
- 10 million rows and TPC-H scale factor 1. The cost of 16 parts per table weighs less in larger tables, which would favour the
  buckets on TPC-H; the cost of small inserts does not depend on the size of the table.
- TPC-H runs on one node. Co-located joins between shards are not measured, for either layout.
- Only 16 buckets were measured, not 4 or 8.
- `logical` evaluates the hash filter on every row, also where the primary key already proves the range. Leaving that out would favour `logical`.
- The phases of the default run were measured in two sittings of the same servers and data, before and after a restart.

## Setup and how to repeat it {#setup}

GCP `n2-standard-16` with local NVMe, Ceph Squid 19.2.3, a Release build with `-DUSE_MUSL=OFF` of commit `a9e9c9fb8dc9` (`P3.1`). Versions, hashes and
pools are in `env.txt` and `ceph.txt` of the results, the commit of the harness in `harness_commit.txt` (the default run was resumed twice, with
fixes of the harness that do not touch the measured queries). Start the Ceph cluster with `design/rados-vs-rgw/scripts/run_rados_bench.sh ceph`, then:

```bash
cd design/bucket-benchmark/scripts
export WORK=/work/p41
OUT=$WORK/results python3 bench.py start env load tpch_load layout explain verify clickbench tpch merge insert drop_ins
OUT=$WORK/results-zstd CODEC='ZSTD(3)' python3 bench.py env recompress verify clickbench tpch layout merge shards
python3 summarize.py $WORK/results                              # default codec
python3 summarize.py $WORK/results-zstd $WORK/results           # pinned codec, with the load and the inserts of the first run
python3 bench.py stop
```

The two runs take about 2 hours.
