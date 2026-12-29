# Logical hash ranges against physical buckets (`P4.1`, decision D3) {#bucket-benchmark}

Can a table of `SharedCatalogMergeTree` be split between shards by a range of the sharding hash alone, or are physical buckets
(design section 7.1) worth their extra parts? This benchmark is the gate of decision D3.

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
