# Small files and caches on Ceph (`P3.5`) {#ceph-tuning}

What the small files of parts cost on a `rados` disk, which defaults follow from it, how much omap a part takes, and how long the orphan scan
of a pool with more than 10 million objects takes. Work item `P3.5` of `design/clickhouse-on-ceph-plan.md`, measured on 2027-01-02.

## Results {#results}

| Question | Before | After |
|---|---|---|
| Objects of a small compact part of a table with 105 columns | 109 | 4 |
| Omap of such a part: logical / physical on the OSD | 45 KB / 20.0 KB | 22 KB / 6.3 KB |
| 10 million rows in inserts of 50,000 rows, with merges: RADOS writes | 84,000 | 14,700 |
| The same: duration of the inserts | 21 s | 16 s |
| Merge of 20 compact parts of 50,000 rows into a wide part: bytes read | 11.7 GB | 0.22 GB |
| Five columns of compact parts of 50,000 rows, cold: time, bytes | 211 ms, 250 MB | 52 ms, 15 MB |
| Orphan scan of a pool with 12.5 million objects, in background rounds | about 56 minutes (1.9 million objects in 10 minutes) | 98 s |

Decisions:

1. **`min_bytes_for_wide_part_in_shared_catalog` = 100 MiB** is the new default threshold of wide parts for the `SharedCatalogMergeTree`
   engines. An explicit `min_bytes_for_wide_part` still decides.
2. **Packed parts stay as they are.** They are the default of plain `MergeTree` on `rados` for parts below 1 GiB. `SharedCatalogMergeTree` has none
   and does not need them: a small compact part is 4 objects.
3. **Manifests stay in omap** (decision D6 is final).
4. **The defaults of the orphan scan stay** (4 threads, 10,000 objects per slice, 100,000 per round). What changed is that an unfinished scan goes on
   in the next round at once.
5. **The page cache of the server is the recommended cache** for `rados` disks (`use_page_cache_for_disks_without_file_cache = 1`). It is a
   setting of the query or of a profile; its default did not change.
6. **Vertical merges of compact parts stay on** (`allow_vertical_merges_from_compact_to_wide_parts`).

## What was fixed {#fixes}

- **One object per column of statistics.** The statistics of each column were a file, and so an object, of every `SharedCatalogMergeTree` part. They are
  one file now, as in the other engines, and `columns_substreams.txt` is in the manifest.
- **Gaps were read.** A reader that skips to another column of a compact part read everything between the columns, up to 4 MiB, because it took a
  seek for expensive. RADOS has no connection to keep, so a seek is free. The buffer of a compact part was as large as its largest column, also if
  that column was not read.
- **A scan paused after every 100,000 objects** until the next GC round, 30 seconds by default.

Parts of both builds are compatible: the new build reads, mutates and merges the parts of the old one with their statistics. The old build reads the new
parts with the same data, but without their statistics, so a mixed cluster only estimates worse. Checked with a compact and a wide table of `hits`.

## Setup {#setup}

- One machine of Google Cloud, `n2-standard-16` (16 vCPU, 64 GB), local NVMe disks. [`env.txt`](results/after/env.txt) has the versions.
- Ceph 19.2.3 on the same machine: one monitor, one manager, one OSD of 230 GB, pools with one replica and 32 placement groups
  ([`ceph.txt`](results/ceph.txt)).
- The data is `hits` of ClickBench, 10 million rows, 105 columns.
- *Before* is the project branch at `7706a88838cb`, *after* is commit `32dd92f76276`. The new default came later, so the runs set the thresholds explicitly.
- Before cold runs the caches of the server, of the OSD and of the kernel are dropped. Times are medians of 2 to 5 repetitions.

**Limits.** There is no network between server and OSD and no replication, so the absolute times are best cases. With a real network every
request costs more, which favours fewer objects and caches more than these numbers show. One OSD also hides how the scan scales with OSDs.

## Parts by format {#formats}

`scmt` is `SharedCatalogMergeTree`. Inserts of one part, before → after:

| Rows per part | Compact: RADOS writes | Compact: insert | Wide: RADOS writes | Wide: insert |
|---:|---:|---:|---:|---:|
| 1,000 | 115 → 7 | 95 → 76 ms | 467 → 362 | 137 → 127 ms |
| 5,000 | 115 → 7 | 106 → 86 ms | 464 → 359 | 147 → 137 ms |
| 20,000 | 115 → 7 | 147 → 126 ms | 462 → 357 | 187 → 183 ms |
| 50,000 | 116 → 8 | 237 → 217 ms | 460 → 355 | 287 → 278 ms |
| 150,000 | 119 → 11 | 514 → 539 ms | 458 → 353 | 607 → 585 ms |
| 1,000,000 | 138 → 30 | 3656 → 3671 ms | 467 → 362 | 3572 → 3527 ms |

Plain `MergeTree` with 5,000 rows: packed 1 write and 48-54 ms, full compact 11 writes and 46-48 ms, full wide 327 writes and 96-100 ms. An insert
into `SharedCatalogMergeTree` is slower because it also writes a journal, a manifest and a commit record, and commits in Keeper.

Cold queries over parts of 50,000 rows, after the fixes:

| Columns read | Compact | Wide |
|---|---:|---:|
| all 105 | 192 ms, 164 reads | 468 ms, 6483 reads |
| `URL` | 54 ms | 38 ms |
| five small columns | 52 ms | 28 ms |
| three columns, range of the key | 21 ms | 17 ms |

So a wide part is better for queries of few columns, and a compact part for inserts and for merges that read all columns. Merges bring the data
into wide parts soon, which is what the next section measures.

## `min_bytes_for_wide_part` {#threshold}

10 million rows in 200 inserts of 50,000 rows from 4 clients, with background merges. *Quiet* is the time until no merge was left. The runs are in
[`results/after`](results/after/ingest.tsv) and [`results/thresholds`](results/thresholds/ingest.tsv).

| Threshold | RADOS writes | Inserts | Median insert | Quiet, each run |
|---|---:|---:|---:|---|
| 10 MiB (old default) | 84,000 | 21 s | 405-437 ms | 27, 29 s |
| 50 MiB | 14,400 | 15 s | 302 ms | 27, 27, 26 s |
| **100 MiB** | 14,700 | 16 s | 308 ms | 26, 27, 54 s |
| 200 MiB | 6,400 | 15 s | 299 ms | 31, 63, 33 s |
| 1 GiB | 4,100 | 15 s | 297 ms | 74, 36 s |

(1 GiB and the first row of 10 MiB come from the first set of runs, 1 GiB with horizontal merges only.) A long *quiet* time means that one more large
merge was selected.

A higher threshold saves writes until the merges themselves write compact parts of hundreds of megabytes. Then the last merges take longer, and
queries of a few columns get slower: five columns take 84 ms at 100 MiB and 105 ms at 200 MiB. 100 MiB has five sixths of the savings without that.
50 MiB is as good for inserts of this size; 100 MiB leaves room for larger inserts.

**Vertical merges of compact parts** read each column of each granule with a request of its own: 153,000 reads in this workload, and 11,000 with
horizontal merges. The duration is the same here, and a horizontal merge of 105 columns took 540-1040 MB of memory where a vertical one took 150-235 MB, so
the default stays. On a cluster whose OSDs are short of IOPS, set `allow_vertical_merges_from_compact_to_wide_parts = 0` if there is memory for it.

## Omap per part {#omap}

Logical bytes in the meta pool per part (keys and values), with the default inline limit of 64 KiB. Each part also has a commit record of 41 bytes.

| Columns | Format | Manifest, before → after | Journal, before → after | Outside of omap |
|---:|---|---:|---:|---:|
| 10 | compact | 4.5 → 3.2 KB | 2.2 → 0.8 KB | |
| 10 | wide | 8.7 → 7.5 KB | 5.1 → 5.1 KB | |
| 105 | compact | 34.3 → 21.0 KB | 10.8 → 0.8 KB | |
| 105 | wide | 94.0 → 81.1 KB | 45.0 → 45.0 KB | |
| 300 | compact | 102.0 → 61.4 KB | 45.0 → 0.8 KB | |
| 300 | wide | 232.8 → 191.6 KB | 136.1 → 90.5 KB | |
| 1000 | compact | 233 → 28.0 KB | 90.5 → 0.8 KB | 175 KB |
| 1000 | wide | 580 → 462 KB | 318 → 227 KB | 175 KB |

On the OSD, 3000 compact parts of 105 columns took **6.3 KB of omap and 5.5 KB of other metadata per part** (before: 20.0 KB and 30.4 KB), after a
compaction of RocksDB, which compresses. A million such parts take 12 GB on the DB device of one replica.

The same 3000 parts load in 0.97 s on a server with cold caches (before: 1.51 s), with 2 reads per part instead of 4.

### D6: omap or plain objects for manifests {#d6}

The manifest of a real part, written and read by one client as an omap and as one plain object with the same bytes (4000 operations each, median / p95
in ms, [`manifests.tsv`](results/after/manifests.tsv)):

| Operation | Compact, omap | Compact, plain | Wide, omap | Wide, plain |
|---|---:|---:|---:|---:|
| create | 1.21 / 2.77 | 1.28 / 1.83 | 2.41 / 2.80 | 1.28 / 2.43 |
| read all, cold | 0.31 / 0.61 | 0.53 / 0.62 | 0.85 / 1.97 | 0.67 / 0.76 |
| read only the small files, cold | 0.22 / 0.30 | not possible | 0.29 / 0.37 | not possible |

Omap is as fast for compact parts, and costs about 1 ms more to create and 0.2 ms more to read for wide parts with 362 keys. In return, a part that is loaded
reads only the keys that it needs, and a wide part is created after seconds of writing its data. So there is no reason for a second layout on RADOS.

## Orphan scan {#scan}

The pools had 12.48 million objects of data and 0.26 million of metadata: 104,000 wide parts of about 100 objects each, and the objects of other tenants,
which the scan lists too. It compared 10.7 million objects with the catalog. No orphan was reported and no object was left unattributed.

One round with an unlimited budget, two runs each:

| Threads | Objects per slice | Scan |
|---:|---:|---:|
| 1 | 10,000 | 122, 121 s |
| **4** | **10,000** | 79, 80 s |
| 8 | 10,000 | 76, 76 s |
| 16 | 10,000 | 79, 75 s |
| 4 | 1,000 | 162, 159 s |
| 4 | 100,000 | 62, 63 s |

With the default budget of 100,000 objects per round the scan took **98 s** in 107 rounds that followed each other. The old build compared 1.9 million objects in 10 minutes, where the measurement was
stopped, which makes about 56 minutes for a whole scan.

Load during a scan in one round, 4 threads: the median insert of 5000 rows went from 98 to 102 ms (p95 122 to 134 ms), and a cold query from 33 to 43 ms
(p95 39 to 79 ms). With 16 threads the p95 of the query rose from 38 to 184 ms. More threads do not make the scan of one OSD faster, so 4 stays.

## Caches {#caches}

The 43 queries of ClickBench on 10 million rows, sum in seconds. *Merged* is one large part, *small parts* are 200 parts of 50,000 rows.

| Table | Cache | Cold | Hot | Reads, cold | Reads, hot |
|---|---|---:|---:|---:|---:|
| merged | none | 4.3 | 2.7 | 8,853 | 8,292 |
| merged | `cache` disk on NVMe | 5.1 | 2.2 | 3,478 | 0 |
| merged | page cache | 4.1 | 2.1 | 2,524 | 0 |
| small parts | none | 6.7 | 3.3 | 48,638 | 19,782 |
| small parts | `cache` disk on NVMe | 7.7 | 2.1 | 48,985 | 0 |
| small parts | page cache | 6.8 | 1.9 | 46,508 | 0 |

The page cache is the fastest when hot and costs nothing when cold; a `cache` disk makes cold queries 15-20% slower. It is worth having where
the working set does not fit in memory, or where a restarted server must not start cold.

## How to repeat {#repeat}

[`scripts/bench.py`](scripts/bench.py) has one phase per section and explains its variables. The cluster is started by
[`start_bench_ceph.sh`](../scmt-hot-paths/scripts/start_bench_ceph.sh).

- `layout`, `buffers`: formats. `ingest`: thresholds. `omap`, `manifests`, `load_parts`: metadata.
- `fill`, then `scan`, `scan_background`, `scan_load`: the scan. `cache`: caches.

Two columns cannot be compared between *before* and *after*: the query `one_integer` of `layout` was answered from statistics in the first run and was
then changed, and `data_objects_per_part` of plain `MergeTree` counts objects that were removed at the same time.
