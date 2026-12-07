## Bulk load {#bulk-load}

`INSERT INTO hits SELECT * FROM file('hits.native', Native)`, 10 M rows; median (min-max) of the repetitions.

| config | rows/s | compressed MiB/s | seconds | write requests | bytes on disk, MiB |
|---|---|---|---|---|---|
| `rados` | 665,560 (658,130-671,323) | 59.8 (59.1-60.4) | 15.0 (14.9-15.2) | 9,254 | 898 |
| `rgw_s3` | 873,622 (862,051-886,750) | 78.5 (77.5-79.7) | 11.4 (11.3-11.6) | 9,176 | 899 |

## Full scans {#full-scans}

Cold: ClickHouse caches, OS page cache and the OSD's BlueStore cache dropped; warm: median of the warm runs (no filesystem cache on either disk, so warm runs read from Ceph too, from a warm OSD cache). MiB/s is the compressed data read from the storage per second of query time.

| query | config | cold s | cold MiB/s | warm s | warm MiB/s | read requests (cold) |
|---|---|---|---|---|---|---|
| `SELECT * FROM hits` | `rados` | 2.08 | 483 | 1.92 | 526 | 24,564 |
| `SELECT * FROM hits` | `rgw_s3` | 3.92 | 250 | 4.12 | 258 | 14,615 |
| `SELECT URL FROM hits` | `rados` | 0.32 | 418 | 0.15 | 907 | 274 |
| `SELECT URL FROM hits` | `rgw_s3` | 0.31 | 426 | 0.16 | 839 | 160 |

## ClickBench {#clickbench}

| config | queries | cold: sum, s | cold: geomean, ms | warm: sum of medians, s | warm: geomean, ms |
|---|---|---|---|---|---|
| `rados` | 43 | 5.67 | 50.4 | 4.52 | 35.3 |
| `rgw_s3` | 43 | 6.96 | 62.3 | 5.06 | 40.5 |
| `rados` / `rgw_s3` |  | 0.82 | 0.81 | 0.89 | 0.87 |


Per query (ms):

| query | `rados` cold | `rgw_s3` cold | cold ratio | `rados` warm | `rgw_s3` warm | warm ratio |
|---|---|---|---|---|---|---|
| 1 | 2.00 | 2.00 | 1.00 | 1.00 | 1.00 | 1.00 |
| 2 | 2.00 | 1.00 | 2.00 | 1.00 | 1.00 | 1.00 |
| 3 | 2.00 | 2.00 | 1.00 | 2.00 | 2.00 | 1.00 |
| 4 | 2.00 | 2.00 | 1.00 | 2.00 | 2.00 | 1.00 |
| 5 | 30.0 | 48.0 | 0.62 | 20.0 | 25.0 | 0.80 |
| 6 | 56.0 | 75.0 | 0.75 | 46.0 | 57.0 | 0.81 |
| 7 | 2.00 | 2.00 | 1.00 | 2.00 | 2.00 | 1.00 |
| 8 | 17.0 | 70.0 | 0.24 | 11.0 | 23.0 | 0.48 |
| 9 | 63.0 | 88.0 | 0.72 | 49.0 | 62.0 | 0.79 |
| 10 | 76.0 | 105 | 0.72 | 63.0 | 95.0 | 0.66 |
| 11 | 33.0 | 52.0 | 0.63 | 27.0 | 50.0 | 0.54 |
| 12 | 44.0 | 113 | 0.39 | 36.0 | 103 | 0.35 |
| 13 | 87.0 | 109 | 0.80 | 71.0 | 83.0 | 0.86 |
| 14 | 100 | 130 | 0.77 | 94.0 | 112 | 0.84 |
| 15 | 91.0 | 106 | 0.86 | 81.0 | 98.0 | 0.83 |
| 16 | 34.0 | 42.0 | 0.81 | 28.0 | 38.0 | 0.74 |
| 17 | 119 | 127 | 0.94 | 91.0 | 111 | 0.82 |
| 18 | 55.0 | 65.0 | 0.85 | 70.0 | 28.0 | 2.50 |
| 19 | 169 | 213 | 0.79 | 141 | 170 | 0.83 |
| 20 | 65.0 | 20.0 | 3.25 | 2.00 | 2.00 | 1.00 |
| 21 | 201 | 253 | 0.79 | 116 | 83.0 | 1.40 |
| 22 | 259 | 327 | 0.79 | 172 | 59.0 | 2.92 |
| 23 | 503 | 595 | 0.85 | 299 | 250 | 1.20 |
| 24 | 303 | 630 | 0.48 | 221 | 440 | 0.50 |
| 25 | 61.0 | 82.0 | 0.74 | 25.0 | 23.0 | 1.09 |
| 26 | 53.0 | 69.0 | 0.77 | 60.0 | 21.0 | 2.86 |
| 27 | 64.0 | 82.0 | 0.78 | 26.0 | 21.0 | 1.24 |
| 28 | 36.0 | 48.0 | 0.75 | 30.0 | 45.0 | 0.67 |
| 29 | 1,790 | 1,869 | 0.96 | 1,739 | 1,800 | 0.97 |
| 30 | 14.0 | 14.0 | 1.00 | 13.0 | 14.0 | 0.93 |
| 31 | 97.0 | 126 | 0.77 | 57.0 | 123 | 0.46 |
| 32 | 168 | 204 | 0.82 | 97.0 | 158 | 0.61 |
| 33 | 191 | 242 | 0.79 | 140 | 168 | 0.83 |
| 34 | 282 | 307 | 0.92 | 214 | 229 | 0.93 |
| 35 | 263 | 323 | 0.81 | 215 | 224 | 0.96 |
| 36 | 33.0 | 43.0 | 0.77 | 26.0 | 35.0 | 0.74 |
| 37 | 48.0 | 64.0 | 0.75 | 40.0 | 49.0 | 0.82 |
| 38 | 36.0 | 39.0 | 0.92 | 25.0 | 35.0 | 0.71 |
| 39 | 37.0 | 51.0 | 0.73 | 33.0 | 42.0 | 0.79 |
| 40 | 110 | 116 | 0.95 | 83.0 | 98.0 | 0.85 |
| 41 | 27.0 | 36.0 | 0.75 | 19.0 | 27.0 | 0.70 |
| 42 | 28.0 | 38.0 | 0.74 | 19.0 | 29.0 | 0.66 |
| 43 | 22.0 | 31.0 | 0.71 | 16.0 | 23.0 | 0.70 |

## Small inserts {#small-inserts}

`clickhouse-benchmark` replaying distinct `INSERT ... VALUES` (as `P0.11`); median (min-max) of the repetitions.

| workload | config | rows/s | INSERTs/s | p50 ms | p99 ms | write requests per INSERT | failed |
|---|---|---|---|---|---|---|---|
| `sync_1000rows` | `rados` | 20,777 (20,656-20,821) | 20.8 (20.7-20.8) | 190 | 221 | 3.37 | 0 |
| `sync_1000rows` | `rgw_s3` | 21,784 (21,390-21,838) | 21.8 (21.4-21.8) | 182 | 223 | 3.37 | 0 |
| `sync_10rows` | `rados` | 209 (208-213) | 20.9 (20.8-21.3) | 190 | 223 | 3.33 | 0 |
| `sync_10rows` | `rgw_s3` | 219 (219-219) | 21.9 (21.9-21.9) | 180 | 220 | 3.35 | 0 |
| `async_10rows` | `rados` | 832 (832-833) | 83.2 (83.2-83.3) | 190 | 216 | 0.93 | 0 |
| `async_10rows` | `rgw_s3` | 872 (869-873) | 87.2 (86.9-87.3) | 180 | 237 | 0.93 | 0 |

## Merge {#merge}

`OPTIMIZE TABLE ... FINAL` of 10 parts (5.0 M hits rows), caches dropped before; duration from `system.part_log`; median (min-max).

| config | seconds | rows/s | uncompressed MiB/s read | compressed MiB/s written | read requests | write requests |
|---|---|---|---|---|---|---|
| `rados` | 24.7 (24.7-24.8) | 202,186 (201,437-202,530) | 119 (119-120) | 20.8 (20.7-20.8) | 3,184 | 450 |
| `rgw_s3` | 26.0 (25.9-26.1) | 192,530 (191,813-192,700) | 114 (113-114) | 19.8 (19.7-19.8) | 2,652 | 363 |

## Removal {#removal}

`DROP TABLE ... SYNC` (waits for the blob removal, `disk_transaction_wait_for_blob_removal`); objects are the blobs of the table, RADOS objects one per 4 MiB stripe (RGW stores S3 objects in 4 MiB RADOS objects too); median (min-max).

| table | config | parts | objects | RADOS objects | DROP seconds | objects/s | remove requests | mean RADOS request ms |
|---|---|---|---|---|---|---|---|---|
| `one_part_2_5m_rows` | `rados` | 1 | 344 | 396 | 0.22 (0.17-0.22) | 1,578 (1,533-2,000) | 396 | 1.13 |
| `one_part_2_5m_rows` | `rgw_s3` | 1 | 344 | 396 | 0.18 (0.18-0.19) | 1,893 (1,838-1,947) | 5 | n/a |
| `one_part_2_5m_rows` | `rados_par` | 1 | 344 | 396 | 0.14 (0.14-0.18) | 2,424 (1,889-2,522) | 396 | 1.88 |
| `1000_small_parts` | `rados` | 1,000 | 13,001 | 13,001 | 2.70 (2.18-2.85) | 4,817 (4,558-5,953) | 13,001 | 1.76 |
| `1000_small_parts` | `rgw_s3` | 1,000 | 13,001 | 13,001 | 4.32 (4.08-4.33) | 3,010 (3,004-3,185) | 143 | n/a |
| `1000_small_parts` | `rados_par` | 1,000 | 13,001 | 13,001 | 1.70 (1.66-1.98) | 7,665 (6,574-7,821) | 13,001 | 1.84 |

