### Bulk load {#bulk-load}

One `INSERT ... SELECT` per table from local files (Parquet for `hits`, CSV for TPC-H).

| Configuration | Table | Rows | Seconds | Rows/s | Compressed MiB | Uncompressed MiB |
|---|---|---|---|---|---|---|
| `mt_local` | `hits` | 10,000,000 | 34.22 | 292,216 | 897 | 5,854 |
| `mt_local` | `nation` | 25 | 0.13 | 190 | 0 | 0 |
| `mt_local` | `region` | 5 | 0.14 | 36 | 0 | 0 |
| `mt_local` | `part` | 200,000 | 0.33 | 614,998 | 11 | 29 |
| `mt_local` | `supplier` | 10,000 | 0.14 | 70,247 | 1 | 2 |
| `mt_local` | `partsupp` | 800,000 | 1.07 | 747,598 | 26 | 115 |
| `mt_local` | `customer` | 150,000 | 0.28 | 528,208 | 13 | 26 |
| `mt_local` | `orders` | 1,500,000 | 1.22 | 1,228,154 | 44 | 151 |
| `mt_local` | `lineitem` | 6,001,215 | 4.89 | 1,227,709 | 161 | 717 |
| `rmt_s3` | `hits` | 10,000,000 | 38.12 | 262,349 | 898 | 5,851 |
| `rmt_s3` | `nation` | 25 | 0.15 | 165 | 0 | 0 |
| `rmt_s3` | `region` | 5 | 0.18 | 28 | 0 | 0 |
| `rmt_s3` | `part` | 200,000 | 0.40 | 494,465 | 11 | 29 |
| `rmt_s3` | `supplier` | 10,000 | 0.18 | 56,219 | 1 | 2 |
| `rmt_s3` | `partsupp` | 800,000 | 1.34 | 595,466 | 26 | 115 |
| `rmt_s3` | `customer` | 150,000 | 0.34 | 435,945 | 13 | 26 |
| `rmt_s3` | `orders` | 1,500,000 | 1.30 | 1,153,154 | 44 | 151 |
| `rmt_s3` | `lineitem` | 6,001,215 | 5.28 | 1,136,838 | 161 | 717 |

### ClickBench {#clickbench-per-query}

Server-side `query_duration_ms` from `system.query_log`. Cold: one run after dropping the ClickHouse caches (mark, uncompressed, primary index, query condition, query, page, and filesystem cache). Hot: median and min-max of the following runs.

| Query | mt_local cold ms | mt_local hot median ms | mt_local hot min-max ms | mt_local hot spread % | rmt_s3 cold ms | rmt_s3 hot median ms | rmt_s3 hot min-max ms | rmt_s3 hot spread % | rmt_s3 / mt_local hot |
|---|---|---|---|---|---|---|---|---|---|
| Q1 | 2 | 2 | 2-2 | 0.0 | 2 | 2 | 1-2 | 50.0 | 1.00 |
| Q2 | 2 | 2 | 2-2 | 0.0 | 2 | 2 | 2-2 | 0.0 | 1.00 |
| Q3 | 3 | 3 | 3-32 | 966.7 | 3 | 3 | 2-3 | 33.3 | 1.00 |
| Q4 | 2 | 2 | 2-37 | 1,750 | 2 | 2 | 2-2 | 0.0 | 1.00 |
| Q5 | 46 | 29 | 28-37 | 31.0 | 50 | 39 | 31-40 | 23.1 | 1.34 |
| Q6 | 119 | 90 | 89-93 | 4.4 | 132 | 96 | 93-104 | 11.5 | 1.07 |
| Q7 | 3 | 3 | 3-28 | 833.3 | 3 | 3 | 3-3 | 0.0 | 1.00 |
| Q8 | 18 | 9 | 8-9 | 11.1 | 22 | 10 | 9-10 | 10.0 | 1.11 |
| Q9 | 114 | 96 | 92-102 | 10.4 | 139 | 104 | 104-107 | 2.9 | 1.08 |
| Q10 | 134 | 118 | 114-121 | 5.9 | 165 | 130 | 130-141 | 8.5 | 1.10 |
| Q11 | 41 | 26 | 25-26 | 3.8 | 54 | 31 | 29-32 | 9.7 | 1.19 |
| Q12 | 46 | 30 | 29-30 | 3.3 | 59 | 36 | 34-40 | 16.7 | 1.20 |
| Q13 | 137 | 112 | 107-113 | 5.4 | 149 | 125 | 109-133 | 19.2 | 1.12 |
| Q14 | 171 | 144 | 139-156 | 11.8 | 203 | 161 | 152-166 | 8.7 | 1.12 |
| Q15 | 142 | 125 | 124-129 | 4.0 | 157 | 155 | 136-164 | 18.1 | 1.24 |
| Q16 | 63 | 43 | 42-54 | 27.9 | 67 | 49 | 49-62 | 26.5 | 1.14 |
| Q17 | 177 | 147 | 145-168 | 15.6 | 197 | 168 | 159-169 | 6.0 | 1.14 |
| Q18 | 27 | 8 | 7-8 | 12.5 | 59 | 10 | 8-11 | 30.0 | 1.25 |
| Q19 | 329 | 281 | 272-287 | 5.3 | 398 | 307 | 294-313 | 6.2 | 1.09 |
| Q20 | 19 | 3 | 3-3 | 0.0 | 29 | 3 | 3-3 | 0.0 | 1.00 |
| Q21 | 320 | 83 | 82-85 | 3.6 | 363 | 97 | 93-104 | 11.3 | 1.17 |
| Q22 | 392 | 23 | 23-44 | 91.3 | 477 | 24 | 23-25 | 8.3 | 1.04 |
| Q23 | 619 | 302 | 295-319 | 7.9 | 899 | 353 | 345-354 | 2.5 | 1.17 |
| Q24 | 456 | 68 | 67-85 | 26.5 | 874 | 86 | 84-98 | 16.3 | 1.26 |
| Q25 | 58 | 10 | 8-10 | 20.0 | 86 | 10 | 9-12 | 30.0 | 1.00 |
| Q26 | 98 | 8 | 7-9 | 25.0 | 95 | 8 | 7-10 | 37.5 | 1.00 |
| Q27 | 60 | 10 | 8-15 | 70.0 | 91 | 9 | 8-11 | 33.3 | 0.90 |
| Q28 | 73 | 61 | 60-90 | 49.2 | 85 | 73 | 70-84 | 19.2 | 1.20 |
| Q29 | 845 | 707 | 688-720 | 4.5 | 1,008 | 760 | 744-1,110 | 48.2 | 1.07 |
| Q30 | 15 | 15 | 14-16 | 13.3 | 16 | 15 | 15-16 | 6.7 | 1.00 |
| Q31 | 108 | 84 | 82-111 | 34.5 | 131 | 90 | 87-99 | 13.3 | 1.07 |
| Q32 | 164 | 103 | 101-116 | 14.6 | 203 | 127 | 117-137 | 15.7 | 1.23 |
| Q33 | 326 | 260 | 249-265 | 6.2 | 342 | 269 | 255-362 | 39.8 | 1.03 |
| Q34 | 646 | 774 | 554-892 | 43.7 | 913 | 859 | 564-907 | 39.9 | 1.11 |
| Q35 | 647 | 551 | 491-889 | 72.2 | 729 | 620 | 565-885 | 51.6 | 1.13 |
| Q36 | 62 | 40 | 39-50 | 27.5 | 61 | 46 | 45-49 | 8.7 | 1.15 |
| Q37 | 100 | 63 | 61-80 | 30.2 | 119 | 67 | 61-78 | 25.4 | 1.06 |
| Q38 | 46 | 37 | 36-40 | 10.8 | 61 | 38 | 36-39 | 7.9 | 1.03 |
| Q39 | 51 | 37 | 35-38 | 8.1 | 83 | 38 | 37-50 | 34.2 | 1.03 |
| Q40 | 181 | 162 | 151-167 | 9.9 | 218 | 155 | 145-158 | 8.4 | 0.96 |
| Q41 | 31 | 23 | 23-26 | 13.0 | 58 | 20 | 20-24 | 20.0 | 0.87 |
| Q42 | 27 | 16 | 16-17 | 6.2 | 51 | 17 | 16-19 | 17.6 | 1.06 |
| Q43 | 21 | 13 | 13-14 | 7.7 | 33 | 14 | 14-15 | 7.1 | 1.08 |

Totals (ClickBench):

| Configuration | Sum of cold runs, s | Sum of hot medians, s | Geometric mean of hot medians, ms |
|---|---|---|---|
| `mt_local` | 6.94 | 4.72 | 37.8 |
| `rmt_s3` | 8.89 | 5.23 | 41.0 |

### TPC-H SF1 {#tpch-per-query}

Server-side `query_duration_ms` from `system.query_log`. Cold: one run after dropping the ClickHouse caches (mark, uncompressed, primary index, query condition, query, page, and filesystem cache). Hot: median and min-max of the following runs.

| Query | mt_local cold ms | mt_local hot median ms | mt_local hot min-max ms | mt_local hot spread % | rmt_s3 cold ms | rmt_s3 hot median ms | rmt_s3 hot min-max ms | rmt_s3 hot spread % | rmt_s3 / mt_local hot |
|---|---|---|---|---|---|---|---|---|---|
| Q1 | 219 | 169 | 158-190 | 18.9 | 223 | 168 | 162-179 | 10.1 | 0.99 |
| Q2 | 71 | 49 | 48-74 | 53.1 | 120 | 54 | 52-59 | 13.0 | 1.10 |
| Q3 | 179 | 118 | 116-150 | 28.8 | 209 | 125 | 122-137 | 12.0 | 1.06 |
| Q4 | 99 | 70 | 68-72 | 5.7 | 114 | 77 | 75-80 | 6.5 | 1.10 |
| Q5 | 194 | 139 | 136-143 | 5.0 | 221 | 144 | 141-149 | 5.6 | 1.04 |
| Q6 | 129 | 90 | 89-95 | 6.7 | 139 | 92 | 91-93 | 2.2 | 1.02 |
| Q7 | 202 | 137 | 135-153 | 13.1 | 234 | 144 | 142-161 | 13.2 | 1.05 |
| Q8 | 237 | 146 | 145-171 | 17.8 | 270 | 155 | 151-170 | 12.3 | 1.06 |
| Q9 | 356 | 249 | 246-254 | 3.2 | 373 | 273 | 266-294 | 10.3 | 1.10 |
| Q10 | 232 | 168 | 165-176 | 6.5 | 234 | 162 | 158-162 | 2.5 | 0.96 |
| Q11 | 56 | 37 | 35-77 | 113.5 | 77 | 40 | 38-51 | 32.5 | 1.08 |
| Q12 | 174 | 123 | 123-146 | 18.7 | 194 | 131 | 131-132 | 0.8 | 1.07 |
| Q13 | 194 | 145 | 138-173 | 24.1 | 200 | 148 | 143-152 | 6.1 | 1.02 |
| Q14 | 141 | 87 | 86-88 | 2.3 | 158 | 91 | 91-109 | 19.8 | 1.05 |
| Q15 | 219 | 170 | 167-196 | 17.1 | 231 | 193 | 173-198 | 13.0 | 1.14 |
| Q16 | 58 | 39 | 36-46 | 25.6 | 77 | 40 | 39-49 | 25.0 | 1.03 |
| Q17 | 170 | 125 | 123-157 | 27.2 | 176 | 140 | 128-150 | 15.7 | 1.12 |
| Q18 | 196 | 150 | 149-151 | 1.3 | 220 | 162 | 155-168 | 8.0 | 1.08 |
| Q19 | 226 | 169 | 167-198 | 18.3 | 273 | 175 | 174-197 | 13.1 | 1.04 |
| Q20 | 162 | 101 | 99-117 | 17.8 | 187 | 109 | 108-121 | 11.9 | 1.08 |
| Q21 | 340 | 292 | 284-314 | 10.3 | 374 | 329 | 311-341 | 9.1 | 1.13 |
| Q22 | 55 | 42 | 40-77 | 88.1 | 66 | 39 | 38-40 | 5.1 | 0.93 |

Totals (TPC-H SF1):

| Configuration | Sum of cold runs, s | Sum of hot medians, s | Geometric mean of hot medians, ms |
|---|---|---|---|
| `mt_local` | 3.91 | 2.81 | 111.4 |
| `rmt_s3` | 4.37 | 2.99 | 117.5 |

### Insert throughput {#insert-throughput}

`clickhouse-benchmark` with a file of distinct `INSERT ... VALUES` statements; latency percentiles are server-side `query_duration_ms`. Median over the repetitions, with min-max of rows/s.

| Configuration | Workload | Reps | INSERTs/s | Rows/s (median) | Rows/s (min-max) | Spread % | p50 ms | p95 ms | p99 ms | Failed |
|---|---|---|---|---|---|---|---|---|---|---|
| `mt_local` | `sync_1000rows` | 3 | 23.0 | 22,999 | 21,931-23,619 | 7.3 | 206 | 211 | 211 | 0 |
| `mt_local` | `sync_10rows` | 3 | 23.2 | 232 | 232-232 | 0.0 | 170 | 170 | 176 | 0 |
| `mt_local` | `async_10rows` | 3 | 92.8 | 928 | 927-929 | 0.3 | 170 | 179 | 180 | 0 |
| `rmt_s3` | `sync_1000rows` | 3 | 21.7 | 21,750 | 21,709-21,992 | 1.3 | 225 | 235 | 239 | 0 |
| `rmt_s3` | `sync_10rows` | 3 | 21.8 | 218 | 218-219 | 0.2 | 211 | 228 | 231 | 0 |
| `rmt_s3` | `async_10rows` | 3 | 77.1 | 771 | 754-772 | 2.4 | 220 | 229 | 236 | 0 |

### Merge throughput {#merge-throughput}

`OPTIMIZE TABLE ... FINAL` of a `hits` table built from separate `INSERT`s that background merges cannot combine (`max_bytes_to_merge_at_max_space_in_pool = 1`); duration, rows and read bytes from `system.part_log` (`MergeParts`).

| Configuration | Reps | Parts merged | Rows | Merge s (median, min-max) | Rows/s (median) | Uncompressed MiB/s (median, min-max) | Spread % |
|---|---|---|---|---|---|---|---|
| `mt_local` | 3 | 10 | 4,998,648 | 23.58 (23.31-25.01) | 211,969 | 125.3 (118.1-126.7) | 6.9 |
| `rmt_s3` | 3 | 10 | 4,998,648 | 24.56 (24.34-24.64) | 203,545 | 120.3 (119.9-121.4) | 1.3 |

### Startup with many parts {#startup-many-parts}

Restart of the whole server. Ready: from process start until `SELECT 1` answers. Tables loaded: until `SELECT count()` of every startup table answers (databases load asynchronously). Table load: the `Loaded data parts (N items) took X seconds` line of `MergeTreeData::loadDataParts` in the server log (debug level during this phase). Cold: the filesystem cache was dropped before the restart, so `rmt_s3` reads part metadata from MinIO.

| Mode | Configuration | Parts | Reps | Ready s (median, min-max) | All startup tables loaded s (median, min-max) | Table load s (median, min-max) |
|---|---|---|---|---|---|---|
| cold | `mt_local` | 10000 | 3 | 3.69 (3.47-4.21) | 18.60 (18.59-19.19) | 13.86 (13.70-14.13) |
| cold | `rmt_s3` | 10000 | 3 | 3.69 (3.47-4.21) | 18.60 (18.59-19.19) | 14.47 (14.37-14.52) |
| warm | `mt_local` | 10000 | 3 | 4.83 (4.78-4.96) | 9.08 (8.99-9.20) | 3.97 (3.94-4.01) |
| warm | `rmt_s3` | 10000 | 3 | 4.83 (4.78-4.96) | 9.08 (8.99-9.20) | 4.04 (4.04-4.05) |

