### Insert throughput {#insert-throughput}

`clickhouse-benchmark` with a file of distinct `INSERT ... VALUES` statements; latency percentiles are server-side `query_duration_ms`. `sync_*` workloads are batched by the server (`async_insert` is on by default), `strictsync_*` run with `async_insert = 0`. Median over the repetitions, with min-max of rows/s.

| Configuration | Workload | Reps | INSERTs/s | Rows/s (median) | Rows/s (min-max) | Spread % | p50 ms | p95 ms | p99 ms | Failed |
|---|---|---|---|---|---|---|---|---|---|---|
| `mt_local` | `sync_10rows` | 3 | 23.3 | 233 | 233-238 | 2.2 | 170 | 171 | 174 | 0 |
| `mt_local` | `strictsync_1000rows` | 3 | 1,122 | 1,121,699 | 1,119,158-1,134,204 | 1.3 | 2 | 2 | 3 | 0 |
| `mt_local` | `strictsync_10rows` | 3 | 1,469 | 14,693 | 14,645-14,739 | 0.6 | 1 | 1 | 2 | 0 |
| `rmt_s3` | `sync_10rows` | 3 | 21.0 | 210 | 210-211 | 0.3 | 189 | 191 | 227 | 0 |
| `rmt_s3` | `strictsync_1000rows` | 3 | 172.9 | 172,913 | 172,216-195,617 | 13.5 | 20 | 29 | 82 | 0 |
| `rmt_s3` | `strictsync_10rows` | 3 | 163.3 | 1,633 | 1,626-1,658 | 2.0 | 21 | 33 | 86 | 0 |

