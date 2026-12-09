## Removal {#removal}

`DROP TABLE ... SYNC` (waits for the blob removal, `disk_transaction_wait_for_blob_removal`); objects are the blobs of the table, RADOS objects one per 4 MiB stripe (RGW stores S3 objects in 4 MiB RADOS objects too); median (min-max).

| table | config | parts | objects | RADOS objects | DROP seconds | objects/s | remove requests | mean RADOS request ms |
|---|---|---|---|---|---|---|---|---|
| `one_part_2_5m_rows` | `rados` | 1 | 344 | 396 | 7.37 (6.08-7.41) | 46.7 (46.4-56.6) | 396 | 51.7 |
| `one_part_2_5m_rows` | `rgw_s3` | 1 | 344 | 396 | 1.41 (1.38-1.42) | 243 (242-250) | 5 | n/a |
| `one_part_2_5m_rows` | `rados_par` | 1 | 344 | 396 | 1.62 (1.51-1.68) | 213 (204-227) | 396 | 51.3 |
| `1000_small_parts` | `rados` | 1,000 | 13,001 | 13,001 | 47.0 (46.9-47.0) | 277 (277-277) | 13,001 | 51.7 |
| `1000_small_parts` | `rgw_s3` | 1,000 | 13,001 | 13,001 | 11.3 (11.1-11.5) | 1,148 (1,133-1,167) | 142 | n/a |
| `1000_small_parts` | `rados_par` | 1,000 | 13,001 | 13,001 | 42.5 (42.3-42.6) | 306 (305-307) | 13,001 | 51.4 |
| `one_part_30_columns` | `rados` | 1 | 83 | 93 | 4.88 (4.86-4.88) | 17.0 (17.0-17.1) | 93 | 51.7 |
| `one_part_30_columns` | `rgw_s3` | 1 | 83 | 93 | 1.16 (1.15-1.16) | 71.9 (71.5-72.2) | 2 | n/a |
| `one_part_30_columns` | `rados_par` | 1 | 83 | 93 | 0.48 (0.48-0.53) | 172 (157-174) | 93 | 52.0 |

