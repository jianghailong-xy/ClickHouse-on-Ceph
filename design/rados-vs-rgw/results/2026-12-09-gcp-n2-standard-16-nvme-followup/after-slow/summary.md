## Removal {#removal}

`DROP TABLE ... SYNC` (waits for the blob removal, `disk_transaction_wait_for_blob_removal`); objects are the blobs of the table, RADOS objects one per 4 MiB stripe (RGW stores S3 objects in 4 MiB RADOS objects too); median (min-max).

| table | config | parts | objects | RADOS objects | DROP seconds | objects/s | remove requests | mean RADOS request ms |
|---|---|---|---|---|---|---|---|---|
| `one_part_2_5m_rows` | `rados` | 1 | 344 | 396 | 0.34 (0.34-0.35) | 1,001 (981-1,020) | 396 | 67.6 |
| `one_part_2_5m_rows` | `rgw_s3` | 1 | 344 | 396 | 1.36 (1.36-1.41) | 252 (244-252) | 5 | n/a |
| `one_part_2_5m_rows` | `rados_par` | 1 | 344 | 396 | 1.33 (1.32-1.37) | 259 (251-261) | 396 | 52.0 |
| `1000_small_parts` | `rados` | 1,000 | 13,001 | 13,001 | 2.47 (2.40-2.75) | 5,262 (4,731-5,415) | 13,001 | 68.3 |
| `1000_small_parts` | `rgw_s3` | 1,000 | 13,001 | 13,001 | 11.0 (11.0-11.6) | 1,180 (1,120-1,185) | 142 | n/a |
| `1000_small_parts` | `rados_par` | 1,000 | 13,001 | 13,001 | 42.5 (42.5-42.5) | 306 (306-306) | 13,001 | 51.4 |
| `one_part_30_columns` | `rados` | 1 | 83 | 93 | 0.28 (0.27-0.29) | 299 (288-304) | 93 | 60.0 |
| `one_part_30_columns` | `rgw_s3` | 1 | 83 | 93 | 1.15 (1.15-1.16) | 72.2 (71.8-72.3) | 2 | n/a |
| `one_part_30_columns` | `rados_par` | 1 | 83 | 93 | 0.43 (0.42-0.44) | 193 (190-196) | 93 | 52.0 |

