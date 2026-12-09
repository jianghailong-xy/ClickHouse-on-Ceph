## Bulk load {#bulk-load}

`INSERT INTO hits SELECT * FROM file('hits.native', Native)`, 10 M rows; median (min-max) of the repetitions.

| config | rows/s | compressed MiB/s | seconds | write requests | bytes on disk, MiB |
|---|---|---|---|---|---|
| `rados` | 990,166 (980,328-996,620) | 89.0 (88.1-89.6) | 10.1 (10.0-10.2) | 9,254 | 899 |
| `rgw_s3` | 870,130 (864,361-870,897) | 78.2 (77.7-78.3) | 11.5 (11.5-11.6) | 9,176 | 899 |

## Removal {#removal}

`DROP TABLE ... SYNC` (waits for the blob removal, `disk_transaction_wait_for_blob_removal`); objects are the blobs of the table, RADOS objects one per 4 MiB stripe (RGW stores S3 objects in 4 MiB RADOS objects too); median (min-max).

| table | config | parts | objects | RADOS objects | DROP seconds | objects/s | remove requests | mean RADOS request ms |
|---|---|---|---|---|---|---|---|---|
| `one_part_2_5m_rows` | `rados` | 1 | 344 | 396 | 0.09 (0.09-0.09) | 3,662 (3,644-3,735) | 396 | 5.78 |
| `one_part_2_5m_rows` | `rgw_s3` | 1 | 344 | 396 | 0.22 (0.17-0.24) | 1,561 (1,415-1,967) | 5 | n/a |
| `one_part_2_5m_rows` | `rados_par` | 1 | 344 | 396 | 0.13 (0.12-0.16) | 2,616 (2,201-2,902) | 396 | 2.06 |
| `1000_small_parts` | `rados` | 1,000 | 13,001 | 13,001 | 0.82 (0.82-0.83) | 15,791 (15,725-15,816) | 13,001 | 4.39 |
| `1000_small_parts` | `rgw_s3` | 1,000 | 13,001 | 13,001 | 5.64 (5.43-5.66) | 2,304 (2,297-2,393) | 135 | n/a |
| `1000_small_parts` | `rados_par` | 1,000 | 13,001 | 13,001 | 1.81 (1.81-1.83) | 7,177 (7,116-7,178) | 13,001 | 1.97 |
| `one_part_30_columns` | `rados` | 1 | 83 | 93 | 0.07 (0.07-0.08) | 1,105 (1,077-1,141) | 93 | 4.54 |
| `one_part_30_columns` | `rgw_s3` | 1 | 83 | 93 | 0.11 (0.11-0.11) | 754 (752-760) | 2 | n/a |
| `one_part_30_columns` | `rados_par` | 1 | 83 | 93 | 0.08 (0.07-0.08) | 1,032 (997-1,124) | 93 | 2.40 |

