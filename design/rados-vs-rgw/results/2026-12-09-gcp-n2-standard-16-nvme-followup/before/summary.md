## Bulk load {#bulk-load}

`INSERT INTO hits SELECT * FROM file('hits.native', Native)`, 10 M rows; median (min-max) of the repetitions.

| config | rows/s | compressed MiB/s | seconds | write requests | bytes on disk, MiB |
|---|---|---|---|---|---|
| `rados` | 609,112 (605,572-616,619) | 54.6 (54.3-55.3) | 16.4 (16.2-16.5) | 9,254 | 897 |
| `rgw_s3` | 730,292 (725,199-863,782) | 65.7 (65.2-77.7) | 13.7 (11.6-13.8) | 9,176 | 899 |

## Removal {#removal}

`DROP TABLE ... SYNC` (waits for the blob removal, `disk_transaction_wait_for_blob_removal`); objects are the blobs of the table, RADOS objects one per 4 MiB stripe (RGW stores S3 objects in 4 MiB RADOS objects too); median (min-max).

| table | config | parts | objects | RADOS objects | DROP seconds | objects/s | remove requests | mean RADOS request ms |
|---|---|---|---|---|---|---|---|---|
| `one_part_2_5m_rows` | `rados` | 1 | 344 | 396 | 0.25 (0.24-0.26) | 1,396 (1,305-1,441) | 396 | 1.27 |
| `one_part_2_5m_rows` | `rgw_s3` | 1 | 344 | 396 | 0.23 (0.18-0.24) | 1,526 (1,440-1,920) | 5 | n/a |
| `one_part_2_5m_rows` | `rados_par` | 1 | 344 | 396 | 0.13 (0.12-0.15) | 2,741 (2,313-2,773) | 396 | 1.60 |
| `1000_small_parts` | `rados` | 1,000 | 13,001 | 13,001 | 2.79 (2.19-2.96) | 4,669 (4,384-5,939) | 13,001 | 1.83 |
| `1000_small_parts` | `rgw_s3` | 1,000 | 13,001 | 13,001 | 5.42 (4.89-5.46) | 2,398 (2,381-2,661) | 139 | n/a |
| `1000_small_parts` | `rados_par` | 1,000 | 13,001 | 13,001 | 1.79 (1.78-2.22) | 7,255 (5,853-7,283) | 13,001 | 1.96 |
| `one_part_30_columns` | `rados` | 1 | 83 | 93 | 0.14 (0.13-0.16) | 583 (533-628) | 93 | 0.83 |
| `one_part_30_columns` | `rgw_s3` | 1 | 83 | 93 | 0.12 (0.10-0.12) | 722 (678-802) | 2 | n/a |
| `one_part_30_columns` | `rados_par` | 1 | 83 | 93 | 0.08 (0.08-0.08) | 1,067 (1,060-1,087) | 93 | 1.97 |

