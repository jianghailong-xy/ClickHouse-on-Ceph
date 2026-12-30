-- Tags: zookeeper

-- A mutation of a part with a pending rename of the only column of `Nested` keeps the file with array sizes.

CREATE TABLE t (k UInt8, n Nested(a UInt8), v UInt8)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', '1') ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO t VALUES (1, [1, 2], 0);

ALTER TABLE t DETACH PARTITION ID 'all';
ALTER TABLE t RENAME COLUMN n.a TO n.b;
ALTER TABLE t ATTACH PARTITION ID 'all';
SELECT * FROM t;

ALTER TABLE t UPDATE v = 1 WHERE 1 SETTINGS mutations_sync = 2;
SELECT * FROM t;

DETACH TABLE t;
ATTACH TABLE t;
SELECT * FROM t;
CHECK TABLE t SETTINGS check_query_single_value_result = 1;

DROP TABLE t SYNC;
