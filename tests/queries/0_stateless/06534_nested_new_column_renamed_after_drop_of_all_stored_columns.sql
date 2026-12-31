-- Tags: zookeeper
-- All columns of a `Nested` in the part are dropped, but their files are still there. A new column of the `Nested` that has got another
-- name must not take the array sizes from them.

SET alter_sync = 2, mutations_sync = 2;

DROP TABLE IF EXISTS t_dropped_nested SYNC;

CREATE TABLE t_dropped_nested (id UInt8, v UInt64, `n.a` Array(UInt64), `n.b` Array(UInt64))
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_dropped_nested', '1') ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_dropped_nested VALUES (1, 0, [10, 20], [30, 40]);
ALTER TABLE t_dropped_nested DETACH PARTITION ID 'all';
ALTER TABLE t_dropped_nested DROP COLUMN `n.a`;
ALTER TABLE t_dropped_nested DROP COLUMN `n.b`;
ALTER TABLE t_dropped_nested ADD COLUMN `n.c` Array(UInt64) DEFAULT [1, 2, 3];
ALTER TABLE t_dropped_nested RENAME COLUMN `n.c` TO `n.d`;
ALTER TABLE t_dropped_nested ADD COLUMN `n.b` Array(UInt64) DEFAULT [4, 5, 6];
ALTER TABLE t_dropped_nested ATTACH PARTITION ID 'all';

SELECT 'both', n.b, n.d FROM t_dropped_nested;
SELECT 'both, another order', n.d, n.b FROM t_dropped_nested;
SELECT 'one', n.b FROM t_dropped_nested;
SELECT 'one', n.d FROM t_dropped_nested;
SELECT 'length', length(n.b), n.d.size0 FROM t_dropped_nested;
SELECT 'prewhere', n.b FROM t_dropped_nested PREWHERE n.d = [1, 2, 3];
ALTER TABLE t_dropped_nested UPDATE v = v + 1 WHERE 1;
SELECT 'after a mutation', n.b, n.d, v FROM t_dropped_nested;

DROP TABLE t_dropped_nested SYNC;
