-- Tags: no-ordinary-database, no-fasttest
-- no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
-- no-fasttest: needs Keeper and `local_disk_2`.
--
-- `FINAL` and merges trust a part with a non-zero level to have no rows with equal sorting keys. After a column is removed from
-- the sorting key that is not true for the parts merged before. So `MODIFY ORDER BY` cannot remove columns from the sorting key of
-- the `SharedCatalog*MergeTree` engines whose merges collapse or combine rows.

-- Disable force_primary_key_reverse_order: `MODIFY ORDER BY` cannot express `DESC`, so it would change the direction of the key.
SET force_primary_key_reverse_order = 0;
SET async_insert = 0, alter_sync = 1;
SET insert_keeper_fault_injection_probability = 0, scmt_keeper_fault_injection_probability = 0;

DROP TABLE IF EXISTS t_replacing SYNC;
DROP TABLE IF EXISTS t_replacing_new SYNC;
DROP TABLE IF EXISTS t_summing SYNC;
DROP TABLE IF EXISTS t_aggregating SYNC;
DROP TABLE IF EXISTS t_coalescing SYNC;
DROP TABLE IF EXISTS t_collapsing SYNC;
DROP TABLE IF EXISTS t_versioned SYNC;
DROP TABLE IF EXISTS t_graphite SYNC;
DROP TABLE IF EXISTS t_ordinary SYNC;

CREATE TABLE t_replacing (k UInt64, g UInt64, v UInt64) ENGINE = SharedCatalogReplacingMergeTree(v)
PRIMARY KEY k ORDER BY (k, g) SETTINGS disk = 'local_disk_2';
INSERT INTO t_replacing VALUES (1, 1, 1), (1, 2, 2);
OPTIMIZE TABLE t_replacing FINAL;
SELECT 'merged', level > 0 FROM system.parts WHERE database = currentDatabase() AND table = 't_replacing' AND active;

ALTER TABLE t_replacing MODIFY ORDER BY k; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_replacing ADD COLUMN x UInt64, MODIFY ORDER BY (k, x); -- { serverError NOT_IMPLEMENTED }
SELECT 'unchanged', sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_replacing';
SELECT 'unchanged', count() FROM t_replacing FINAL;

-- Columns can be added, at the end and between the others, but not removed again.
ALTER TABLE t_replacing ADD COLUMN x UInt64, ADD COLUMN y UInt64, MODIFY ORDER BY (k, y, g, x);
SELECT 'added', sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_replacing';
SELECT 'added', count() FROM t_replacing FINAL;
ALTER TABLE t_replacing MODIFY ORDER BY (k, y, g); -- { serverError NOT_IMPLEMENTED }

-- The way out that the exception names.
CREATE TABLE t_replacing_new (k UInt64, g UInt64, v UInt64) ENGINE = SharedCatalogReplacingMergeTree(v)
ORDER BY k SETTINGS disk = 'local_disk_2';
INSERT INTO t_replacing_new SELECT k, g, v FROM t_replacing;
SELECT 'copied', * FROM t_replacing_new FINAL;

-- The other engines whose merges collapse or combine rows.
CREATE TABLE t_summing (k UInt64, g UInt64, v UInt64) ENGINE = SharedCatalogSummingMergeTree(v)
PRIMARY KEY k ORDER BY (k, g) SETTINGS disk = 'local_disk_2';
ALTER TABLE t_summing MODIFY ORDER BY k; -- { serverError NOT_IMPLEMENTED }

CREATE TABLE t_aggregating (k UInt64, g UInt64, v SimpleAggregateFunction(sum, UInt64)) ENGINE = SharedCatalogAggregatingMergeTree
PRIMARY KEY k ORDER BY (k, g) SETTINGS disk = 'local_disk_2';
ALTER TABLE t_aggregating MODIFY ORDER BY k; -- { serverError NOT_IMPLEMENTED }

CREATE TABLE t_coalescing (k UInt64, g UInt64, v Nullable(UInt64)) ENGINE = SharedCatalogCoalescingMergeTree
PRIMARY KEY k ORDER BY (k, g) SETTINGS disk = 'local_disk_2';
ALTER TABLE t_coalescing MODIFY ORDER BY k; -- { serverError NOT_IMPLEMENTED }

CREATE TABLE t_collapsing (k UInt64, g UInt64, s Int8) ENGINE = SharedCatalogCollapsingMergeTree(s)
PRIMARY KEY k ORDER BY (k, g) SETTINGS disk = 'local_disk_2';
ALTER TABLE t_collapsing MODIFY ORDER BY k; -- { serverError NOT_IMPLEMENTED }

-- The version is a part of the sorting key also if the key does not name it. Here it does: otherwise its position changes, and the
-- `ALTER` is refused for that reason.
CREATE TABLE t_versioned (k UInt64, g UInt64, s Int8, ver UInt64) ENGINE = SharedCatalogVersionedCollapsingMergeTree(s, ver)
PRIMARY KEY k ORDER BY (k, ver, g) SETTINGS disk = 'local_disk_2';
ALTER TABLE t_versioned MODIFY ORDER BY (k, ver); -- { serverError NOT_IMPLEMENTED }

CREATE TABLE t_graphite (Path String, Time DateTime('UTC'), Value Float64, Version UInt32, g UInt64)
ENGINE = SharedCatalogGraphiteMergeTree('graphite_rollup')
PRIMARY KEY (Path, Time) ORDER BY (Path, Time, g) SETTINGS disk = 'local_disk_2';
ALTER TABLE t_graphite MODIFY ORDER BY (Path, Time); -- { serverError NOT_IMPLEMENTED }

-- Merges of `SharedCatalogMergeTree` itself keep all rows, so the removal is still allowed.
CREATE TABLE t_ordinary (k UInt64, g UInt64) ENGINE = SharedCatalogMergeTree
PRIMARY KEY k ORDER BY (k, g) SETTINGS disk = 'local_disk_2';
INSERT INTO t_ordinary VALUES (1, 1), (1, 2);
OPTIMIZE TABLE t_ordinary FINAL;
ALTER TABLE t_ordinary MODIFY ORDER BY k;
SELECT 'ordinary', sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_ordinary';
SELECT 'ordinary', count() FROM t_ordinary;

DROP TABLE t_replacing SYNC;
DROP TABLE t_replacing_new SYNC;
DROP TABLE t_summing SYNC;
DROP TABLE t_aggregating SYNC;
DROP TABLE t_coalescing SYNC;
DROP TABLE t_collapsing SYNC;
DROP TABLE t_versioned SYNC;
DROP TABLE t_graphite SYNC;
DROP TABLE t_ordinary SYNC;
