-- Tags: no-fasttest, no-random-merge-tree-settings
-- no-fasttest: needs Keeper.
-- no-random-merge-tree-settings: the test is about the settings that choose the format of a part, and the randomization sets them.

-- P3.5: every file of a part of a `SharedCatalogMergeTree` table is an object, so such a table has its own size threshold of `Wide` parts,
-- `min_bytes_for_wide_part_in_shared_catalog`.

DROP TABLE IF EXISTS t_default SYNC;
DROP TABLE IF EXISTS t_own SYNC;
DROP TABLE IF EXISTS t_general SYNC;
DROP TABLE IF EXISTS t_zero SYNC;
DROP TABLE IF EXISTS t_plain SYNC;

SET max_insert_threads = 1, async_insert = 0;

-- A part of 20 MB. The server configuration may set `min_bytes_for_wide_part`, and then it is used.
CREATE TABLE t_default (k UInt64, s String) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS disk = 'local_disk_2';
INSERT INTO t_default SELECT number, repeat('x', 1000000) FROM numbers(20);
SELECT 'default', part_type = if((SELECT changed AND toUInt64(value) < 20000000 FROM system.merge_tree_settings WHERE name = 'min_bytes_for_wide_part'), 'Wide', 'Compact')
FROM system.parts WHERE database = currentDatabase() AND table = 't_default' AND active;

-- Set explicitly, it is stronger than the general one. A merge chooses by the size of the new part.
CREATE TABLE t_own (k UInt64, s String) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS disk = 'local_disk_2', min_bytes_for_wide_part = 0, min_bytes_for_wide_part_in_shared_catalog = '30Mi';
INSERT INTO t_own SELECT number, repeat('x', 1000000) FROM numbers(20);
SELECT 'own threshold, insert', part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_own' AND active;
INSERT INTO t_own SELECT number, repeat('x', 1000000) FROM numbers(20);
OPTIMIZE TABLE t_own FINAL;
SELECT 'own threshold, merge', part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_own' AND active;

-- The general one is used if only it is set explicitly.
CREATE TABLE t_general (k UInt64, s String) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS disk = 'local_disk_2', min_bytes_for_wide_part = 1;
INSERT INTO t_general SELECT number, 'x' FROM numbers(20);
SELECT 'general threshold', part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_general' AND active;

-- Zero means no threshold of its own.
CREATE TABLE t_zero (k UInt64, s String) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS disk = 'local_disk_2', min_bytes_for_wide_part = '1Gi', min_bytes_for_wide_part_in_shared_catalog = 0;
INSERT INTO t_zero SELECT number, repeat('x', 1000000) FROM numbers(20);
SELECT 'zero', part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_zero' AND active;

-- Other engines do not use it.
CREATE TABLE t_plain (k UInt64, s String) ENGINE = MergeTree ORDER BY k
    SETTINGS min_bytes_for_wide_part = 1, min_bytes_for_wide_part_in_shared_catalog = '1Gi';
INSERT INTO t_plain SELECT number, 'x' FROM numbers(20);
SELECT 'MergeTree', part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_plain' AND active;

DROP TABLE t_default SYNC;
DROP TABLE t_own SYNC;
DROP TABLE t_general SYNC;
DROP TABLE t_zero SYNC;
DROP TABLE t_plain SYNC;
