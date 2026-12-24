-- Tags: no-ordinary-database, no-fasttest
-- no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
--
-- P5.4: `REPLACE PARTITION FROM` of `SharedCatalogMergeTree` (protocol section 9.4): one commit removes the parts of the partition
-- and adds those of the source. It also clears the deduplication hashes of the partition.

SET max_insert_threads = 1, optimize_on_insert = 0, async_insert = 0, insert_keeper_fault_injection_probability = 0;
SET scmt_keeper_fault_injection_probability = 0, mutations_sync = 2, enable_lightweight_update = 1, apply_patch_parts = 1;
SET insert_deduplicate = 1, deduplicate_insert = 'backward_compatible_choice', alter_partition_verbose_result = 0;

DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS dst_day;

CREATE TABLE src (k UInt64, p UInt8, v String) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1,
    enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE dst AS src;

INSERT INTO src SELECT number, 0, 'new' FROM numbers(10);
INSERT INTO src SELECT 10 + number, 0, 'new' FROM numbers(10);
INSERT INTO dst VALUES (100, 0, 'old'), (101, 0, 'old');
INSERT INTO dst VALUES (200, 1, 'other'), (201, 1, 'other');
-- The patch part of the partition is removed with it.
UPDATE dst SET v = 'patched' WHERE k = 100;

SELECT '-- the partition is replaced, the others stay';
ALTER TABLE dst REPLACE PARTITION 0 FROM src;
SELECT p, v, count(), sum(k) FROM dst GROUP BY p, v ORDER BY p, v;
SELECT count(), sum(k) FROM src;
SELECT startsWith(partition_id, 'patch'), count() FROM system.parts WHERE database = currentDatabase() AND table = 'dst' AND active GROUP BY 1 ORDER BY 1;

SELECT '-- the removed rows can be inserted again, those of the other partition are deduplicated';
INSERT INTO dst VALUES (100, 0, 'old'), (101, 0, 'old');
INSERT INTO dst VALUES (200, 1, 'other'), (201, 1, 'other');
SELECT p, v, count(), sum(k) FROM dst GROUP BY p, v ORDER BY p, v;

SELECT '-- again, and a partition of the table with itself: one header and two parts in the log for each';
CREATE TEMPORARY TABLE catalog_root AS
SELECT '/clickhouse/scmt/tables/' || toString(uuid) AS root FROM system.tables WHERE database = currentDatabase() AND name = 'dst';
CREATE TEMPORARY TABLE log_before AS SELECT count() AS c FROM system.zookeeper WHERE path = (SELECT root || '/log' FROM catalog_root);
ALTER TABLE dst REPLACE PARTITION 0 FROM src;
ALTER TABLE dst REPLACE PARTITION 0 FROM dst;
SELECT p, v, count(), sum(k) FROM dst GROUP BY p, v ORDER BY p, v;
SELECT count() - (SELECT c FROM log_before) FROM system.zookeeper WHERE path = (SELECT root || '/log' FROM catalog_root);

SELECT '-- an empty source is refused unless it is allowed';
ALTER TABLE dst REPLACE PARTITION 1 FROM src; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM dst WHERE p = 1;
ALTER TABLE dst REPLACE PARTITION 1 FROM src SETTINGS allow_replace_partition_from_empty_source = 1;
SELECT p, count() FROM dst GROUP BY p ORDER BY p;

SELECT '-- refused';
ALTER TABLE dst REPLACE PARTITION ALL FROM src; -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE dst_day (k UInt64, p UInt8, v String) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2';
ALTER TABLE dst_day REPLACE PARTITION tuple() FROM src; -- { serverError BAD_ARGUMENTS }

SELECT '-- after a restart of the table';
DETACH TABLE dst SYNC;
ATTACH TABLE dst;
SELECT p, v, count(), sum(k) FROM dst GROUP BY p, v ORDER BY p, v;
CHECK TABLE dst SETTINGS check_query_single_value_result = 1;
SYSTEM CHECK SCMT CATALOG dst;

SELECT '-- system.part_log';
SYSTEM FLUSH LOGS part_log;
SELECT event_type, count(), sum(rows) FROM system.part_log
WHERE database = currentDatabase() AND table = 'dst' AND partition_id = '0' GROUP BY event_type ORDER BY event_type;

DROP TABLE src;
DROP TABLE dst;
DROP TABLE dst_day;

SELECT '-- the limits of the table size are checked for the statement as a whole';
CREATE TABLE limit_src (p UInt64, x UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY x SETTINGS disk = 'local_disk_2';
CREATE TABLE limit_dst (p UInt64, x UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY x SETTINGS disk = 'local_disk_2', max_table_size_rows = 10;
INSERT INTO limit_dst SELECT 1, number FROM numbers(20);
INSERT INTO limit_src SELECT 1, number FROM numbers(5);
-- The table is above the limit, but this makes it smaller.
ALTER TABLE limit_dst REPLACE PARTITION 1 FROM limit_src;
INSERT INTO limit_src SELECT 1, number FROM numbers(100, 6);
ALTER TABLE limit_dst REPLACE PARTITION 1 FROM limit_src; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
ALTER TABLE limit_dst ATTACH PARTITION 1 FROM limit_src; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
SELECT count() FROM limit_dst;
DROP TABLE limit_src SYNC;
DROP TABLE limit_dst SYNC;
