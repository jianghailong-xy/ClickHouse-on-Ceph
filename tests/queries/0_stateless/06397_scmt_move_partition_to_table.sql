-- Tags: no-ordinary-database, no-fasttest
-- no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
--
-- P5.4: `MOVE PARTITION TO TABLE` of `SharedCatalogMergeTree` (design section 5.7; protocol section 9.9). One commit removes the parts
-- from the source table and adds them to the target table. The new parts have the data, the indexes, the projections and the TTL of
-- the source, but the block numbers and the metadata version of their own table.

SET max_insert_threads = 1, optimize_on_insert = 0, async_insert = 0, insert_keeper_fault_injection_probability = 0;
SET scmt_keeper_fault_injection_probability = 0, mutations_sync = 2, alter_sync = 1, enable_lightweight_update = 1;
SET alter_partition_verbose_result = 0, apply_patch_parts = 1;
-- An `INSERT SELECT` is deduplicated only when its `SELECT` is stable (`deduplicate_insert_select`), hence `ORDER BY ALL`.
SET insert_deduplicate = 1, deduplicate_insert = 'backward_compatible_choice', deduplicate_insert_select = 'enable_when_possible';

DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS dst_disk;
DROP TABLE IF EXISTS src_day;
DROP TABLE IF EXISTS dst_month;
DROP TABLE IF EXISTS plain;

-- Merges run only when they are requested: no two parts are below the limit of the merge selector.
CREATE TABLE src (k UInt64, p UInt8, d DateTime('UTC'), v String, INDEX i v TYPE set(0) GRANULARITY 1, PROJECTION pr (SELECT v, sum(k) GROUP BY v))
ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k TTL d + INTERVAL 1 YEAR
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1,
    enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE dst AS src;

INSERT INTO src SELECT number, 0, '2100-01-01 00:00:00', 'a' FROM numbers(10);
INSERT INTO src SELECT 10 + number, 0, '2100-01-01 00:00:00', 'b' FROM numbers(10);
-- A merge stores the block numbers of the rows, which are not valid in another table.
OPTIMIZE TABLE src PARTITION 0 FINAL;
INSERT INTO src SELECT 20 + number, 0, '2100-01-01 00:00:00', 'c' FROM numbers(10) ORDER BY ALL;
INSERT INTO src SELECT 100 + number, 1, '2100-01-01 00:00:00', 'd' FROM numbers(10) ORDER BY ALL;
INSERT INTO dst SELECT 1000 + number, 0, '2100-01-01 00:00:00', 'old' FROM numbers(5);

SELECT '-- the partition is moved, and the parts of the target stay';
ALTER TABLE src MOVE PARTITION 0 TO TABLE dst;
SELECT 'src', p, v, count(), sum(k) FROM src GROUP BY p, v ORDER BY p, v;
SELECT 'dst', p, v, count(), sum(k) FROM dst GROUP BY p, v ORDER BY p, v;
SELECT table, name, level, rows, projections FROM system.parts
WHERE database = currentDatabase() AND table IN ('src', 'dst') AND active ORDER BY table, min_block_number;
SELECT v, sum(k) FROM dst GROUP BY v ORDER BY v SETTINGS force_optimize_projection = 1;
SELECT count() FROM dst WHERE v = 'b' SETTINGS force_data_skipping_indices = 'i';
SELECT 'delete_ttl', toUnixTimestamp(delete_ttl_info_min) FROM system.parts WHERE database = currentDatabase() AND table = 'dst' AND active AND level > 0;
SELECT 'block numbers of the target', countIf(_block_number = min_block) = count() FROM dst
    INNER JOIN (SELECT name, min_block_number AS min_block FROM system.parts WHERE database = currentDatabase() AND table = 'dst' AND active) AS parts
    ON dst._part = parts.name;

SELECT '-- lightweight updates of the moved rows';
UPDATE dst SET v = 'updated' WHERE k < 5;
SELECT v, count(), sum(k) FROM dst GROUP BY v ORDER BY v;
OPTIMIZE TABLE dst PARTITION 0 FINAL;
SELECT v, count(), sum(k) FROM dst GROUP BY v ORDER BY v;

SELECT '-- the source does not deduplicate the moved data any more, and other partitions still do';
INSERT INTO src SELECT 20 + number, 0, '2100-01-01 00:00:00', 'c' FROM numbers(10) ORDER BY ALL;
INSERT INTO src SELECT 20 + number, 0, '2100-01-01 00:00:00', 'c' FROM numbers(10) ORDER BY ALL;
INSERT INTO src SELECT 100 + number, 1, '2100-01-01 00:00:00', 'd' FROM numbers(10) ORDER BY ALL;
SELECT p, count(), sum(k) FROM src GROUP BY p ORDER BY p;
SELECT '-- the hashes are not moved';
INSERT INTO dst SELECT 20 + number, 0, '2100-01-01 00:00:00', 'c' FROM numbers(10) ORDER BY ALL;
SELECT v, count() FROM dst WHERE v = 'c' GROUP BY v;

SELECT '-- there and back';
ALTER TABLE dst MOVE PARTITION 0 TO TABLE src;
SELECT (SELECT count() FROM dst), (SELECT count() FROM src);
ALTER TABLE src MOVE PARTITION 0 TO TABLE dst;
SELECT (SELECT count() FROM dst), (SELECT count() FROM src);

SELECT '-- an empty partition, or the same table: nothing is committed';
CREATE TEMPORARY TABLE roots AS
SELECT '/clickhouse/scmt/tables/' || toString(uuid) AS root FROM system.tables WHERE database = currentDatabase() AND name IN ('src', 'dst');
CREATE TEMPORARY TABLE log_before AS SELECT count() AS c FROM system.zookeeper WHERE path IN (SELECT root || '/log' FROM roots);
ALTER TABLE src MOVE PARTITION 9 TO TABLE dst;
ALTER TABLE dst MOVE PARTITION 0 TO TABLE dst;
SELECT count() - (SELECT c FROM log_before) FROM system.zookeeper WHERE path IN (SELECT root || '/log' FROM roots);

SELECT '-- updates that are not applied are refused, and nothing is moved';
UPDATE src SET v = 'patched' WHERE p = 1 AND k < 105;
ALTER TABLE src MOVE PARTITION 1 TO TABLE dst; -- { serverError SUPPORT_IS_DISABLED }
SELECT v, count() FROM src WHERE p = 1 GROUP BY v ORDER BY v;
SELECT count() FROM dst WHERE p = 1;
ALTER TABLE src APPLY PATCHES;
ALTER TABLE src MOVE PARTITION 1 TO TABLE dst;
SELECT count() FROM src WHERE p = 1;
SELECT v, count() FROM dst WHERE p = 1 GROUP BY v ORDER BY v;

SELECT '-- the operations do not pin the source any more';
SELECT count() FROM system.zookeeper WHERE path IN (SELECT root || '/ops' FROM roots) AND substring(value, 3, 1) NOT IN ('A', '');

SELECT '-- another disk: the data is copied';
CREATE TABLE dst_disk (k UInt64, p UInt8, d DateTime('UTC'), v String, INDEX i v TYPE set(0) GRANULARITY 1, PROJECTION pr (SELECT v, sum(k) GROUP BY v))
ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k TTL d + INTERVAL 1 YEAR
SETTINGS disk = 'local_disk_3', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1;
ALTER TABLE dst MOVE PARTITION 1 TO TABLE dst_disk;
SELECT (SELECT count() FROM dst WHERE p = 1), (SELECT count() FROM dst_disk);

SELECT '-- after a restart of the tables';
DETACH TABLE src SYNC;
DETACH TABLE dst SYNC;
DETACH TABLE dst_disk SYNC;
ATTACH TABLE src;
ATTACH TABLE dst;
ATTACH TABLE dst_disk;
SELECT count() FROM src;
SELECT p, v, count(), sum(k) FROM dst GROUP BY p, v ORDER BY p, v;
SELECT p, v, count(), sum(k) FROM dst_disk GROUP BY p, v ORDER BY p, v;
CHECK TABLE dst SETTINGS check_query_single_value_result = 1;
CHECK TABLE dst_disk SETTINGS check_query_single_value_result = 1;
SYSTEM CHECK SCMT CATALOG src;
SYSTEM CHECK SCMT CATALOG dst;
SYSTEM CHECK SCMT CATALOG dst_disk;

SELECT '-- a more granular partition key, also with an empty part';
CREATE TABLE src_day (d Date, x UInt8, k UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY (d, x) ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1;
CREATE TABLE dst_month (d Date, x UInt8, k UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY toYYYYMM(d) ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO src_day SELECT '2026-01-01', 1, number FROM numbers(10);
INSERT INTO src_day SELECT '2026-01-02', 1, 10 + number FROM numbers(10);
INSERT INTO src_day SELECT '2026-01-02', 1, 20 + number FROM numbers(10);
ALTER TABLE src_day DELETE WHERE k >= 20;
ALTER TABLE src_day MOVE PARTITION ('2026-01-02', 1) TO TABLE dst_month;
SELECT 'src_day', partition, sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'src_day' AND active GROUP BY partition ORDER BY partition;
SELECT 'dst_month', partition, sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'dst_month' AND active GROUP BY partition ORDER BY partition;
ALTER TABLE dst_month MOVE PARTITION 202601 TO TABLE src_day; -- { serverError BAD_ARGUMENTS }

SELECT '-- what is refused';
ALTER TABLE src_day MOVE PARTITION ('2026-01-01', 1) TO TABLE dst; -- { serverError INCOMPATIBLE_COLUMNS }
SET scmt_forbid_non_replaced_merge_tree = 0;
CREATE TABLE plain (d Date, x UInt8, k UInt64) ENGINE = /* hides the engine from the test runner, which would replace it */ MergeTree PARTITION BY (d, x) ORDER BY k;
ALTER TABLE src_day MOVE PARTITION ('2026-01-01', 1) TO TABLE plain; -- { serverError NOT_IMPLEMENTED }
INSERT INTO src_day SELECT '2026-01-01', 1, 30 + number FROM numbers(10);
ALTER TABLE src_day MOVE PARTITION ('2026-01-01', 1) TO TABLE dst_month SETTINGS max_parts_to_move = 1; -- { serverError TOO_MANY_PARTS }
SELECT count() FROM src_day;

SELECT '-- the parts in system.part_log';
ALTER TABLE src_day MOVE PARTITION ('2026-01-01', 1) TO TABLE dst_month;
SYSTEM FLUSH LOGS part_log;
SELECT event_type, part_name, rows, error FROM system.part_log
WHERE database = currentDatabase() AND table = 'dst_month' AND event_type = 'NewPart' ORDER BY part_name;
-- The block number of the last inserted part depends on whether the move or a merge removed the part that the mutation left empty.
SELECT event_type, replaceRegexpOne(part_name, '_[0-9]{2}_[0-9]{2}_', '_N_N_'), rows, error FROM system.part_log
WHERE database = currentDatabase() AND table = 'src_day' AND event_type = 'RemovePart' AND partition_id = '20260101-1' ORDER BY part_name;
SELECT 'names', count() FROM system.parts WHERE database = currentDatabase() AND table = 'dst_month' AND active
    AND name IN (SELECT part_name FROM system.part_log WHERE database = currentDatabase() AND table = 'dst_month' AND event_type = 'NewPart');

DROP TABLE src;
DROP TABLE dst;
DROP TABLE dst_disk;
DROP TABLE src_day;
DROP TABLE dst_month;
DROP TABLE plain;
