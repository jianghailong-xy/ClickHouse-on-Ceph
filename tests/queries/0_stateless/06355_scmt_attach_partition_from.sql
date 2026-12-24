-- Tags: no-ordinary-database, no-fasttest
-- no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
--
-- P5.4: `ATTACH PARTITION FROM` of `SharedCatalogMergeTree` (design sections 5.6 and 5.7; protocol sections 9.2 to 9.5). The new
-- parts have the data, the indexes, the projections and the TTL of the source, but the block numbers, the level and the metadata
-- version of their own table. The source table does not change.

SET max_insert_threads = 1, optimize_on_insert = 0, async_insert = 0, insert_keeper_fault_injection_probability = 0;
SET scmt_keeper_fault_injection_probability = 0, mutations_sync = 2, alter_sync = 1, enable_lightweight_update = 1;
SET alter_partition_verbose_result = 0, apply_patch_parts = 1;

DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS src_level;
DROP TABLE IF EXISTS dst_same;
DROP TABLE IF EXISTS dst_other;
DROP TABLE IF EXISTS src_day;
DROP TABLE IF EXISTS dst_month;
DROP TABLE IF EXISTS dst_all;
DROP TABLE IF EXISTS plain;

-- Merges run only when they are requested: no two parts are below the limit of the merge selector.
CREATE TABLE src (k UInt64, p UInt8, d DateTime('UTC'), v String, INDEX i v TYPE set(0) GRANULARITY 1, PROJECTION pr (SELECT v, sum(k) GROUP BY v))
ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k TTL d + INTERVAL 1 YEAR
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1,
    enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE dst AS src;

INSERT INTO src SELECT number, 0, '2100-01-01 00:00:00', 'a' FROM numbers(10);
INSERT INTO src SELECT 10 + number, 0, '2100-01-01 00:00:00', 'b' FROM numbers(10);
INSERT INTO src SELECT 100 + number, 1, '2100-01-01 00:00:00', 'c' FROM numbers(10);
-- A merge stores the block numbers of the rows, which are not valid in another table.
OPTIMIZE TABLE src PARTITION 0 FINAL;
INSERT INTO dst SELECT 1000 + number, 0, '2100-01-01 00:00:00', 'old' FROM numbers(5);

SELECT '-- the partition is attached, and the parts of the target stay';
ALTER TABLE dst ATTACH PARTITION 0 FROM src;
SELECT p, v, count(), sum(k) FROM dst GROUP BY p, v ORDER BY p, v;
SELECT p, v, count(), sum(k) FROM src GROUP BY p, v ORDER BY p, v;
SELECT name, level, rows, projections FROM system.parts WHERE database = currentDatabase() AND table = 'dst' AND active ORDER BY min_block_number;
SELECT v, sum(k) FROM dst GROUP BY v ORDER BY v SETTINGS force_optimize_projection = 1;
SELECT count() FROM dst WHERE v = 'b' SETTINGS force_data_skipping_indices = 'i';
SELECT 'delete_ttl', toUnixTimestamp(delete_ttl_info_min) FROM system.parts WHERE database = currentDatabase() AND table = 'dst' AND active AND level > 0;
SELECT 'block numbers of the target', countIf(_block_number = min_block) = count() FROM dst
    INNER JOIN (SELECT name, min_block_number AS min_block FROM system.parts WHERE database = currentDatabase() AND table = 'dst' AND active) AS parts
    ON dst._part = parts.name;

SELECT '-- lightweight updates of the attached rows';
UPDATE dst SET v = 'updated' WHERE k < 5;
SELECT v, count(), sum(k) FROM dst GROUP BY v ORDER BY v;
OPTIMIZE TABLE dst PARTITION 0 FINAL;
SELECT v, count(), sum(k) FROM dst GROUP BY v ORDER BY v;
SELECT v, count(), sum(k) FROM src GROUP BY v ORDER BY v;

SELECT '-- all partitions, and a table to itself';
ALTER TABLE dst ATTACH PARTITION ALL FROM src;
SELECT p, count(), sum(k) FROM dst GROUP BY p ORDER BY p;
ALTER TABLE src ATTACH PARTITION 1 FROM src;
SELECT p, count(), sum(k) FROM src GROUP BY p ORDER BY p;

SELECT '-- an empty partition: nothing is committed';
CREATE TEMPORARY TABLE catalog_root AS
SELECT '/clickhouse/scmt/tables/' || toString(uuid) AS root FROM system.tables WHERE database = currentDatabase() AND name = 'dst';
CREATE TEMPORARY TABLE log_before AS SELECT count() AS c FROM system.zookeeper WHERE path = (SELECT root || '/log' FROM catalog_root);
ALTER TABLE dst ATTACH PARTITION 9 FROM src;
SELECT count() - (SELECT c FROM log_before) FROM system.zookeeper WHERE path = (SELECT root || '/log' FROM catalog_root);

SELECT '-- updates that are not applied are refused, and the operation does not pin the source any more';
UPDATE src SET v = 'patched' WHERE p = 1 AND k < 105;
ALTER TABLE dst ATTACH PARTITION 1 FROM src; -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE dst ATTACH PARTITION ALL FROM src; -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE dst ATTACH PARTITION 0 FROM src;
ALTER TABLE src APPLY PATCHES;
ALTER TABLE dst ATTACH PARTITION 1 FROM src;
SELECT p, count(), countIf(v = 'patched') FROM dst GROUP BY p ORDER BY p;
SELECT name, value = '' FROM system.zookeeper
WHERE path = (SELECT '/clickhouse/scmt/tables/' || toString(uuid) || '/ops' FROM system.tables WHERE database = currentDatabase() AND name = 'src')
    AND substring(value, 3, 1) != 'A';

SELECT '-- after a restart of the table';
DETACH TABLE dst SYNC;
ATTACH TABLE dst;
SELECT p, v, count(), sum(k) FROM dst GROUP BY p, v ORDER BY p, v;
CHECK TABLE dst SETTINGS check_query_single_value_result = 1;
SYSTEM CHECK SCMT CATALOG dst;
SYSTEM CHECK SCMT CATALOG src;

SELECT '-- the level is kept only if the parts were merged in the same way';
CREATE TABLE src_level (k UInt64, a UInt64, b UInt64) ENGINE = SharedCatalogReplacingMergeTree(a) ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1;
CREATE TABLE dst_same AS src_level;
CREATE TABLE dst_other (k UInt64, a UInt64, b UInt64) ENGINE = SharedCatalogSummingMergeTree(b) ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO src_level VALUES (1, 1, 1), (2, 1, 1);
INSERT INTO src_level VALUES (1, 2, 2);
OPTIMIZE TABLE src_level FINAL;
ALTER TABLE dst_same ATTACH PARTITION tuple() FROM src_level;
ALTER TABLE dst_other ATTACH PARTITION tuple() FROM src_level;
SELECT table, name, level FROM system.parts WHERE database = currentDatabase() AND table IN ('dst_same', 'dst_other') AND active ORDER BY table;

SELECT '-- a more granular partition key';
CREATE TABLE src_day (d Date, x UInt8, k UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY (d, x) ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1;
CREATE TABLE dst_month (d Date, x UInt8, k UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY toYYYYMM(d) ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1;
CREATE TABLE dst_all (d Date, x UInt8, k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO src_day SELECT '2026-01-01', 1, number FROM numbers(10);
INSERT INTO src_day SELECT '2026-01-02', 1, 10 + number FROM numbers(10);
INSERT INTO src_day SELECT '2026-02-01', 2, 20 + number FROM numbers(10);
ALTER TABLE dst_month ATTACH PARTITION ('2026-01-02', 1) FROM src_day;
ALTER TABLE dst_month ATTACH PARTITION ALL FROM src_day;
ALTER TABLE dst_all ATTACH PARTITION ALL FROM src_day;
SELECT partition, count(), sum(rows), min(min_date), max(max_date) FROM system.parts
WHERE database = currentDatabase() AND table = 'dst_month' AND active GROUP BY partition ORDER BY partition;
SELECT count(), sum(k) FROM dst_month WHERE d = '2026-01-02';
SELECT partition, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'dst_all' AND active GROUP BY partition;
OPTIMIZE TABLE dst_month FINAL;
OPTIMIZE TABLE dst_all FINAL;
CHECK TABLE dst_month SETTINGS check_query_single_value_result = 1;
CHECK TABLE dst_all SETTINGS check_query_single_value_result = 1;
SELECT toYYYYMM(d) AS m, count(), sum(k) FROM dst_month GROUP BY m ORDER BY m;
ALTER TABLE src_day ATTACH PARTITION 202601 FROM dst_month; -- { serverError BAD_ARGUMENTS }

SELECT '-- a source with another structure or engine';
ALTER TABLE dst ATTACH PARTITION ('2026-01-01', 1) FROM src_day; -- { serverError INCOMPATIBLE_COLUMNS }
SET scmt_forbid_non_replaced_merge_tree = 0;
CREATE TABLE plain (d Date, x UInt8, k UInt64) ENGINE = MergeTree ORDER BY k;
ALTER TABLE dst_all ATTACH PARTITION tuple() FROM plain; -- { serverError NOT_IMPLEMENTED }

SELECT '-- the new parts in system.part_log';
SYSTEM FLUSH LOGS part_log;
SELECT part_name, rows, error FROM system.part_log
WHERE database = currentDatabase() AND table = 'dst_month' AND event_type = 'NewPart' ORDER BY part_name;

DROP TABLE src;
DROP TABLE dst;
DROP TABLE src_level;
DROP TABLE dst_same;
DROP TABLE dst_other;
DROP TABLE src_day;
DROP TABLE dst_month;
DROP TABLE dst_all;
DROP TABLE plain;
