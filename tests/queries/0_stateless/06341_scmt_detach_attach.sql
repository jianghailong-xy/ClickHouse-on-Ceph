-- Tags: no-ordinary-database, no-fasttest
-- no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
--
-- P5.3: `DETACH`, `ATTACH` and `DROP DETACHED` of parts and partitions of `SharedCatalogMergeTree` (protocol sections 7.4 - 7.6).
-- A detached part is a state of its record in the catalog: it is listed by `system.detached_parts`, survives `TRUNCATE` and a
-- restart of the table, and is attached with a new block number and the files it had.

SET max_insert_threads = 1, optimize_on_insert = 0, async_insert = 0, insert_keeper_fault_injection_probability = 0;
SET scmt_keeper_fault_injection_probability = 0, mutations_sync = 1, allow_drop_detached = 1, alter_partition_verbose_result = 0;

DROP TABLE IF EXISTS scmt_detach;
CREATE TABLE scmt_detach (k UInt64, p UInt8, v String, PROJECTION pr (SELECT p, sum(k) GROUP BY p))
ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1;
CREATE TEMPORARY TABLE catalog_root AS
SELECT '/clickhouse/scmt/tables/' || toString(uuid) AS root FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_detach';

-- The part node of the n-th insert is at 2n, so its block number is 4n.
INSERT INTO scmt_detach SELECT number, 0, 'a' FROM numbers(10);
INSERT INTO scmt_detach SELECT 100 + number, 0, 'b' FROM numbers(10);
INSERT INTO scmt_detach SELECT 200 + number, 1, 'c' FROM numbers(10);

SELECT '-- DETACH PART';
ALTER TABLE scmt_detach DETACH PART '0_4_4_0';
SELECT p, count(), sum(k) FROM scmt_detach GROUP BY p ORDER BY p;
SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_detach' AND active ORDER BY name;
SELECT partition_id, name, reason, min_block_number, max_block_number, level, disk != '', path LIKE '%manifests/%',
    bytes_on_disk > 0, modification_time BETWEEN now() - 3600 AND now()
FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_detach';
-- The state is the version of the record.
SELECT version, count() FROM system.zookeeper WHERE path = (SELECT root || '/parts' FROM catalog_root) GROUP BY version ORDER BY version;
SYSTEM CHECK SCMT CATALOG scmt_detach;

SELECT '-- a part that is not active cannot be detached, one that is not detached cannot be attached or dropped';
ALTER TABLE scmt_detach DETACH PART '0_4_4_0'; -- { serverError NO_SUCH_DATA_PART }
ALTER TABLE scmt_detach ATTACH PART '0_8_8_0'; -- { serverError BAD_DATA_PART_NAME }
ALTER TABLE scmt_detach DROP DETACHED PART '0_8_8_0'; -- { serverError BAD_DATA_PART_NAME }
ALTER TABLE scmt_detach ATTACH PART '0_4_4_0' FROM '0_4_4_0'; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE scmt_detach DROP DETACHED PART '0_4_4_0' SETTINGS allow_drop_detached = 0; -- { serverError SUPPORT_IS_DISABLED }

SELECT '-- the detached part survives TRUNCATE and a restart of the table';
TRUNCATE TABLE scmt_detach;
DETACH TABLE scmt_detach;
ATTACH TABLE scmt_detach;
SELECT count() FROM scmt_detach;
SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_detach';

SELECT '-- ATTACH PART: a new block number, the same data';
ALTER TABLE scmt_detach ATTACH PART '0_4_4_0' SETTINGS alter_partition_verbose_result = 1;
SELECT p, count(), sum(k), any(v) FROM scmt_detach GROUP BY p ORDER BY p;
SELECT p, sum(k) FROM scmt_detach GROUP BY p SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_detach';
SYSTEM CHECK SCMT CATALOG scmt_detach;

SELECT '-- once more, and after a restart: the part still has its first manifest';
ALTER TABLE scmt_detach DETACH PARTITION 0;
ALTER TABLE scmt_detach ATTACH PARTITION 0;
DETACH TABLE scmt_detach;
ATTACH TABLE scmt_detach;
SELECT p, count(), sum(k), any(v) FROM scmt_detach GROUP BY p ORDER BY p;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_detach' AND active;
CHECK TABLE scmt_detach SETTINGS check_query_single_value_result = 1;

SELECT '-- an attached part is mutated and merged';
INSERT INTO scmt_detach SELECT 100 + number, 0, 'b' FROM numbers(10);
ALTER TABLE scmt_detach UPDATE v = v || '!' WHERE k % 2 = 0;
OPTIMIZE TABLE scmt_detach PARTITION 0 FINAL;
SELECT v, count(), sum(k) FROM scmt_detach GROUP BY v ORDER BY v;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_detach' AND active;
SYSTEM CHECK SCMT CATALOG scmt_detach;

SELECT '-- PARTITION ALL, and the order of the attached parts';
INSERT INTO scmt_detach VALUES (300, 1, 'first');
INSERT INTO scmt_detach VALUES (300, 1, 'second');
INSERT INTO scmt_detach VALUES (300, 1, 'third');
ALTER TABLE scmt_detach DETACH PARTITION ALL;
SELECT count() FROM scmt_detach;
SELECT partition_id, count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_detach' GROUP BY partition_id ORDER BY partition_id;
ALTER TABLE scmt_detach ATTACH PARTITION ALL;
SELECT p, count(), sum(k) FROM scmt_detach GROUP BY p ORDER BY p;
SELECT groupArray(v) FROM (SELECT v FROM scmt_detach WHERE p = 1 ORDER BY _block_number);
-- Nothing to do is not an error.
ALTER TABLE scmt_detach ATTACH PARTITION 1;
ALTER TABLE scmt_detach DETACH PARTITION 7;

SELECT '-- DROP DETACHED';
ALTER TABLE scmt_detach DETACH PARTITION ALL;
ALTER TABLE scmt_detach DROP DETACHED PART LIKE '0\_%';
SELECT partition_id, count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_detach' GROUP BY partition_id;
ALTER TABLE scmt_detach DROP DETACHED PARTITION 0;
ALTER TABLE scmt_detach DROP DETACHED PARTITION 1;
SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_detach';
INSERT INTO scmt_detach VALUES (1, 0, 'x');
INSERT INTO scmt_detach VALUES (2, 1, 'y');
ALTER TABLE scmt_detach DETACH PARTITION 0;
ALTER TABLE scmt_detach DROP DETACHED PARTITION ALL;
SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_detach';
SELECT * FROM scmt_detach;
-- The records of dropped parts are gone.
SELECT countIf(version = 1) FROM system.zookeeper WHERE path = (SELECT root || '/parts' FROM catalog_root);
SYSTEM CHECK SCMT CATALOG scmt_detach;

SELECT '-- system.part_log has the detached part as removed';
SYSTEM FLUSH LOGS part_log;
SELECT count() FROM system.part_log WHERE database = currentDatabase() AND table = 'scmt_detach' AND event_type = 'RemovePart' AND part_name = '0_4_4_0';

DROP TABLE scmt_detach SYNC;
