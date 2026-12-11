-- Tags: no-ordinary-database, no-fasttest
-- no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
--
-- P1.14: range drops and part-level drops of `SharedCatalogMergeTree` (design section 5.5; protocol sections 7.3, 7.7,
-- 11.6). `DROP PARTITION` commits a `DROP_RANGE` group that creates the partition's fence at version 1 the first time
-- and bumps it later; `TRUNCATE` and `DROP PARTITION ALL` bump `table_fence` instead. A range drop clears the
-- deduplication hashes of the dropped partitions, so the same data can be inserted again. `DROP PART` removes one part
-- with a `REPLACE_PARTS` group without a result: it checks the fences but does not bump them, and never drops a part
-- that is no longer active. Everything is replayed from the catalog log after `DETACH TABLE` / `ATTACH TABLE`.

SET max_insert_threads = 1, optimize_on_insert = 0, insert_keeper_fault_injection_probability = 0, async_insert = 0;
SET scmt_keeper_fault_injection_probability = 0;
-- An `INSERT SELECT` is deduplicated only when its `SELECT` is stable (`deduplicate_insert_select`), hence `ORDER BY ALL`.
SET insert_deduplicate = 1, deduplicate_insert = 'backward_compatible_choice', deduplicate_insert_select = 'enable_when_possible';

DROP TABLE IF EXISTS scmt_drops;
DROP TABLE IF EXISTS scmt_drop_part;

CREATE TABLE scmt_drops (k UInt64, p UInt8, v String)
ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
SETTINGS disk = 'local_disk_2';

CREATE TEMPORARY TABLE catalog_root AS
SELECT '/clickhouse/scmt/tables/' || toString(uuid) AS root FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_drops';

INSERT INTO scmt_drops SELECT number, number % 3, toString(number) FROM numbers(30) ORDER BY ALL;
INSERT INTO scmt_drops SELECT 100 + number, 1, 'b' FROM numbers(5) ORDER BY ALL;

SELECT '-- before any drop: no fence exists, table_fence is at version 0';
SELECT p, count(), sum(k) FROM scmt_drops GROUP BY p ORDER BY p;
SELECT count() FROM system.zookeeper WHERE path = (SELECT root || '/fences' FROM catalog_root);
SELECT version FROM system.zookeeper WHERE path = (SELECT root FROM catalog_root) AND name = 'table_fence';

SELECT '-- DROP PARTITION: the first range drop of the partition creates its fence at version 1';
ALTER TABLE scmt_drops DROP PARTITION 1;
SELECT p, count(), sum(k) FROM scmt_drops GROUP BY p ORDER BY p;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_drops' AND active AND partition = '1';
SELECT name, version FROM system.zookeeper WHERE path = (SELECT root || '/fences' FROM catalog_root) ORDER BY name;
SELECT version FROM system.zookeeper WHERE path = (SELECT root FROM catalog_root) AND name = 'table_fence';
-- The records of the dropped parts stay until GC collects them (design section 5.5).
SELECT (SELECT count() FROM system.zookeeper WHERE path = (SELECT root || '/parts' FROM catalog_root))
    > (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_drops' AND active);

SELECT '-- the deduplication hashes of the dropped partition are cleared, those of the others are kept';
SELECT count() FROM system.zookeeper WHERE path = (SELECT root || '/dedup/1' FROM catalog_root);
SELECT count() > 0 FROM system.zookeeper WHERE path = (SELECT root || '/dedup/0' FROM catalog_root);
INSERT INTO scmt_drops SELECT 100 + number, 1, 'b' FROM numbers(5) ORDER BY ALL;
INSERT INTO scmt_drops SELECT number, number % 3, toString(number) FROM numbers(30) ORDER BY ALL;
SELECT p, count(), sum(k) FROM scmt_drops GROUP BY p ORDER BY p;

SELECT '-- a second drop of the partition bumps its fence to version 2 and covers the new parts';
ALTER TABLE scmt_drops DROP PARTITION 1;
SELECT p, count(), sum(k) FROM scmt_drops GROUP BY p ORDER BY p;
SELECT name, version FROM system.zookeeper WHERE path = (SELECT root || '/fences' FROM catalog_root) ORDER BY name;

SELECT '-- a drop of a partition without parts commits too, and creates its fence';
ALTER TABLE scmt_drops DROP PARTITION 7;
SELECT name, version FROM system.zookeeper WHERE path = (SELECT root || '/fences' FROM catalog_root) ORDER BY name;
SELECT p, count() FROM scmt_drops GROUP BY p ORDER BY p;

SELECT '-- DETACH PARTITION is not implemented yet';
ALTER TABLE scmt_drops DETACH PARTITION 0; -- { serverError NOT_IMPLEMENTED }

SELECT '-- TRUNCATE is a table-wide range drop: table_fence moves to version 1, the fences do not change';
TRUNCATE TABLE scmt_drops;
SELECT count() FROM scmt_drops;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_drops' AND active;
SELECT version FROM system.zookeeper WHERE path = (SELECT root FROM catalog_root) AND name = 'table_fence';
SELECT name, version FROM system.zookeeper WHERE path = (SELECT root || '/fences' FROM catalog_root) ORDER BY name;
-- Every deduplication hash was cleared: the same data is inserted again.
SELECT count() FROM system.zookeeper WHERE path = (SELECT root || '/dedup/0' FROM catalog_root);
INSERT INTO scmt_drops SELECT number, number % 3, toString(number) FROM numbers(30) ORDER BY ALL;
SELECT p, count(), sum(k) FROM scmt_drops GROUP BY p ORDER BY p;

SELECT '-- DROP PARTITION ALL is table-wide as well';
ALTER TABLE scmt_drops DROP PARTITION ALL;
SELECT count() FROM scmt_drops;
SELECT version FROM system.zookeeper WHERE path = (SELECT root FROM catalog_root) AND name = 'table_fence';
INSERT INTO scmt_drops VALUES (1000, 2, 'after');

SELECT '-- the state is replayed from the catalog log after DETACH TABLE / ATTACH TABLE';
DETACH TABLE scmt_drops;
ATTACH TABLE scmt_drops;
SELECT p, count(), sum(k) FROM scmt_drops GROUP BY p ORDER BY p;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_drops' AND active;
TRUNCATE TABLE scmt_drops;
SELECT count() FROM scmt_drops;
SELECT version FROM system.zookeeper WHERE path = (SELECT root FROM catalog_root) AND name = 'table_fence';

SELECT '-- DROP PART';
-- One-row inserts: one commit each, so the block numbers are known: the header of the n-th insert is at 2n - 1, its part
-- node at 2n, and its block number is 4n.
CREATE TABLE scmt_drop_part (k UInt64, p UInt8)
ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
SETTINGS disk = 'local_disk_2';
CREATE TEMPORARY TABLE part_root AS
SELECT '/clickhouse/scmt/tables/' || toString(uuid) AS root FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_drop_part';

INSERT INTO scmt_drop_part VALUES (1, 0);
INSERT INTO scmt_drop_part VALUES (2, 0);
INSERT INTO scmt_drop_part VALUES (3, 1);
SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_drop_part' AND active ORDER BY name;

SELECT '-- a part of a partition without a fence: CHECK_NOT_EXISTS of the fence; nothing is bumped';
ALTER TABLE scmt_drop_part DROP PART '0_4_4_0';
SELECT k FROM scmt_drop_part ORDER BY k;
SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_drop_part' AND active ORDER BY name;
SELECT count() FROM system.zookeeper WHERE path = (SELECT root || '/fences' FROM part_root);
SELECT version FROM system.zookeeper WHERE path = (SELECT root FROM part_root) AND name = 'table_fence';
-- `T/parts/<u>` of the dropped part is removed by the commit itself (unlike a range drop): two records remain.
SELECT count() FROM system.zookeeper WHERE path = (SELECT root || '/parts' FROM part_root);
-- Eight log entries: CREATE_TABLE, three inserts of two entries, and the REPLACE_PARTS header.
SELECT count() FROM system.zookeeper WHERE path = (SELECT root || '/log' FROM part_root);

SELECT '-- a part that is no longer active, or that never existed, is not dropped';
ALTER TABLE scmt_drop_part DROP PART '0_4_4_0'; -- { serverError NO_SUCH_DATA_PART }
ALTER TABLE scmt_drop_part DROP PART '0_100_100_0'; -- { serverError NO_SUCH_DATA_PART }
ALTER TABLE scmt_drop_part DETACH PART '0_8_8_0'; -- { serverError NOT_IMPLEMENTED }
SELECT k FROM scmt_drop_part ORDER BY k;

SELECT '-- a part of a partition with a fence: a versioned check of the fence';
ALTER TABLE scmt_drop_part DROP PARTITION 1;
-- Log: entry 8 is the DROP_RANGE header, the insert is header 9 and part node 10, so its block number is 20.
INSERT INTO scmt_drop_part VALUES (4, 1);
INSERT INTO scmt_drop_part VALUES (5, 1);
SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_drop_part' AND active ORDER BY name;
ALTER TABLE scmt_drop_part DROP PART '1_20_20_0';
SELECT k FROM scmt_drop_part ORDER BY k;
SELECT name, version FROM system.zookeeper WHERE path = (SELECT root || '/fences' FROM part_root) ORDER BY name;

SELECT '-- after a TRUNCATE (table_fence at version 1)';
TRUNCATE TABLE scmt_drop_part;
INSERT INTO scmt_drop_part VALUES (6, 0);
INSERT INTO scmt_drop_part VALUES (7, 0);
SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_drop_part' AND active ORDER BY name;
ALTER TABLE scmt_drop_part DROP PART '0_32_32_0';
SELECT k FROM scmt_drop_part ORDER BY k;
SELECT version FROM system.zookeeper WHERE path = (SELECT root FROM part_root) AND name = 'table_fence';

DETACH TABLE scmt_drop_part;
ATTACH TABLE scmt_drop_part;
SELECT k FROM scmt_drop_part ORDER BY k;

DROP TABLE scmt_drops;
DROP TABLE scmt_drop_part;
