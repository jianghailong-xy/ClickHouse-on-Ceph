-- Tags: no-ordinary-database, no-fasttest
-- no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
-- no-fasttest: needs Keeper and `local_disk_2`.
--
-- P2.8: lightweight updates of `SharedCatalogMergeTree` (design section 9.3, protocol section 7.11): `UPDATE`, `DELETE` and
-- `ALTER ... UPDATE` through patch parts, together with pending mutations, inserts, range drops and merges. The results must
-- be what `MergeTree` gives: the same statements run on both engines.

-- One part per insert, without random Keeper faults.
SET max_insert_threads = 1, optimize_on_insert = 0, async_insert = 0;
SET insert_keeper_fault_injection_probability = 0, scmt_keeper_fault_injection_probability = 0;
SET enable_lightweight_update = 1, lightweight_delete_mode = 'lightweight_update_force', alter_update_mode = 'heavy';
SET apply_patch_parts = 1, apply_mutations_on_fly = 1, mutations_sync = 0;

DROP TABLE IF EXISTS scmt_lwu SYNC;
DROP TABLE IF EXISTS scmt_lwu_refused SYNC;
DROP TABLE IF EXISTS scmt_lwu_limit SYNC;
DROP TABLE IF EXISTS mt_lwu SYNC;

CREATE TABLE scmt_lwu (k UInt64, p UInt8, a UInt64, b String, c UInt64)
ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
SETTINGS disk = 'local_disk_2', enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE mt_lwu (k UInt64, p UInt8, a UInt64, b String, c UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

-- Until they are started below, nothing but the queries applies the patch parts.
SYSTEM STOP MERGES scmt_lwu;
SYSTEM STOP MERGES mt_lwu;

INSERT INTO scmt_lwu SELECT number, number % 3, number, toString(number), 0 FROM numbers(300);
INSERT INTO scmt_lwu SELECT number, number % 3, number, toString(number), 0 FROM numbers(300, 300);
INSERT INTO mt_lwu SELECT number, number % 3, number, toString(number), 0 FROM numbers(300);
INSERT INTO mt_lwu SELECT number, number % 3, number, toString(number), 0 FROM numbers(300, 300);

CREATE VIEW same_rows AS SELECT
    (SELECT (count(), groupBitXor(cityHash64(*))) FROM scmt_lwu) = (SELECT (count(), groupBitXor(cityHash64(*))) FROM mt_lwu) AS same,
    (SELECT count() FROM scmt_lwu) AS rows;

SELECT '-- updates';
UPDATE scmt_lwu SET a = a + 1000 WHERE k % 10 = 0;
UPDATE mt_lwu SET a = a + 1000 WHERE k % 10 = 0;
SELECT * FROM same_rows;
SELECT countIf(a >= 1000) FROM scmt_lwu;
SELECT countIf(a >= 1000) FROM scmt_lwu SETTINGS apply_patch_parts = 0;
-- One patch part per partition, all of one update with the same odd version, above the version of every part read by it.
SELECT count(), uniqExact(partition_id), uniqExact(data_version), min(data_version % 2), min(min_block_number = data_version AND max_block_number = data_version), max(level),
    min(data_version) > (SELECT max(data_version) FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lwu' AND active AND NOT startsWith(name, 'patch'))
FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lwu' AND active AND startsWith(name, 'patch');

-- The same rows again, other sets of columns, the value of an updated column in the condition, and a subquery on the table.
UPDATE scmt_lwu SET a = a * 2, b = concat(b, '-x') WHERE a >= 1000 AND k < 400;
UPDATE mt_lwu SET a = a * 2, b = concat(b, '-x') WHERE a >= 1000 AND k < 400;
UPDATE scmt_lwu SET c = 1 WHERE b LIKE '%-x';
UPDATE mt_lwu SET c = 1 WHERE b LIKE '%-x';
UPDATE scmt_lwu SET c = c + 10 WHERE k IN (SELECT k + 1 FROM scmt_lwu WHERE c = 1);
UPDATE mt_lwu SET c = c + 10 WHERE k IN (SELECT k + 1 FROM mt_lwu WHERE c = 1);
SELECT * FROM same_rows;
SELECT sum(c), countIf(b LIKE '%-x') FROM scmt_lwu;

SELECT '-- IN PARTITION, ALTER UPDATE, DELETE';
UPDATE scmt_lwu SET c = 7 IN PARTITION 1 WHERE k < 100;
UPDATE mt_lwu SET c = 7 IN PARTITION 1 WHERE k < 100;
ALTER TABLE scmt_lwu UPDATE c = c + 1 WHERE p = 2 SETTINGS alter_update_mode = 'lightweight_force';
ALTER TABLE mt_lwu UPDATE c = c + 1 WHERE p = 2 SETTINGS alter_update_mode = 'lightweight_force';
DELETE FROM scmt_lwu WHERE k % 50 = 3;
DELETE FROM mt_lwu WHERE k % 50 = 3;
SELECT * FROM same_rows;
SELECT p, count(), sum(c) FROM scmt_lwu GROUP BY p ORDER BY p;

SELECT '-- an update that changes no rows commits nothing';
CREATE TEMPORARY TABLE patches_before AS SELECT count() AS c FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lwu' AND active AND startsWith(name, 'patch');
UPDATE scmt_lwu SET a = 0 WHERE k = 100500;
SELECT count() = (SELECT c FROM patches_before) FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lwu' AND active AND startsWith(name, 'patch');

SELECT '-- rows inserted later are not updated';
INSERT INTO scmt_lwu SELECT number, number % 3, number, 'new', 0 FROM numbers(0, 100);
INSERT INTO mt_lwu SELECT number, number % 3, number, 'new', 0 FROM numbers(0, 100);
SELECT countIf(a >= 1000 OR c != 0) FROM scmt_lwu WHERE b = 'new';
SELECT * FROM same_rows;

SELECT '-- the order of mutations and updates';
ALTER TABLE scmt_lwu UPDATE a = a + 5 WHERE k % 2 = 0;
ALTER TABLE mt_lwu UPDATE a = a + 5 WHERE k % 2 = 0;
UPDATE scmt_lwu SET a = a * 3 WHERE k % 4 = 0;
UPDATE mt_lwu SET a = a * 3 WHERE k % 4 = 0;
ALTER TABLE scmt_lwu UPDATE a = a + 7, b = concat(b, 'm') WHERE a % 3 = 0;
ALTER TABLE mt_lwu UPDATE a = a + 7, b = concat(b, 'm') WHERE a % 3 = 0;
UPDATE scmt_lwu SET b = concat(b, 'u') WHERE b LIKE '%m';
UPDATE mt_lwu SET b = concat(b, 'u') WHERE b LIKE '%m';
SELECT * FROM same_rows;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_lwu' AND NOT is_done;

SELECT '-- after a restart of the table, which builds the parts from the catalog';
DETACH TABLE scmt_lwu SYNC;
ATTACH TABLE scmt_lwu;
SELECT * FROM same_rows;
SELECT count() > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lwu' AND active AND startsWith(name, 'patch');

SELECT '-- mutations and merges apply the patch parts';
SYSTEM START MERGES mt_lwu;
ALTER TABLE scmt_lwu UPDATE c = c + 1 WHERE 1 SETTINGS mutations_sync = 2;
ALTER TABLE mt_lwu UPDATE c = c + 1 WHERE 1 SETTINGS mutations_sync = 2;
SELECT * FROM same_rows;
SELECT count(), min(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_lwu';
UPDATE scmt_lwu SET c = c * 2 WHERE k % 7 = 0;
UPDATE mt_lwu SET c = c * 2 WHERE k % 7 = 0;
SELECT * FROM same_rows;
OPTIMIZE TABLE scmt_lwu FINAL;
SELECT * FROM same_rows;
-- Every part has the update now.
SELECT (SELECT (count(), groupBitXor(cityHash64(*))) FROM scmt_lwu SETTINGS apply_patch_parts = 0) = (SELECT (count(), groupBitXor(cityHash64(*))) FROM mt_lwu);
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lwu' AND active AND NOT startsWith(name, 'patch');

SELECT '-- DROP PARTITION drops the patch parts of the partition, and only those';
SYSTEM STOP MERGES scmt_lwu;
UPDATE scmt_lwu SET a = 1 WHERE 1;
UPDATE scmt_lwu SET b = 'b' WHERE 1;
SELECT splitByChar('-', partition_id)[-1] AS base, uniqExact(partition_id), count() FROM system.parts
WHERE database = currentDatabase() AND table = 'scmt_lwu' AND active AND startsWith(name, 'patch') AND data_version > (
    SELECT max(data_version) FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lwu' AND active AND NOT startsWith(name, 'patch'))
GROUP BY base ORDER BY base;
ALTER TABLE scmt_lwu DROP PARTITION 1;
SELECT splitByChar('-', partition_id)[-1] AS base, countIf(startsWith(name, 'patch')) > 0, countIf(NOT startsWith(name, 'patch')) FROM system.parts
WHERE database = currentDatabase() AND table = 'scmt_lwu' AND active GROUP BY base ORDER BY base;
SELECT p, uniqExact(a), uniqExact(b), count() > 0 FROM scmt_lwu GROUP BY p ORDER BY p;
INSERT INTO scmt_lwu SELECT number, number % 3, number + 1000, 'again', 0 FROM numbers(100) WHERE number % 3 = 1;
SELECT count(), min(a) >= 1000, uniqExact(b) FROM scmt_lwu WHERE p = 1;
UPDATE scmt_lwu SET a = 2 WHERE p = 1;
SELECT p, uniqExact(a), any(a) FROM scmt_lwu GROUP BY p ORDER BY p;

SELECT '-- and TRUNCATE drops all of them';
TRUNCATE TABLE scmt_lwu;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lwu' AND active;
INSERT INTO scmt_lwu SELECT number, number % 3, number + 1000, 'again', 0 FROM numbers(100);
SELECT count(), min(a) >= 1000, uniqExact(b) FROM scmt_lwu;

SELECT '-- an update is one commit: the number of its partitions is limited';
CREATE TABLE scmt_lwu_limit (k UInt64, p UInt8, a UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
SETTINGS disk = 'local_disk_2', enable_block_number_column = 1, enable_block_offset_column = 1, max_parts_per_commit = 2;
INSERT INTO scmt_lwu_limit SELECT number, 0, 0 FROM numbers(10);
INSERT INTO scmt_lwu_limit SELECT number, 1, 0 FROM numbers(10);
INSERT INTO scmt_lwu_limit SELECT number, 2, 0 FROM numbers(10);
UPDATE scmt_lwu_limit SET a = 3 WHERE 1; -- { serverError TOO_MANY_PARTS }
SELECT countIf(a = 3) FROM scmt_lwu_limit;
UPDATE scmt_lwu_limit SET a = 3 WHERE p < 2;
SELECT countIf(a = 3) FROM scmt_lwu_limit;

SELECT '-- a table without the columns that identify a row';
CREATE TABLE scmt_lwu_refused (k UInt64, a UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
SETTINGS disk = 'local_disk_2', enable_block_number_column = 0, enable_block_offset_column = 0;
UPDATE scmt_lwu_refused SET a = 1 WHERE 1; -- { serverError NOT_IMPLEMENTED }

SELECT '-- catalog invariant check';
SYSTEM CHECK SCMT CATALOG scmt_lwu;
SYSTEM CHECK SCMT CATALOG scmt_lwu_limit;

DROP VIEW same_rows;
DROP TABLE scmt_lwu SYNC;
DROP TABLE scmt_lwu_refused SYNC;
DROP TABLE scmt_lwu_limit SYNC;
DROP TABLE mt_lwu SYNC;
