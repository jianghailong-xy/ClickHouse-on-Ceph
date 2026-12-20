-- Tags: no-ordinary-database, no-fasttest, no-parallel
-- no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
-- no-parallel: arms server-global failpoints, which an insert of a concurrent test would hit instead.
--
-- P1.9: the insert commit of `SharedCatalogMergeTree` (design section 5.5, protocol section 7.1): an insert block is
-- committed with one Keeper `multi`; the block number of a part is `2 * seq` of its part node in the catalog log; the
-- deduplication nodes; `max_parts_per_commit`; the `layout_version` check; failures before and inside the commit, and
-- the resolution of an unknown outcome through the blobset guard and the log.

-- One insert block per INSERT, one sink, no insert-time merge, no Keeper faults: the block numbers are deterministic.
SET max_block_size = 65505, max_insert_block_size = 1048449, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SET max_insert_threads = 1, optimize_on_insert = 0, insert_keeper_fault_injection_probability = 0, async_insert = 0;
-- An `INSERT SELECT` is deduplicated only when its `SELECT` is stable (`deduplicate_insert_select`), hence `ORDER BY ALL`.
SET insert_deduplicate = 1, deduplicate_insert = 'backward_compatible_choice', deduplicate_insert_select = 'enable_when_possible';
SET deduplicate_blocks_in_dependent_materialized_views = 0;

DROP TABLE IF EXISTS scmt_insert;
DROP TABLE IF EXISTS scmt_split;
DROP TABLE IF EXISTS scmt_layout;

CREATE TABLE scmt_insert (k UInt64, p UInt8, v String, PROJECTION by_v (SELECT v, count() GROUP BY v))
ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
SETTINGS disk = 'local_disk_2';

-- Stop background merges so exact part-name and part-count assertions check uncommitted-merge insert results deterministically.
SYSTEM STOP MERGES scmt_insert;

-- The engine needs an object storage disk.
CREATE TABLE scmt_local_disk (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'default'; -- { serverError SUPPORT_IS_DISABLED }

SELECT '-- the first insert: CREATE_TABLE is entry 0, the ADD_PARTS header entry 1, the part node entry 2, block 4';
INSERT INTO scmt_insert SELECT number, 0, toString(number % 3) FROM numbers(10) ORDER BY ALL;
SELECT name, rows FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_insert' AND active ORDER BY name;
SELECT name FROM system.zookeeper
WHERE path = (SELECT '/clickhouse/scmt/tables/' || toString(uuid) || '/log' FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_insert')
ORDER BY name;
SELECT count() FROM system.zookeeper
WHERE path = (SELECT '/clickhouse/scmt/tables/' || toString(uuid) || '/parts' FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_insert');
SELECT count() FROM system.zookeeper
WHERE path = (SELECT '/clickhouse/scmt/tables/' || toString(uuid) || '/dedup/0' FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_insert');

SELECT '-- the rows and the projection are read back from the manifest parts';
SELECT count(), sum(k), min(k), max(k) FROM scmt_insert;
SELECT v, count() FROM scmt_insert GROUP BY v ORDER BY v SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SELECT '-- the same block again is a duplicate: nothing is committed';
INSERT INTO scmt_insert SELECT number, 0, toString(number % 3) FROM numbers(10) ORDER BY ALL;
SELECT count(), sum(k) FROM scmt_insert;
SELECT count() FROM system.zookeeper
WHERE path = (SELECT '/clickhouse/scmt/tables/' || toString(uuid) || '/log' FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_insert');

SELECT '-- without deduplication it is committed: header 3, part node 4, block 8';
INSERT INTO scmt_insert SETTINGS insert_deduplicate = 0 SELECT number, 0, toString(number % 3) FROM numbers(10) ORDER BY ALL;
SELECT count(), sum(k) FROM scmt_insert;
SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_insert' AND active ORDER BY name;

SELECT '-- a deduplication token';
INSERT INTO scmt_insert SETTINGS insert_deduplication_token = 'token-1' VALUES (100, 0, 'a');
INSERT INTO scmt_insert SETTINGS insert_deduplication_token = 'token-1' VALUES (101, 0, 'b');
SELECT k, v FROM scmt_insert WHERE k >= 100 ORDER BY k;

SELECT '-- a block with five partitions is one commit: one header and five part nodes';
INSERT INTO scmt_insert SELECT 200 + number, number + 1, 'c' FROM numbers(5) ORDER BY ALL;
SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_insert' AND active AND partition != '0' ORDER BY name;
SELECT count() FROM system.zookeeper
WHERE path = (SELECT '/clickhouse/scmt/tables/' || toString(uuid) || '/log' FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_insert');

SELECT '-- max_parts_per_commit = 2: five partitions are three commits, each with its own header and blobset';
CREATE TABLE scmt_split (k UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY k ORDER BY k
SETTINGS disk = 'local_disk_2', max_parts_per_commit = 2;
CREATE TABLE scmt_bad_split (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2', max_parts_per_commit = 0; -- { serverError BAD_ARGUMENTS }
INSERT INTO scmt_split SELECT number FROM numbers(5) ORDER BY ALL;
SELECT arraySort(groupArray(min_block_number)), count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_split' AND active;
SELECT count() FROM system.zookeeper
WHERE path = (SELECT '/clickhouse/scmt/tables/' || toString(uuid) || '/log' FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_split');
SELECT count(), sum(k) FROM scmt_split;

SELECT '-- a failure while writing the parts: no part, no catalog entry, and the next insert succeeds';
SYSTEM ENABLE FAILPOINT scmt_insert_between_blobs_and_manifest;
INSERT INTO scmt_insert VALUES (300, 0, 'f'); -- { serverError ABORTED }
SYSTEM ENABLE FAILPOINT scmt_insert_after_blob_write;
INSERT INTO scmt_insert VALUES (301, 0, 'f'); -- { serverError ABORTED }
SELECT count() FROM scmt_insert WHERE k >= 300;
SELECT count() FROM system.zookeeper
WHERE path = (SELECT '/clickhouse/scmt/tables/' || toString(uuid) || '/log' FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_insert');
INSERT INTO scmt_insert VALUES (302, 0, 'f');
SELECT k FROM scmt_insert WHERE k >= 300 ORDER BY k;

SELECT '-- the connection is lost before the commit is sent: the guard is unchanged, the commit is issued again';
SYSTEM ENABLE FAILPOINT scmt_insert_commit_before_multi;
INSERT INTO scmt_insert VALUES (400, 0, 'g');
SELECT '-- the commit applies and its response is lost: the guard is committed, the group is found in the log';
SYSTEM ENABLE FAILPOINT scmt_insert_commit_lose_response;
INSERT INTO scmt_insert VALUES (401, 0, 'g');
SELECT k FROM scmt_insert WHERE k >= 400 ORDER BY k;
SELECT count() FROM system.zookeeper
WHERE path = (SELECT '/clickhouse/scmt/tables/' || toString(uuid) || '/log' FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_insert');
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_insert' AND active;
SELECT count() FROM system.zookeeper
WHERE path = (SELECT '/clickhouse/scmt/tables/' || toString(uuid) || '/parts' FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_insert');

SELECT '-- a layout version that moved after the basis fails the LAYOUT-CHECK: nothing is committed';
CREATE TABLE scmt_layout (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2';
INSERT INTO scmt_layout VALUES (1);
-- Stands in for a layout-changing ALTER (work item P2.7): the version of `T/layout_version` moves, the applied state
-- of the log does not.
INSERT INTO system.zookeeper (name, path, value)
SELECT 'layout_version', '/clickhouse/scmt/tables/' || toString(uuid), '' FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_layout';
INSERT INTO scmt_layout VALUES (2); -- { serverError ABORTED }
SELECT k FROM scmt_layout ORDER BY k;
SELECT count() FROM system.zookeeper
WHERE path = (SELECT '/clickhouse/scmt/tables/' || toString(uuid) || '/log' FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_layout');

SELECT '-- parts of different tables with the same name do not share cached marks';
DROP TABLE IF EXISTS scmt_same_name_a;
DROP TABLE IF EXISTS scmt_same_name_b;
CREATE TABLE scmt_same_name_a (k UInt64, s String) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2', index_granularity = 3;
CREATE TABLE scmt_same_name_b (k UInt64, s String) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2', index_granularity = 3;
INSERT INTO scmt_same_name_a SELECT number, repeat('a', number) FROM numbers(10);
INSERT INTO scmt_same_name_b SELECT number * 7, repeat('bb', number + 5) FROM numbers(20);
SELECT table, name FROM system.parts WHERE database = currentDatabase() AND table LIKE 'scmt_same_name_%' AND active ORDER BY table;
SELECT count(), sum(k), sum(length(s)) FROM scmt_same_name_a;
SELECT count(), sum(k), sum(length(s)) FROM scmt_same_name_b;
SELECT count(), sum(k), sum(length(s)) FROM scmt_same_name_a;

DROP TABLE scmt_insert;
DROP TABLE scmt_split;
DROP TABLE scmt_layout;
DROP TABLE scmt_same_name_a;
DROP TABLE scmt_same_name_b;
