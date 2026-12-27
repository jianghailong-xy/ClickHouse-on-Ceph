-- Tags: no-ordinary-database, no-fasttest
-- no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
-- no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
--
-- P5.7: a mutation is executed only in the partitions its conditions can match. The catalog has the list of these partitions from
-- the position of the mutation on, so a part inserted later, into any partition, is never waited for. Protocol section 5.1.

SET max_insert_threads = 1, async_insert = 0, insert_keeper_fault_injection_probability = 0, scmt_keeper_fault_injection_probability = 0;
SET mutations_sync = 0, use_query_condition_cache = 0;

DROP TABLE IF EXISTS scmt_scope;
CREATE TABLE scmt_scope (p UInt8, k UInt64, v UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO scmt_scope SELECT number % 4, number, 0 FROM numbers(40);

SYSTEM STOP MERGES scmt_scope;
ALTER TABLE scmt_scope UPDATE v = v + 1 WHERE p = 1;
ALTER TABLE scmt_scope UPDATE v = v + 10 WHERE p IN (1, 2) AND k > 20;
ALTER TABLE scmt_scope UPDATE v = v + 100 WHERE k % 2 = 0;
ALTER TABLE scmt_scope UPDATE v = v + 1000 WHERE p = 77;

SELECT '-- the partitions of the pending mutations: one, two, all, and none, which is finished at once';
SELECT command, arraySort(block_numbers.partition_id), parts_to_do, is_done
FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_scope' ORDER BY toUInt64(extract(mutation_id, '[0-9]+'));

SELECT '-- applied on the fly in the same partitions';
SELECT p, sum(v) FROM scmt_scope GROUP BY p ORDER BY p SETTINGS apply_mutations_on_fly = 1;

SELECT '-- parts inserted later are not a part of any mutation, in old and in new partitions';
INSERT INTO scmt_scope SELECT 1, number + 100, 0 FROM numbers(5);
INSERT INTO scmt_scope SELECT 77, number + 100, 0 FROM numbers(5);
SELECT command, arraySort(block_numbers.partition_id), parts_to_do, is_done
FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_scope' ORDER BY toUInt64(extract(mutation_id, '[0-9]+'));

SELECT '-- also after the state of the table is built from the log again';
DETACH TABLE scmt_scope;
ATTACH TABLE scmt_scope;
SYSTEM STOP MERGES scmt_scope;
SELECT command, arraySort(block_numbers.partition_id), is_done
FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_scope' ORDER BY toUInt64(extract(mutation_id, '[0-9]+'));

SYSTEM START MERGES scmt_scope;
ALTER TABLE scmt_scope UPDATE v = v + 10000 WHERE p = 3 SETTINGS mutations_sync = 2;
SELECT '-- the versions of the parts: a partition out of the scope keeps its part';
SELECT partition, countIf(data_version != min_block_number) AS mutated, count() FROM system.parts
WHERE database = currentDatabase() AND table = 'scmt_scope' AND active GROUP BY partition ORDER BY toUInt8(partition);

SELECT '-- a mutation of one partition does not rewrite the others';
SELECT p, sum(v) FROM scmt_scope GROUP BY p ORDER BY p;
CREATE TEMPORARY TABLE before AS SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_scope' AND active;
ALTER TABLE scmt_scope DELETE WHERE p = 2 AND k > 30 SETTINGS mutations_sync = 2;
SELECT partition, count() FROM system.parts
WHERE database = currentDatabase() AND table = 'scmt_scope' AND active AND name NOT IN (SELECT name FROM before) GROUP BY partition;

DROP TABLE scmt_scope;
