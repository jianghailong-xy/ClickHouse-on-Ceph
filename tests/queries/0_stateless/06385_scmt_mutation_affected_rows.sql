-- Tags: no-ordinary-database, no-fasttest
-- no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
-- no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
--
-- P5.7: `affected_rows` of `system.mutations` is counted per command, with the commit of every mutated part, so it is a part of the
-- state of the catalog: every node, and a node that starts later, has the same numbers.

SET max_insert_threads = 1, async_insert = 0, insert_keeper_fault_injection_probability = 0, scmt_keeper_fault_injection_probability = 0;
SET mutations_sync = 2;

DROP TABLE IF EXISTS scmt_affected;
CREATE TABLE scmt_affected (p UInt8, k UInt64, v UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1, count_affected_rows_in_mutations = 1;
INSERT INTO scmt_affected SELECT number % 4, number, 0 FROM numbers(40);

ALTER TABLE scmt_affected UPDATE v = 1 WHERE k < 10;
ALTER TABLE scmt_affected DELETE WHERE p = 1, UPDATE v = 2 WHERE k >= 30;
ALTER TABLE scmt_affected UPDATE v = 3 WHERE p = 77;
SELECT command, affected_rows, is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_affected' ORDER BY mutation_id, command;

SELECT '-- several mutations of a part at once';
SYSTEM STOP MERGES scmt_affected;
ALTER TABLE scmt_affected DELETE WHERE k < 8 SETTINGS mutations_sync = 0;
ALTER TABLE scmt_affected DELETE WHERE k < 16 SETTINGS mutations_sync = 0;
SYSTEM START MERGES scmt_affected;
ALTER TABLE scmt_affected UPDATE v = 5 WHERE k = 20;
SELECT command, affected_rows, is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_affected' AND command LIKE '%k < %' ORDER BY command;

SELECT '-- after the state of the table is built from the log again';
CREATE TEMPORARY TABLE before AS SELECT mutation_id, command, affected_rows FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_affected';
DETACH TABLE scmt_affected;
ATTACH TABLE scmt_affected;
SELECT count(), countIf((mutation_id, command, affected_rows) IN (SELECT * FROM before)) FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_affected';
DROP TABLE scmt_affected;
