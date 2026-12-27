-- Tags: no-ordinary-database, no-fasttest
-- no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
-- no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
--
-- P5.7: `system.mutations` has the last `finished_mutations_to_keep` finished mutations, and none that finished before a `TRUNCATE`.
-- Both are the same after the table is attached again.

SET max_insert_threads = 1, async_insert = 0, insert_keeper_fault_injection_probability = 0, scmt_keeper_fault_injection_probability = 0;
SET mutations_sync = 2;

DROP TABLE IF EXISTS scmt_finished;
CREATE TABLE scmt_finished (k UInt64, v UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY k % 2 ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', finished_mutations_to_keep = 2;
INSERT INTO scmt_finished SELECT number, 0 FROM numbers(10);
ALTER TABLE scmt_finished UPDATE v = 1 WHERE 1;
ALTER TABLE scmt_finished UPDATE v = 2 WHERE 1;
ALTER TABLE scmt_finished UPDATE v = 3 WHERE 1;
SELECT '-- the last two';
SELECT command, is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_finished' ORDER BY command;
SELECT '-- the setting selects from the history that the catalog has';
ALTER TABLE scmt_finished MODIFY SETTING finished_mutations_to_keep = 100;
SELECT command, is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_finished' ORDER BY command;

SELECT '-- a dropped partition keeps the history';
ALTER TABLE scmt_finished DROP PARTITION 0;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_finished';

SELECT '-- a truncated table has none, and the pending ones are finished';
SYSTEM STOP MERGES scmt_finished;
ALTER TABLE scmt_finished UPDATE v = 4 WHERE 1 SETTINGS mutations_sync = 0;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_finished' AND NOT is_done;
TRUNCATE TABLE scmt_finished;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_finished';
DETACH TABLE scmt_finished;
ATTACH TABLE scmt_finished;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_finished';

SELECT '-- the next one is there again';
INSERT INTO scmt_finished SELECT number, 0 FROM numbers(10);
ALTER TABLE scmt_finished UPDATE v = 5 WHERE 1;
SELECT command, is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_finished' ORDER BY command;
SELECT sum(v) FROM scmt_finished;
DROP TABLE scmt_finished;
