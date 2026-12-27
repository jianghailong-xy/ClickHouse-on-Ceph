-- Tags: no-ordinary-database, no-fasttest
-- no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
-- no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
--
-- P5.7: a mutation that skips the partitions of an earlier one can be done before it, but a query with `mutations_sync` waits for
-- the earlier ones too: as in `MergeTree` and `ReplicatedMergeTree`, the next query sees the result of all of them.

SET max_insert_threads = 1, async_insert = 0, insert_keeper_fault_injection_probability = 0, scmt_keeper_fault_injection_probability = 0;
SET apply_mutations_on_fly = 0, use_query_condition_cache = 0;

DROP TABLE IF EXISTS scmt_sync_order;
CREATE TABLE scmt_sync_order (p UInt8, id UInt64, v UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY id
SETTINGS disk = 'local_disk_2', merges_executor = 'local';
INSERT INTO scmt_sync_order VALUES (1, 1, 1), (2, 2, 2);

SELECT 'the earlier mutation is pending';
SYSTEM STOP MERGES scmt_sync_order;
ALTER TABLE scmt_sync_order DELETE IN PARTITION '1' WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE scmt_sync_order DELETE WHERE p = 77 SETTINGS mutations_sync = 2, max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }
SELECT command, is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_sync_order' ORDER BY command DESC;

SELECT 'both are done';
SYSTEM START MERGES scmt_sync_order;
ALTER TABLE scmt_sync_order DELETE WHERE p = 78 SETTINGS mutations_sync = 2;
SELECT p, id FROM scmt_sync_order ORDER BY id;

SELECT 'the earlier mutation fails';
ALTER TABLE scmt_sync_order UPDATE v = throwIf(v = 2) IN PARTITION '2' WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE scmt_sync_order DELETE WHERE p = 79 SETTINGS mutations_sync = 2; -- { serverError UNFINISHED }

SELECT 'and is killed';
KILL MUTATION WHERE database = currentDatabase() AND table = 'scmt_sync_order' AND NOT is_done FORMAT Null;
ALTER TABLE scmt_sync_order DELETE WHERE p = 80 SETTINGS mutations_sync = 2;
SELECT p, id, v FROM scmt_sync_order ORDER BY id;

DROP TABLE scmt_sync_order SYNC;
