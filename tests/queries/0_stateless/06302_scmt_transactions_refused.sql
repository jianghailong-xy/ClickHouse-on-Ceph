-- Tags: no-ordinary-database, no-fasttest
-- P1.23: `SharedCatalogMergeTree` refuses explicit transactions for both `SELECT` and `INSERT`
-- (including `INSERT` when `throw_on_unsupported_query_inside_transaction = 0`), so skipping
-- `VersionMetadata::canBeRemoved` in `MergeTreeData::grabOldParts` cannot drop parts visible to a transaction.

DROP TABLE IF EXISTS scmt_tx SYNC;
CREATE TABLE scmt_tx (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2';
INSERT INTO scmt_tx SETTINGS async_insert = 0, insert_keeper_fault_injection_probability = 0 VALUES (1), (2);
SELECT count() FROM scmt_tx;

BEGIN TRANSACTION;
SELECT count() FROM scmt_tx; -- { serverError NOT_IMPLEMENTED }
ROLLBACK;

BEGIN TRANSACTION;
INSERT INTO scmt_tx VALUES (3); -- { serverError NOT_IMPLEMENTED }
ROLLBACK;

SET throw_on_unsupported_query_inside_transaction = 0;
BEGIN TRANSACTION;
INSERT INTO scmt_tx VALUES (4); -- { serverError NOT_IMPLEMENTED }
ROLLBACK;
SET throw_on_unsupported_query_inside_transaction = 1;

TRUNCATE TABLE scmt_tx;
SELECT count() FROM scmt_tx;

-- An outdated part stays in memory while a snapshot, `system.parts`, asynchronous metrics, the cached part
-- list, or a merge task holds it. `grabOldParts` leaves it and retries about a second later. Each statement
-- below re-reads `system.parts` and, only while a part is still there, waits 0.1s. Fifty of them is 5s, so a
-- part that is never removed still fails the check. `WHERE` is applied before `sleep`, so a part that is
-- already gone does not wait.
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT sleep(0.1) FROM numbers(1) WHERE (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0) != 0 FORMAT Null;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0;

DROP TABLE scmt_tx SYNC;
