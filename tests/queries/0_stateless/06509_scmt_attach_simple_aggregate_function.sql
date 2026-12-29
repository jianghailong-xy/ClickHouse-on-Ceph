-- Tags: no-ordinary-database, no-fasttest
-- no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
-- no-fasttest: needs Keeper and `local_disk_2`.
--
-- An `ALTER` through a plain type changes the function of a `SimpleAggregateFunction` column without rewriting the parts. A detached
-- part with the old function is refused, as by `MergeTree`: merges would combine its values with the new function.

SET async_insert = 0, alter_sync = 2;

DROP TABLE IF EXISTS scmt_saf SYNC;
CREATE TABLE scmt_saf (k UInt64, s SimpleAggregateFunction(sum, UInt64)) ENGINE = SharedCatalogAggregatingMergeTree ORDER BY k
    SETTINGS disk = 'local_disk_2', max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO scmt_saf VALUES (1, 10);
ALTER TABLE scmt_saf DETACH PARTITION tuple();
ALTER TABLE scmt_saf MODIFY COLUMN s UInt64;
ALTER TABLE scmt_saf MODIFY COLUMN s SimpleAggregateFunction(max, UInt64);
INSERT INTO scmt_saf VALUES (1, 7);

SELECT '-- another function: the part stays detached';
ALTER TABLE scmt_saf ATTACH PARTITION tuple(); -- { serverError INCOMPATIBLE_COLUMNS }
SELECT k, s FROM scmt_saf ORDER BY s;
SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_saf';

SELECT '-- a plain type on one side is allowed';
ALTER TABLE scmt_saf MODIFY COLUMN s UInt64;
ALTER TABLE scmt_saf ATTACH PARTITION tuple();
SELECT k, s FROM scmt_saf ORDER BY s;

SELECT '-- the same function is allowed';
ALTER TABLE scmt_saf MODIFY COLUMN s SimpleAggregateFunction(sum, UInt64);
OPTIMIZE TABLE scmt_saf FINAL;
ALTER TABLE scmt_saf DETACH PARTITION tuple();
ALTER TABLE scmt_saf ATTACH PARTITION tuple();
SELECT k, s FROM scmt_saf;

DROP TABLE scmt_saf SYNC;
