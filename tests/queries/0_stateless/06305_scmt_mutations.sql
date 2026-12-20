-- Tags: no-ordinary-database, no-fasttest
-- no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
-- no-fasttest: needs Keeper and `local_disk_2`.
--
-- P2.6: mutations of `SharedCatalogMergeTree` (design section 9.1): `ALTER ... UPDATE / DELETE / MATERIALIZE` on
-- compact and wide parts, `IN PARTITION`, lightweight `DELETE`, `apply_mutations_on_fly`, `system.mutations`, and the
-- catalog invariants afterwards. The results must be what `MergeTree` gives: the same statements run on both engines.

-- One part per insert, without random Keeper faults. The mutations are synchronous unless a query says otherwise.
SET max_insert_threads = 1, optimize_on_insert = 0, async_insert = 0;
SET insert_keeper_fault_injection_probability = 0, scmt_keeper_fault_injection_probability = 0;
SET mutations_sync = 2, lightweight_deletes_sync = 2, lightweight_delete_mode = 'alter_update', alter_update_mode = 'heavy';
SET apply_mutations_on_fly = 0, optimize_throw_if_noop = 0;
-- `MATERIALIZE INDEX` below must have something to do.
SET materialize_skip_indexes_on_insert = 0;

DROP TABLE IF EXISTS scmt_mut_wide SYNC;
DROP TABLE IF EXISTS scmt_mut_compact SYNC;
DROP TABLE IF EXISTS scmt_mut_fly SYNC;
DROP TABLE IF EXISTS scmt_mut_ttl SYNC;
DROP TABLE IF EXISTS mt_mut SYNC;

CREATE TABLE scmt_mut_wide
(
    k UInt64, p UInt8, a UInt64, b String, c UInt64 DEFAULT k * 2,
    INDEX idx_a a TYPE minmax GRANULARITY 1,
    PROJECTION by_b (SELECT b, sum(a) GROUP BY b)
)
ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
SETTINGS disk = 'local_disk_2', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, lightweight_mutation_projection_mode = 'drop';

CREATE TABLE scmt_mut_compact
(
    k UInt64, p UInt8, a UInt64, b String, c UInt64 DEFAULT k * 2,
    INDEX idx_a a TYPE minmax GRANULARITY 1,
    PROJECTION by_b (SELECT b, sum(a) GROUP BY b)
)
ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
SETTINGS disk = 'local_disk_2', min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000, lightweight_mutation_projection_mode = 'rebuild';

CREATE TABLE mt_mut
(
    k UInt64, p UInt8, a UInt64, b String, c UInt64 DEFAULT k * 2,
    INDEX idx_a a TYPE minmax GRANULARITY 1,
    PROJECTION by_b (SELECT b, sum(a) GROUP BY b)
)
ENGINE = MergeTree PARTITION BY p ORDER BY k
SETTINGS lightweight_mutation_projection_mode = 'rebuild';

INSERT INTO scmt_mut_wide (k, p, a, b) SELECT number, number % 2, number, toString(number % 3) FROM numbers(20) WHERE number % 2 = 0;
INSERT INTO scmt_mut_wide (k, p, a, b) SELECT number, number % 2, number, toString(number % 3) FROM numbers(20) WHERE number % 2 = 1;
INSERT INTO scmt_mut_compact (k, p, a, b) SELECT k, p, a, b FROM scmt_mut_wide WHERE p = 0;
INSERT INTO scmt_mut_compact (k, p, a, b) SELECT k, p, a, b FROM scmt_mut_wide WHERE p = 1;
INSERT INTO mt_mut (k, p, a, b) SELECT k, p, a, b FROM scmt_mut_wide WHERE p = 0;
INSERT INTO mt_mut (k, p, a, b) SELECT k, p, a, b FROM scmt_mut_wide WHERE p = 1;

SELECT '-- part types';
SELECT table, part_type, count() FROM system.parts WHERE database = currentDatabase() AND table LIKE 'scmt_mut_%' AND active GROUP BY ALL ORDER BY ALL;

SELECT '-- UPDATE and DELETE';
ALTER TABLE scmt_mut_wide UPDATE a = a + 100 WHERE k < 10;
ALTER TABLE scmt_mut_compact UPDATE a = a + 100 WHERE k < 10;
ALTER TABLE mt_mut UPDATE a = a + 100 WHERE k < 10;
ALTER TABLE scmt_mut_wide DELETE WHERE k IN (0, 1, 2), UPDATE b = concat(b, 'x') WHERE k % 5 = 0;
ALTER TABLE scmt_mut_compact DELETE WHERE k IN (0, 1, 2), UPDATE b = concat(b, 'x') WHERE k % 5 = 0;
ALTER TABLE mt_mut DELETE WHERE k IN (0, 1, 2), UPDATE b = concat(b, 'x') WHERE k % 5 = 0;
SELECT count(), sum(k), sum(a), sum(c), groupUniqArray(b) = (SELECT groupUniqArray(b) FROM mt_mut) FROM scmt_mut_wide;
SELECT 'wide is MergeTree', (SELECT groupArray(tuple(*)) FROM (SELECT * FROM scmt_mut_wide ORDER BY k)) = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM mt_mut ORDER BY k));
SELECT 'compact is MergeTree', (SELECT groupArray(tuple(*)) FROM (SELECT * FROM scmt_mut_compact ORDER BY k)) = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM mt_mut ORDER BY k));

SELECT '-- the parts keep their block range and level, and their data version is the version of the last mutation';
SELECT table, count(), min(level), max(level),
    min(min_block_number = max_block_number),
    min(data_version) = max(data_version),
    min(data_version) = (SELECT max(toUInt64(extract(mutation_id, '[0-9]+'))) FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_mut_wide'),
    min(name LIKE '%\_0\_' || toString(data_version))
FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_mut_wide' AND active GROUP BY table;

SELECT '-- IN PARTITION changes the parts of that partition alone';
ALTER TABLE scmt_mut_wide UPDATE a = 7 IN PARTITION 1 WHERE k = 3;
ALTER TABLE scmt_mut_compact UPDATE a = 7 IN PARTITION 1 WHERE 1;
ALTER TABLE mt_mut UPDATE a = 7 IN PARTITION 1 WHERE k = 3;
SELECT partition, data_version = (SELECT max(toUInt64(extract(mutation_id, '[0-9]+'))) FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_mut_wide')
FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_mut_wide' AND active ORDER BY partition;
SELECT 'wide is MergeTree', (SELECT groupArray(tuple(*)) FROM (SELECT * FROM scmt_mut_wide ORDER BY k)) = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM mt_mut ORDER BY k));
SELECT p, sum(a = 7) = count() FROM scmt_mut_compact GROUP BY p ORDER BY p;

SELECT '-- MATERIALIZE';
-- `MATERIALIZE COLUMN` keeps the stored values of a `DEFAULT` column.
ALTER TABLE scmt_mut_wide UPDATE c = 5 WHERE k < 10;
ALTER TABLE scmt_mut_wide MATERIALIZE COLUMN c;
ALTER TABLE mt_mut UPDATE c = 5 WHERE k < 10;
ALTER TABLE mt_mut MATERIALIZE COLUMN c;
SELECT sum(c) FROM scmt_mut_wide;
SELECT 'wide is MergeTree', (SELECT groupArray(tuple(*)) FROM (SELECT * FROM scmt_mut_wide ORDER BY k)) = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM mt_mut ORDER BY k));
-- The inserts did not write the index.
SELECT table, max(secondary_indices_marks_bytes) FROM system.parts WHERE database = currentDatabase() AND table IN ('scmt_mut_wide', 'scmt_mut_compact') AND active GROUP BY table ORDER BY table;
ALTER TABLE scmt_mut_wide MATERIALIZE INDEX idx_a;
ALTER TABLE scmt_mut_compact MATERIALIZE INDEX idx_a;
SELECT table, min(secondary_indices_marks_bytes) > 0 FROM system.parts WHERE database = currentDatabase() AND table IN ('scmt_mut_wide', 'scmt_mut_compact') AND active GROUP BY table ORDER BY table;
SELECT count(), sum(k) FROM scmt_mut_wide WHERE a > 100 SETTINGS force_data_skipping_indices = 'idx_a';

SELECT '-- lightweight DELETE';
DELETE FROM scmt_mut_wide WHERE k = 5;
DELETE FROM scmt_mut_compact WHERE k = 5;
DELETE FROM scmt_mut_compact IN PARTITION 0 WHERE k < 10;
DELETE FROM mt_mut WHERE k = 5;
SELECT count(), sum(k), countIf(k = 5) FROM scmt_mut_wide;
SELECT count(), sum(k), countIf(k = 5) FROM mt_mut;
SELECT count(), sum(k) FROM scmt_mut_compact;
SELECT table, partition, rows, has_lightweight_delete FROM system.parts
WHERE database = currentDatabase() AND table IN ('scmt_mut_wide', 'scmt_mut_compact') AND active ORDER BY table, partition;
-- `lightweight_mutation_projection_mode`: the projections of the wide parts with deleted rows are dropped, those of the
-- compact parts are rebuilt. `MATERIALIZE PROJECTION` writes the dropped ones again.
SELECT table, partition, count() FROM system.projection_parts WHERE database = currentDatabase() AND table IN ('scmt_mut_wide', 'scmt_mut_compact') AND active GROUP BY ALL ORDER BY ALL;
ALTER TABLE scmt_mut_wide MATERIALIZE PROJECTION by_b;
SELECT table, partition, count() FROM system.projection_parts WHERE database = currentDatabase() AND table = 'scmt_mut_wide' AND active GROUP BY ALL ORDER BY ALL;
SELECT b, sum(a) FROM scmt_mut_wide GROUP BY b ORDER BY b SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT b, sum(a) FROM mt_mut GROUP BY b ORDER BY b SETTINGS optimize_use_projections = 0;
-- A second one adds to the mask, and a merge removes the rows.
DELETE FROM scmt_mut_wide WHERE k = 7;
SELECT count() FROM scmt_mut_wide;
OPTIMIZE TABLE scmt_mut_wide PARTITION 1 FINAL;
SELECT partition, rows, level, has_lightweight_delete FROM system.parts
WHERE database = currentDatabase() AND table = 'scmt_mut_wide' AND active ORDER BY partition;
SELECT count(), sum(k) FROM scmt_mut_wide;
-- Lightweight updates (patch parts) come with `P2.8`.
UPDATE scmt_mut_wide SET a = 1 WHERE k = 9 SETTINGS enable_lightweight_update = 1; -- { serverError NOT_IMPLEMENTED }

SELECT '-- a mutation that deletes every row of a part';
ALTER TABLE scmt_mut_compact DELETE WHERE p = 1;
SELECT p, count() FROM scmt_mut_compact GROUP BY p ORDER BY p;
INSERT INTO scmt_mut_compact (k, p, a, b) VALUES (101, 1, 1, 'new');
ALTER TABLE scmt_mut_compact UPDATE a = a + 1 WHERE p = 1;
SELECT k, p, a, b, c FROM scmt_mut_compact WHERE p = 1;

SELECT '-- the parts are the same after a restart of the table, which builds them from the catalog';
DETACH TABLE scmt_mut_wide SYNC;
ATTACH TABLE scmt_mut_wide;
SELECT count(), sum(k), sum(a), sum(c), groupUniqArray(b) = (SELECT groupUniqArray(b) FROM mt_mut WHERE k != 7) FROM scmt_mut_wide;
SELECT count() = 0 FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_mut_wide' AND NOT is_done;

SELECT '-- apply_mutations_on_fly, and the pending mutation in system.mutations';
CREATE TABLE scmt_mut_fly (k UInt64, p UInt8, a UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS disk = 'local_disk_2';
INSERT INTO scmt_mut_fly SELECT number, 0, 0 FROM numbers(10);
INSERT INTO scmt_mut_fly SELECT number, 1, 0 FROM numbers(10);
SYSTEM STOP MERGES scmt_mut_fly;
ALTER TABLE scmt_mut_fly UPDATE a = a + 1 WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE scmt_mut_fly UPDATE a = a * 10 IN PARTITION 1 WHERE 1 SETTINGS mutations_sync = 0;
DELETE FROM scmt_mut_fly WHERE k = 9 SETTINGS lightweight_deletes_sync = 0;
-- A part inserted after the mutations is newer than them.
INSERT INTO scmt_mut_fly SELECT number, 0, 1000 FROM numbers(2);
SELECT p, count(), sum(a) FROM scmt_mut_fly GROUP BY p ORDER BY p SETTINGS apply_mutations_on_fly = 0;
SELECT p, count(), sum(a) FROM scmt_mut_fly GROUP BY p ORDER BY p SETTINGS apply_mutations_on_fly = 1;
SELECT command, length(parts_to_do_names), parts_to_do, is_done, is_killed, latest_fail_reason, block_numbers.partition_id, create_time > now() - 3600
FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_mut_fly' ORDER BY toUInt64(extract(mutation_id, '[0-9]+'));
SYSTEM START MERGES scmt_mut_fly;
-- Waits for the mutations before it as well: each part takes them in the order of their versions.
ALTER TABLE scmt_mut_fly UPDATE a = a + 5 WHERE 1;
SELECT p, count(), sum(a) FROM scmt_mut_fly GROUP BY p ORDER BY p SETTINGS apply_mutations_on_fly = 0;
SELECT count(), min(is_done), max(is_killed), sum(parts_to_do) FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_mut_fly';

SELECT '-- a mutation is validated before it is committed';
ALTER TABLE scmt_mut_fly UPDATE k = 1 WHERE 1; -- { serverError CANNOT_UPDATE_COLUMN }
ALTER TABLE scmt_mut_fly UPDATE a = no_such_column WHERE 1; -- { serverError UNKNOWN_IDENTIFIER }
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_mut_fly';

SELECT '-- MATERIALIZE TTL';
CREATE TABLE scmt_mut_ttl (k UInt64, d DateTime) ENGINE = SharedCatalogMergeTree ORDER BY k TTL d + INTERVAL 1 DAY
SETTINGS disk = 'local_disk_2', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
SYSTEM STOP TTL MERGES scmt_mut_ttl;
INSERT INTO scmt_mut_ttl SELECT number, if(number < 4, toDateTime('2020-01-01 00:00:00'), toDateTime('2100-01-01 00:00:00')) FROM numbers(10);
SELECT count() FROM scmt_mut_ttl;
ALTER TABLE scmt_mut_ttl MATERIALIZE TTL;
SELECT count(), sum(k) FROM scmt_mut_ttl;

SELECT '-- part_log';
SYSTEM FLUSH LOGS part_log;
-- The scheduler may execute several mutations of a part together, but each of the four exactly once.
SELECT event_type, max(error), min(length(merged_from)), sum(length(mutation_ids)), length(groupUniqArrayArray(mutation_ids)) FROM system.part_log
WHERE database = currentDatabase() AND table = 'scmt_mut_fly' AND event_type IN ('MutatePartStart', 'MutatePart') AND partition_id = '1'
GROUP BY event_type ORDER BY event_type;

SELECT '-- catalog invariant check';
SYSTEM CHECK SCMT CATALOG scmt_mut_wide;
SYSTEM CHECK SCMT CATALOG scmt_mut_compact;
SYSTEM CHECK SCMT CATALOG scmt_mut_fly;
SYSTEM CHECK SCMT CATALOG scmt_mut_ttl;

DROP TABLE scmt_mut_wide SYNC;
DROP TABLE scmt_mut_compact SYNC;
DROP TABLE scmt_mut_fly SYNC;
DROP TABLE scmt_mut_ttl SYNC;
DROP TABLE mt_mut SYNC;
