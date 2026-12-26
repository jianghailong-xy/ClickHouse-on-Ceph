-- Tags: no-ordinary-database, no-fasttest
-- no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
-- no-fasttest: needs Keeper and `local_disk_2`.
--
-- P5.1: projections of `SharedCatalogMergeTree` (design section 5.3): the files of the projections are in the manifest of the
-- part, merges merge or rebuild them, and mutations reuse, rebuild, add and remove them. `mt_proj` gets the same statements:
-- its projections must have the same rows. Every check of a projection reads it, not the part.

-- One part per insert, without random Keeper faults, and synchronous mutations.
SET max_insert_threads = 1, optimize_on_insert = 0, async_insert = 0;
SET insert_keeper_fault_injection_probability = 0, scmt_keeper_fault_injection_probability = 0;
SET mutations_sync = 2, alter_sync = 2, lightweight_deletes_sync = 2, lightweight_delete_mode = 'alter_update', alter_update_mode = 'heavy';
SET apply_mutations_on_fly = 0, apply_patch_parts = 1, enable_lightweight_update = 1;
SET optimize_throw_if_noop = 1, optimize_skip_merged_partitions = 0;
SET optimize_use_projections = 1, enable_parallel_replicas = 0;
-- The checks compare whole results.
SET max_rows_to_group_by = 0, max_bytes_before_external_group_by = 0;

DROP TABLE IF EXISTS scmt_proj SYNC;
DROP TABLE IF EXISTS mt_proj SYNC;
DROP TABLE IF EXISTS scmt_proj_modes SYNC;
DROP TABLE IF EXISTS scmt_proj_replacing SYNC;
DROP TABLE IF EXISTS scmt_proj_blocks SYNC;
DROP TABLE IF EXISTS scmt_proj_copy SYNC;

-- Partition 0 has wide parts and partition 1 compact ones. The merges run only when they are requested.
CREATE TABLE scmt_proj
(
    k UInt64, p UInt8, a UInt64, b String, unused UInt64 DEFAULT k,
    PROJECTION agg (SELECT b, sum(a), count() GROUP BY b),
    PROJECTION by_a (SELECT a, b, k ORDER BY a, k)
)
ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 500, lightweight_mutation_projection_mode = 'rebuild',
    enable_block_number_column = 1, enable_block_offset_column = 1;

CREATE TABLE mt_proj
(
    k UInt64, p UInt8, a UInt64, b String, unused UInt64 DEFAULT k,
    PROJECTION agg (SELECT b, sum(a), count() GROUP BY b),
    PROJECTION by_a (SELECT a, b, k ORDER BY a, k)
)
ENGINE = MergeTree PARTITION BY p ORDER BY k
SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 500, lightweight_mutation_projection_mode = 'rebuild',
    enable_block_number_column = 1, enable_block_offset_column = 1;

-- The rows of each projection, by partition, and which parts have it.
CREATE VIEW projections_equal AS
SELECT
    (SELECT groupArray(t) FROM (SELECT (_partition_id, b, sumMerge(`sum(a)`), countMerge(`count()`)) AS t FROM mergeTreeProjection(currentDatabase(), 'scmt_proj', 'agg') GROUP BY _partition_id, b ORDER BY t))
  = (SELECT groupArray(t) FROM (SELECT (_partition_id, b, sumMerge(`sum(a)`), countMerge(`count()`)) AS t FROM mergeTreeProjection(currentDatabase(), 'mt_proj', 'agg') GROUP BY _partition_id, b ORDER BY t)) AS agg,
    (SELECT groupArray(t) FROM (SELECT (_partition_id, a, b, k) AS t FROM mergeTreeProjection(currentDatabase(), 'scmt_proj', 'by_a') ORDER BY t))
  = (SELECT groupArray(t) FROM (SELECT (_partition_id, a, b, k) AS t FROM mergeTreeProjection(currentDatabase(), 'mt_proj', 'by_a') ORDER BY t)) AS by_a,
    (SELECT groupArray(tuple(k, p, a, b, unused)) FROM (SELECT * FROM scmt_proj ORDER BY k SETTINGS optimize_use_projections = 0))
  = (SELECT groupArray(tuple(k, p, a, b, unused)) FROM (SELECT * FROM mt_proj ORDER BY k SETTINGS optimize_use_projections = 0)) AS rows;
CREATE VIEW projection_parts AS
SELECT table, partition, name, part_type, count() AS parts, sum(rows) AS rows
FROM system.projection_parts WHERE database = currentDatabase() AND table IN ('scmt_proj', 'mt_proj') AND active GROUP BY ALL;

SELECT '-- inserts';
INSERT INTO scmt_proj (k, p, a, b) SELECT number, 0, number % 100, toString(number % 7) FROM numbers(1000);
INSERT INTO scmt_proj (k, p, a, b) SELECT 1000 + number, 0, number % 50, toString(number % 5) FROM numbers(1000);
INSERT INTO scmt_proj (k, p, a, b) SELECT 5000 + number, 1, number, toString(number % 3) FROM numbers(100);
INSERT INTO scmt_proj (k, p, a, b) SELECT 5100 + number, 1, number, toString(number % 4) FROM numbers(100);
INSERT INTO mt_proj (k, p, a, b) SELECT number, 0, number % 100, toString(number % 7) FROM numbers(1000);
INSERT INTO mt_proj (k, p, a, b) SELECT 1000 + number, 0, number % 50, toString(number % 5) FROM numbers(1000);
INSERT INTO mt_proj (k, p, a, b) SELECT 5000 + number, 1, number, toString(number % 3) FROM numbers(100);
INSERT INTO mt_proj (k, p, a, b) SELECT 5100 + number, 1, number, toString(number % 4) FROM numbers(100);
SELECT * FROM projections_equal;
SELECT partition, name, part_type, parts, rows FROM projection_parts WHERE table = 'scmt_proj' ORDER BY ALL;
SELECT b, sum(a), count() FROM scmt_proj GROUP BY b ORDER BY b SETTINGS force_optimize_projection = 1, force_optimize_projection_name = 'agg';
SELECT count(), sum(k) FROM scmt_proj WHERE a = 7 SETTINGS force_optimize_projection = 1, force_optimize_projection_name = 'by_a';
SELECT DISTINCT name, disk_name, bytes_on_disk > 0 FROM system.projection_parts WHERE database = currentDatabase() AND table = 'scmt_proj' AND active ORDER BY name;
SELECT DISTINCT _disk_name FROM scmt_proj;

SELECT '-- merges merge the projections of the sources';
OPTIMIZE TABLE scmt_proj FINAL;
OPTIMIZE TABLE mt_proj FINAL;
SELECT * FROM projections_equal;
SELECT partition, name, part_type, parts, rows FROM projection_parts WHERE table = 'scmt_proj' ORDER BY ALL;
CHECK TABLE scmt_proj SETTINGS check_query_single_value_result = 1;

SELECT '-- the projections are read from the manifests again';
DETACH TABLE scmt_proj SYNC;
ATTACH TABLE scmt_proj;
SELECT * FROM projections_equal;
SELECT partition, name, parts, rows FROM projection_parts WHERE table = 'scmt_proj' ORDER BY ALL;

SELECT '-- a mutation of a column that is in no projection, and one of a column that is in both';
ALTER TABLE scmt_proj UPDATE unused = 0 WHERE k % 2 = 0;
ALTER TABLE mt_proj UPDATE unused = 0 WHERE k % 2 = 0;
SELECT * FROM projections_equal;
ALTER TABLE scmt_proj UPDATE a = a + 1000 WHERE k % 3 = 0;
ALTER TABLE mt_proj UPDATE a = a + 1000 WHERE k % 3 = 0;
SELECT * FROM projections_equal;
SELECT b, sum(a), count() FROM scmt_proj GROUP BY b ORDER BY b SETTINGS force_optimize_projection = 1, force_optimize_projection_name = 'agg';
-- The wide part rebuilds its projections only for the second mutation. A compact part is always written as a whole.
SYSTEM FLUSH LOGS part_log;
SELECT partition_id, ProfileEvents['MutateTaskProjectionsCalculationMicroseconds'] > 0 AS rebuilt
FROM system.part_log WHERE event_date >= yesterday() AND database = currentDatabase() AND table = 'scmt_proj' AND event_type = 'MutatePart' AND partition_id = '0'
ORDER BY event_time_microseconds;

SELECT '-- DELETE, and a DELETE of every row of a projection group';
ALTER TABLE scmt_proj DELETE WHERE k % 10 = 1;
ALTER TABLE mt_proj DELETE WHERE k % 10 = 1;
ALTER TABLE scmt_proj DELETE WHERE b = '3';
ALTER TABLE mt_proj DELETE WHERE b = '3';
SELECT * FROM projections_equal;
SELECT partition, name, parts, rows FROM projection_parts WHERE table = 'scmt_proj' ORDER BY ALL;

SELECT '-- lightweight DELETE with lightweight_mutation_projection_mode = rebuild';
DELETE FROM scmt_proj WHERE k % 10 = 2;
DELETE FROM mt_proj WHERE k % 10 = 2;
SELECT * FROM projections_equal;
SELECT table, sum(has_lightweight_delete) FROM system.parts WHERE database = currentDatabase() AND table IN ('scmt_proj', 'mt_proj') AND active GROUP BY table ORDER BY table;

SELECT '-- CLEAR, MATERIALIZE, ADD and DROP PROJECTION';
ALTER TABLE scmt_proj CLEAR PROJECTION agg IN PARTITION 0;
ALTER TABLE mt_proj CLEAR PROJECTION agg IN PARTITION 0;
SELECT partition, name, parts, rows FROM projection_parts WHERE table = 'scmt_proj' ORDER BY ALL;
SELECT * FROM projections_equal;
ALTER TABLE scmt_proj MATERIALIZE PROJECTION agg;
ALTER TABLE mt_proj MATERIALIZE PROJECTION agg;
SELECT partition, name, parts, rows FROM projection_parts WHERE table = 'scmt_proj' ORDER BY ALL;
SELECT * FROM projections_equal;
ALTER TABLE scmt_proj ADD PROJECTION by_unused (SELECT unused, sum(k) GROUP BY unused);
SELECT count() FROM projection_parts WHERE table = 'scmt_proj' AND name = 'by_unused';
-- An old part and a new one have different projections, so they are not merged until both have the same.
INSERT INTO scmt_proj (k, p, a, b) SELECT 9000 + number, 1, number, 'new' FROM numbers(10);
INSERT INTO mt_proj (k, p, a, b) SELECT 9000 + number, 1, number, 'new' FROM numbers(10);
OPTIMIZE TABLE scmt_proj PARTITION 1 FINAL; -- { serverError CANNOT_ASSIGN_OPTIMIZE }
SELECT unused, sum(k) FROM scmt_proj GROUP BY unused HAVING unused < 5 ORDER BY unused;
ALTER TABLE scmt_proj MATERIALIZE PROJECTION by_unused;
SELECT partition, parts, rows FROM projection_parts WHERE table = 'scmt_proj' AND name = 'by_unused' ORDER BY ALL;
SELECT unused, sum(k) FROM scmt_proj GROUP BY unused HAVING unused < 5 ORDER BY unused SETTINGS force_optimize_projection = 1, force_optimize_projection_name = 'by_unused';
OPTIMIZE TABLE scmt_proj PARTITION 1 FINAL;
OPTIMIZE TABLE mt_proj PARTITION 1 FINAL;
SELECT * FROM projections_equal;
ALTER TABLE scmt_proj DROP COLUMN unused; -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE scmt_proj DROP PROJECTION by_unused;
SELECT count() FROM projection_parts WHERE table = 'scmt_proj' AND name = 'by_unused';
SELECT partition, name, parts, rows FROM projection_parts WHERE table = 'scmt_proj' ORDER BY ALL;
SELECT * FROM projections_equal;
SYSTEM CHECK SCMT CATALOG scmt_proj;
CHECK TABLE scmt_proj SETTINGS check_query_single_value_result = 1;

SELECT '-- lightweight updates: a query does not read a projection that a patch part changes, a merge brings it up to date';
UPDATE scmt_proj SET a = 1, b = 'patched' WHERE k < 100;
UPDATE mt_proj SET a = 1, b = 'patched' WHERE k < 100;
SELECT count(), sum(a), sum(k) FROM scmt_proj WHERE b = 'patched';
SELECT b, sum(a), count() FROM scmt_proj WHERE b = 'patched' GROUP BY b;
OPTIMIZE TABLE scmt_proj PARTITION 0 FINAL;
OPTIMIZE TABLE mt_proj PARTITION 0 FINAL;
SELECT * FROM projections_equal;
-- Reads the projection itself: the applied patch part is dropped in the background, and until then no query reads a projection.
SELECT b, sumMerge(`sum(a)`), countMerge(`count()`) FROM mergeTreeProjection(currentDatabase(), 'scmt_proj', 'agg') WHERE b = 'patched' GROUP BY b;

SELECT '-- lightweight_mutation_projection_mode: throw and drop';
CREATE TABLE scmt_proj_modes (k UInt64, v UInt64, PROJECTION pr (SELECT v, count() GROUP BY v))
ENGINE = SharedCatalogMergeTree ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1, lightweight_mutation_projection_mode = 'throw',
    -- `MATERIALIZE PROJECTION` skips a compact part that has a lightweight delete, on `MergeTree` as well.
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO scmt_proj_modes SELECT number, number % 3 FROM numbers(100);
DELETE FROM scmt_proj_modes WHERE k = 0; -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE scmt_proj_modes MODIFY SETTING lightweight_mutation_projection_mode = 'drop';
DELETE FROM scmt_proj_modes WHERE k = 0;
SELECT count() FROM system.projection_parts WHERE database = currentDatabase() AND table = 'scmt_proj_modes' AND active;
SELECT v, count() FROM scmt_proj_modes GROUP BY v ORDER BY v;
ALTER TABLE scmt_proj_modes MATERIALIZE PROJECTION pr;
SELECT v, count() FROM scmt_proj_modes GROUP BY v ORDER BY v SETTINGS force_optimize_projection = 1;

SELECT '-- a merge that removes rows: throw, drop and rebuild';
CREATE TABLE scmt_proj_replacing (k UInt64, v UInt64, PROJECTION pr (SELECT v, count() GROUP BY v))
ENGINE = SharedCatalogReplacingMergeTree(v) ORDER BY k SETTINGS disk = 'local_disk_2', deduplicate_merge_projection_mode = 'throw'; -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE scmt_proj_replacing (k UInt64, v UInt64, PROJECTION pr (SELECT v, count() GROUP BY v))
ENGINE = SharedCatalogReplacingMergeTree(v) ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1, deduplicate_merge_projection_mode = 'drop';
INSERT INTO scmt_proj_replacing SELECT number, 1 FROM numbers(100);
INSERT INTO scmt_proj_replacing SELECT number, 2 FROM numbers(50);
OPTIMIZE TABLE scmt_proj_replacing FINAL;
SELECT count() FROM system.projection_parts WHERE database = currentDatabase() AND table = 'scmt_proj_replacing' AND active;
SELECT v, count() FROM scmt_proj_replacing GROUP BY v ORDER BY v;
ALTER TABLE scmt_proj_replacing MODIFY SETTING deduplicate_merge_projection_mode = 'rebuild';
ALTER TABLE scmt_proj_replacing MATERIALIZE PROJECTION pr;
INSERT INTO scmt_proj_replacing SELECT number, 3 FROM numbers(20);
OPTIMIZE TABLE scmt_proj_replacing FINAL;
SELECT v, count() FROM scmt_proj_replacing GROUP BY v ORDER BY v SETTINGS force_optimize_projection = 1;

SELECT '-- a projection that is rebuilt from several blocks: the blocks are merged, and only the result is in the part';
-- A merge and a mutation calculate a projection for each million rows (`min_insert_block_size_rows` of the background context).
CREATE TABLE scmt_proj_blocks (k UInt64, v UInt64, PROJECTION agg (SELECT v, count(), sum(k) GROUP BY v), PROJECTION by_v (SELECT v ORDER BY v))
ENGINE = SharedCatalogMergeTree ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1, deduplicate_merge_projection_mode = 'rebuild';
INSERT INTO scmt_proj_blocks SELECT number, number % 10 FROM numbers(1200000) SETTINGS max_insert_block_size = 3000000, min_insert_block_size_rows = 3000000, min_insert_block_size_bytes = 0, max_block_size = 65536;
ALTER TABLE scmt_proj_blocks UPDATE v = v + 1 WHERE 1;
SELECT name, rows FROM system.projection_parts WHERE database = currentDatabase() AND table = 'scmt_proj_blocks' AND active ORDER BY name;
SELECT v, count(), sum(k) FROM scmt_proj_blocks GROUP BY v ORDER BY v SETTINGS force_optimize_projection = 1, force_optimize_projection_name = 'agg';
OPTIMIZE TABLE scmt_proj_blocks FINAL DEDUPLICATE;
SELECT name, rows FROM system.projection_parts WHERE database = currentDatabase() AND table = 'scmt_proj_blocks' AND active ORDER BY name;
SELECT v, count(), sum(k) FROM scmt_proj_blocks GROUP BY v ORDER BY v SETTINGS force_optimize_projection = 1, force_optimize_projection_name = 'agg';
SELECT count(), sum(v) FROM mergeTreeProjection(currentDatabase(), 'scmt_proj_blocks', 'by_v');

SELECT '-- ATTACH PARTITION FROM, DETACH and ATTACH PARTITION';
CREATE TABLE scmt_proj_copy AS scmt_proj;
ALTER TABLE scmt_proj_copy ATTACH PARTITION 0 FROM scmt_proj;
SELECT (SELECT groupArray(t) FROM (SELECT (a, b, k) AS t FROM mergeTreeProjection(currentDatabase(), 'scmt_proj_copy', 'by_a') ORDER BY t))
     = (SELECT groupArray(t) FROM (SELECT (a, b, k) AS t FROM mergeTreeProjection(currentDatabase(), 'mt_proj', 'by_a') WHERE _partition_id = '0' ORDER BY t));
-- The copy refers to the objects of the source until a mutation writes the projections again.
ALTER TABLE scmt_proj_copy UPDATE a = 0 WHERE 1;
SELECT a, count() FROM scmt_proj_copy GROUP BY a;
SELECT a, count() FROM mergeTreeProjection(currentDatabase(), 'scmt_proj_copy', 'by_a') GROUP BY a;
ALTER TABLE scmt_proj DETACH PARTITION 1;
SELECT DISTINCT partition FROM projection_parts WHERE table = 'scmt_proj' ORDER BY ALL;
ALTER TABLE scmt_proj ATTACH PARTITION 1;
SELECT * FROM projections_equal;
SYSTEM CHECK SCMT CATALOG scmt_proj;
SYSTEM CHECK SCMT CATALOG scmt_proj_copy;
SYSTEM CHECK SCMT CATALOG scmt_proj_blocks;

DROP VIEW projections_equal;
DROP VIEW projection_parts;
DROP TABLE scmt_proj_copy SYNC;
DROP TABLE scmt_proj_blocks SYNC;
DROP TABLE scmt_proj_replacing SYNC;
DROP TABLE scmt_proj_modes SYNC;
DROP TABLE scmt_proj SYNC;
DROP TABLE mt_proj SYNC;
