-- Tags: no-ordinary-database, no-fasttest
-- no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
-- no-fasttest: needs Keeper and `local_disk_2`.
--
-- P1.18: In-process merges of `SharedCatalogMergeTree`: `OPTIMIZE` variants, engine merging modes, wide parts with
-- vertical merges, projections and projection rebuild on `OPTIMIZE DEDUPLICATE`, `SYSTEM STOP/START MERGES`, `DETACH`/
-- `ATTACH`, `parts_to_delay_insert` / `parts_to_throw_insert` evaluated on the catalog index (including unserved
-- buckets), unmutated merged part names without `_<mutation>` suffix, and `SYSTEM CHECK SCMT CATALOG`.

-- Pin `max_insert_threads = 1` and `optimize_on_insert = 0` so each INSERT creates one unmerged part for deterministic merge assertions.
-- Pin `async_insert = 0` until async insert deduplication (`P1.10`) lands.
SET max_insert_threads = 1, optimize_on_insert = 0, async_insert = 0;
-- Pin Keeper fault injection probabilities to 0 so deterministic merge/backpressure tests are not aborted by random faults.
SET insert_keeper_fault_injection_probability = 0, scmt_keeper_fault_injection_probability = 0;
-- Pin strict no-op behavior for `OPTIMIZE` tests rather than letting randomized settings silently ignore no-ops.
SET optimize_throw_if_noop = 1, optimize_skip_merged_partitions = 0;
-- Pin insert part-count limits to 0 on the session so randomized overrides do not throttle unrelated tables (`scmt_opt`, etc.).
SET parts_to_delay_insert = 0, parts_to_throw_insert = 0;
-- Pin `log_queries = 1` so `DelayedInserts` assertions find the inserts in `system.query_log` under randomized settings.
SET log_queries = 1;

DROP TABLE IF EXISTS scmt_opt SYNC;
DROP TABLE IF EXISTS scmt_repl SYNC;
DROP TABLE IF EXISTS scmt_repl_no_cleanup SYNC;
DROP TABLE IF EXISTS scmt_sum SYNC;
DROP TABLE IF EXISTS scmt_agg SYNC;
DROP TABLE IF EXISTS scmt_col SYNC;
DROP TABLE IF EXISTS scmt_wide SYNC;
DROP TABLE IF EXISTS scmt_proj SYNC;
DROP TABLE IF EXISTS scmt_bp SYNC;
DROP TABLE IF EXISTS scmt_unserved_bp SYNC;

SELECT '-- OPTIMIZE variants and unmutated merged part naming';
CREATE TABLE scmt_opt (k UInt64, p UInt8, v String)
ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
SETTINGS disk = 'local_disk_2', min_age_to_force_merge_seconds = 0;

INSERT INTO scmt_opt VALUES (100, 10, 'single');
OPTIMIZE TABLE scmt_opt PARTITION 10; -- { serverError CANNOT_ASSIGN_OPTIMIZE }
OPTIMIZE TABLE scmt_opt PARTITION 10 FINAL;
SELECT count(), max(level) > 0, min(countSubstrings(name, '_')) = 3, max(countSubstrings(name, '_')) = 3
FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_opt' AND partition = '10' AND active;
-- `optimize_skip_merged_partitions = 1` treats an already-merged (`level > 0`) single-part partition as a valid no-op.
OPTIMIZE TABLE scmt_opt PARTITION 10 FINAL SETTINGS optimize_skip_merged_partitions = 1, optimize_throw_if_noop = 1;

SYSTEM STOP MERGES scmt_opt;
INSERT INTO scmt_opt VALUES (1, 1, 'a');
INSERT INTO scmt_opt VALUES (2, 1, 'b');
INSERT INTO scmt_opt VALUES (3, 1, 'c');
INSERT INTO scmt_opt VALUES (10, 2, 'd');
INSERT INTO scmt_opt VALUES (11, 2, 'e');
INSERT INTO scmt_opt VALUES (20, 3, 'dup');
INSERT INTO scmt_opt VALUES (20, 3, 'dup');
INSERT INTO scmt_opt VALUES (21, 3, 'uniq');
INSERT INTO scmt_opt VALUES (30, 4, 'x');
INSERT INTO scmt_opt VALUES (30, 4, 'y');

-- `SYSTEM STOP MERGES` stops `OPTIMIZE` with `ABORTED`.
INSERT INTO scmt_opt VALUES (40, 5, 's1');
INSERT INTO scmt_opt VALUES (41, 5, 's2');
OPTIMIZE TABLE scmt_opt PARTITION 5 FINAL; -- { serverError ABORTED }
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_opt' AND partition = '5' AND active;

SYSTEM START MERGES scmt_opt;
OPTIMIZE TABLE scmt_opt PARTITION 1 FINAL;
SELECT count(), max(level) > 0, min(countSubstrings(name, '_')) = 3, max(countSubstrings(name, '_')) = 3 FROM system.parts
WHERE database = currentDatabase() AND table = 'scmt_opt' AND partition = '1' AND active;
SELECT count(), sum(k) FROM scmt_opt WHERE p = 1;

OPTIMIZE TABLE scmt_opt PARTITION 3 FINAL DEDUPLICATE;
SELECT count(), sum(k) FROM scmt_opt WHERE p = 3;

OPTIMIZE TABLE scmt_opt PARTITION 4 FINAL DEDUPLICATE BY k, p;
SELECT count(), sum(k) FROM scmt_opt WHERE p = 4;

OPTIMIZE TABLE scmt_opt FINAL;
SELECT count(), min(level) > 0, min(countSubstrings(name, '_')) = 3, max(countSubstrings(name, '_')) = 3
FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_opt' AND active;
SELECT count(), sum(k) FROM scmt_opt;

-- Only ReplacingMergeTree with `allow_experimental_replacing_merge_with_cleanup = 1` accepts `CLEANUP`.
OPTIMIZE TABLE scmt_opt FINAL CLEANUP; -- { serverError CANNOT_ASSIGN_OPTIMIZE }

SELECT '-- Engine merging modes (Replacing + CLEANUP, Summing, Aggregating, Collapsing)';
CREATE TABLE scmt_repl_no_cleanup (k UInt64, v UInt64, del UInt8)
ENGINE = SharedCatalogReplacingMergeTree(v, del) ORDER BY k
SETTINGS disk = 'local_disk_2', allow_experimental_replacing_merge_with_cleanup = 0, min_age_to_force_merge_seconds = 0;
INSERT INTO scmt_repl_no_cleanup VALUES (1, 1, 0);
OPTIMIZE TABLE scmt_repl_no_cleanup FINAL CLEANUP; -- { serverError SUPPORT_IS_DISABLED }

CREATE TABLE scmt_repl (k UInt64, v UInt64, del UInt8)
ENGINE = SharedCatalogReplacingMergeTree(v, del) ORDER BY k
SETTINGS disk = 'local_disk_2', allow_experimental_replacing_merge_with_cleanup = 1, min_age_to_force_merge_seconds = 0;
SYSTEM STOP MERGES scmt_repl;
INSERT INTO scmt_repl VALUES (1, 1, 0), (2, 1, 0);
INSERT INTO scmt_repl VALUES (1, 2, 0), (2, 2, 1);
SYSTEM START MERGES scmt_repl;
OPTIMIZE TABLE scmt_repl FINAL;
SELECT count(), sum(k), min(v) FROM scmt_repl;
OPTIMIZE TABLE scmt_repl FINAL CLEANUP;
SELECT count(), max(level) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_repl' AND active;
SELECT k, v, del FROM scmt_repl ORDER BY k;

CREATE TABLE scmt_sum (k UInt64, val UInt64)
ENGINE = SharedCatalogSummingMergeTree ORDER BY k SETTINGS disk = 'local_disk_2';
SYSTEM STOP MERGES scmt_sum;
INSERT INTO scmt_sum VALUES (1, 10), (2, 5);
INSERT INTO scmt_sum VALUES (1, 25);
SYSTEM START MERGES scmt_sum;
OPTIMIZE TABLE scmt_sum FINAL;
SELECT count(), max(level) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_sum' AND active;
SELECT k, val FROM scmt_sum ORDER BY k;

CREATE TABLE scmt_agg (k UInt64, u AggregateFunction(uniqExact, UInt64))
ENGINE = SharedCatalogAggregatingMergeTree ORDER BY k SETTINGS disk = 'local_disk_2';
SYSTEM STOP MERGES scmt_agg;
INSERT INTO scmt_agg SELECT 1, uniqExactState(number) FROM numbers(5);
INSERT INTO scmt_agg SELECT 1, uniqExactState(number + 3) FROM numbers(5);
SYSTEM START MERGES scmt_agg;
OPTIMIZE TABLE scmt_agg FINAL;
SELECT count(), max(level) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_agg' AND active;
SELECT k, uniqExactMerge(u) FROM scmt_agg GROUP BY k ORDER BY k;

CREATE TABLE scmt_col (k UInt64, sign Int8)
ENGINE = SharedCatalogCollapsingMergeTree(sign) ORDER BY k SETTINGS disk = 'local_disk_2';
SYSTEM STOP MERGES scmt_col;
INSERT INTO scmt_col VALUES (1, 1), (2, 1);
INSERT INTO scmt_col VALUES (1, -1);
SYSTEM START MERGES scmt_col;
OPTIMIZE TABLE scmt_col FINAL;
SELECT count(), max(level) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_col' AND active;
SELECT k, sign FROM scmt_col ORDER BY k;

SELECT '-- Wide parts and vertical merge';
CREATE TABLE scmt_wide (k UInt64, a String, b UInt64, c String)
ENGINE = SharedCatalogMergeTree ORDER BY k
SETTINGS disk = 'local_disk_2',
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    enable_vertical_merge_algorithm = 1,
    vertical_merge_algorithm_min_bytes_to_activate = 0,
    vertical_merge_algorithm_min_rows_to_activate = 1,
    vertical_merge_algorithm_min_columns_to_activate = 1;
SYSTEM STOP MERGES scmt_wide;
INSERT INTO scmt_wide SELECT number, concat('a', toString(number)), number * 2, concat('c', toString(number)) FROM numbers(10);
INSERT INTO scmt_wide SELECT 10 + number, concat('a', toString(10 + number)), (10 + number) * 2, concat('c', toString(10 + number)) FROM numbers(10);
SYSTEM START MERGES scmt_wide;
OPTIMIZE TABLE scmt_wide FINAL;
SELECT part_type, level > 0, rows FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_wide' AND active;
SELECT count(), sum(k), sum(b), min(a), max(c) FROM scmt_wide;
SYSTEM FLUSH LOGS part_log;
SELECT merge_algorithm FROM system.part_log
WHERE database = currentDatabase() AND table = 'scmt_wide' AND event_type = 'MergeParts'
ORDER BY event_time_microseconds DESC LIMIT 1;

SELECT '-- Projections: normal merge, rebuild on DEDUPLICATE, and DETACH/ATTACH';
CREATE TABLE scmt_proj (k UInt64, v String, val UInt64, PROJECTION by_v (SELECT v, sum(val) GROUP BY v))
ENGINE = SharedCatalogMergeTree ORDER BY k
SETTINGS disk = 'local_disk_2', deduplicate_merge_projection_mode = 'rebuild';
SYSTEM STOP MERGES scmt_proj;
INSERT INTO scmt_proj VALUES (1, 'x', 10);
INSERT INTO scmt_proj VALUES (1, 'x', 10), (2, 'y', 20);
SYSTEM START MERGES scmt_proj;
OPTIMIZE TABLE scmt_proj FINAL;
SELECT v, sum(val) FROM scmt_proj GROUP BY v ORDER BY v SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
OPTIMIZE TABLE scmt_proj FINAL DEDUPLICATE;
SELECT v, sum(val) FROM scmt_proj GROUP BY v ORDER BY v SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
DETACH TABLE scmt_proj SYNC;
ATTACH TABLE scmt_proj;
SELECT count(), max(level) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_proj' AND active;
SELECT count(), sum(val) FROM scmt_proj;
SELECT v, sum(val) FROM scmt_proj GROUP BY v ORDER BY v SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SELECT '-- parts_to_delay_insert and parts_to_throw_insert on catalog index';
CREATE TABLE scmt_bp (k UInt64)
ENGINE = SharedCatalogMergeTree ORDER BY k
SETTINGS disk = 'local_disk_2', parts_to_delay_insert = 1, parts_to_throw_insert = 3, max_delay_to_insert = 1, min_delay_to_insert_ms = 50;
SYSTEM STOP MERGES scmt_bp;
INSERT /* scmt_bp_no_delay */ INTO scmt_bp VALUES (1);
INSERT /* scmt_bp_delay */ INTO scmt_bp VALUES (2);
INSERT INTO scmt_bp VALUES (3);
INSERT INTO scmt_bp VALUES (4); -- { serverError TOO_MANY_PARTS }
SYSTEM START MERGES scmt_bp;
OPTIMIZE TABLE scmt_bp FINAL;
INSERT INTO scmt_bp VALUES (4);
SELECT count(), sum(k) FROM scmt_bp;
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['DelayedInserts'] = 0 FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query_kind = 'Insert' AND query LIKE '%scmt_bp_no_delay%'
ORDER BY event_time_microseconds DESC LIMIT 1;
SELECT ProfileEvents['DelayedInserts'] > 0 FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query_kind = 'Insert' AND query LIKE '%scmt_bp_delay%'
ORDER BY event_time_microseconds DESC LIMIT 1;

SELECT '-- parts_to_throw_insert enforced from catalog index even for unserved buckets, and OPTIMIZE merges cold';
CREATE TABLE scmt_unserved_bp (k UInt64)
ENGINE = SharedCatalogMergeTree ORDER BY k
SETTINGS disk = 'local_disk_2', bucket_count = 2, parts_to_delay_insert = 2, parts_to_throw_insert = 2, max_delay_to_insert = 1, min_delay_to_insert_ms = 50;
SYSTEM STOP MERGES scmt_unserved_bp;
INSERT INTO scmt_unserved_bp VALUES (1);
INSERT INTO scmt_unserved_bp VALUES (2);
INSERT INTO system.zookeeper (name, path, value)
SELECT 'bucket_map', concat('/clickhouse/scmt/tables/', toString(uuid)),
    concat(char(1), 'M', char(2), repeat(char(0), 16), char(2), char(3), 'all', char(0), char(6), 'remote', char(1), char(10), 'p45-remote',
        char(2), char(1), char(0))
FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_unserved_bp';
DETACH TABLE scmt_unserved_bp SYNC;
ATTACH TABLE scmt_unserved_bp;
SYSTEM STOP MERGES scmt_unserved_bp;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_unserved_bp' AND active;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_unserved_bp' AND active SETTINGS scmt_system_parts_all_buckets = 1;
INSERT INTO scmt_unserved_bp VALUES (3); -- { serverError TOO_MANY_PARTS }
SYSTEM START MERGES scmt_unserved_bp;
OPTIMIZE TABLE scmt_unserved_bp FINAL;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_unserved_bp' AND active;
SELECT count(), max(level) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_unserved_bp' AND active SETTINGS scmt_system_parts_all_buckets = 1;
INSERT INTO scmt_unserved_bp VALUES (3);
SELECT count(), sum(k) FROM scmt_unserved_bp;

SELECT '-- catalog invariant check';
SYSTEM CHECK SCMT CATALOG scmt_opt;
SYSTEM CHECK SCMT CATALOG scmt_repl;
SYSTEM CHECK SCMT CATALOG scmt_sum;
SYSTEM CHECK SCMT CATALOG scmt_agg;
SYSTEM CHECK SCMT CATALOG scmt_col;
SYSTEM CHECK SCMT CATALOG scmt_wide;
SYSTEM CHECK SCMT CATALOG scmt_proj;
SYSTEM CHECK SCMT CATALOG scmt_bp;
SYSTEM CHECK SCMT CATALOG scmt_unserved_bp;

DROP TABLE scmt_opt SYNC;
DROP TABLE scmt_repl SYNC;
DROP TABLE scmt_repl_no_cleanup SYNC;
DROP TABLE scmt_sum SYNC;
DROP TABLE scmt_agg SYNC;
DROP TABLE scmt_col SYNC;
DROP TABLE scmt_wide SYNC;
DROP TABLE scmt_proj SYNC;
DROP TABLE scmt_bp SYNC;
DROP TABLE scmt_unserved_bp SYNC;
