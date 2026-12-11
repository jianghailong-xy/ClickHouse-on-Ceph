-- Tags: no-ordinary-database, no-fasttest
-- no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
--
-- P1.8: `SharedCatalogMergeTree` builds its working set of parts from the catalog, not from a disk (design section
-- 5.3). After `DETACH TABLE` / `ATTACH TABLE` the new table object has no parts in memory: it replays the catalog log
-- and loads every active part from its manifest, with the same names, rows, projections and data.

SET max_insert_threads = 1, optimize_on_insert = 0, insert_keeper_fault_injection_probability = 0, async_insert = 0;
-- An `INSERT SELECT` is deduplicated only when its `SELECT` is stable (`deduplicate_insert_select`), hence `ORDER BY ALL`.
SET insert_deduplicate = 1, deduplicate_insert = 'backward_compatible_choice', deduplicate_insert_select = 'enable_when_possible';

DROP TABLE IF EXISTS scmt_load;

CREATE TABLE scmt_load (k UInt64, p UInt8, v String, PROJECTION by_v (SELECT v, count() GROUP BY v))
ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
SETTINGS disk = 'local_disk_2';

INSERT INTO scmt_load SELECT number, number % 3, toString(number % 5) FROM numbers(100) ORDER BY ALL;
INSERT INTO scmt_load SELECT 1000 + number, 0, 'x' FROM numbers(10) ORDER BY ALL;
INSERT INTO scmt_load SELECT 2000 + number, 7, repeat('y', number % 3) FROM numbers(50) ORDER BY ALL;

SELECT '-- before DETACH';
SELECT name, rows, uuid != toUUIDOrZero('') FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_load' AND active ORDER BY name;
SELECT count(), sum(k), sum(length(v)) FROM scmt_load;
SELECT v, count() FROM scmt_load GROUP BY v ORDER BY v SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
CREATE TEMPORARY TABLE uuids_before AS SELECT name, uuid FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_load' AND active;

DETACH TABLE scmt_load;
ATTACH TABLE scmt_load;

SELECT '-- after ATTACH: the same parts, loaded from the catalog';
SELECT name, rows FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_load' AND active ORDER BY name;
SELECT count() FROM system.parts AS p INNER JOIN uuids_before AS b ON p.name = b.name AND p.uuid = b.uuid
WHERE p.database = currentDatabase() AND p.table = 'scmt_load' AND p.active;
SELECT count(), sum(k), sum(length(v)) FROM scmt_load;
SELECT v, count() FROM scmt_load GROUP BY v ORDER BY v SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT k, v FROM scmt_load WHERE k IN (5, 1003, 2049) ORDER BY k;
-- The totals of the loaded working set: `system.tables` and a trivial `count` answered without reading.
SELECT total_rows, total_bytes > 0, total_bytes_uncompressed > 0 FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_load';
SELECT count() FROM (EXPLAIN SELECT count() FROM scmt_load SETTINGS optimize_trivial_count_query = 1) WHERE explain LIKE '%trivial count%';
SELECT count() FROM scmt_load SETTINGS optimize_trivial_count_query = 1;

SELECT '-- inserts continue after ATTACH, and deduplication still sees the earlier blocks';
INSERT INTO scmt_load SELECT number, number % 3, toString(number % 5) FROM numbers(100) ORDER BY ALL;
INSERT INTO scmt_load VALUES (3000, 1, 'z');
SELECT count(), sum(k) FROM scmt_load;
SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_load' AND active ORDER BY name;

SELECT '-- a second DETACH / ATTACH';
DETACH TABLE scmt_load;
ATTACH TABLE scmt_load;
SELECT count(), sum(k), sum(length(v)) FROM scmt_load;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_load' AND active;

SELECT '-- an empty table';
DROP TABLE IF EXISTS scmt_load_empty;
CREATE TABLE scmt_load_empty (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2';
DETACH TABLE scmt_load_empty;
ATTACH TABLE scmt_load_empty;
SELECT count() FROM scmt_load_empty;
INSERT INTO scmt_load_empty VALUES (1);
SELECT k FROM scmt_load_empty;

DROP TABLE scmt_load;
DROP TABLE scmt_load_empty;
