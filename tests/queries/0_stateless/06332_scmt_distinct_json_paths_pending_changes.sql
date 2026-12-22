-- Tags: no-ordinary-database, no-fasttest
-- no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
-- no-fasttest: needs Keeper and `local_disk_2`.
--
-- `distinctJSONPaths` over a whole table is read from the paths stored in the parts. That is wrong while a lightweight update or an
-- `ALTER` is not applied to the parts yet: the optimization must see them for the snapshot of `SharedCatalogMergeTree` too.

SET async_insert = 0, enable_lightweight_update = 1, alter_sync = 0, mutations_sync = 0;
SET enable_analyzer = 1;

DROP TABLE IF EXISTS scmt_paths_patch SYNC;
DROP TABLE IF EXISTS scmt_paths_alter SYNC;

SELECT 'a lightweight update';
CREATE TABLE scmt_paths_patch (key UInt64, j JSON) ENGINE = SharedCatalogMergeTree ORDER BY key
SETTINGS disk = 'local_disk_2', enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO scmt_paths_patch VALUES (1, '{"a":1}'), (2, '{"b":2}'), (3, '{"c":3}');
SELECT distinctJSONPaths(j) FROM scmt_paths_patch SETTINGS optimize_functions_to_subcolumns = 1;
SYSTEM STOP MERGES scmt_paths_patch;
UPDATE scmt_paths_patch SET j = '{"z":1}' WHERE key = 2;
SELECT distinctJSONPaths(j) FROM scmt_paths_patch SETTINGS optimize_functions_to_subcolumns = 1, apply_patch_parts = 1;
SELECT distinctJSONPaths(j) FROM scmt_paths_patch SETTINGS optimize_functions_to_subcolumns = 0, apply_patch_parts = 1;

SELECT 'a pending ALTER: the typed path is a path of every row';
CREATE TABLE scmt_paths_alter (key UInt64, j JSON) ENGINE = SharedCatalogMergeTree ORDER BY key SETTINGS disk = 'local_disk_2';
INSERT INTO scmt_paths_alter VALUES (1, '{"x":1}'), (2, '{"b":2}'), (3, '{"c":3}');
SYSTEM STOP MERGES scmt_paths_alter;
ALTER TABLE scmt_paths_alter MODIFY COLUMN j JSON(a UInt32);
SELECT distinctJSONPaths(j) FROM scmt_paths_alter SETTINGS optimize_functions_to_subcolumns = 1;
SELECT distinctJSONPaths(j) FROM scmt_paths_alter SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE scmt_paths_patch SYNC;
DROP TABLE scmt_paths_alter SYNC;
