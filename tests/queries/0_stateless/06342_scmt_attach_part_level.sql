-- Tags: no-ordinary-database, no-fasttest
-- no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
--
-- P5.3: `FINAL` treats a part with a non-zero level as already collapsed. The sorting key of the table may have changed while a part
-- was detached, so an attached part gets level 0 unless merges only order the rows (`MergeTree`). Protocol section 5.1.

SET max_insert_threads = 1, optimize_on_insert = 0, async_insert = 0, insert_keeper_fault_injection_probability = 0;
SET scmt_keeper_fault_injection_probability = 0;

DROP TABLE IF EXISTS scmt_level_replacing;
DROP TABLE IF EXISTS scmt_level_ordinary;

CREATE TABLE scmt_level_replacing (k UInt64, v UInt64) ENGINE = SharedCatalogReplacingMergeTree(v) ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1;
CREATE TABLE scmt_level_ordinary (k UInt64, v UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO scmt_level_replacing VALUES (1, 1), (2, 1);
INSERT INTO scmt_level_replacing VALUES (1, 2), (3, 1);
OPTIMIZE TABLE scmt_level_replacing FINAL;
INSERT INTO scmt_level_ordinary VALUES (1, 1), (2, 1);
INSERT INTO scmt_level_ordinary VALUES (1, 2), (3, 1);
OPTIMIZE TABLE scmt_level_ordinary FINAL;

SELECT '-- merged parts';
SELECT table, level > 0 FROM system.parts WHERE database = currentDatabase() AND table LIKE 'scmt\_level\_%' AND active ORDER BY table;

ALTER TABLE scmt_level_replacing DETACH PARTITION ALL;
ALTER TABLE scmt_level_ordinary DETACH PARTITION ALL;
SELECT table, level > 0 FROM system.detached_parts WHERE database = currentDatabase() AND table LIKE 'scmt\_level\_%' ORDER BY table;
ALTER TABLE scmt_level_replacing ATTACH PARTITION ALL;
ALTER TABLE scmt_level_ordinary ATTACH PARTITION ALL;

SELECT '-- attached parts, also when they are loaded from the catalog again';
SELECT table, level > 0 FROM system.parts WHERE database = currentDatabase() AND table LIKE 'scmt\_level\_%' AND active ORDER BY table;
DETACH TABLE scmt_level_replacing;
ATTACH TABLE scmt_level_replacing;
SELECT table, level > 0 FROM system.parts WHERE database = currentDatabase() AND table LIKE 'scmt\_level\_%' AND active ORDER BY table;
SELECT * FROM scmt_level_replacing FINAL ORDER BY k;

DROP TABLE scmt_level_replacing SYNC;
DROP TABLE scmt_level_ordinary SYNC;
