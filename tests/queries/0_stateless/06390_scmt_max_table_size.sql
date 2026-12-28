-- Tags: no-ordinary-database, no-fasttest
-- no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
-- no-fasttest: needs Keeper and `local_disk_2`.
--
-- P5.7: the settings `max_table_size_*` are checked for the parts of every commit, with the rule of `MergeTree`: a part is refused
-- if the table, with the parts before it, is over a limit already. One commit is atomic here, so all its parts are refused then,
-- where `MergeTree` keeps the parts before the refused one (`05229_max_table_size_rows_multiple_parts`). The tables `mt_*` get the
-- statements for which both engines do the same.

-- One block and one commit per insert, and synchronous statements. The deduplication of the retries below is tested.
SET async_insert = 0, max_insert_threads = 1, optimize_on_insert = 0, deduplicate_insert = 'backward_compatible_choice', insert_deduplicate = 1;
SET mutations_sync = 2, alter_sync = 2, enable_lightweight_update = 1;

DROP TABLE IF EXISTS scmt_size SYNC;
DROP TABLE IF EXISTS mt_size SYNC;
DROP TABLE IF EXISTS scmt_size_split SYNC;
DROP TABLE IF EXISTS scmt_size_data SYNC;
DROP TABLE IF EXISTS mt_size_data SYNC;

SELECT '-- rows: two partitions';
CREATE TABLE scmt_size (p UInt8, x UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY x
    SETTINGS disk = 'local_disk_2', max_table_size_rows = 3, max_bytes_to_merge_at_max_space_in_pool = 1;
CREATE TABLE mt_size (p UInt8, x UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY x
    SETTINGS max_table_size_rows = 3, max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO scmt_size SELECT number % 2, number FROM numbers(10); -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
SELECT count() FROM scmt_size;

SELECT '-- rows: the last part may cross the limit';
INSERT INTO scmt_size SELECT number % 2, number FROM numbers(6);
INSERT INTO mt_size SELECT number % 2, number FROM numbers(6);
INSERT INTO scmt_size VALUES (0, 100); -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
INSERT INTO mt_size VALUES (0, 100); -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
SELECT (SELECT count() FROM scmt_size), (SELECT count() FROM mt_size);

SELECT '-- compressed bytes: two partitions';
TRUNCATE TABLE scmt_size;
ALTER TABLE scmt_size MODIFY SETTING max_table_size_rows = 0, max_table_size_bytes_compressed = 1;
INSERT INTO scmt_size SELECT number % 2, number + 1000 FROM numbers(10); -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
SELECT count() FROM scmt_size;

SELECT '-- uncompressed bytes: two partitions';
ALTER TABLE scmt_size MODIFY SETTING max_table_size_bytes_compressed = 0, max_table_size_bytes_uncompressed = 1;
INSERT INTO scmt_size SELECT number % 2, number + 1000 FROM numbers(10); -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
SELECT count() FROM scmt_size;
INSERT INTO scmt_size SELECT 0, number + 1000 FROM numbers(10);
SELECT count() FROM scmt_size;

SELECT '-- one part per commit: the commits before the refused one stay';
CREATE TABLE scmt_size_split (p UInt8, x UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY x
    SETTINGS disk = 'local_disk_2', max_table_size_rows = 3, max_parts_per_commit = 1, max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO scmt_size_split SELECT number % 2, number FROM numbers(10); -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
SELECT count() FROM scmt_size_split;

SELECT '-- duplicates add nothing';
TRUNCATE TABLE scmt_size;
ALTER TABLE scmt_size MODIFY SETTING max_table_size_bytes_uncompressed = 0, max_table_size_rows = 7;
INSERT INTO scmt_size SETTINGS insert_deduplication_token = 'a' VALUES (0, 0), (1, 1), (0, 2), (1, 3), (0, 4), (1, 5);
-- A retry: with its parts counted again, the second one would be over the limit.
INSERT INTO scmt_size SETTINGS insert_deduplication_token = 'a' VALUES (0, 0), (1, 1), (0, 2), (1, 3), (0, 4), (1, 5);
SELECT count() FROM scmt_size;
-- Partition 0 is a duplicate, partition 2 is new: 6 rows are in the table before it.
INSERT INTO scmt_size SETTINGS insert_deduplication_token = 'a' VALUES (0, 0), (2, 1), (0, 2), (2, 3), (0, 4), (2, 5);
SELECT count() FROM scmt_size;
SELECT p, count() FROM scmt_size GROUP BY p ORDER BY p;

SELECT '-- attach of detached parts';
ALTER TABLE scmt_size MODIFY SETTING max_table_size_rows = 0;
ALTER TABLE scmt_size DETACH PARTITION ALL;
ALTER TABLE scmt_size MODIFY SETTING max_table_size_rows = 5;
ALTER TABLE scmt_size ATTACH PARTITION ALL; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
SELECT count() FROM scmt_size;
ALTER TABLE scmt_size ATTACH PARTITION 0;
ALTER TABLE scmt_size ATTACH PARTITION 1;
ALTER TABLE scmt_size ATTACH PARTITION 2; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
SELECT count() FROM scmt_size;

SELECT '-- lightweight update';
-- `pad` does not compress, so fewer rows are a smaller part with any random settings.
CREATE TABLE scmt_size_data (x UInt64, s String, pad String) ENGINE = SharedCatalogMergeTree ORDER BY x
    SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1,
        enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE mt_size_data (x UInt64, s String, pad String) ENGINE = MergeTree ORDER BY x
    SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1, enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO scmt_size_data SELECT number, 'a', randomPrintableASCII(100) FROM numbers(1000);
INSERT INTO mt_size_data SELECT number, 'a', randomPrintableASCII(100) FROM numbers(1000);
-- A patch adds no rows, but it takes space. (`MergeTree` checks the rows too when an update starts, because its sink is that of an insert.)
UPDATE mt_size_data SET s = 'b' WHERE x = 1;
ALTER TABLE scmt_size_data MODIFY SETTING max_table_size_rows = 1;
UPDATE scmt_size_data SET s = 'b' WHERE x = 1;
ALTER TABLE scmt_size_data MODIFY SETTING max_table_size_rows = 0, max_table_size_bytes_compressed = 1;
ALTER TABLE mt_size_data MODIFY SETTING max_table_size_bytes_compressed = 1;
UPDATE scmt_size_data SET s = 'c' WHERE x = 2; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
UPDATE mt_size_data SET s = 'c' WHERE x = 2; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
SELECT 'scmt', s, count() FROM scmt_size_data GROUP BY s ORDER BY s;
SELECT 'mt', s, count() FROM mt_size_data GROUP BY s ORDER BY s;

SELECT '-- mutation: a smaller result is allowed, a larger one is not';
ALTER TABLE scmt_size_data DELETE WHERE x >= 500;
ALTER TABLE mt_size_data DELETE WHERE x >= 500;
SELECT (SELECT count() FROM scmt_size_data), (SELECT count() FROM mt_size_data);
ALTER TABLE scmt_size_data UPDATE s = randomPrintableASCII(100) WHERE 1 SETTINGS allow_nondeterministic_mutations = 1; -- { serverError UNFINISHED }
ALTER TABLE mt_size_data UPDATE s = randomPrintableASCII(100) WHERE 1 SETTINGS allow_nondeterministic_mutations = 1; -- { serverError UNFINISHED }
SELECT table, is_done, latest_fail_reason LIKE '%Table size limit exceeded%' FROM system.mutations
    WHERE database = currentDatabase() AND table IN ('scmt_size_data', 'mt_size_data') AND command LIKE '%randomPrintableASCII%' ORDER BY table;
SELECT (SELECT countIf(length(s) = 100) FROM scmt_size_data), (SELECT countIf(length(s) = 100) FROM mt_size_data);
KILL MUTATION WHERE database = currentDatabase() AND table IN ('scmt_size_data', 'mt_size_data') SYNC FORMAT Null;

DROP TABLE scmt_size SYNC;
DROP TABLE mt_size SYNC;
DROP TABLE scmt_size_split SYNC;
DROP TABLE scmt_size_data SYNC;
DROP TABLE mt_size_data SYNC;
