-- Tags: no-ordinary-database, no-fasttest
-- no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
-- no-fasttest: needs Keeper and `local_disk_2`.
--
-- P2.7: `ALTER` of `SharedCatalogMergeTree` (design section 9.2). One group in the shared catalog has the full new metadata.
-- An `ALTER` on the allow-list moves only the version of `T/metadata`; any other one also moves `T/layout_version` and
-- `T/mutation_fence`, which the inserts and merges of older parts check. The data must be what `MergeTree` gives: the same
-- statements run on both engines.

-- One part per insert, without random Keeper faults.
SET max_insert_threads = 1, optimize_on_insert = 0, async_insert = 0;
SET insert_keeper_fault_injection_probability = 0, scmt_keeper_fault_injection_probability = 0;
SET alter_sync = 1, mutations_sync = 1, materialize_ttl_after_modify = 1;

DROP VIEW IF EXISTS scmt_alter_versions;
DROP TABLE IF EXISTS scmt_alter SYNC;
DROP TABLE IF EXISTS mt_alter SYNC;

CREATE TABLE scmt_alter
(
    k UInt64, a UInt32, s String, d Date DEFAULT '2100-01-01',
    INDEX idx_key k TYPE minmax GRANULARITY 1,
    PROJECTION by_key (SELECT k, count() GROUP BY k)
)
ENGINE = SharedCatalogMergeTree PARTITION BY k % 2 ORDER BY k
SETTINGS disk = 'local_disk_2', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

CREATE TABLE mt_alter
(
    k UInt64, a UInt32, s String, d Date DEFAULT '2100-01-01',
    INDEX idx_key k TYPE minmax GRANULARITY 1,
    PROJECTION by_key (SELECT k, count() GROUP BY k)
)
ENGINE = MergeTree PARTITION BY k % 2 ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

-- `metadata`, `layout` and `fence`: the versions that the `ALTER`s move.
CREATE VIEW scmt_alter_versions AS
SELECT anyIf(version, name = 'metadata') AS metadata, anyIf(version, name = 'layout_version') AS layout, anyIf(version, name = 'mutation_fence') AS fence
FROM system.zookeeper
WHERE path = (SELECT '/clickhouse/scmt/tables/' || toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_alter');

INSERT INTO scmt_alter (k, a, s) SELECT number, number % 3, toString(number) FROM numbers(10);
INSERT INTO mt_alter (k, a, s) SELECT number, number % 3, toString(number) FROM numbers(10);
SELECT * FROM scmt_alter_versions;

SELECT '-- metadata-only: comments, safe settings, TTL without materialization, new indexes, projections, statistics and constraints';
ALTER TABLE scmt_alter MODIFY COMMENT 'the table';
ALTER TABLE scmt_alter COMMENT COLUMN a 'the column';
ALTER TABLE scmt_alter MODIFY SETTING parts_to_throw_insert = 1000, merge_with_ttl_timeout = 100;
ALTER TABLE scmt_alter RESET SETTING parts_to_throw_insert;
ALTER TABLE scmt_alter MODIFY TTL d + INTERVAL 1 YEAR SETTINGS materialize_ttl_after_modify = 0;
ALTER TABLE scmt_alter ADD INDEX idx_s s TYPE bloom_filter GRANULARITY 1;
ALTER TABLE scmt_alter ADD PROJECTION by_s (SELECT s, count() GROUP BY s);
ALTER TABLE scmt_alter ADD CONSTRAINT positive CHECK k < 1000000;
ALTER TABLE scmt_alter DROP CONSTRAINT positive;
SELECT * FROM scmt_alter_versions;
SELECT comment FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_alter';
SELECT comment FROM system.columns WHERE database = currentDatabase() AND table = 'scmt_alter' AND name = 'a';
SELECT extract(create_table_query, 'merge_with_ttl_timeout = \\d+'), create_table_query LIKE '%parts_to_throw_insert%', extract(create_table_query, 'TTL .* SETTINGS')
FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_alter';
SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 'scmt_alter' ORDER BY name;
SELECT name FROM system.projections WHERE database = currentDatabase() AND table = 'scmt_alter' ORDER BY name;

SELECT '-- an ALTER that changes nothing commits nothing';
ALTER TABLE scmt_alter MODIFY COMMENT 'the table';
ALTER TABLE scmt_alter ADD COLUMN IF NOT EXISTS a UInt8;
ALTER TABLE scmt_alter DROP COLUMN IF EXISTS absent;
SELECT * FROM scmt_alter_versions;

SELECT '-- changes of the layout without a conversion of the parts';
ALTER TABLE scmt_alter ADD COLUMN n UInt64 DEFAULT k + 1 AFTER a;
ALTER TABLE mt_alter ADD COLUMN n UInt64 DEFAULT k + 1 AFTER a;
SELECT * FROM scmt_alter_versions;
ALTER TABLE scmt_alter ADD COLUMN o UInt64, MODIFY ORDER BY (k, o);
ALTER TABLE mt_alter ADD COLUMN o UInt64, MODIFY ORDER BY (k, o);
SELECT * FROM scmt_alter_versions;
-- Not on the allow-list: it decides how the parts are written.
ALTER TABLE scmt_alter MODIFY SETTING min_rows_for_wide_part = 5;
SELECT * FROM scmt_alter_versions;
INSERT INTO scmt_alter (k, a, s, o) SELECT number, 7, 'new', number FROM numbers(10, 4);
INSERT INTO mt_alter (k, a, s, o) SELECT number, 7, 'new', number FROM numbers(10, 4);
SELECT count() FROM (SELECT * FROM scmt_alter EXCEPT SELECT * FROM mt_alter);
SELECT count() FROM (SELECT * FROM mt_alter EXCEPT SELECT * FROM scmt_alter);
SELECT count(), sum(n), sum(o) FROM scmt_alter;
SELECT sorting_key, primary_key FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_alter';

SELECT '-- conversions: the same group is also a mutation with twice its position as the version';
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_alter';
ALTER TABLE scmt_alter MODIFY COLUMN a String;
ALTER TABLE mt_alter MODIFY COLUMN a String;
SELECT * FROM scmt_alter_versions;
ALTER TABLE scmt_alter RENAME COLUMN s TO renamed, DROP INDEX idx_s, DROP PROJECTION by_s; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE scmt_alter DROP INDEX idx_s, DROP PROJECTION by_s;
ALTER TABLE scmt_alter RENAME COLUMN s TO renamed;
ALTER TABLE mt_alter RENAME COLUMN s TO renamed;
ALTER TABLE scmt_alter DROP COLUMN n;
ALTER TABLE mt_alter DROP COLUMN n;
SELECT * FROM scmt_alter_versions;
SELECT command, is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_alter' ORDER BY mutation_id, command;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'scmt_alter' ORDER BY position;
SELECT count() FROM (SELECT * FROM scmt_alter EXCEPT SELECT * FROM mt_alter);
SELECT count() FROM (SELECT * FROM mt_alter EXCEPT SELECT * FROM scmt_alter);
-- The parts are converted, not only read as if they were.
SELECT DISTINCT column, type FROM system.parts_columns
WHERE database = currentDatabase() AND table = 'scmt_alter' AND active AND column IN ('a', 's', 'n', 'renamed') ORDER BY column;

SELECT '-- a column dropped and added again has none of the old values';
ALTER TABLE scmt_alter DROP COLUMN renamed;
ALTER TABLE scmt_alter ADD COLUMN renamed String DEFAULT 'fresh';
SELECT DISTINCT renamed FROM scmt_alter;

SELECT '-- an index dropped and added again with another expression does not use the old files';
ALTER TABLE scmt_alter ADD INDEX idx_k k TYPE minmax GRANULARITY 1;
ALTER TABLE scmt_alter MATERIALIZE INDEX idx_k;
ALTER TABLE scmt_alter DROP INDEX idx_k;
ALTER TABLE scmt_alter ADD INDEX idx_k (k + 1000) TYPE minmax GRANULARITY 1;
SELECT count() FROM scmt_alter WHERE k + 1000 >= 1000 SETTINGS use_skip_indexes = 1;

SELECT '-- CLEAR COLUMN, MODIFY TTL with materialization, REMOVE TTL';
ALTER TABLE scmt_alter CLEAR COLUMN a IN PARTITION 0;
SELECT k % 2, countIf(a != '') FROM scmt_alter GROUP BY 1 ORDER BY 1;
ALTER TABLE scmt_alter UPDATE d = '2000-01-01' WHERE k < 5;
ALTER TABLE scmt_alter MODIFY TTL d + INTERVAL 1 DAY;
OPTIMIZE TABLE scmt_alter FINAL;
SELECT count(), min(k) FROM scmt_alter;
ALTER TABLE scmt_alter REMOVE TTL;
SELECT create_table_query LIKE '%TTL d%' FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_alter';

SELECT '-- refused, with nothing committed';
CREATE TEMPORARY TABLE before AS SELECT * FROM scmt_alter_versions;
ALTER TABLE scmt_alter ADD COLUMN a UInt8; -- { serverError DUPLICATE_COLUMN }
ALTER TABLE scmt_alter DROP COLUMN absent; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
ALTER TABLE scmt_alter DROP COLUMN k; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE scmt_alter MODIFY COLUMN k String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN, ILLEGAL_TYPE_OF_ARGUMENT }
ALTER TABLE scmt_alter MODIFY SETTING disk = 'default'; -- { serverError READONLY_SETTING }
ALTER TABLE scmt_alter MODIFY SETTING bucket_count = 7; -- { serverError READONLY_SETTING }
ALTER TABLE scmt_alter MODIFY SETTING merges_executor = 'service'; -- { serverError READONLY_SETTING }
ALTER TABLE scmt_alter MODIFY SETTING index_granularity = 77; -- { serverError READONLY_SETTING }
ALTER TABLE scmt_alter MODIFY SETTING max_parts_per_commit = 0; -- { serverError BAD_ARGUMENTS }
ALTER TABLE scmt_alter MODIFY SETTING table_readonly = 1; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE scmt_alter MODIFY SETTING no_such_setting = 1; -- { serverError UNKNOWN_SETTING }
SELECT count() FROM (SELECT * FROM before EXCEPT SELECT * FROM scmt_alter_versions);

SELECT '-- the table has the new metadata after DETACH and ATTACH';
DETACH TABLE scmt_alter SYNC;
ATTACH TABLE scmt_alter;
SELECT name, type, default_expression, comment FROM system.columns WHERE database = currentDatabase() AND table = 'scmt_alter' ORDER BY position;
INSERT INTO scmt_alter (k, a) VALUES (100, 'text');
SELECT * FROM scmt_alter WHERE k = 100;
SYSTEM CHECK SCMT CATALOG scmt_alter;

DROP VIEW scmt_alter_versions;
DROP TABLE scmt_alter SYNC;
DROP TABLE mt_alter SYNC;
