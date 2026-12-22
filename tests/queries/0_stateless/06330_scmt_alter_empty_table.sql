-- Tags: no-ordinary-database, no-fasttest
-- no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
-- no-fasttest: needs Keeper and `local_disk_2`.
--
-- An `ALTER` that converts the parts of a table without parts has nothing to convert. The query, which waits for the conversion,
-- failed with `UNFINISHED` after the commit.

SET alter_sync = 1, mutations_sync = 1, materialize_ttl_after_modify = 1;

DROP TABLE IF EXISTS scmt_alter_empty SYNC;
CREATE TABLE scmt_alter_empty (k UInt64, a UInt32, s String, d DateTime DEFAULT '2100-01-01 00:00:00', INDEX idx_s s TYPE bloom_filter)
ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2';

SELECT 'never had parts';
ALTER TABLE scmt_alter_empty MODIFY TTL d + INTERVAL 1 YEAR;
ALTER TABLE scmt_alter_empty MODIFY COLUMN a UInt64;
ALTER TABLE scmt_alter_empty DROP INDEX idx_s;
ALTER TABLE scmt_alter_empty RENAME COLUMN s TO t;
ALTER TABLE scmt_alter_empty DELETE WHERE k = 1;
SELECT count(), countIf(is_done), countIf(is_killed) FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_alter_empty';

INSERT INTO scmt_alter_empty (k, a, t) VALUES (1, 5000000000, 'x');
SELECT k, a, t FROM scmt_alter_empty;

SELECT 'all parts dropped';
TRUNCATE TABLE scmt_alter_empty;
ALTER TABLE scmt_alter_empty MODIFY COLUMN a String;
ALTER TABLE scmt_alter_empty DROP COLUMN t;
SELECT count(), countIf(is_done), countIf(is_killed) FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_alter_empty';
INSERT INTO scmt_alter_empty (k, a) VALUES (2, 'y');
SELECT k, a FROM scmt_alter_empty;

DROP TABLE scmt_alter_empty SYNC;
