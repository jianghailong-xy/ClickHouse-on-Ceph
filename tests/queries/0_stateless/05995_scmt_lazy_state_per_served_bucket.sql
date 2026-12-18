-- Tags: no-ordinary-database, no-fasttest, no-scmt
-- no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
-- no-scmt: creates an explicit plain `MergeTree` control table to contrast against `SharedCatalogMergeTree`.
--
-- P4.5: a `SharedCatalogMergeTree` node keeps the parts (manifests, marks, primary indexes) of the buckets it serves
-- only. The bucket map is changed in the catalog to give bucket 0, where every part is until `P4.2` splits inserts by
-- bucket, to a shard of another node; `ATTACH` reads the map back. Then the working set and `system.parts` have no part
-- of the table, `system.parts` shows the parts with `scmt_system_parts_all_buckets`, and every query still reads all
-- rows exactly: the parts of a bucket the node does not serve are loaded for the query alone. Giving the bucket back
-- loads its parts into the working set again.

DROP TABLE IF EXISTS scmt_lazy SYNC;
DROP TABLE IF EXISTS scmt_lazy_plain;

CREATE TABLE scmt_lazy (k UInt64, v String) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS disk = 'local_disk_2', bucket_count = 2;
INSERT INTO scmt_lazy SELECT number, toString(number) FROM numbers(100);
INSERT INTO scmt_lazy SELECT number, toString(number) FROM numbers(100, 50);

SELECT '-- the initial map: every bucket is served, the parts are in the working set with their bucket';
SELECT count(), groupUniqArray(bucket), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lazy' AND active;
SELECT count(), sum(k) FROM scmt_lazy;
SELECT total_rows FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_lazy';

SELECT '-- other engines have no bucket';
CREATE TABLE scmt_lazy_plain (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO scmt_lazy_plain VALUES (1);
SELECT bucket FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lazy_plain' AND active;

-- The map of protocol Appendix A at epoch `e`: shard `all` (no replica list, served by every node) and shard `remote`,
-- served by the node `p45-remote` only; bucket 0 is on shard `remote`, bucket 1 on `all`.
-- Bytes: format version 1, kind `M`, epoch, nil change ID, 2 shards, `all` with 0 replicas, `remote` with 1 replica,
-- 2 buckets with their shard indexes.
SELECT '-- the map is in the catalog under the table';
SELECT count() FROM system.zookeeper
WHERE path = (SELECT concat('/clickhouse/scmt/tables/', toString(uuid)) FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_lazy')
    AND name = 'bucket_map';

INSERT INTO system.zookeeper (name, path, value)
SELECT 'bucket_map', concat('/clickhouse/scmt/tables/', toString(uuid)),
    concat(char(1), 'M', char(2), repeat(char(0), 16), char(2), char(3), 'all', char(0), char(6), 'remote', char(1), char(10), 'p45-remote',
        char(2), char(1), char(0))
FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_lazy';

DETACH TABLE scmt_lazy SYNC;
ATTACH TABLE scmt_lazy;

SELECT '-- bucket 0 is served by another node';
SELECT epoch, bucket, shard, shard_replicas FROM system.bucket_map WHERE database = currentDatabase() AND table = 'scmt_lazy' ORDER BY bucket;

SELECT '-- the working set has no part of bucket 0';
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lazy';
SELECT '-- the trivial count and the totals are not answered from the working set';
SELECT total_rows, total_bytes FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_lazy';

SELECT '-- queries read bucket 0 cold, exactly';
SELECT count(), sum(k), min(v), max(v) FROM scmt_lazy;
SELECT count() FROM scmt_lazy SETTINGS optimize_trivial_count_query = 1;
SELECT k, v FROM scmt_lazy WHERE k IN (0, 42, 149) ORDER BY k;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lazy';

SELECT '-- scmt_system_parts_all_buckets shows the parts of all buckets';
SELECT count(), groupUniqArray(bucket), sum(rows), countIf(active) FROM system.parts
WHERE database = currentDatabase() AND table = 'scmt_lazy' SETTINGS scmt_system_parts_all_buckets = 1;

SELECT '-- an insert into a bucket the node does not serve is acknowledged and read';
INSERT INTO scmt_lazy SELECT number, toString(number) FROM numbers(150, 10);
SELECT count(), sum(k) FROM scmt_lazy;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lazy';
SELECT count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lazy' SETTINGS scmt_system_parts_all_buckets = 1;

SELECT '-- bucket 0 served again: its parts are loaded into the working set';
INSERT INTO system.zookeeper (name, path, value)
SELECT 'bucket_map', concat('/clickhouse/scmt/tables/', toString(uuid)),
    concat(char(1), 'M', char(3), repeat(char(0), 16), char(2), char(3), 'all', char(0), char(6), 'remote', char(1), char(10), 'p45-remote',
        char(2), char(0), char(1))
FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_lazy';
DETACH TABLE scmt_lazy SYNC;
ATTACH TABLE scmt_lazy;
SELECT epoch, bucket, shard FROM system.bucket_map WHERE database = currentDatabase() AND table = 'scmt_lazy' ORDER BY bucket;
SELECT count(), groupUniqArray(bucket), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lazy' AND active;
SELECT count(), sum(k) FROM scmt_lazy;
SELECT '-- bucket 1 moved to the other node: the totals are unknown again';
SELECT total_rows FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_lazy';

DROP TABLE scmt_lazy SYNC;
DROP TABLE scmt_lazy_plain;
