-- Tags: no-ordinary-database, no-fasttest
-- no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
--
-- P6.1: a node that drops parts of a bucket it does not serve never had them in memory. It performed the operation, so
-- it writes their `RemovePart` events to `system.part_log`, from their catalog records.

DROP TABLE IF EXISTS scmt_log_unserved SYNC;
CREATE TABLE scmt_log_unserved (k UInt64, d Date, v UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY toYYYYMM(d) ORDER BY k
    SETTINGS disk = 'local_disk_2', bucket_count = 2, enable_block_number_column = 1, enable_block_offset_column = 1;
SET async_insert = 0, max_insert_threads = 1, optimize_on_insert = 0, enable_lightweight_update = 1;

-- Bucket 0, where every part is, belongs to another node (the map is explained in `05995_scmt_lazy_state_per_served_bucket`).
INSERT INTO system.zookeeper (name, path, value)
SELECT 'bucket_map', concat('/clickhouse/scmt/tables/', toString(uuid)),
    concat(char(1), 'M', char(2), repeat(char(0), 16), char(2), char(3), 'all', char(0), char(6), 'remote', char(1), char(10), 'p45-remote',
        char(2), char(1), char(0))
FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_log_unserved';
DETACH TABLE scmt_log_unserved SYNC;
ATTACH TABLE scmt_log_unserved;

INSERT INTO scmt_log_unserved SELECT number, '2026-12-23', 0 FROM numbers(10);
INSERT INTO scmt_log_unserved SELECT number, '2026-11-23', 0 FROM numbers(20);
INSERT INTO scmt_log_unserved SELECT number, '2026-11-23', 0 FROM numbers(30);
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_log_unserved';

-- A patch part, which the drop of the partition removes too.
UPDATE scmt_log_unserved SET v = 1 WHERE k = 1 AND d = '2026-11-23';
ALTER TABLE scmt_log_unserved DROP PARTITION 202611;
SELECT count() FROM scmt_log_unserved;
TRUNCATE TABLE scmt_log_unserved;
SELECT count() FROM scmt_log_unserved;

SYSTEM FLUSH LOGS part_log;
SELECT event_type, partition, startsWith(partition_id, 'patch-'), rows, size_in_bytes > 0, error, table = 'scmt_log_unserved', part_name LIKE concat(partition_id, '\\_%')
FROM system.part_log
WHERE table_uuid = (SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_log_unserved') AND event_type = 'RemovePart'
ORDER BY ALL;
-- The same names as the parts were inserted with.
SELECT count(), uniqExact(part_name), countIf(inserted = 1 AND removed = 1) FROM
(
    SELECT part_name, countIf(event_type = 'NewPart') AS inserted, countIf(event_type = 'RemovePart') AS removed FROM system.part_log
    WHERE table_uuid = (SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_log_unserved')
    GROUP BY part_name
);

DROP TABLE scmt_log_unserved SYNC;
