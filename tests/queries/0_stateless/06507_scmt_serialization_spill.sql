-- Tags: no-ordinary-database, no-fasttest, no-distributed-cache
-- no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
-- no-fasttest: needs Keeper and `local_disk_2`.
-- no-distributed-cache: the temporary storage is the distributed cache, which the spiller does not use.
--
-- The parts of a `SharedCatalogMergeTree` table are not directories of a disk, and nothing would remove temporary files that a crash
-- leaves next to them. So a merge spills the regions of `SHARED` typed paths only to the temporary storage of the server: it does
-- not use the disk of the part when that storage is over its limit, and `serialization_spill_to_part_disk_only` is refused.

SET async_insert = 0, max_insert_threads = 1, mutations_sync = 2, alter_sync = 2;

DROP TABLE IF EXISTS scmt_spill SYNC;
DROP TABLE IF EXISTS mem;

SELECT '-- the disk of the part is refused';
CREATE TABLE scmt_spill (x UInt64) ENGINE = SharedCatalogMergeTree ORDER BY x
    SETTINGS disk = 'local_disk_2', serialization_spill_to_part_disk_only = 1; -- { serverError SUPPORT_IS_DISABLED }

CREATE TABLE scmt_spill (x UInt64, json JSON(SHARED a UInt64, SHARED b String, SHARED c Array(UInt8)))
ENGINE = SharedCatalogMergeTree ORDER BY x
SETTINGS disk = 'local_disk_2', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 3, index_granularity_bytes = 10485760,
         merge_max_block_size = 5, object_typed_shared_data_serialization_version = 'v2', serialization_spill_max_bytes_to_buffer = 1,
         max_bytes_to_merge_at_max_space_in_pool = 1;

ALTER TABLE scmt_spill MODIFY SETTING serialization_spill_to_part_disk_only = 1; -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE scmt_spill MODIFY SETTING serialization_spill_to_part_disk_only = 0;

CREATE TABLE mem (x UInt64, json JSON(a UInt64, b String, c Array(UInt8))) ENGINE = Memory;
INSERT INTO mem SELECT number,
    concat('{"a":', toString(number), ',"b":"', repeat('b', number % 11), '","c":', toString(range(number % 5)), '}')
FROM numbers(100);
INSERT INTO scmt_spill SELECT * FROM mem WHERE x < 50;
INSERT INTO scmt_spill SELECT * FROM mem WHERE x >= 50;

SELECT '-- the temporary storage is over its limit: the merge fails, and the parts stay';
ALTER TABLE scmt_spill MODIFY SETTING serialization_spill_max_temporary_data_size = 1;
OPTIMIZE TABLE scmt_spill FINAL; -- { serverError NOT_ENOUGH_SPACE }
SELECT 'parts', count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_spill' AND active;

SELECT '-- without the limit the merge spills to the temporary storage of the server';
ALTER TABLE scmt_spill RESET SETTING serialization_spill_max_temporary_data_size;
OPTIMIZE TABLE scmt_spill FINAL;
SYSTEM FLUSH LOGS part_log;
SELECT 'spilled', ProfileEvents['SerializationSpilledSegments'] > 0, ProfileEvents['SerializationSpilledToPartDisk']
FROM system.part_log WHERE database = currentDatabase() AND table = 'scmt_spill' AND event_type = 'MergeParts' AND error = 0;
SELECT 'parts', count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_spill' AND active;
CHECK TABLE scmt_spill SETTINGS check_query_single_value_result = 1;
SELECT 'json', (SELECT arraySort(groupArray((x, toString(json)))) FROM scmt_spill) = (SELECT arraySort(groupArray((x, toString(json)))) FROM mem);
SELECT 'json.c', (SELECT arraySort(groupArray((x, json.c))) FROM scmt_spill) = (SELECT arraySort(groupArray((x, json.c))) FROM mem);

DROP TABLE scmt_spill SYNC;
DROP TABLE mem;
