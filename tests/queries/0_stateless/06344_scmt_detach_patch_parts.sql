-- Tags: no-ordinary-database, no-fasttest
-- no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
--
-- P5.3: a part with an unapplied lightweight update is not detached: attached again, it would have a block number above the version of
-- the patch part, and the update would be lost (protocol section 7.4, `I-PATCH`). `DETACH` bumps the patch fence of the partition.

SET max_insert_threads = 1, async_insert = 0, insert_keeper_fault_injection_probability = 0, scmt_keeper_fault_injection_probability = 0;
SET enable_lightweight_update = 1, mutations_sync = 1, apply_patch_parts = 1;

DROP TABLE IF EXISTS scmt_detach_patch;
CREATE TABLE scmt_detach_patch (k UInt64, p UInt8, a UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1, enable_block_number_column = 1,
    enable_block_offset_column = 1, remove_unused_patch_parts = 0;
CREATE TEMPORARY TABLE catalog_root AS
SELECT '/clickhouse/scmt/tables/' || toString(uuid) AS root FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_detach_patch';

INSERT INTO scmt_detach_patch SELECT number, 0, 0 FROM numbers(10);
INSERT INTO scmt_detach_patch SELECT number, 1, 0 FROM numbers(10);
UPDATE scmt_detach_patch SET a = 1 WHERE p = 0 AND k < 5;

ALTER TABLE scmt_detach_patch DETACH PART '0_4_4_0'; -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE scmt_detach_patch DETACH PARTITION 0; -- { serverError SUPPORT_IS_DISABLED }
-- Refused as a whole: the partition without a patch stays too.
ALTER TABLE scmt_detach_patch DETACH PARTITION ALL; -- { serverError SUPPORT_IS_DISABLED }
SELECT p, count(), sum(a) FROM scmt_detach_patch GROUP BY p ORDER BY p;
SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_detach_patch';

SELECT '-- the other partition, a part newer than the patch, and the parts that have the patch applied are detached';
ALTER TABLE scmt_detach_patch DETACH PARTITION 1;
ALTER TABLE scmt_detach_patch ATTACH PARTITION 1;
INSERT INTO scmt_detach_patch SELECT 100 + number, 0, 0 FROM numbers(10);
SELECT count() FROM system.zookeeper WHERE path = (SELECT root || '/patch_fences' FROM catalog_root) AND name = '1' AND version = 1;
ALTER TABLE scmt_detach_patch APPLY PATCHES;
ALTER TABLE scmt_detach_patch DETACH PARTITION 0;
SELECT p, count(), sum(a) FROM scmt_detach_patch GROUP BY p ORDER BY p;
ALTER TABLE scmt_detach_patch ATTACH PARTITION 0;
SELECT p, count(), sum(a) FROM scmt_detach_patch GROUP BY p ORDER BY p;
SYSTEM CHECK SCMT CATALOG scmt_detach_patch;

DROP TABLE scmt_detach_patch SYNC;
