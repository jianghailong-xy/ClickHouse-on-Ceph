-- Tags: no-ordinary-database, no-fasttest
-- no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
--
-- P5.3: a part detached before an `ALTER` that converts the data is refused by `ATTACH`: it would get a block number above the
-- conversion and never be converted (protocol section 7.6, `I-LAYOUT`). Without a conversion, it is attached and read as usual.

SET max_insert_threads = 1, async_insert = 0, insert_keeper_fault_injection_probability = 0, scmt_keeper_fault_injection_probability = 0;
SET alter_sync = 1, mutations_sync = 1, allow_drop_detached = 1;

DROP TABLE IF EXISTS scmt_attach_alter;
CREATE TABLE scmt_attach_alter (k UInt64, p UInt8, a UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO scmt_attach_alter VALUES (1, 0, 10);
INSERT INTO scmt_attach_alter VALUES (2, 0, 20);
INSERT INTO scmt_attach_alter VALUES (3, 1, 30);

SELECT '-- ADD COLUMN: the default is filled in';
ALTER TABLE scmt_attach_alter DETACH PARTITION 0;
ALTER TABLE scmt_attach_alter ADD COLUMN b UInt64 DEFAULT k + 10;
ALTER TABLE scmt_attach_alter ATTACH PARTITION 0;
SELECT * FROM scmt_attach_alter ORDER BY k;

SELECT '-- MODIFY COLUMN: refused, and nothing of the partition is attached';
ALTER TABLE scmt_attach_alter DETACH PART '0_4_4_0'; -- { serverError NO_SUCH_DATA_PART }
ALTER TABLE scmt_attach_alter DETACH PARTITION 0;
ALTER TABLE scmt_attach_alter MODIFY COLUMN a String;
INSERT INTO scmt_attach_alter VALUES (4, 0, 'new', 0);
ALTER TABLE scmt_attach_alter DETACH PARTITION 0;
SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_attach_alter';
ALTER TABLE scmt_attach_alter ATTACH PARTITION 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT * FROM scmt_attach_alter ORDER BY k;
SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_attach_alter';
SYSTEM CHECK SCMT CATALOG scmt_attach_alter;

ALTER TABLE scmt_attach_alter DROP DETACHED PARTITION ALL;
DROP TABLE scmt_attach_alter SYNC;
