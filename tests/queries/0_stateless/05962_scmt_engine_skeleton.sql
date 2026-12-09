-- Tags: no-ordinary-database, no-fasttest
-- P1.1: skeleton of the `SharedCatalogMergeTree` family: registration, `supports_schema_inference`, rejection of
-- `FREEZE` and transactions. The engine needs an object storage disk (P1.9).

-- Every `MergingParams` mode is registered.
SELECT name, supports_replication, supports_deduplication
FROM system.table_engines
WHERE name LIKE 'SharedCatalog%MergeTree'
ORDER BY name;

DROP TABLE IF EXISTS scmt_ordinary;
DROP TABLE IF EXISTS scmt_replacing;
DROP TABLE IF EXISTS scmt_aggregating;
DROP TABLE IF EXISTS scmt_summing;
DROP TABLE IF EXISTS scmt_coalescing;
DROP TABLE IF EXISTS scmt_collapsing;
DROP TABLE IF EXISTS scmt_versioned_collapsing;

CREATE TABLE scmt_ordinary (k UInt64, v UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2';
CREATE TABLE scmt_replacing (k UInt64, v UInt64) ENGINE = SharedCatalogReplacingMergeTree(v) ORDER BY k SETTINGS disk = 'local_disk_2';
CREATE TABLE scmt_aggregating (k UInt64, v SimpleAggregateFunction(sum, UInt64)) ENGINE = SharedCatalogAggregatingMergeTree ORDER BY k SETTINGS disk = 'local_disk_2';
CREATE TABLE scmt_summing (k UInt64, v UInt64) ENGINE = SharedCatalogSummingMergeTree ORDER BY k SETTINGS disk = 'local_disk_2';
CREATE TABLE scmt_coalescing (k UInt64, v Nullable(UInt64)) ENGINE = SharedCatalogCoalescingMergeTree ORDER BY k SETTINGS disk = 'local_disk_2';
CREATE TABLE scmt_collapsing (k UInt64, sign Int8) ENGINE = SharedCatalogCollapsingMergeTree(sign) ORDER BY k SETTINGS disk = 'local_disk_2';
CREATE TABLE scmt_versioned_collapsing (k UInt64, sign Int8, ver UInt8) ENGINE = SharedCatalogVersionedCollapsingMergeTree(sign, ver) ORDER BY k SETTINGS disk = 'local_disk_2';

SELECT name, engine
FROM system.tables
WHERE database = currentDatabase() AND name LIKE 'scmt\\_%'
ORDER BY name;

-- Engine settings.
SELECT name, value FROM system.merge_tree_settings
WHERE name IN ('bucket_count', 'orphan_grace', 'blobset_owner_timeout', 'session_loss_query_grace')
ORDER BY name;

-- `bucket_count` is a power of two.
CREATE TABLE scmt_bad_buckets (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2', bucket_count = 12; -- { serverError BAD_ARGUMENTS }
CREATE TABLE scmt_bad_buckets (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2', bucket_count = 0; -- { serverError BAD_ARGUMENTS }

-- `FREEZE` and `UNFREEZE` are rejected.
ALTER TABLE scmt_ordinary FREEZE; -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE scmt_ordinary FREEZE PARTITION tuple(); -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE scmt_ordinary UNFREEZE WITH NAME 'x'; -- { serverError SUPPORT_IS_DISABLED }

-- Transactions are not supported.
BEGIN TRANSACTION;
SELECT count() FROM scmt_ordinary; -- { serverError NOT_IMPLEMENTED }
ROLLBACK;

DROP TABLE scmt_ordinary;
DROP TABLE scmt_replacing;
DROP TABLE scmt_aggregating;
DROP TABLE scmt_summing;
DROP TABLE scmt_coalescing;
DROP TABLE scmt_collapsing;
DROP TABLE scmt_versioned_collapsing;
