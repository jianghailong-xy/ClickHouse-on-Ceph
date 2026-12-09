-- Tags: no-ordinary-database
-- P4.3: the bucket map of `SharedCatalogMergeTree` tables in `system.bucket_map`: one row per bucket with the epoch,
-- the shard and its replicas, and the oldest epoch in use that the node publishes in `readers/*`. Tables with the same
-- `shared_bucket_map` use one map (one node in the catalog, one epoch), which co-located joins need; they must have the
-- same `bucket_count`. Until the storage reads the catalog (P1.8, P1.19) the map is the initial one of `M-TABLE-CREATE`.

DROP TABLE IF EXISTS scmt_own SYNC;
DROP TABLE IF EXISTS scmt_one_bucket SYNC;
DROP TABLE IF EXISTS scmt_orders SYNC;
DROP TABLE IF EXISTS scmt_customers SYNC;

SELECT name, value, type FROM system.merge_tree_settings WHERE name = 'shared_bucket_map';

-- A table with its own map: epoch 1, all buckets on the shard `all` of the initial map.
CREATE TABLE scmt_own (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS bucket_count = 4;
SELECT table, map_path = concat('tables/', toString(uuid), '/bucket_map'), shared_map, epoch, oldest_epoch_in_use, bucket_count, bucket, shard, shard_replicas
FROM system.bucket_map WHERE database = currentDatabase() AND table = 'scmt_own' ORDER BY bucket;

-- The default `bucket_count` is 16; `bucket_count = 1` is the logical-ranges variant with one bucket.
CREATE TABLE scmt_one_bucket (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS bucket_count = 1;
SELECT table, count(), min(bucket), max(bucket), any(epoch), uniqExact(map_path)
FROM system.bucket_map WHERE database = currentDatabase() AND table IN ('scmt_own', 'scmt_one_bucket')
GROUP BY table ORDER BY table;

-- Two tables with one shared map: the same catalog node and epoch, and the same shard for every bucket.
CREATE TABLE scmt_orders (customer UInt64, amount UInt64) ENGINE = SharedCatalogMergeTree ORDER BY customer
    SETTINGS bucket_count = 8, shared_bucket_map = 'p43_05982_orders';
CREATE TABLE scmt_customers (customer UInt64, name String) ENGINE = SharedCatalogMergeTree ORDER BY customer
    SETTINGS bucket_count = 8, shared_bucket_map = 'p43_05982_orders';
SELECT table, map_path, shared_map, epoch, bucket_count, count()
FROM system.bucket_map WHERE database = currentDatabase() AND table IN ('scmt_orders', 'scmt_customers')
GROUP BY table, map_path, shared_map, epoch, bucket_count ORDER BY table;

-- Co-location: no bucket is served by different shards for the two tables.
SELECT count()
FROM (SELECT bucket, shard, epoch FROM system.bucket_map WHERE database = currentDatabase() AND table = 'scmt_orders') AS o
INNER JOIN (SELECT bucket, shard, epoch FROM system.bucket_map WHERE database = currentDatabase() AND table = 'scmt_customers') AS c
    ON o.bucket = c.bucket
WHERE o.shard = c.shard AND o.epoch = c.epoch;

-- Tables that share a map must have the same `bucket_count`; the name must be a valid catalog node name.
CREATE TABLE scmt_bad (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS bucket_count = 16, shared_bucket_map = 'p43_05982_orders'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE scmt_bad (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS bucket_count = 8, shared_bucket_map = 'orders/../x'; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_bad';

-- The holder of a shared map lives while a table uses it: after both tables are gone, the name is free again.
DROP TABLE scmt_orders SYNC;
DROP TABLE scmt_customers SYNC;
CREATE TABLE scmt_orders (customer UInt64) ENGINE = SharedCatalogMergeTree ORDER BY customer
    SETTINGS bucket_count = 2, shared_bucket_map = 'p43_05982_orders';
SELECT table, shared_map, bucket_count, count() FROM system.bucket_map
WHERE database = currentDatabase() AND table = 'scmt_orders' GROUP BY ALL;

-- Other engines have no bucket map.
CREATE TABLE scmt_plain (k UInt64) ENGINE = MergeTree ORDER BY k;
SELECT count() FROM system.bucket_map WHERE database = currentDatabase() AND table = 'scmt_plain';

DROP TABLE scmt_plain;
DROP TABLE scmt_own SYNC;
DROP TABLE scmt_one_bucket SYNC;
DROP TABLE scmt_orders SYNC;
