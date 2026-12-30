#include <Storages/System/StorageSystemBucketMap.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Access/ContextAccess.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/MergeTree/SharedCatalog/BucketMap.h>
#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>
#include <Storages/StorageProxy.h>


namespace DB
{

ColumnsDescription StorageSystemBucketMap::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"database", make_intrusive<DataTypeString>(), "Name of the database."},
        {"table", make_intrusive<DataTypeString>(), "Name of the table."},
        {"uuid", make_intrusive<DataTypeUUID>(), "UUID of the table."},
        {"map_path", make_intrusive<DataTypeString>(),
            "Catalog node of the bucket map, relative to the catalog root: `tables/<uuid>/bucket_map` for a table with its own map, "
            "`bucket_maps/<name>` for a shared map."},
        {"shared_map", make_intrusive<DataTypeString>(), "Name of the shared bucket map (the `shared_bucket_map` setting), or empty."},
        {"epoch", make_intrusive<DataTypeUInt64>(), "Epoch of the map the node uses now. Every change of the map raises it by one."},
        {"oldest_epoch_in_use", make_intrusive<DataTypeUInt64>(),
            "The oldest epoch that a running query on this node still uses, or `epoch` if none: the value the node publishes in `readers/*`."},
        {"sharding_key", make_intrusive<DataTypeString>(),
            "The columns of the sharding key (the `sharding_key` setting). Empty if the table is not divided between shards."},
        {"bucket_count", make_intrusive<DataTypeUInt64>(), "Number of buckets of the table."},
        {"bucket", make_intrusive<DataTypeUInt64>(), "The bucket: a range of the hash of the sharding key."},
        {"hash_min", make_intrusive<DataTypeUInt64>(), "The first value of `sipHash64(<sharding key>)` in the bucket."},
        {"hash_max", make_intrusive<DataTypeUInt64>(), "The last value of `sipHash64(<sharding key>)` in the bucket."},
        {"shard", make_intrusive<DataTypeString>(), "Name of the shard that serves the bucket."},
        {"shard_replicas", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()),
            "Node IDs of the replicas of the shard. Empty for the shard `all` of the initial map, which every query node serves."},
    };
}

void StorageSystemBucketMap::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    const auto access = context->getAccess();
    const bool check_access_for_databases = !access->isGranted(AccessType::SHOW_TABLES);

    for (const auto & [database_name, database] : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
    {
        if (database->isExternal())
            continue;
        const bool check_access_for_tables = check_access_for_databases && !access->isGranted(AccessType::SHOW_TABLES, database_name);

        for (auto iterator = database->getTablesIterator(context, {}, /* skip_not_loaded */ true); iterator->isValid(); iterator->next())
        {
            auto table = castStorage<StorageSharedCatalogMergeTree>(iterator->table(), DeferredTable::Skip);
            if (!table)
                continue;
            if (check_access_for_tables && !access->isGranted(AccessType::SHOW_TABLES, database_name, iterator->name()))
                continue;

            const auto holder = table->getBucketMap();
            /// A table that is not activated has not loaded its map from the catalog yet (work item `P1.19`).
            if (!holder)
                continue;
            /// One consistent snapshot per table: the map and the oldest epoch are read under one lease.
            const auto lease = holder->acquire();
            const UInt64 oldest = holder->oldestEpochInUse();
            const auto & map = lease->map();
            for (UInt64 bucket = 0; bucket < map.bucketCount(); ++bucket)
            {
                const auto & shard = map.shardOfBucket(bucket);
                const auto hash_range = SharedCatalog::hashRangeOfBuckets(bucket, bucket, map.bucketCount());
                size_t i = 0;
                res_columns[i++]->insert(database_name);
                res_columns[i++]->insert(iterator->name());
                res_columns[i++]->insert(table->getStorageID().uuid);
                res_columns[i++]->insert(holder->path());
                res_columns[i++]->insert(holder->sharedName());
                res_columns[i++]->insert(map.epoch);
                res_columns[i++]->insert(oldest);
                res_columns[i++]->insert(table->shardingKey().toString());
                res_columns[i++]->insert(map.bucketCount());
                res_columns[i++]->insert(bucket);
                res_columns[i++]->insert(hash_range.min);
                res_columns[i++]->insert(hash_range.max);
                res_columns[i++]->insert(shard.name);
                Array replicas;
                replicas.reserve(shard.replicas.size());
                for (const auto & replica : shard.replicas)
                    replicas.push_back(replica);
                res_columns[i++]->insert(replicas);
            }
        }
    }
}

}

namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemBucketMap) }
