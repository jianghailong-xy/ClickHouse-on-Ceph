#include <Storages/System/StorageSystemMergeAssignments.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Access/ContextAccess.h>
#include <Columns/ColumnArray.h>
#include <Core/DecimalFunctions.h>
#include <Core/Field.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/MergeAssignment.h>
#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>
#include <Storages/StorageProxy.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>


namespace DB
{

ColumnsDescription StorageSystemMergeAssignments::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"database", make_intrusive<DataTypeString>(), "Name of the database."},
        {"table", make_intrusive<DataTypeString>(), "Name of the table."},
        {"uuid", make_intrusive<DataTypeUUID>(), "UUID of the table."},
        {"assignment", make_intrusive<DataTypeString>(), "Name of the assignment in `T/merges/queue` (`assignment-<seq>`)."},
        {"type", make_intrusive<DataTypeString>(), "Assignment type: `MERGE`, `MUTATE`, `TTL`, or `DROP_PATCHES`."},
        {"partition_id", make_intrusive<DataTypeString>(), "Partition of the source parts."},
        {"bucket", make_intrusive<DataTypeUInt32>(), "Bucket of the source parts."},
        {"result_part_name", make_intrusive<DataTypeString>(), "Planned name of the result part."},
        {"source_parts", make_intrusive<DataTypeArray>(make_intrusive<DataTypeUUID>()), "UUIDs of the source parts."},
        {"applied_patches", make_intrusive<DataTypeArray>(make_intrusive<DataTypeUUID>()), "UUIDs of the patch parts of lightweight updates that the merge applies to its source parts."},
        {"basis_position", make_intrusive<DataTypeUInt64>(), "Catalog position of the assignment's basis."},
        {"claimed", make_intrusive<DataTypeUInt8>(), "1 if a worker currently owns the assignment."},
        {"owner_node", make_intrusive<DataTypeString>(), "Node ID of the owner, empty if unclaimed."},
        {"owner_incarnation", make_intrusive<DataTypeUInt64>(), "Incarnation of the owner, 0 if unclaimed."},
        {"attempts", make_intrusive<DataTypeUInt64>(), "Failed or reassigned attempts of this assignment."},
        {"last_exception", make_intrusive<DataTypeString>(), "Last exception of a failed attempt, empty otherwise."},
        {"not_before", make_intrusive<DataTypeDateTime64>(3),
            "The assignment is not claimed before this time. Zero means it may be claimed at any time."},
        {"priority", make_intrusive<DataTypeUInt64>(), "Smaller is executed first."},
        {"estimated_bytes", make_intrusive<DataTypeUInt64>(), "Estimated size of the source parts in bytes."},
        {"estimated_rows", make_intrusive<DataTypeUInt64>(), "Estimated rows of the source parts."},
    };
}

void StorageSystemMergeAssignments::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalog::SystemMergeAssignments");
    const auto access = context->getAccess();
    const bool check_access_for_databases = !access->isGranted(AccessType::SHOW_TABLES);

    const String catalog_root = SharedCatalog::CatalogNode::rootFromConfig(context);
    zkutil::ZooKeeperPtr zookeeper;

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
            if (!table->getTailerIfActivated())
                continue;

            const auto table_uuid = table->getStorageID().uuid;
            const SharedCatalog::CatalogTablePaths paths(SharedCatalog::CatalogPaths::tablePath(catalog_root, table_uuid));

            if (!zookeeper)
                zookeeper = context->getZooKeeper();
            if (!zookeeper->exists(paths.mergeQueue()))
                continue;

            ZooKeeperWithFaultInjection zk(zookeeper);
            const auto queue = SharedCatalog::listMergeQueue(zk, paths);
            table->updateMergeQueueDepth(queue.size());

            for (const auto & queued : queue)
            {
                const auto & assignment = queued.assignment;
                size_t i = 0;
                res_columns[i++]->insert(database_name);
                res_columns[i++]->insert(iterator->name());
                res_columns[i++]->insert(table_uuid);
                res_columns[i++]->insert(queued.name);
                res_columns[i++]->insert(String(SharedCatalog::toString(assignment.type)));
                res_columns[i++]->insert(assignment.partition_id);
                res_columns[i++]->insert(assignment.bucket);
                res_columns[i++]->insert(assignment.result_part_name);
                Array sources;
                sources.reserve(assignment.source_parts.size());
                for (const auto & source : assignment.source_parts)
                    sources.push_back(source);
                res_columns[i++]->insert(sources);
                Array patches;
                patches.reserve(assignment.applied_patches.size());
                for (const auto & patch : assignment.applied_patches)
                    patches.push_back(patch);
                res_columns[i++]->insert(patches);
                res_columns[i++]->insert(assignment.basis_position);
                res_columns[i++]->insert(static_cast<UInt8>(assignment.isClaimed()));
                if (assignment.owner)
                {
                    res_columns[i++]->insert(assignment.owner->node);
                    res_columns[i++]->insert(assignment.owner->incarnation);
                }
                else
                {
                    res_columns[i++]->insert(String{});
                    res_columns[i++]->insert(UInt64{0});
                }
                res_columns[i++]->insert(assignment.attempts);
                res_columns[i++]->insert(assignment.last_exception);
                res_columns[i++]->insert(DecimalField<DateTime64>(static_cast<DateTime64>(assignment.not_before_ms), 3));
                res_columns[i++]->insert(assignment.priority);
                res_columns[i++]->insert(assignment.estimated_bytes);
                res_columns[i++]->insert(assignment.estimated_rows);
            }
        }
    }
}

}

namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemMergeAssignments) }
