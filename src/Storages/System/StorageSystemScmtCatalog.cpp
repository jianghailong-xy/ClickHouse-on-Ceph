#include <Storages/System/StorageSystemScmtCatalog.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Access/ContextAccess.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>
#include <Storages/StorageProxy.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>


namespace DB
{

namespace
{

/// The number of entries of `T/log` from `next` on, or nullopt if there is no log. The entries that are not truncated are
/// consecutive, but GC deletes the truncated ones at any time, so the number of children says nothing about the tip: search it.
std::optional<UInt64> logEntriesFrom(
    zkutil::ZooKeeper & zookeeper,
    const SharedCatalog::CatalogTablePaths & paths,
    UInt64 next)
{
    String snapshot;
    if (!zookeeper.exists(paths.log()) || !zookeeper.tryGet(paths.snapshot(), snapshot))
        return std::nullopt;
    /// The pointer in Keeper, not that of the applier, which does not know of a truncation while it lags.
    const UInt64 start = std::max(next, SharedCatalog::CatalogSnapshotPointer::parse(snapshot).truncated_below);
    const auto has = [&](UInt64 count) { return count == 0 || zookeeper.exists(paths.logEntry(start + count - 1)); };
    UInt64 present = 0;
    UInt64 absent = 1;
    while (has(absent))
    {
        present = absent;
        absent *= 2;
    }
    while (absent - present > 1)
    {
        const UInt64 middle = present + (absent - present) / 2;
        (has(middle) ? present : absent) = middle;
    }
    return start - next + present;
}

}

ColumnsDescription StorageSystemScmtCatalog::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"database", make_intrusive<DataTypeString>(), "Name of the database."},
        {"table", make_intrusive<DataTypeString>(), "Name of the table."},
        {"uuid", make_intrusive<DataTypeUUID>(), "UUID of the table."},
        {"catalog_path", make_intrusive<DataTypeString>(), "The table's root `T` in the catalog (`R/tables/<uuid>`)."},
        {"status", make_intrusive<DataTypeString>(),
            "Status of the catalog log applier: `running`, `truncated` (the log was truncated past the applied position; "
            "serving stops until a snapshot is loaded), `log_lost` (Keeper no longer has the last applied entry identity; "
            "serving stops until a snapshot is loaded), `purging` (the table is being purged), or `failed_closed` "
            "(an unsupported format version or a corrupted record)."},
        {"applied_position", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "End sequence number of the last applied log group. NULL before the `CREATE_TABLE` group is applied."},
        {"next_expected_sequence", make_intrusive<DataTypeUInt64>(), "Sequence number of the log entry the applier waits for."},
        {"snapshot_position", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "Position of the latest snapshot pointer `T/snapshot` the applier saw."},
        {"snapshot_root", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()),
            "Object name of the latest snapshot, empty when no snapshot was published yet."},
        {"truncated_below", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "Entries below this position were removed from the log by snapshot truncation."},
        {"lag", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "Log entries committed past the applied position (the end of `T/log` minus `next_expected_sequence`). "
            "NULL when `T/log` cannot be stat'ed (for example the table is being purged)."},
        {"skipped_groups", make_intrusive<DataTypeUInt64>(),
            "Log groups the applier skipped because a defense-in-depth check of protocol section 5.3 failed."},
        {"skipped_group_headers", make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>()),
            "Header sequence numbers of the skipped groups."},
        {"skipped_group_reasons", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()),
            "Why each skipped group was skipped."},
        {"session_reestablishments", make_intrusive<DataTypeUInt64>(),
            "Keeper sessions the applier re-established while tailing the log."},
        {"fatal_error_code", make_intrusive<DataTypeInt32>(), "Error code of a fail-closed stop, 0 otherwise."},
        {"fatal_error_message", make_intrusive<DataTypeString>(), "Error message of a fail-closed stop, empty otherwise."},
    };
}

void StorageSystemScmtCatalog::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    /// Keeper requests of a query thread have no component otherwise (`zookeeper_enforce_component_name`).
    auto component_guard = Coordination::setCurrentComponent("SharedCatalog::SystemScmtCatalog");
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

            /// A table that is not activated has no applier yet (work item `P1.19`); it gets no row rather than
            /// being activated by a system table read.
            const auto * tailer = table->getTailerIfActivated();
            if (!tailer)
                continue;

            const auto table_uuid = table->getStorageID().uuid;
            const SharedCatalog::CatalogTablePaths paths(SharedCatalog::CatalogPaths::tablePath(catalog_root, table_uuid));

            /// The lag is the only field that needs Keeper.
            if (!zookeeper)
                zookeeper = context->getZooKeeper();
            const auto lag = logEntriesFrom(*zookeeper, paths, tailer->nextExpectedSequence());

            const auto status = tailer->status();
            const auto snapshot = tailer->latestSnapshot();
            const auto skipped = tailer->skippedGroups();

            size_t i = 0;
            res_columns[i++]->insert(database_name);
            res_columns[i++]->insert(iterator->name());
            res_columns[i++]->insert(table_uuid);
            res_columns[i++]->insert(paths.root);
            const char * status_name = "running";
            if (status == SharedCatalog::CatalogTailerStatus::Truncated)
                status_name = "truncated";
            else if (status == SharedCatalog::CatalogTailerStatus::LogLost)
                status_name = "log_lost";
            else if (status == SharedCatalog::CatalogTailerStatus::Purging)
                status_name = "purging";
            else if (status == SharedCatalog::CatalogTailerStatus::FailedClosed)
                status_name = "failed_closed";
            res_columns[i++]->insert(status_name);
            if (const auto applied = tailer->appliedPosition())
                res_columns[i++]->insert(*applied);
            else
                res_columns[i++]->insertDefault();
            res_columns[i++]->insert(tailer->nextExpectedSequence());
            if (snapshot)
            {
                res_columns[i++]->insert(snapshot->position);
                res_columns[i++]->insert(snapshot->root);
                res_columns[i++]->insert(snapshot->truncated_below);
            }
            else
            {
                res_columns[i++]->insertDefault();
                res_columns[i++]->insertDefault();
                res_columns[i++]->insertDefault();
            }
            if (lag)
                res_columns[i++]->insert(*lag);
            else
                res_columns[i++]->insertDefault();
            res_columns[i++]->insert(skipped.size());
            Array headers;
            Array reasons;
            headers.reserve(skipped.size());
            reasons.reserve(skipped.size());
            for (const auto & group : skipped)
            {
                headers.push_back(group.header_sequence);
                reasons.push_back(group.reason);
            }
            res_columns[i++]->insert(headers);
            res_columns[i++]->insert(reasons);
            res_columns[i++]->insert(tailer->sessionReestablishments());
            res_columns[i++]->insert(tailer->fatalErrorCode());
            res_columns[i++]->insert(tailer->fatalErrorMessage());
        }
    }
}

}

namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemScmtCatalog) }
