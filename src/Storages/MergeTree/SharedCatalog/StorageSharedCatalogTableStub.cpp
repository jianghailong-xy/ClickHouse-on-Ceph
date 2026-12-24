#include <Storages/MergeTree/SharedCatalog/StorageSharedCatalogTableStub.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/MergeTree/SharedCatalog/CatalogAttachments.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/TableDefinition.h>
#include <Storages/MergeTree/SharedCatalog/TableLifecycle.h>
#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>

#include <algorithm>

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 insert_keeper_max_retries;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SCMT_TABLE_NOT_SERVED;
}

StorageSharedCatalogTableStub::StorageSharedCatalogTableStub(
    const StorageID & table_id_, String engine_name_, CreateTable create_table_, ContextPtr context_)
    : StorageTableProxy(table_id_, std::move(engine_name_))
    , WithContext(context_->getGlobalContext())
    , create_table(std::move(create_table_))
    , log(getLogger("StorageSharedCatalogTableStub (" + table_id_.getNameForLogs() + ")"))
{
}

StoragePtr StorageSharedCatalogTableStub::getNested() const
{
    if (auto loaded = getLoadedTable())
        return loaded;

    std::lock_guard lock(load_mutex);
    /// As the background task would, unless an attempt failed already: Keeper is then not available, the query fails at
    /// once, and the task retries.
    if (!getLoadedTable() && (shutdown_called || !load_error.empty() || !tryLoadUnlocked()))
        throw Exception(ErrorCodes::SCMT_TABLE_NOT_SERVED,
            "Table {} is not loaded: the node has no definition of it and has not read it from its catalog yet ({}); retry the query",
            getStorageID().getNameForLogs(), shutdown_called ? "the table is shut down" : load_error);
    return getLoadedTable();
}

bool StorageSharedCatalogTableStub::tryLoadUnlocked() const
{
    try
    {
        const auto table_id = getStorageID();
        /// The catalog is authoritative: there is no other source of the definition.
        const auto loaded = create_table(table_id, SharedCatalog::readDefinitionFromCatalog(getContext(), table_id.uuid));
        /// The activation starts in the background, as for a table loaded from a cached definition.
        loaded->startup();
        /// Nothing may follow that takes a lock of the database: from here on it may destroy the stand-in under its mutex.
        setLoadedTable(loaded);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot load the table from the definition in its catalog, retrying in the background: "
            "it does not serve until it is loaded");
        load_error = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
        return false;
    }
    load_error.clear();
    LOG_INFO(log, "The table is loaded with the definition of its catalog");
    return true;
}

void StorageSharedCatalogTableStub::runLoadTask()
{
    {
        std::lock_guard lock(load_mutex);
        if (shutdown_called || getLoadedTable() || tryLoadUnlocked())
            return;
    }
    load_task->scheduleAfter(load_retry_ms);
    load_retry_ms = std::min(load_retry_ms * 2, StorageSharedCatalogMergeTree::ACTIVATION_RETRY_MAX_MS);
}

void StorageSharedCatalogTableStub::startup()
{
    load_retry_ms = StorageSharedCatalogMergeTree::ACTIVATION_RETRY_MIN_MS;
    load_task = getContext()->getSchedulePool()->createTask(
        getStorageID(), getStorageID().getFullTableName() + " (SharedCatalog definition)", [this] { runLoadTask(); });
    load_task->schedule();
}

void StorageSharedCatalogTableStub::shutdown(bool is_drop)
{
    if (load_task)
        load_task->deactivate();
    {
        std::lock_guard lock(load_mutex);
        shutdown_called = true;
    }
    if (auto loaded = getLoadedTable())
        loaded->shutdown(is_drop);
}

void StorageSharedCatalogTableStub::updateExternalDynamicMetadataIfExists(ContextPtr query_context)
{
    getNested()->updateExternalDynamicMetadataIfExists(query_context);
}

Strings StorageSharedCatalogTableStub::getDataPaths() const
{
    const auto loaded = getLoadedTable();
    return loaded ? loaded->getDataPaths() : Strings{};
}

IStorage::ColumnSizeByName StorageSharedCatalogTableStub::getColumnSizes() const
{
    const auto loaded = getLoadedTable();
    return loaded ? loaded->getColumnSizes() : ColumnSizeByName{};
}

void StorageSharedCatalogTableStub::checkTableCanBeDropped(ContextPtr query_context) const
{
    if (const auto loaded = getLoadedTable())
        loaded->checkTableCanBeDropped(query_context);
}

void StorageSharedCatalogTableStub::checkTableSizeBelowDropLimit(ContextPtr query_context) const
{
    if (const auto loaded = getLoadedTable())
        loaded->checkTableSizeBelowDropLimit(query_context);
}

void StorageSharedCatalogTableStub::drop()
{
    SharedCatalog::MetadataCache::remove(getStorageID().uuid);
}

void StorageSharedCatalogTableStub::markDroppedInCatalog(const String & entry) const
{
    using namespace SharedCatalog;
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogTableStub::markDroppedInCatalog");
    const auto node = CatalogNode::get(getContext());
    node->checkNotZombie();
    const auto database = DatabaseCatalog::instance().getDatabase(getStorageID().database_name);
    CatalogAttachments::dropAttachmentAndMarkDropped(
        makeCatalogZooKeeperGetter(node, getContext(), "StorageSharedCatalogTableStub::markDroppedInCatalog", log),
        CatalogTablePaths(CatalogPaths::tablePath(node->root(), getStorageID().uuid)), CatalogAttachments::databaseOwner(*database), entry,
        getContext()->getSettingsRef()[Setting::insert_keeper_max_retries], log);
}

void StorageSharedCatalogTableStub::undropInCatalog() const
{
    using namespace SharedCatalog;
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogTableStub::undropInCatalog");
    const auto node = CatalogNode::get(getContext());
    node->checkNotZombie();
    TableLifecycle::markUndropped(
        makeCatalogZooKeeperGetter(node, getContext(), "StorageSharedCatalogTableStub::undropInCatalog", log),
        CatalogTablePaths(CatalogPaths::tablePath(node->root(), getStorageID().uuid)), /*entry=*/ "",
        getContext()->getSettingsRef()[Setting::insert_keeper_max_retries], log);
    const auto database = DatabaseCatalog::instance().getDatabase(getStorageID().database_name);
    CatalogAttachments::registerAttachment(
        makeCatalogZooKeeperGetter(node, getContext(), "StorageSharedCatalogTableStub::undropInCatalog", log),
        CatalogTablePaths(CatalogPaths::tablePath(node->root(), getStorageID().uuid)), CatalogAttachments::databaseOwner(*database),
        /*can_register=*/ {}, getContext()->getSettingsRef()[Setting::insert_keeper_max_retries], log);
}

bool isSharedCatalogTable(const StoragePtr & table)
{
    if (const auto * stand_in = dynamic_cast<const StorageTableProxy *>(table.get()))
        return SharedCatalog::TableDefinition::isSharedCatalogEngine(stand_in->getEngineName());
    /// No other proxy has such a table behind it.
    return dynamic_cast<const StorageSharedCatalogMergeTree *>(table.get()) != nullptr;
}

void rejectOnClusterForSharedCatalogTable(const StoragePtr & table, const String & cluster, const ContextPtr & context)
{
    const bool on_cluster
        = !cluster.empty() || (context->isDDLOrOnClusterInternal() && !context->getClientInfo().is_replicated_database_internal);
    if (!on_cluster || !isSharedCatalogTable(table))
        return;
    /// `getName` of a table that is not loaded yet is not its engine.
    const auto * stand_in = dynamic_cast<const StorageTableProxy *>(table.get());
    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "`ON CLUSTER` is not supported for an `ALTER`, `DELETE` or `UPDATE` of table {} with the engine {}: the change is committed to the "
        "shared catalog of the table and is in effect on every node already. Run the query on one node without `ON CLUSTER`",
        table->getStorageID().getNameForLogs(), stand_in ? stand_in->getEngineName() : table->getName());
}

}
