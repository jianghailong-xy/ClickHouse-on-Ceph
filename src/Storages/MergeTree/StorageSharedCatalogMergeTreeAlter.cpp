/// The catalog-authoritative `ALTER` of `SharedCatalogMergeTree` (work item `P2.7`, design sections 5.12, 9.2): the query side
/// (`M-ALTER`, `alter_sync`), and what every node does when it applies an `ALTER_METADATA` group: it takes the metadata of
/// the catalog into use together with the working set, rewrites its local copies, and publishes its position.

#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>

#include <Common/Exception.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/Defines.h>
#include <Core/Settings.h>
#include <DataTypes/NestedUtils.h>
#include <Databases/DDLDependencyVisitor.h>
#include <Databases/DDLLoadingDependencyVisitor.h>
#include <Databases/DatabasesCommon.h>
#include <Databases/IDatabase.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/QueryMetadataCache.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <Storages/AlterCommands.h>
#include <Storages/MergeTree/MergeTreeBackgroundExecutor.h>
#include <Storages/MergeTree/MergeTreeMutationEntry.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeTableMetadata.h>
#include <Storages/MergeTree/SharedCatalog/AlterCommit.h>
#include <Storages/MergeTree/SharedCatalog/BucketMap.h>
#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>
#include <Storages/MergeTree/SharedCatalog/TableDefinition.h>
#include <Storages/MutationCommands.h>
#include <Storages/Statistics/Statistics.h>

#include <Poco/Event.h>

#include <algorithm>
#include <ranges>
#include <string_view>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int READONLY_SETTING;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNFINISHED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace Setting
{
    extern const SettingsBool allow_suspicious_primary_key;
    extern const SettingsUInt64 alter_sync;
    extern const SettingsUInt64 insert_keeper_max_retries;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsBool materialize_ttl_after_modify;
    extern const SettingsInt64 replication_wait_for_inactive_replica_timeout;
    extern const SettingsUInt64 scmt_min_catalog_version;
    extern const SettingsUInt64 scmt_min_catalog_version_timeout_ms;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 max_parts_per_commit;
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace
{

/// How long an `ALTER` waits for this node to apply its own commit.
constexpr UInt64 APPLY_OWN_ALTER_TIMEOUT_MS = 300'000;

/// A query that waits for the other nodes looks at this interval whether it was cancelled.
constexpr UInt64 READERS_WAIT_RECHECK_MS = 1'000;

/// How long one attempt of the background task waits for the DDL guard of the table, and the delay before the next one.
constexpr UInt64 PERSIST_DDL_GUARD_TIMEOUT_MS = 1'000;
constexpr UInt64 METADATA_TASK_RETRY_MS = 1'000;

/// Settings that are part of the identity of the table: the place of its data and who merges it are read when the table is
/// created or loaded, and the catalog and the parts depend on them. So do the settings of its bucket map (`checkAlterIsPossible`).
constexpr std::string_view IMMUTABLE_SETTINGS[] = {
    "disk", "merges_executor", "storage_policy", "table_disk",
};

/// The settings marked safe (design section 9.2): they decide when something happens (merges, throttling, retries, expiry) or, for
/// `manifest_inline_value_max_bytes`, where in its object a manifest has a small file, which every reader finds, and
/// nothing about the content or the format of a part, so a part written before the change is valid after it. Any other
/// setting changes the layout, which costs the inserts and merges in flight a retry (fail closed).
constexpr std::string_view METADATA_ONLY_SETTINGS[] = {
    "async_insert",
    "blobset_owner_timeout",
    "count_affected_rows_in_mutations",
    "delay_merges_after_startup_seconds",
    "empty_parts_lifetime",
    "finished_mutations_to_keep",
    "inactive_parts_to_delay_insert",
    "inactive_parts_to_throw_insert",
    "lock_acquire_timeout_for_background_operations",
    "manifest_inline_value_max_bytes",
    "max_avg_part_size_for_too_many_parts",
    "max_bytes_to_merge_at_max_space_in_pool",
    "max_bytes_to_merge_at_min_space_in_pool",
    "max_concurrent_queries",
    "max_delay_to_insert",
    "max_delay_to_mutate_ms",
    "max_merge_attempts",
    "max_merge_selecting_sleep_ms",
    "max_number_of_merges_with_ttl_in_pool",
    "max_partitions_to_read",
    "max_parts_in_total",
    "max_parts_per_commit",
    "max_parts_to_merge_at_once",
    "max_replicated_merges_in_queue",
    "max_replicated_merges_with_ttl_in_queue",
    "max_replicated_mutations_in_queue",
    "merge_failure_backoff_initial_ms",
    "merge_failure_backoff_max_ms",
    "merge_selecting_sleep_ms",
    "merge_with_recompression_ttl_timeout",
    "merge_with_ttl_timeout",
    "min_age_to_force_merge_on_partition_only",
    "min_age_to_force_merge_seconds",
    "min_delay_to_insert_ms",
    "min_delay_to_mutate_ms",
    "min_marks_to_honor_max_concurrent_queries",
    "min_parts_to_merge_at_once",
    "number_of_free_entries_in_pool_to_execute_mutation",
    "number_of_free_entries_in_pool_to_execute_optimize_entire_partition",
    "number_of_free_entries_in_pool_to_lower_max_size_of_merge",
    "number_of_mutations_to_delay",
    "number_of_mutations_to_throw",
    "old_parts_lifetime",
    "orphan_grace",
    "parts_to_delay_insert",
    "parts_to_throw_insert",
    "remove_empty_parts",
    "remove_unused_patch_parts",
    "replicated_deduplication_window",
    "replicated_deduplication_window_for_async_inserts",
    "replicated_deduplication_window_seconds",
    "replicated_deduplication_window_seconds_for_async_inserts",
    "session_loss_query_grace",
};

bool isMetadataOnlySetting(const String & name)
{
    return std::ranges::contains(METADATA_ONLY_SETTINGS, std::string_view(name));
}

ASTPtr parseDefinition(const String & definition)
{
    ParserCreateQuery parser;
    return parseQuery(parser, definition, /*max_query_size=*/ 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
}

}

void StorageSharedCatalogMergeTree::checkAlterIsPossible(const AlterCommands & commands, ContextPtr query_context) const
{
    const auto settings = getSettings();
    std::unique_ptr<MergeTreeSettings> defaults;
    const auto check = [&](const String & name, const Field & new_value)
    {
        bool is_changed = std::ranges::contains(IMMUTABLE_SETTINGS, std::string_view(name)) && new_value != settings->get(name);
        if (name == "bucket_count" || name == "shared_bucket_map")
        {
            /// The map of the table has the values that it was created with. If its statement does not name a setting, `settings` has
            /// the default of this server, which can be another one: a statement with that value would not match the map.
            getTailer();
            is_changed = name == "bucket_count" ? SettingFieldUInt64{new_value}.value != bucket_map->bucketCount()
                                                : SettingFieldString{new_value}.value != bucket_map->sharedName();
        }
        if (is_changed)
            throw Exception(ErrorCodes::READONLY_SETTING, "Setting '{}' is readonly for storage '{}'", name, getName());
        if (name == "sharding_key" && SharedCatalog::ShardingKey(SettingFieldString{new_value}.value) != sharding_key)
            throw Exception(ErrorCodes::READONLY_SETTING,
                "Setting '{}' is readonly for storage '{}': the sharding key of a table is set when it is created", name, getName());
        if (name == "serialization_spill_to_part_disk_only" && SettingFieldBool{new_value}.value)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Setting '{}' is not supported for storage '{}'", name, getName());
        if (name == "max_parts_per_commit" && SettingFieldUInt64{new_value}.value == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The `max_parts_per_commit` setting must be positive");
        if (name == "manifest_inline_value_max_bytes")
            checkManifestInlineValueMaxBytes(SettingFieldUInt64{new_value}.value);
    };
    for (const auto & command : commands)
    {
        if (command.ignore)
            continue;
        if (command.type == AlterCommand::MODIFY_SETTING)
        {
            for (const auto & change : command.settings_changes)
                check(change.name, change.value);
        }
        else if (command.type == AlterCommand::RESET_SETTING)
        {
            for (const auto & name : command.settings_resets)
            {
                if (!MergeTreeSettings::hasBuiltin(name))
                    continue;
                if (!defaults)
                    defaults = getDefaultSettings();
                /// Without the setting in its statement a table has no sharding key, whatever the default of the server is.
                check(name, name == "sharding_key" ? Field(String()) : defaults->get(name));
            }
        }
    }
    const auto metadata_snapshot = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ false);
    sharding_key.checkAlter(commands, *metadata_snapshot, query_context);
    MergeTreeData::checkAlterIsPossible(commands, query_context);
}

StorageInMemoryMetadata StorageSharedCatalogMergeTree::buildMetadataFromCatalog(
    const SharedCatalog::CatalogTableMetadataText & text, UInt64 metadata_version, const StorageInMemoryMetadata & old_metadata) const
{
    if (text.definition.empty())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The metadata version {} of table {} in its catalog has no definition",
            metadata_version, getStorageID().getNameForLogs());
    const ASTPtr definition_ast = parseDefinition(text.definition);
    const auto * definition = definition_ast->as<ASTCreateQuery>();
    if (!definition || !definition->storage)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The definition of table {} in its catalog is not a definition of a table: {}",
            getStorageID().getNameForLogs(), text.definition);

    /// As `ReplicatedMergeTree` applies an `ALTER` of another replica. Fails if a part of the metadata that no `ALTER` can change
    /// differs.
    auto columns = ColumnsDescription::parse(text.columns);
    const auto from_catalog = ReplicatedMergeTreeTableMetadata::parseAndNormalize(
        text.table_metadata, columns, old_metadata.add_minmax_index_for_numeric_columns, old_metadata.add_minmax_index_for_string_columns,
        getContext());
    const auto diff = ReplicatedMergeTreeTableMetadata(*this, std::make_shared<StorageInMemoryMetadata>(old_metadata))
        .checkAndFindDiff(from_catalog, old_metadata.columns, old_metadata.virtuals, getStorageID().getNameForLogs(), getContext());
    StorageInMemoryMetadata result = diff.getNewMetadata(columns, old_metadata.virtuals, getContext(), old_metadata);

    /// The settings and the comment are in the definition alone.
    ASTPtr settings_changes;
    if (definition->storage->settings)
    {
        settings_changes = definition->storage->settings->clone();
    }
    else
    {
        auto no_changes = make_intrusive<ASTSetQuery>();
        no_changes->is_standalone = false;
        settings_changes = std::move(no_changes);
    }
    result.setSettingsChanges(settings_changes);
    result.setComment(definition->comment ? definition->comment->as<ASTLiteral &>().value.safeGet<String>() : "");
    result.setMetadataVersion(static_cast<int32_t>(metadata_version));

    /// Derived by each node from `auto_statistics_types`, they are not in the catalog.
    addImplicitStatistics(result.columns, getNewImplicitStatisticsTypes(result, *getSettings()).first);
    return result;
}

std::optional<UInt64> StorageSharedCatalogMergeTree::getMutationBlockingAlter(
    const AlterCommands & commands, const SharedCatalog::CatalogState & state) const
{
    if (commands.isSettingsAlter() || commands.isCommentAlter())
        return std::nullopt;

    const auto & pending = state.pendingMutations();
    const bool has_rename = std::ranges::any_of(commands, [](const AlterCommand & command) { return command.type == AlterCommand::RENAME_COLUMN; });
    for (const auto & [version, mutation] : pending | std::views::reverse)
    {
        if (has_rename || parseMutationCommands(mutation)->containBarrierCommand())
            return version;
    }
    return std::nullopt;
}

std::optional<SharedCatalog::AlterPlan> StorageSharedCatalogMergeTree::planAlter(
    const AlterCommands & commands, const SharedCatalog::CatalogState & state, const ContextPtr & query_context)
{
    /// The table's metadata and pending mutations are then those of `state` or newer.
    syncWorkingSet();
    if (auto metadata_cache = query_context->getQueryMetadataCache())
        metadata_cache->clear();

    const auto metadata_snapshot = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
    if (static_cast<UInt64>(metadata_snapshot->getMetadataVersion()) != state.metadataVersion())
        return std::nullopt;
    try
    {
        /// As `StorageMergeTree::alter`: a read-only table accepts only an `ALTER` of nothing but settings, which can turn
        /// `table_readonly` off.
        const bool only_settings = std::ranges::all_of(commands, [](const AlterCommand & command)
        {
            return command.type == AlterCommand::MODIFY_SETTING || command.type == AlterCommand::RESET_SETTING;
        });
        if (!only_settings)
            assertNotReadonly(ReadonlyCheck::Applied);
        return planAlterOfMetadata(commands, state, metadata_snapshot, query_context);
    }
    catch (...)
    {
        /// The checks read the metadata and the settings of the table several times: a concurrent `ALTER` can be applied in
        /// between, and the error says nothing about either metadata.
        if (installed_metadata_version.load(std::memory_order_acquire) != state.metadataVersion())
            return std::nullopt;
        throw;
    }
}

void StorageSharedCatalogMergeTree::checkSortingKeyColumnsAreKept(
    const StorageInMemoryMetadata & old_metadata, const StorageInMemoryMetadata & new_metadata) const
{
    if (merging_params.mode == MergingParams::Ordinary)
        return;

    /// Rows that differ only in a removed column get equal keys. A part merged with the old key has a non-zero level, so `FINAL`
    /// and the merges would trust it to have no such rows and would not collapse them. The level is in the catalog record of the
    /// part, and an `ALTER` does not change the records.
    const auto new_columns = new_metadata.getSortingKeyColumns();
    for (const auto & column : old_metadata.getSortingKeyColumns())
    {
        if (!std::ranges::contains(new_columns, column))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Cannot remove {} from the sorting key of a {} table: the parts that were already merged with the old sorting key "
                "can have several rows with the same new key, and `FINAL` and merges would not collapse them. "
                "Create a new table with the wanted sorting key and copy the data into it with `INSERT SELECT`",
                backQuote(column), getName());
    }
}

SharedCatalog::AlterPlan StorageSharedCatalogMergeTree::planAlterOfMetadata(
    const AlterCommands & commands, const SharedCatalog::CatalogState & state, const StorageMetadataPtr & metadata_snapshot,
    const ContextPtr & query_context)
{
    using namespace SharedCatalog;
    const auto & query_settings = query_context->getSettingsRef();
    const auto table_id = getStorageID();
    const auto old_settings = getSettings();
    const bool share_nested_offsets = (*old_settings)[MergeTreeSetting::share_nested_offsets];

    /// The interpreter prepared and checked the commands for the metadata the table had then. What `prepare` derived from
    /// that metadata is removed first; the name of a subcolumn, which it split in two, is put together again.
    AlterCommands prepared = commands;
    for (auto & command : prepared)
    {
        command.ignore = false;
        if (command.add_enum_values)
            command.data_type = nullptr;
        if (!command.subcolumn_name.empty())
        {
            command.column_name = Nested::concatenateName(command.column_name, command.subcolumn_name);
            command.subcolumn_name.clear();
        }
    }
    prepared.validate(shared_from_this(), query_context);
    prepared.prepare(*metadata_snapshot, share_nested_offsets);
    checkAlterIsPossible(prepared, query_context);

    StorageInMemoryMetadata new_metadata = *metadata_snapshot;
    MutationCommands conversion = prepared.getMutationCommands(
        new_metadata, query_settings[Setting::materialize_ttl_after_modify], query_context, /*with_alters=*/ false, share_nested_offsets);
    if (!conversion.empty())
    {
        stopDelayingMergesAfterStartup();
        delayMutationOrThrowIfNeeded(nullptr, query_context);
    }

    const auto settings_defaults = getDefaultSettings();
    removeImplicitStatistics(new_metadata.columns);
    prepared.apply(new_metadata, query_context, share_nested_offsets, settings_defaults.get());
    addImplicitStatistics(new_metadata.columns, getNewImplicitStatisticsTypes(new_metadata, *old_settings).first);

    checkSortingKeyColumnsAreKept(*metadata_snapshot, new_metadata);
    sharding_key.checkDependenciesAreKept(*metadata_snapshot, new_metadata, query_context);
    sharding_key.check(new_metadata, merging_params, query_context);
    if (!query_settings[Setting::allow_suspicious_primary_key] && sortingKeyChanged(metadata_snapshot->sorting_key, new_metadata.sorting_key))
        verifySortingKey(new_metadata.sorting_key);
    if (const auto settings_changes = new_metadata.getSettingsChanges())
    {
        auto changes = settings_changes->as<ASTSetQuery &>().changes;
        MergeTreeSettings::resolveDiskSetting(changes, getContext(), /*is_loading_from_existing_metadata=*/ true);
        auto new_settings = getDefaultSettings();
        new_settings->applyChanges(changes, getContext(), /*is_loading_from_existing_metadata=*/ true);
        new_settings->sanityCheck(getContext()->getMergeMutateExecutor()->getMaxTasksCount(), getContext()->wasBackgroundPoolAutoLowered());
    }

    /// The statement of the table on every node, and its dependencies: after the commit it is too late to refuse them.
    checkMetadataDoesNotExceedMaxQuerySize(table_id, new_metadata, query_context);
    {
        const auto database = DatabaseCatalog::instance().getDatabase(table_id.database_name);
        const ASTPtr create = database->getCreateTableQuery(table_id.table_name, getContext());
        applyMetadataChangesToCreateQuery(create, new_metadata, query_context);
        const auto dependencies = getDependenciesFromCreateQuery(
            getContext()->getGlobalContext(), table_id.getQualifiedName(), create, query_context->getCurrentDatabase());
        const auto loading_dependencies
            = getLoadingDependenciesFromCreateQuery(getContext()->getGlobalContext(), table_id.getQualifiedName(), create);
        DatabaseCatalog::instance().checkTableCanBeAddedWithNoCyclicDependencies(
            table_id.getQualifiedName(), dependencies.dependencies, loading_dependencies);
    }

    const auto old_text = CatalogTableMetadataText::parse(state.metadata());
    CatalogTableMetadataText new_text;
    new_text.table_metadata = ReplicatedMergeTreeTableMetadata(*this, std::make_shared<StorageInMemoryMetadata>(new_metadata)).toString();
    new_text.columns = new_metadata.getColumns().toString(true);
    {
        /// A catalog created before work item `P1.19` has no definition: the table has it from its own statement.
        const ASTPtr definition = parseDefinition(old_text.definition.empty() ? getCatalogDefinition() : old_text.definition);
        applyMetadataChangesToCreateQuery(definition, new_metadata, query_context);
        new_text.definition = TableDefinition::fromCreateQuery(definition->as<ASTCreateQuery &>());
    }

    /// What a node builds from the text must be the metadata planned here, or the nodes would diverge (fail closed).
    const auto built = std::make_shared<StorageInMemoryMetadata>(buildMetadataFromCatalog(new_text, state.metadataVersion() + 1, *metadata_snapshot));
    if (ReplicatedMergeTreeTableMetadata(*this, built).toString() != new_text.table_metadata
        || built->getColumns().toString(true) != new_text.columns)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The metadata of table {} after the `ALTER` is not reproduced from its text: planned {}\n{}\nbuilt {}\n{}",
            table_id.getNameForLogs(), new_text.table_metadata, new_text.columns,
            ReplicatedMergeTreeTableMetadata(*this, built).toString(), built->getColumns().toString(true));

    AlterPlan plan;
    plan.metadata = new_text.serialize();
    plan.layout_changing = !conversion.empty() || !prepared.isMetadataOnly(isMetadataOnlySetting);
    if (!conversion.empty())
    {
        /// The log entry names exactly the partitions resolved here: no node evaluates a partition expression again.
        resolvePartitionIdsOfScopedCommands(conversion, query_context);
        WriteBufferFromOwnString buf;
        conversion.writeText(buf, /*with_pure_metadata_commands=*/ false);
        plan.conversion_commands = buf.str();
    }
    return plan;
}

void StorageSharedCatalogMergeTree::alter(
    const AlterCommands & commands, ContextPtr query_context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard)
{
    using namespace SharedCatalog;
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::alter");
    auto & catalog_tailer = getTailer();
    catalog_node->checkNotZombie();

    AlterCommitRequest request;
    request.table_root = catalog_paths->root;
    request.issuer_node = catalog_node->registry().nodeId();
    request.issuer_incarnation = catalog_node->registry().incarnation();
    request.commit_id = UUIDHelpers::generateV4();

    const auto & query_settings = query_context->getSettingsRef();

    /// As in `StorageMergeTree::alter`, the DDL guard is not held while a mutation runs.
    const auto wait_for_mutation_unguarded = [&](UInt64 version)
    {
        LOG_DEBUG(log, "The `ALTER` waits for mutation {}: columns cannot be renamed at the same time as other changes", version);
        const bool reacquire = ddl_guard != nullptr;
        ddl_guard.reset();
        waitForMutation(version, MergeTreeMutationEntry::versionToFileName(version));
        if (reacquire)
            ddl_guard = DatabaseCatalog::instance().getDDLGuardForStorage(shared_from_this(), query_settings[Setting::lock_acquire_timeout]);
    };
    /// Before the commit, so that this wait is not one of its attempts.
    if (catalog_tailer.syncAndApplyToTip() == CatalogTailerStatus::Running)
    {
        if (const auto version = getMutationBlockingAlter(commands, catalog_tailer.stateSnapshot()))
            wait_for_mutation_unguarded(*version);
    }

    AlterCommit commit(
        std::move(request), makeCatalogZooKeeperGetter(catalog_node, query_context, "StorageSharedCatalogMergeTree::alter"), catalog_tailer,
        [&](const CatalogState & state) -> std::optional<AlterPlan>
        {
            /// A mutation committed after `state` changes the mutation fence, which the commit checks.
            if (const auto version = getMutationBlockingAlter(commands, state))
            {
                wait_for_mutation_unguarded(*version);
                return std::nullopt;
            }
            return planAlter(commands, state, query_context);
        },
        query_settings[Setting::insert_keeper_max_retries]);
    const auto result = commit.run();
    if (!result.committed)
    {
        LOG_INFO(log, "The `ALTER` changes nothing in the metadata version {} of the table", result.metadata_version);
        return;
    }
    LOG_INFO(log, "Committed metadata version {} at catalog position {} ({}{}; basis {}, {} attempts, {} unknown outcomes, {} new bases{})",
        result.metadata_version, result.position, result.layout_changing ? "layout-changing" : "metadata-only",
        result.has_conversion ? ", with a conversion of the parts" : "", result.basis, result.attempts, result.unknown_outcomes,
        result.new_bases, result.resolved_by_log ? ", resolved by the log" : "");

    /// The query returns once this node uses the new metadata.
    const auto wait = catalog_tailer.waitForPosition(result.position, APPLY_OWN_ALTER_TIMEOUT_MS);
    if (wait != CatalogWaitResult::Reached)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "The `ALTER` was committed to the catalog of table {} at position {}, but this node did not apply it (wait result {})",
            getStorageID().getNameForLogs(), result.position, static_cast<int>(wait));
    syncWorkingSet();
    /// The query holds the DDL guard of the table, so the copies are rewritten here. The `ALTER` is committed already: if that
    /// fails, the background task does it.
    if (ddl_guard)
    {
        try
        {
            persistCatalogMetadata();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot write the new metadata of the table to the disk of the node, retrying in the background");
        }
    }
    metadata_task->schedule();
    background_operations_assignee.trigger();

    /// Further `ALTER`s are serialized by the catalog.
    table_lock_holder.unlock();
    ddl_guard.reset();

    const UInt64 alter_sync = query_settings[Setting::alter_sync];
    if (alter_sync >= 2)
        waitForReadersToApply(result.position, query_context);
    if (alter_sync >= 1 && result.has_conversion)
        waitForMutation(result.mutationVersion(), MergeTreeMutationEntry::versionToFileName(result.mutationVersion()));
}

void StorageSharedCatalogMergeTree::waitForReadersToApply(UInt64 position, const ContextPtr & query_context)
{
    using namespace SharedCatalog;

    /// 0 does not wait, a negative value waits without a limit, as for `ReplicatedMergeTree`.
    const Int64 timeout_sec = query_context->getSettingsRef()[Setting::replication_wait_for_inactive_replica_timeout];
    if (timeout_sec == 0)
        return;

    LOG_DEBUG(log, "Waiting until every reader of the table applied catalog position {}", position);
    const auto process_list_element = query_context->getProcessListElementSafe();
    const auto get_zookeeper = makeCatalogZooKeeperGetter(catalog_node, query_context, "StorageSharedCatalogMergeTree::waitForReadersToApply");
    Stopwatch watch;
    String watched_path;
    auto event = std::make_shared<Poco::Event>();
    while (true)
    {
        if (shutting_down.load(std::memory_order_acquire))
            throw Exception(ErrorCodes::UNFINISHED,
                "The `ALTER` of table {} was committed at catalog position {}, but the table was shut down while the query waited for the other nodes",
                getStorageID().getNameForLogs(), position);
        if (process_list_element)
            process_list_element->checkTimeLimit();

        String lagging;
        String lagging_path;
        size_t lagging_count = 0;
        try
        {
            const auto zookeeper = get_zookeeper();
            for (const auto & [reader_id, record] : listReaders(*zookeeper, *catalog_paths))
            {
                if (record.positions.applied >= position)
                    continue;
                ++lagging_count;
                if (lagging_path.empty())
                    lagging_path = catalog_paths->reader(reader_id);
                lagging += fmt::format("{}{} (position {})", lagging.empty() ? "" : ", ", record.node, record.positions.applied);
            }
            if (!lagging_count)
                return;
            if (lagging_path != watched_path)
            {
                event = std::make_shared<Poco::Event>();
                zookeeper->existsWatch(lagging_path, /*stat=*/ nullptr, event);
                watched_path = lagging_path;
                /// The reader may have written its position before the watch was set.
                continue;
            }
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            /// The watch is lost with the session.
            LOG_INFO(log, "Keeper error while waiting for the readers of the table: {}", e.message());
            watched_path.clear();
        }

        if (timeout_sec > 0 && watch.elapsedMilliseconds() >= static_cast<UInt64>(timeout_sec) * 1000)
            throw Exception(ErrorCodes::UNFINISHED,
                "The `ALTER` of table {} was committed at catalog position {} and is in effect, but not every node applied it in {} seconds "
                "(`replication_wait_for_inactive_replica_timeout`): {}. They apply it as soon as they can",
                getStorageID().getNameForLogs(), position, timeout_sec,
                lagging_count ? fmt::format("{} nodes are behind: {}", lagging_count, lagging) : "Keeper is not available");

        if (event->tryWait(READERS_WAIT_RECHECK_MS))
            watched_path.clear();
    }
}

void StorageSharedCatalogMergeTree::syncMetadataForAlter()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::syncMetadataForAlter");
    syncWorkingSetToCatalogTip();
}

void StorageSharedCatalogMergeTree::updateExternalDynamicMetadataIfExists(ContextPtr query_context)
{
    /// A table that is not activated is activated by the query that reads or writes it: a query that only describes the table
    /// must not need Keeper.
    if (!activated.load(std::memory_order_acquire) || tailer->status() != SharedCatalog::CatalogTailerStatus::Running)
        return;

    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::updateExternalDynamicMetadataIfExists");
    /// Read-your-writes includes the metadata. `createPinnedStorageSnapshot` reports a timeout.
    const auto & settings = query_context->getSettingsRef();
    if (const UInt64 min_version = settings[Setting::scmt_min_catalog_version])
        tailer->waitForPosition(min_version, settings[Setting::scmt_min_catalog_version_timeout_ms]);
    if (tailer->metadataVersion() != installed_metadata_version.load(std::memory_order_acquire))
        syncWorkingSet();
}

String StorageSharedCatalogMergeTree::getCatalogDefinition() const
{
    std::lock_guard lock(catalog_metadata_mutex);
    return catalog_definition;
}

UInt64 StorageSharedCatalogMergeTree::layoutVersionOf(const StorageInMemoryMetadata & metadata) const
{
    std::lock_guard lock(catalog_metadata_mutex);
    const auto it = layout_by_metadata_version.find(static_cast<UInt64>(metadata.getMetadataVersion()));
    return it == layout_by_metadata_version.end() ? 0 : it->second;
}

std::optional<UInt64> StorageSharedCatalogMergeTree::appliedPositionLimit() const
{
    /// The versions in this order: a version installed after the tailer's was read is not below it.
    const UInt64 applied_version = tailer->metadataVersion();
    std::lock_guard lock(catalog_metadata_mutex);
    if (installed_metadata_version.load(std::memory_order_acquire) >= applied_version)
        return std::nullopt;
    return installed_metadata_position;
}

bool StorageSharedCatalogMergeTree::needsCatalogMetadata(const SharedCatalog::CatalogState & state) const
{
    if (state.metadataVersion() == 0)
        return !working_set_position;
    return state.metadataVersion() != installed_metadata_version.load(std::memory_order_acquire);
}

void StorageSharedCatalogMergeTree::installCatalogMetadata(const SharedCatalog::CatalogState & state)
{
    const UInt64 metadata_version = state.metadataVersion();
    if (metadata_version == 0)
    {
        /// No `ALTER` was committed: the table must be the one the catalog was created for.
        checkCatalogTableMetadata(state);
        return;
    }

    SharedCatalog::CatalogTableMetadataText text;
    const auto old_metadata = getInMemoryMetadataPtr(/*context=*/ nullptr, /*bypass_metadata_cache=*/ true);
    try
    {
        text = SharedCatalog::CatalogTableMetadataText::parse(state.metadata());
        auto new_metadata = buildMetadataFromCatalog(text, metadata_version, *old_metadata);
        /// Validated by the node that committed it: here nothing that a setting or a newer server refuses may stop the table.
        checkTTLExpressions(new_metadata, *old_metadata);
        checkShardingKeyOfCatalog(text.definition);
        {
            AlterLockHolder no_lock;
            changeSettings(new_metadata.getSettingsChanges(), no_lock, /*run_sanity_checks=*/ false);
        }
        /// The last step, which publishes the new metadata version: the settings are in effect already.
        const auto metadata_with_settings = getInMemoryMetadataPtr(/*context=*/ nullptr, /*bypass_metadata_cache=*/ true);
        setPropertiesAndResetSerializationHints(new_metadata, *metadata_with_settings, /*attach=*/ true, getContext());
    }
    catch (Exception & e)
    {
        e.addMessage("While taking metadata version {} of table {} into use from its catalog", metadata_version, getStorageID().getNameForLogs());
        throw;
    }

    {
        const auto installed_metadata = getInMemoryMetadataPtr(/*context=*/ nullptr, /*bypass_metadata_cache=*/ true);
        std::lock_guard lock(catalog_metadata_mutex);
        catalog_definition = text.definition;
        catalog_metadata = installed_metadata;
        layout_by_metadata_version[metadata_version] = state.layoutVersion();
        installed_metadata_position = *state.position();
        installed_metadata_version.store(metadata_version, std::memory_order_release);
    }
    LOG_INFO(log, "Metadata version {} (layout version {}) of catalog position {} is in use", metadata_version, state.layoutVersion(), *state.position());
    metadata_task->schedule();
    /// The executor claims the assignments of the new layout only now.
    background_operations_assignee.trigger();
}

void StorageSharedCatalogMergeTree::persistCatalogMetadata()
{
    std::lock_guard persist_lock(metadata_persist_mutex);
    String definition;
    StorageMetadataPtr metadata;
    {
        std::lock_guard lock(catalog_metadata_mutex);
        definition = catalog_definition;
        metadata = catalog_metadata;
    }
    if (definition == persisted_definition)
        return;

    const auto table_id = getStorageID();
    SharedCatalog::MetadataCache::write(table_id.uuid, definition);

    const auto database = DatabaseCatalog::instance().getDatabase(table_id.database_name);
    if (database->getEngineName() == "Replicated")
    {
        /// The database stores a stub, which never changes: only the dependencies are those of the new definition.
        const ASTPtr create = database->getCreateTableQuery(table_id.table_name, getContext());
        const auto dependencies = getDependenciesFromCreateQuery(
            getContext()->getGlobalContext(), table_id.getQualifiedName(), create, getContext()->getCurrentDatabase());
        DatabaseCatalog::instance().updateDependencies(
            table_id, dependencies.dependencies,
            getLoadingDependenciesFromCreateQuery(getContext()->getGlobalContext(), table_id.getQualifiedName(), create), /*new_view_dependencies=*/ {});
    }
    else
    {
        /// The full statement, and the dependencies.
        database->alterTable(getContext(), table_id, *metadata, /*validate_new_create_query=*/ false);
    }
    persisted_definition = definition;
    LOG_DEBUG(log, "Wrote metadata version {} of the table to the disk of the node", metadata->getMetadataVersion());
}

bool StorageSharedCatalogMergeTree::isCatalogMetadataPersisted() const
{
    std::lock_guard persist_lock(metadata_persist_mutex);
    std::lock_guard lock(catalog_metadata_mutex);
    return catalog_definition == persisted_definition;
}

void StorageSharedCatalogMergeTree::runMetadataTask()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::runMetadataTask");
    bool done = true;
    /// Published first: the metadata is in use, whatever happens to the copies on the disk (rule 4 of protocol section 10.4.1).
    try
    {
        UInt64 position = 0;
        {
            std::lock_guard lock(catalog_metadata_mutex);
            position = installed_metadata_position;
        }
        if (position > published_metadata_position)
        {
            catalog_node->readerRegistry().flushUrgent(*reader_registration);
            const auto written = reader_registration->lastWrittenPositions();
            if (written && written->applied >= position)
                published_metadata_position = position;
            else
                done = false;
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot publish the applied position of the new metadata, retrying");
        done = false;
    }

    try
    {
        if (!isCatalogMetadataPersisted())
        {
            /// The guard keeps the name of the table, and no other DDL rewrites its statement meanwhile. A DDL query that holds it
            /// may wait for this task to stop (`DROP TABLE`): the wait ends when the table shuts down.
            const auto ddl_guard = DatabaseCatalog::instance().tryGetDDLGuardForStorage(
                shared_from_this(), Poco::Timespan(PERSIST_DDL_GUARD_TIMEOUT_MS * 1000),
                [this] { return !shutting_down.load(std::memory_order_acquire); });
            if (ddl_guard)
                persistCatalogMetadata();
            else
                done = false;
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot write the metadata of the table to the disk of the node, retrying");
        done = false;
    }

    if (!done && !shutting_down.load(std::memory_order_acquire))
        metadata_task->scheduleAfter(METADATA_TASK_RETRY_MS);
}

}
