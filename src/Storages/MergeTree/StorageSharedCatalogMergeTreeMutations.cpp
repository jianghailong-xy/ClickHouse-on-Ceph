/// The mutations of `SharedCatalogMergeTree` (work item `P2.6`, design section 9.1): the query side (`ALTER ... UPDATE`,
/// `DELETE`, `KILL MUTATION`, `system.mutations`), the snapshot of pending mutations that queries read, and the selection of
/// `MUTATE` assignments by the merge scheduler. `MergeSharedCatalogTask` executes the assignments.

#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>

#include <Common/CurrentThread.h>
#include <Common/ErrorCodes.h>
#include <Common/Exception.h>
#include <Common/ThreadStatus.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Core/Settings.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/CancellationCode.h>
#include <Interpreters/Context.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/QueryMetadataCache.h>
#include <Parsers/ASTAlterQuery.h>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
#include <Storages/MergeTree/Compaction/MergePredicates/SharedCatalogMergePredicate.h>
#include <Storages/MergeTree/MergeList.h>
#include <Storages/MergeTree/MergeTreeMutationEntry.h>
#include <Storages/MergeTree/MergeTreeMutationStatus.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/LeaderElection.h>
#include <Storages/MergeTree/SharedCatalog/MergeAssignment.h>
#include <Storages/MergeTree/SharedCatalog/MutationCommit.h>
#include <Storages/MutationCommands.h>

#include <algorithm>
#include <chrono>
#include <limits>
#include <ranges>
#include <set>
#include <unordered_set>

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CANNOT_ASSIGN_ALTER;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNFINISHED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace Setting
{
    extern const SettingsUInt64 insert_keeper_max_retries;
    extern const SettingsUInt64 max_expanded_ast_elements;
    extern const SettingsUInt64 mutations_sync;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool count_affected_rows_in_mutations;
    extern const MergeTreeSettingsUInt64 finished_mutations_to_keep;
    extern const MergeTreeSettingsUInt64 merge_failure_backoff_initial_ms;
    extern const MergeTreeSettingsUInt64 merge_failure_backoff_max_ms;
}

namespace
{

/// How long a mutation or a kill waits for this node to apply its own commit.
constexpr UInt64 APPLY_OWN_MUTATION_TIMEOUT_MS = 300'000;

/// A query that waits for a mutation looks at this interval whether the mutation failed or the query was cancelled.
constexpr UInt64 MUTATION_WAIT_RECHECK_MS = 1'000;

using PartitionIdsPtr = std::shared_ptr<const VectorWithMemoryTracking<String>>;

/// The pending mutations of one catalog position, as a query reads them.
struct SharedCatalogMutationsSnapshot final : public MergeTreeData::MutationsSnapshotBase
{
    struct Mutation
    {
        MutationCommandsConstPtr commands;
        PartitionIdsPtr partition_ids;
    };
    using MutationsByVersion = MapWithMemoryTracking<UInt64, Mutation>;

    SharedCatalogMutationsSnapshot() = default;
    SharedCatalogMutationsSnapshot(Params params_, MutationCounters counters_, MutationsByVersion mutations_by_version_, DataPartsVector patches_)
        : MutationsSnapshotBase(std::move(params_), std::move(counters_), std::move(patches_))
        , mutations_by_version(std::move(mutations_by_version_))
    {
    }

    MutationCommands getOnFlyMutationCommandsForPart(const MergeTreeData::DataPartPtr & part) const override
    {
        MutationCommands result;
        const UInt64 part_data_version = static_cast<UInt64>(part->info.getDataVersion());

        const String partition_id = part->info.getOriginalPartitionId();
        for (const auto & [mutation_version, mutation] : mutations_by_version | std::views::reverse)
        {
            if (mutation_version <= part_data_version)
                break;
            /// The same partitions as those the mutation is executed in (`mutationAppliesTo`).
            if (std::ranges::binary_search(*mutation.partition_ids, partition_id))
                addSupportedCommands(*mutation.commands, mutation_version, result);
        }

        /// A command that names a partition applies to that partition alone.
        filterCommandsOutsidePartition(result, partition_id);
        std::reverse(result.begin(), result.end());
        return result;
    }

    std::shared_ptr<MergeTreeData::IMutationsSnapshot> cloneEmpty() const override
    {
        return std::make_shared<SharedCatalogMutationsSnapshot>();
    }

    NameSet getColumnsChangedOnFly() const override
    {
        NameSet res = getColumnsUpdatedInPatches();
        if (hasAnyMutations())
        {
            for (const auto & [_, mutation] : mutations_by_version)
                addColumnsChangedOnFly(*mutation.commands, res);
        }
        return res;
    }

private:
    MutationsByVersion mutations_by_version;
};

/// Whether `mutation` has still to be applied to the part.
bool mutationAppliesTo(const SharedCatalog::CatalogPendingMutation & mutation, const SharedCatalog::CatalogPartRecord & part)
{
    return part.data_version < mutation.version && mutation.appliesToPartition(part.partition_id);
}

/// The size of the AST the commands expand to, which `max_expanded_ast_elements` limits for a batch of mutations.
size_t getExpandedSize(const MutationCommands & commands, const StoragePtr & storage, const ContextPtr & context)
{
    size_t size = 0;
    std::vector<MutationCommand> to_evaluate;
    for (const auto & command : commands)
    {
        if (command.type == MutationCommand::Type::DROP_COLUMN || command.type == MutationCommand::Type::DROP_INDEX
            || command.type == MutationCommand::Type::DROP_PROJECTION || command.type == MutationCommand::Type::DROP_STATISTICS
            || command.type == MutationCommand::Type::RENAME_COLUMN)
            size += command.ast()->size();
        else
            to_evaluate.push_back(command);
    }
    if (!to_evaluate.empty())
    {
        auto query_context = Context::createCopy(context);
        query_context->makeQueryContext();
        query_context->setCurrentQueryId("");
        size += evaluateMutationCommandsSize(to_evaluate, storage, query_context);
    }
    return size;
}

/// The name of the error code in a message of `getCurrentExceptionMessage` ("Code: 395. DB::Exception: ..."), or an empty
/// string. A released assignment keeps only the message.
String getErrorCodeName(const String & exception_message)
{
    ReadBufferFromString buf(exception_message);
    ErrorCodes::ErrorCode code = 0;
    if (!checkString("Code: ", buf) || !tryReadIntText(code, buf))
        return {};
    return String(ErrorCodes::getName(code));
}

}

MutationCommandsConstPtr StorageSharedCatalogMergeTree::parseMutationCommands(const SharedCatalog::CatalogPendingMutation & mutation) const
{
    auto commands = std::make_shared<MutationCommands>();
    ReadBufferFromString buf(mutation.commands);
    commands->readText(buf, /*with_pure_metadata_commands=*/ false);
    assertEOF(buf);
    /// `mutate` wrote the partitions as `ID '...'`: nothing is evaluated here.
    resolvePartitionIdsOfScopedCommands(*commands, getContext(), /*only_pinned=*/ true);
    return commands;
}

StorageSharedCatalogMergeTree::PendingMutationsPtr StorageSharedCatalogMergeTree::getPendingMutations() const
{
    std::lock_guard lock(pending_mutations_mutex);
    return pending_mutations;
}

StorageSharedCatalogMergeTree::PendingMutationsPtr
StorageSharedCatalogMergeTree::parsePendingMutations(const SharedCatalog::CatalogState & state) const
{
    const auto current = getPendingMutations();
    auto result = std::make_shared<PendingMutations>();
    for (const auto & [version, mutation] : state.pendingMutations())
    {
        auto it = current->by_version.find(version);
        const auto & entry = result->by_version.emplace(version, it != current->by_version.end()
            ? it->second
            : PendingMutations::Entry{
                .commands = parseMutationCommands(mutation),
                .partition_ids = std::make_shared<const VectorWithMemoryTracking<String>>(mutation.partition_ids),
                .create_time_sec = mutation.create_time_sec}).first->second;
        incrementMutationsCounters(result->counters, *entry.commands);
    }
    return result;
}

StorageSharedCatalogMergeTree::PendingMutationsPtr
StorageSharedCatalogMergeTree::withCurrentPendingMutations(const PendingMutationsPtr & mutations) const
{
    auto result = std::make_shared<PendingMutations>(*mutations);
    for (const auto & [version, entry] : getPendingMutations()->by_version)
    {
        if (result->by_version.emplace(version, entry).second)
            incrementMutationsCounters(result->counters, *entry.commands);
    }
    return result;
}

SharedCatalog::CatalogMutationScope StorageSharedCatalogMergeTree::getMutationScope(
    const MutationCommands & commands, const SharedCatalog::CatalogState & basis, const ContextPtr & query_context)
{
    using namespace SharedCatalog;

    const bool names_partitions = std::ranges::all_of(commands, [](const MutationCommand & command) { return command.partition_ids.has_value(); });
    /// The predicates are compared with the partitions of the working set. It is at the basis after this, or ahead of it.
    if (!names_partitions)
        syncWorkingSet();

    std::unordered_set<String> analyzed_partition_ids;
    const auto affected = getPartitionIdsAffectedByCommands(
        commands, query_context, /*commands_run_in_background=*/ true, names_partitions ? nullptr : &analyzed_partition_ids);
    if (!affected)
        return {};

    CatalogMutationScope scope;
    scope.kind = names_partitions ? CatalogMutationScopeKind::Partitions : CatalogMutationScopeKind::PartitionsAtBasis;
    auto partition_ids = *affected;
    if (!names_partitions)
    {
        /// A partition of the basis that this node did not analyze is mutated: nothing is known about it. The partitions that come
        /// after the basis are added when the group is applied (`CatalogState::resolveMutationScope`).
        for (const auto & [_, part] : basis.activeParts())
        {
            if (part.kind == CatalogPartKind::Regular && !analyzed_partition_ids.contains(part.partition_id))
                partition_ids.insert(part.partition_id);
        }
    }
    scope.partition_ids.assign(partition_ids.begin(), partition_ids.end());
    return scope;
}

void StorageSharedCatalogMergeTree::checkMutationIsPossible(const MutationCommands & commands, const Settings & settings) const
{
    /// The columns that concern the key are the same with every metadata version (`ShardingKey::checkDependenciesAreKept`).
    const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);
    sharding_key.checkMutation(commands, *metadata_snapshot, getContext());
    MergeTreeData::checkMutationIsPossible(commands, settings);
}

void StorageSharedCatalogMergeTree::mutate(const MutationCommands & commands, ContextPtr query_context)
{
    using namespace SharedCatalog;

    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::mutate");
    assertNotReadonly(ReadonlyCheck::AtTip);
    auto & catalog_tailer = getTailer();
    catalog_node->checkNotZombie();
    stopDelayingMergesAfterStartup();

    delayMutationOrThrowIfNeeded(nullptr, query_context);

    /// The log entry names exactly the partitions resolved here: no node evaluates a partition expression again.
    MutationCommands resolved = commands;
    resolvePartitionIdsOfScopedCommands(resolved, query_context);
    /// A command whose partition is not a scope (`IN PARTITION ALL`) is not resolved: reject an invalid one here.
    for (const auto & command : resolved)
    {
        if (command.has_partition)
            continue;
        const auto alter = command.ast();
        if (alter && alter->partitions)
        {
            for (const auto & partition : alter->partitions->children)
                getPartitionIDFromQuery(partition, query_context);
        }
        else if (alter && alter->partition)
        {
            getPartitionIDFromQuery(ASTPtr(alter->partition), query_context);
        }
    }

    MutationCommitRequest request;
    request.table_root = catalog_paths->root;
    request.issuer_node = catalog_node->registry().nodeId();
    request.issuer_incarnation = catalog_node->registry().incarnation();
    request.commit_id = UUIDHelpers::generateV4();
    {
        WriteBufferFromOwnString buf;
        resolved.writeText(buf, /*with_pure_metadata_commands=*/ false);
        request.commands = buf.str();
    }

    /// The interpreter validated the commands against this metadata; the commit checks that it is the metadata in effect
    /// at the position of the mutation (protocol section 7.8, operation 2). After a concurrent `ALTER` the commands are checked
    /// again on the metadata of the new basis (work item `P2.7`).
    UInt64 validated_version = 0;
    {
        const auto validated_handle = getInMemoryMetadataPtr(query_context, false);
        const StorageMetadataPtr validated_metadata = validated_handle;
        validated_version = static_cast<UInt64>(validated_metadata->getMetadataVersion());
    }
    const auto validate = [&](const CatalogState & state)
    {
        if (state.metadataVersion() == validated_version)
            return getMutationScope(resolved, state, query_context);
        syncWorkingSet();
        if (auto metadata_cache = query_context->getQueryMetadataCache())
            metadata_cache->clear();
        const auto metadata_handle = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
        const StorageMetadataPtr metadata = metadata_handle;
        /// The table is ahead of the basis only if another `ALTER` was applied since: the commit fails on its version.
        if (static_cast<UInt64>(metadata->getMetadataVersion()) != state.metadataVersion())
            throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER,
                "The metadata of table {} changed concurrently (version {} in the catalog, {} in use): retry the query",
                getStorageID().getNameForLogs(), state.metadataVersion(), metadata->getMetadataVersion());
        checkMutationIsPossible(commands, query_context->getSettingsRef());
        auto validation_context = Context::createCopy(query_context);
        validation_context->setAnalyzingBackgroundExpressions(true);
        MutationsInterpreter(shared_from_this(), metadata, commands, validation_context, MutationsInterpreter::Settings(false)).validate();
        LOG_DEBUG(log, "Validated the mutation again on metadata version {}", state.metadataVersion());
        validated_version = state.metadataVersion();
        return getMutationScope(resolved, state, query_context);
    };

    const size_t max_retries = query_context->getSettingsRef()[Setting::insert_keeper_max_retries];
    MutationCommit commit(
        std::move(request), makeCatalogZooKeeperGetter(catalog_node, query_context, "StorageSharedCatalogMergeTree::mutate"),
        catalog_tailer, validate, max_retries);
    const auto result = commit.run();
    const UInt64 version = result.mutationVersion();
    const String mutation_id = MergeTreeMutationEntry::versionToFileName(version);
    LOG_INFO(log, "Committed mutation {} at catalog position {} (basis {}, {} attempts, {} unknown outcomes, {} new bases{})",
        mutation_id, result.position, result.basis, result.attempts, result.unknown_outcomes, result.new_bases,
        result.resolved_by_log ? ", resolved by the log" : "");
    LOG_DEBUG(log, "Allocated block number {} of the mutation", version);

    /// The query returns once this node applied the mutation, so that its next queries see it (`system.mutations`,
    /// `apply_mutations_on_fly`).
    const auto wait = catalog_tailer.waitForPosition(result.position, APPLY_OWN_MUTATION_TIMEOUT_MS);
    if (wait != CatalogWaitResult::Reached)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "Mutation {} was committed to the catalog of table {} at position {}, but this node did not apply it (wait result {})",
            mutation_id, getStorageID().getNameForLogs(), result.position, static_cast<int>(wait));
    syncWorkingSet();
    background_operations_assignee.trigger();

    /// The parts are shared: the mutation is done for every node at once, and the other nodes serve its result as soon as
    /// they apply the log, as for an insert. So 1 and 2 mean the same.
    if (query_context->getSettingsRef()[Setting::mutations_sync] > 0)
        waitForMutation(version, mutation_id);
}

void StorageSharedCatalogMergeTree::waitForMutation(const String & mutation_id, bool /*wait_for_another_mutation*/)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::waitForMutation");
    waitForMutation(MergeTreeMutationEntry::parseFileName(mutation_id), mutation_id);
}

void StorageSharedCatalogMergeTree::waitForMutation(UInt64 version, const String & mutation_id)
{
    using namespace SharedCatalog;

    LOG_INFO(log, "Waiting for mutation {}", mutation_id);

    QueryStatusPtr process_list_element;
    if (CurrentThread::isInitialized())
    {
        if (auto query_context = CurrentThread::get().tryGetQueryContext())
            process_list_element = query_context->getProcessListElement();
    }

    /// A mutation that skips the partitions of an earlier one can finish before it. The query waits for the earlier ones too: in
    /// `MergeTree` and `ReplicatedMergeTree` the mutations finish in their order, so a query after a synchronous mutation sees the
    /// result of all of them.
    auto & catalog_tailer = getTailer();
    bool is_done = false;
    while (true)
    {
        auto mutation_status = CatalogMutationStatus::Pending;
        if (!is_done)
        {
            mutation_status = catalog_tailer.waitForMutation(version, MUTATION_WAIT_RECHECK_MS);
            is_done = mutation_status == CatalogMutationStatus::Done;
        }
        if (is_done)
        {
            mutation_status = catalog_tailer.waitForEarlierMutations(version, MUTATION_WAIT_RECHECK_MS)
                ? CatalogMutationStatus::Done : CatalogMutationStatus::Pending;
        }

        if (shutting_down.load(std::memory_order_acquire))
            throw Exception(ErrorCodes::UNFINISHED,
                "Mutation {} is not finished because the table was shut down. The mutation itself continues, unless the table was dropped",
                mutation_id);

        switch (mutation_status)
        {
            case CatalogMutationStatus::Done:
                syncWorkingSet();
                LOG_INFO(log, "Mutation {} done", mutation_id);
                return;
            case CatalogMutationStatus::Killed:
                throw Exception(ErrorCodes::UNFINISHED, "Mutation {} was killed", mutation_id);
            case CatalogMutationStatus::Unknown:
                /// More than `CatalogState::MAX_FINISHED_MUTATIONS` mutations finished since, or the mutation never existed.
                throw Exception(ErrorCodes::UNFINISHED,
                    "Mutation {} is not pending, and this node does not know any more whether it was completed or killed", mutation_id);
            case CatalogMutationStatus::Pending:
                break;
        }

        if (const auto tailer_status = catalog_tailer.status(); tailer_status != CatalogTailerStatus::Running)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                "The catalog of table {} is not applied (status {}): it is unknown whether mutation {} and the earlier ones are finished",
                getStorageID().getNameForLogs(), static_cast<int>(tailer_status), mutation_id);

        if (process_list_element)
            process_list_element->checkTimeLimit(OverflowMode::THROW);

        auto statuses = getMutationsStatus();
        for (auto & status : statuses)
        {
            if (status.is_done || MergeTreeMutationEntry::parseFileName(status.id) > version)
                continue;
            /// An aborted attempt (a server that stops, a lost lease, another mutation of the batch killed) and the reassignment
            /// from a dead worker, which has no error code, say nothing about the mutation: it is executed again.
            const String & error = status.latest_fail_error_code_name;
            if (error.empty() || error == ErrorCodes::getName(ErrorCodes::ABORTED))
                continue;
            /// Name every mutation with this failure: the one to kill may be an earlier one, which holds up the awaited one.
            std::set<String> mutation_ids;
            for (const auto & other : statuses)
            {
                if (!other.is_done && other.latest_failed_part == status.latest_failed_part
                    && other.latest_fail_reason == status.latest_fail_reason)
                    mutation_ids.insert(other.id);
            }
            std::optional<MergeTreeMutationStatus> checked(std::move(status));
            checkMutationStatus(checked, mutation_ids);
            break;
        }
    }
}

CancellationCode StorageSharedCatalogMergeTree::killMutation(const String & mutation_id)
{
    using namespace SharedCatalog;

    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::killMutation");
    assertNotReadonly(ReadonlyCheck::AtTip);

    const UInt64 version = MergeTreeMutationEntry::tryParseFileName(mutation_id);
    if (!version)
        return CancellationCode::NotFound;

    auto & catalog_tailer = getTailer();
    catalog_node->checkNotZombie();
    /// The mutation may come from another node, or be finished by one.
    if (const auto status = catalog_tailer.syncAndApplyToTip(); status != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of table {} is not applied (status {}): cannot kill mutation {}",
            getStorageID().getNameForLogs(), static_cast<int>(status), mutation_id);

    const auto mutations = catalog_tailer.mutations();
    const auto it = mutations.pending.find(version);
    if (it == mutations.pending.end())
        return CancellationCode::NotFound;
    if (it->second.is_conversion)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Mutation {} of table {} converts the parts to the new layout of an `ALTER`, which is in effect already: it cannot be killed",
            mutation_id, getStorageID().getNameForLogs());

    const auto basis = catalog_tailer.appliedPosition();
    if (!basis)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} has a pending mutation and no applied position", getStorageID().getNameForLogs());

    MutationCommitRequest request;
    request.table_root = catalog_paths->root;
    request.issuer_node = catalog_node->registry().nodeId();
    request.issuer_incarnation = catalog_node->registry().incarnation();
    request.commit_id = UUIDHelpers::generateV4();

    const size_t max_retries = getContext()->getSettingsRef()[Setting::insert_keeper_max_retries];
    const UInt64 position = commitKillMutation(
        request, version, *basis, makeCatalogZooKeeperGetter(catalog_node, nullptr, "StorageSharedCatalogMergeTree::killMutation"),
        max_retries, log.load());
    LOG_INFO(log, "Committed the kill of mutation {} at catalog position {}", mutation_id, position);

    const auto wait = catalog_tailer.waitForPosition(position, APPLY_OWN_MUTATION_TIMEOUT_MS);
    if (wait != CatalogWaitResult::Reached)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "The kill of mutation {} was committed to the catalog of table {} at position {}, but this node did not apply it (wait result {})",
            mutation_id, getStorageID().getNameForLogs(), position, static_cast<int>(wait));
    syncWorkingSet();

    /// The tasks of other nodes notice the kill themselves, and the scheduler cancels the assignments (`M-CANCEL`).
    getContext()->getMergeList().cancelPartMutations(getStorageID(), {}, static_cast<Int64>(version));
    background_operations_assignee.trigger();
    return CancellationCode::CancelSent;
}

MutationCounters StorageSharedCatalogMergeTree::getMutationCounters() const
{
    return getPendingMutations()->counters;
}

std::map<std::string, MutationCommands> StorageSharedCatalogMergeTree::getUnfinishedMutationCommands() const
{
    std::map<std::string, MutationCommands> result;
    const auto pending = getPendingMutations();
    for (const auto & [version, entry] : pending->by_version)
        result.emplace(MergeTreeMutationEntry::versionToFileName(version), *entry.commands);
    return result;
}

std::vector<MergeTreeMutationStatus> StorageSharedCatalogMergeTree::getMutationsStatus() const
{
    using namespace SharedCatalog;

    auto * catalog_tailer = getTailerIfActivated();
    if (!catalog_tailer)
        return {};

    std::vector<MergeTreeMutationStatus> result;
    const auto add = [&](const CatalogPendingMutation & mutation, const MergeTreeMutationStatus & status)
    {
        size_t command_index = 0;
        for (const auto & command : *parseMutationCommands(mutation))
        {
            auto & added = result.emplace_back(status);
            added.id = MergeTreeMutationEntry::versionToFileName(mutation.version);
            added.command = command.ast_text;
            added.create_time = static_cast<time_t>(mutation.create_time_sec);
            for (const auto & partition_id : mutation.partition_ids)
                added.block_numbers.emplace(partition_id, static_cast<Int64>(mutation.version));
            if (const auto affected = mutation.affected_rows.find(command_index++); affected != mutation.affected_rows.end())
                added.affected_rows = affected->second;
        }
    };

    const auto mutations = catalog_tailer->mutations();
    const auto settings = getSettings();
    /// The catalog keeps the last `CatalogState::MAX_FINISHED_MUTATIONS`, whatever the setting is.
    const UInt64 finished_to_keep = (*settings)[MergeTreeSetting::finished_mutations_to_keep];
    size_t finished_to_skip = mutations.finished.size() > finished_to_keep ? mutations.finished.size() - finished_to_keep : 0;
    for (const auto & [_, finished] : mutations.finished)
    {
        if (finished_to_skip > 0)
        {
            --finished_to_skip;
            continue;
        }
        if (finished.is_hidden)
            continue;
        MergeTreeMutationStatus status;
        status.finish_time = static_cast<time_t>(finished.finish_time_sec);
        status.is_done = true;
        status.is_killed = finished.is_killed;
        add(finished.mutation, status);
    }
    if (mutations.pending.empty())
        return result;

    /// The progress and the failures are in the assignments of the queue: any worker may have executed them.
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::getMutationsStatus");
    auto zookeeper = makeCatalogZooKeeperGetter(catalog_node, nullptr, "StorageSharedCatalogMergeTree::getMutationsStatus")();
    const auto queue = listMergeQueue(*zookeeper, *catalog_paths);
    const CatalogState state = catalog_tailer->stateSnapshot();

    /// A killed mutation may have been the cause: its assignment is not cancelled yet, or the assignment has other mutations too
    /// and was not attempted since. The failure then says nothing about the pending mutations, the next attempt does.
    const auto may_be_failure_of_killed_mutation = [&](const MergeAssignment & assignment, const CatalogPartRecord & source, time_t fail_time)
    {
        if (!mutations.pending.contains(assignment.mutation_version))
            return true;
        return std::ranges::any_of(mutations.finished, [&](const auto & kv)
        {
            const auto & finished = kv.second;
            return finished.is_killed && finished.mutation.version <= assignment.mutation_version
                && mutationAppliesTo(finished.mutation, source) && static_cast<time_t>(finished.finish_time_sec) >= fail_time;
        });
    };

    MapWithMemoryTracking<UUID, const MergeAssignment *> assignment_of_source;
    size_t queued_mutations = 0;
    for (const auto & queued : queue)
    {
        queued_mutations += queued.assignment.type == MergeAssignmentType::Mutate;
        for (const auto & source : queued.assignment.source_parts)
            assignment_of_source.emplace(source, &queued.assignment);
    }
    bool is_scheduler_leader = false;
    {
        std::lock_guard election_lock(scheduler_election_mutex);
        is_scheduler_leader = scheduler_election && scheduler_election->isLeader();
    }
    const UInt64 now_ms = timeInMilliseconds(std::chrono::system_clock::now());

    /// Why `part` is not being mutated by an assignment that includes the mutation `version`; nullptr if it is.
    const auto get_postpone_reason = [&](const CatalogPartRecord & part, UInt64 version) -> const char *
    {
        const auto it = assignment_of_source.find(part.part_uuid);
        if (it == assignment_of_source.end())
            return whyMutationIsNotAssigned(part, is_scheduler_leader, queued_mutations);
        const MergeAssignment & assignment = *it->second;
        if (!assignment.isClaimed())
            return assignment.not_before_ms > now_ms ? PostponeReasons::HIT_MUTATION_BACKOFF : PostponeReasons::WAITING_FOR_WORKER;
        if (assignment.type != MergeAssignmentType::Mutate)
            return PostponeReasons::PART_IS_BEING_MERGED;
        return assignment.mutation_version < version ? PostponeReasons::PART_IS_BEING_MUTATED : nullptr;
    };

    for (const auto & [version, mutation] : mutations.pending)
    {
        MergeTreeMutationStatus status;
        for (const auto & [_, part] : state.activeParts())
        {
            if (part.kind != CatalogPartKind::Regular || !mutationAppliesTo(mutation, part))
                continue;
            const String part_name = catalogPartInfoFromRecord(part).getPartNameV1();
            status.parts_to_do_names.push_back(part_name);
            if (const char * reason = get_postpone_reason(part, version))
                status.parts_postpone_reasons.emplace(part_name, reason);
        }
        std::ranges::sort(status.parts_to_do_names);

        for (const auto & queued : queue)
        {
            const auto & assignment = queued.assignment;
            if (assignment.type != MergeAssignmentType::Mutate || assignment.source_parts.empty())
                continue;
            const CatalogPartRecord * source = state.findActivePart(assignment.source_parts.front());
            if (!source || !mutationAppliesTo(mutation, *source))
                continue;

            const String part_name = catalogPartInfoFromRecord(*source).getPartNameV1();
            if (assignment.isClaimed() && assignment.mutation_version >= version)
                status.parts_in_progress_names.push_back(part_name);
            /// A failed assignment of an earlier mutation counts too: it is attempted again without a limit, and no later mutation
            /// of the part is assigned before it is done or killed. As in `MergeTree`, the later mutation has the same failure.
            if (assignment.attempts == 0 || assignment.last_exception.empty())
                continue;

            /// `M-RELEASE` set the time of the next attempt to the time of the failure plus the delay.
            const UInt64 backoff_ms = mergeFailureBackoffMs(
                assignment.attempts, (*settings)[MergeTreeSetting::merge_failure_backoff_initial_ms],
                (*settings)[MergeTreeSetting::merge_failure_backoff_max_ms]);
            const time_t fail_time = assignment.not_before_ms > backoff_ms ? static_cast<time_t>((assignment.not_before_ms - backoff_ms) / 1000) : 0;
            if (!status.latest_fail_reason.empty() && fail_time <= status.latest_fail_time)
                continue;
            if (may_be_failure_of_killed_mutation(assignment, *source, fail_time))
                continue;
            status.latest_failed_part = part_name;
            status.latest_fail_time = fail_time;
            status.latest_fail_reason = assignment.last_exception;
            status.latest_fail_error_code_name = getErrorCodeName(assignment.last_exception);
        }
        add(mutation, status);
    }
    return result;
}

const char * StorageSharedCatalogMergeTree::whyMutationIsNotAssigned(
    const SharedCatalog::CatalogPartRecord & part, bool is_scheduler_leader, size_t queued_mutations) const
{
    if (!is_scheduler_leader)
        return PostponeReasons::WAITING_FOR_SCHEDULER;
    /// The conditions of `selectMutationAssignment` and of the scheduler round.
    if (merger_mutator.merges_blocker.isCancelledForPartition(part.partition_id))
        return PostponeReasons::MERGES_ARE_STOPPED;
    if (!canEnqueueBackgroundTask())
        return PostponeReasons::REACH_MEMORY_LIMIT;
    const UInt64 max_source_part_size = CompactionStatistics::getMaxSourcePartBytesForMutation(*this);
    if (max_source_part_size == 0)
        return PostponeReasons::NO_FREE_THREADS;
    if (part.bytes > max_source_part_size)
        return PostponeReasons::EXCEED_MAX_PART_SIZE;
    if (queued_mutations >= getMergeQueueLimits().max_mutations)
        return PostponeReasons::EXCEED_MAX_QUEUED_MERGES;
    return PostponeReasons::WAITING_FOR_SCHEDULER;
}

MergeTreeData::MutationsSnapshotPtr StorageSharedCatalogMergeTree::getMutationsSnapshot(const IMutationsSnapshot::Params & params) const
{
    const auto pending = getPendingMutations();
    SharedCatalogMutationsSnapshot::MutationsByVersion mutations;
    MutationCounters counters;
    DataPartsVector patch_parts;
    if (params.need_patch_parts)
        patch_parts = getPatchPartsVectorForInternalUsage();

    if (!params.need_data_mutations && !params.need_alter_mutations && pending->counters.num_metadata <= 0)
        return std::make_shared<SharedCatalogMutationsSnapshot>(params, counters, std::move(mutations), std::move(patch_parts));

    UInt64 max_mutation_version = std::numeric_limits<UInt64>::max();
    if (params.max_mutation_versions && !params.max_mutation_versions->empty())
        max_mutation_version = static_cast<UInt64>(params.max_mutation_versions->begin()->second);

    for (const auto & [version, entry] : pending->by_version)
    {
        if (version <= max_mutation_version && IMutationsSnapshot::needIncludeMutationToSnapshot(params, *entry.commands))
        {
            mutations.emplace(version, SharedCatalogMutationsSnapshot::Mutation{.commands = entry.commands, .partition_ids = entry.partition_ids});
            incrementMutationsCounters(counters, *entry.commands);
        }
    }
    return std::make_shared<SharedCatalogMutationsSnapshot>(params, counters, std::move(mutations), std::move(patch_parts));
}

std::optional<SharedCatalog::MergeAssignment> StorageSharedCatalogMergeTree::selectMutationAssignment(
    const SharedCatalog::CatalogState & state, const SetWithMemoryTracking<UUID> & excluded)
{
    using namespace SharedCatalog;

    const auto & pending = state.pendingMutations();
    if (pending.empty() || shutting_down.load(std::memory_order_acquire) || !canEnqueueBackgroundTask())
        return std::nullopt;

    const UInt64 max_source_part_size = CompactionStatistics::getMaxSourcePartBytesForMutation(*this);
    if (max_source_part_size == 0)
    {
        LOG_DEBUG(LogFrequencyLimiter(log.load(), 300),
            "Not enough idle threads to apply mutations at the moment. See settings `number_of_free_entries_in_pool_to_execute_mutation` "
            "and `background_pool_size`");
        return std::nullopt;
    }

    const auto is_selectable = [&](const CatalogPartRecord & part)
    {
        return part.kind == CatalogPartKind::Regular && part.bytes <= max_source_part_size && !excluded.contains(part.part_uuid)
            && !merger_mutator.merges_blocker.isCancelledForPartition(part.partition_id)
            && std::any_of(pending.upper_bound(part.data_version), pending.end(), [&](const auto & kv) { return mutationAppliesTo(kv.second, part); });
    };

    /// The first one in the order of the parts, so that a mutation advances through the table in a predictable order.
    const CatalogPartRecord * source = nullptr;
    for (const auto & [_, part] : state.activeParts())
    {
        if (is_selectable(part)
            && (!source || std::tie(part.partition_id, part.min_block) < std::tie(source->partition_id, source->min_block)))
            source = &part;
    }
    if (!source)
        return std::nullopt;

    /// Mutations that can be executed together are one assignment, by the rules of `StorageMergeTree::selectPartsToMutate`.
    VectorWithMemoryTracking<const CatalogPendingMutation *> applicable;
    for (auto it = pending.upper_bound(source->data_version); it != pending.end(); ++it)
    {
        if (mutationAppliesTo(it->second, *source))
            applicable.push_back(&it->second);
    }

    UInt64 mutation_version = applicable.front()->version;
    if (applicable.size() > 1)
    {
        const auto parsed = getPendingMutations();
        const size_t max_ast_elements = getContext()->getSettingsRef()[Setting::max_expanded_ast_elements];
        size_t ast_elements = 0;
        /// `MutateTask` applies the patch parts first and then the commands. An update between two mutations has to be applied
        /// between their commands (work item `P2.8`), so the second one is left for the next assignment of the part.
        const auto has_patch_between = [&](UInt64 from, UInt64 to)
        {
            return std::ranges::any_of(state.activeParts(), [&](const auto & kv)
            {
                return kv.second.kind == CatalogPartKind::Patch && from < kv.second.data_version && kv.second.data_version < to
                    && basePartitionIdOf(kv.second) == basePartitionIdOf(*source);
            });
        };
        for (size_t i = 0; i < applicable.size(); ++i)
        {
            if (i > 0 && has_patch_between(applicable[i - 1]->version, applicable[i]->version))
                break;
            const auto it = parsed->by_version.find(applicable[i]->version);
            const auto commands = it != parsed->by_version.end() ? it->second.commands : parseMutationCommands(*applicable[i]);
            if (commands->containBarrierCommand() && i > 0)
                break;
            try
            {
                ast_elements += getExpandedSize(*commands, shared_from_this(), getContext());
            }
            catch (...)
            {
                /// The worker executes the mutations before this one. This one is assigned alone, after them: its failure is
                /// then reported in `system.mutations` as its own.
                tryLogCurrentException(log, fmt::format("Cannot evaluate the size of mutation {}, it is not combined with others", applicable[i]->version));
                break;
            }
            if (i > 0 && ast_elements >= max_ast_elements)
                break;
            mutation_version = applicable[i]->version;
            /// `MutateTask` removes a dropped column, index or projection after all other commands, so a later mutation that
            /// writes it again must not be in the same task.
            if (commands->containBarrierCommand() || std::ranges::any_of(*commands, [](const MutationCommand & command) { return command.isDropOrRename(); }))
                break;
        }
    }

    MergeAssignment assignment;
    assignment.type = MergeAssignmentType::Mutate;
    assignment.partition_id = source->partition_id;
    assignment.base_partition_id = basePartitionIdOf(*source);
    assignment.source_parts.push_back(source->part_uuid);
    assignment.mutation_version = mutation_version;
    assignment.result_data_version = mutation_version;
    assignment.estimated_bytes = source->bytes;
    assignment.estimated_rows = source->rows;
    assignment.priority = source->bytes;

    auto result_info = catalogPartInfoFromRecord(*source);
    result_info.mutation = static_cast<Int64>(mutation_version);
    assignment.result_part_name = result_info.getPartNameV1();
    return assignment;
}

PreparedSetsCachePtr StorageSharedCatalogMergeTree::getPreparedSetsCache(Int64 mutation_version)
{
    std::lock_guard lock(mutation_prepared_sets_cache_mutex);
    std::erase_if(mutation_prepared_sets_cache, [](const auto & entry) { return entry.second.expired(); });
    auto & entry = mutation_prepared_sets_cache[mutation_version];
    auto cache = entry.lock();
    if (!cache)
    {
        cache = std::make_shared<PreparedSetsCache>();
        entry = cache;
    }
    return cache;
}

MutationCommandsConstPtr StorageSharedCatalogMergeTree::getCommandsToMutate(
    const SharedCatalog::CatalogState & state, const SharedCatalog::CatalogPartRecord & source, UInt64 mutation_version,
    VectorWithMemoryTracking<UInt64> & versions) const
{
    const auto parsed = getPendingMutations();
    const bool count_affected_rows = (*getSettings())[MergeTreeSetting::count_affected_rows_in_mutations];
    auto result = std::make_shared<MutationCommands>();
    for (const auto & [version, mutation] : state.pendingMutations())
    {
        if (version > mutation_version)
            break;
        if (!mutationAppliesTo(mutation, source))
            continue;
        const auto it = parsed->by_version.find(version);
        const auto commands = it != parsed->by_version.end() ? it->second.commands : parseMutationCommands(mutation);
        for (size_t i = 0; i < commands->size(); ++i)
        {
            auto & command = result->emplace_back((*commands)[i]);
            if (count_affected_rows)
                command.command_identifier = MutationCommandIdentifier{version, i};
        }
        versions.push_back(version);
    }
    if (versions.empty() || versions.back() != mutation_version)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mutation {} of part {} of table {} is not pending",
            mutation_version, source.part_uuid, getStorageID().getNameForLogs());
    return result;
}

}
