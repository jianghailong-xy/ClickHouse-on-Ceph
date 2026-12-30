/// The lightweight updates of `SharedCatalogMergeTree` (work item `P2.8`, design section 9.3, protocol section 7.11): the
/// query side. `SharedCatalogMergeTreeSinkPatch` writes and commits the patch parts of one attempt.

#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>

#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Core/Settings.h>
#include <Core/SettingsEnums.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/QueryMetadataCache.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/PatchCommit.h>
#include <Storages/MergeTree/SharedCatalogMergeTreeSinkPatch.h>
#include <Storages/MutationCommands.h>

#include <base/scope_guard.h>

#include <algorithm>
#include <chrono>

namespace ProfileEvents
{
    extern const Event PatchesAcquireLockMicroseconds;
    extern const Event PatchesAcquireLockTries;
    extern const Event SharedCatalogLightweightUpdateConflicts;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TIMEOUT_EXCEEDED;
}

namespace FailPoints
{
    extern const char scmt_patch_after_basis[];
}

namespace Setting
{
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUpdateParallelMode update_parallel_mode;
}

namespace
{

/// An update gives up after it conflicted for `lock_acquire_timeout`, but not before this many attempts.
constexpr size_t MIN_UPDATE_ATTEMPTS = 10;

/// A query that waits for the updates of this node looks at this interval whether it was cancelled.
constexpr std::chrono::milliseconds UPDATE_LOCK_RECHECK{100};

/// Waits for `lock` until `timeout_ms` has passed since the start of `waiting`.
template <typename Lock>
void lockForUpdate(Lock & lock, const ContextPtr & context, UInt64 timeout_ms)
{
    ProfileEvents::increment(ProfileEvents::PatchesAcquireLockTries);
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::PatchesAcquireLockMicroseconds);
    Stopwatch waiting;
    while (!lock.try_lock_for(UPDATE_LOCK_RECHECK))
    {
        if (auto element = context->getProcessListElementSafe())
            element->checkTimeLimit();
        if (waiting.elapsedMilliseconds() >= timeout_ms)
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
                "Failed to get the lock for a lightweight update in {} ms (`lock_acquire_timeout`): other lightweight updates of the table are running",
                timeout_ms);
    }
}

}

QueryPipeline StorageSharedCatalogMergeTree::updateLightweight(const MutationCommands & commands, ContextPtr query_context)
{
    using namespace SharedCatalog;

    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::updateLightweight");
    checkAllBucketsAreRead(query_context);
    auto & catalog_tailer = getTailer();
    catalog_node->checkNotZombie();
    stopDelayingMergesAfterStartup();

    /// Every attempt updates the partitions the query names now.
    MutationCommands resolved = commands;
    resolvePartitionIdsOfScopedCommands(resolved, query_context);

    const auto & settings = query_context->getSettingsRef();
    const UpdateParallelMode parallel_mode = settings[Setting::update_parallel_mode];
    const UInt64 timeout_ms = static_cast<UInt64>(std::max<Int64>(0, settings[Setting::lock_acquire_timeout].totalMilliseconds()));

    /// The commit detects every conflict (the fences of the touched partitions), so the lock is only to avoid computing an
    /// update in vain, and only against the other updates on this node. `auto`: updates run in parallel, and one that
    /// conflicted runs alone. `sync`: every update runs alone. `async`: no lock.
    std::shared_lock shared_lock(lightweight_updates_mutex, std::defer_lock);
    std::unique_lock exclusive_lock(lightweight_updates_mutex, std::defer_lock);
    if (parallel_mode == UpdateParallelMode::SYNC)
        lockForUpdate(exclusive_lock, query_context, timeout_ms);
    else if (parallel_mode == UpdateParallelMode::AUTO)
        lockForUpdate(shared_lock, query_context, timeout_ms);

    std::optional<Stopwatch> since_first_conflict;
    for (size_t attempt = 1;; ++attempt)
    {
        const auto status = catalog_tailer.syncAndApplyToTip();
        if (status != CatalogTailerStatus::Running)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of table {} is not applied (status {}): cannot update",
                getStorageID().getNameForLogs(), static_cast<int>(status));
        syncWorkingSet();
        assertNotReadonly(ReadonlyCheck::Applied);

        const String conflict = tryUpdateLightweight(resolved, query_context);
        if (conflict.empty())
            /// The patch parts are committed and visible to the next query: there is nothing left to execute.
            return {};

        ProfileEvents::increment(ProfileEvents::SharedCatalogLightweightUpdateConflicts);
        if (!since_first_conflict)
            since_first_conflict.emplace();
        if (attempt >= MIN_UPDATE_ATTEMPTS && since_first_conflict->elapsedMilliseconds() >= timeout_ms)
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
                "The lightweight update of table {} conflicted with other changes {} times in {} ms (`lock_acquire_timeout`), the last one: {}. "
                "Nothing was updated; retry the query",
                getStorageID().getNameForLogs(), attempt, since_first_conflict->elapsedMilliseconds(), conflict);
        LOG_DEBUG(log, "Computing the lightweight update again after a conflict (attempt {}): {}", attempt, conflict);

        if (parallel_mode == UpdateParallelMode::AUTO && shared_lock.owns_lock())
        {
            shared_lock.unlock();
            lockForUpdate(exclusive_lock, query_context, timeout_ms);
        }
    }
}

String StorageSharedCatalogMergeTree::tryUpdateLightweight(const MutationCommands & commands, const ContextPtr & query_context)
{
    using namespace SharedCatalog;

    auto context_copy = Context::createCopy(query_context);
    /// The update is computed by one node, at one catalog position.
    context_copy->setSetting("max_parallel_replicas", Field(UInt64(1)));
    /// The patch gets a version above every change committed before `P`, the patch parts and the pending mutations
    /// included, and hides them on the rows it updates: it has to be computed from values that have them.
    context_copy->setSetting("apply_patch_parts", Field(true));
    context_copy->setSetting("apply_mutations_on_fly", Field(true));

    /// A snapshot that the query took before would be at an older position, and with other settings.
    discardSharedStorageSnapshot(context_copy);

    /// The metadata of the tip of the log, not the one that the query or an attempt before a concurrent `ALTER` used.
    syncWorkingSet();
    if (auto metadata_cache = context_copy->getQueryMetadataCache())
        metadata_cache->clear();
    const auto metadata_snapshot = getInMemoryMetadataPtr(context_copy, /*bypass_metadata_cache=*/ false);
    sharding_key.checkMutation(commands, *metadata_snapshot, context_copy);
    std::optional<CatalogState> state;
    auto snapshot = createPinnedStorageSnapshot(metadata_snapshot, context_copy, &state);

    /// As `StorageMergeTree::assertNoUnfinishedClearOfBlockColumns`: the patch finds its rows by these columns.
    for (const auto & [version, mutation] : state->pendingMutations())
    {
        const auto mutation_commands = parseMutationCommands(mutation);
        if (std::ranges::any_of(*mutation_commands, [&](const MutationCommand & command) { return command.isClearOfBlockColumns(*metadata_snapshot); }))
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Cannot execute a lightweight update, because mutation {} that clears columns `_block_number` and `_block_offset` "
                "is not finished. Wait until it finishes, or kill it", version);
    }

    auto basis = state->commitBasis();
    state.reset();
    /// The commit checks the layout version of the basis, so the patch must be written with the metadata of it. The metadata of
    /// `P` is in use now.
    if (const UInt64 layout = layoutVersionOf(*metadata_snapshot); layout != basis.layout_version)
        return fmt::format("an `ALTER` changed the layout version of the table from {} to {}", layout, basis.layout_version);
    /// `utils/lightweight_updates_stress.py` reads the number from the arguments of the message.
    LOG_DEBUG(log, "Allocated block number {} of a lightweight update", patchVersionAt(basis.position));

    /// Every read of the table in this attempt, those in subqueries included, is at `P`: the patch would otherwise update
    /// rows inserted after its version. The reads run in copies of `context_copy`, which keep only its query context, so the
    /// snapshot is pinned there.
    const auto pinned_context = query_context->getQueryContext();
    const UUID table_uuid = getStorageID().uuid;
    pinned_context->setPinnedStorageSnapshot(table_uuid, std::move(snapshot));
    SCOPE_EXIT({ pinned_context->setPinnedStorageSnapshot(table_uuid, nullptr); });
    FailPointInjection::pauseFailPoint(FailPoints::scmt_patch_after_basis);

    auto [pipeline, patch_metadata] = updateLightweightImpl(commands, context_copy);
    if (!pipeline.pulling())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The pipeline of a lightweight update of table {} produces no rows", getStorageID().getNameForLogs());

    auto sink = std::make_shared<SharedCatalogMergeTreeSinkPatch>(*this, std::move(patch_metadata), std::move(basis), context_copy);
    pipeline.complete(sink);
    pipeline.setProgressCallback(query_context->getProgressCallback());
    pipeline.setProcessListElement(query_context->getProcessListElement());

    CompletedPipelineExecutor executor(pipeline);
    executor.execute();
    return sink->conflict();
}

}
