#include <Storages/MergeTree/SharedCatalog/GarbageCollector.h>

#include <Storages/MergeTree/SharedCatalog/CatalogBackup.h>
#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogSnapshot.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/CommitRecord.h>
#include <Storages/MergeTree/SharedCatalog/DropCommit.h>
#include <Storages/MergeTree/SharedCatalog/GcMetaState.h>
#include <Storages/MergeTree/SharedCatalog/MultiStepOperation.h>
#include <Storages/MergeTree/SharedCatalog/RadosGcPools.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadPool.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Core/UUID.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <base/scope_guard.h>

#include <algorithm>

namespace DB
{
namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CORRUPTED_DATA;
    extern const int FAULT_INJECTED;
    extern const int LOGICAL_ERROR;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNKNOWN_FORMAT_VERSION;
}

namespace FailPoints
{
    extern const char scmt_gc_zombie_leader[];
    extern const char scmt_gc_between_deleting_and_object_delete[];
    extern const char scmt_gc_after_n_object_deletes[];
    extern const char scmt_gc_between_object_delete_and_remove_blobset[];
    extern const char scmt_gc_snapshot_every_commit[];
    extern const char scmt_m_gc_latch_late[];
    extern const char scmt_m_gc_orphan_recheck_late[];
    extern const char scmt_m_log_delete_late[];
    extern const char scmt_m_dedup_cleanup_late[];
    extern const char scmt_m_snapshot_publish_late[];
    extern const char scmt_snapshot_between_write_and_publish[];
    extern const char scmt_table_purge_after_log_removed[];
    extern const char scmt_table_purge_before_snapshots_removed[];
    extern const char scmt_table_purge_between_steps[];
}
}

namespace DB::SharedCatalog
{

namespace
{

/// The content of `R/gc_generation` (protocol section 4.2), as `M-BOOTSTRAP` writes it.
UInt64 parseGcGeneration(std::string_view data)
{
    if (data.empty() || static_cast<UInt8>(data[0]) != CATALOG_FORMAT_VERSION)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unsupported format of `gc_generation` ({} bytes)", data.size());
    ReadBufferFromMemory in(data.data() + 1, data.size() - 1);
    UInt64 generation = 0;
    readVarUInt(generation, in);
    if (!in.eof())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Trailing bytes in `gc_generation`");
    return generation;
}

String serializeGcGeneration(UInt64 generation)
{
    WriteBufferFromOwnString out;
    writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), out);
    writeVarUInt(generation, out);
    return out.str();
}

/// The fence failed, the session is gone, or a stop was requested: the round must stop, never retry.
bool isRoundEnding(const Exception & e)
{
    return e.code() == ErrorCodes::ABORTED;
}

bool isSessionGone(const Coordination::Exception & e, const ZooKeeperWithFaultInjection & zk)
{
    return Coordination::isHardwareError(e.code) && zk.expired();
}

}

String GarbageCollectorRoundStats::toString() const
{
    return fmt::format(
        "leader {}, latched {}, generation {}, tables {}, tables unchanged {}, horizons advanced {}, parts collected {}, backlog {}, "
        "selection ms {}, collect ms {}, object deletion ms {}, node removal ms {}, snapshot/truncation ms {}, "
        "preparation ms {}, horizon ms {}, global cleanup ms {}, orphan scan ms {}, round ms {}, blobsets deleted {}, "
        "blobsets still referenced {}, attempts abandoned {}, objects deleted {}, deduplication hashes cleared {}, "
        "deduplication hashes expired {}, "
        "operations abandoned {}, operations removed {}, operation references released {}, release records processed {}, "
        "backups deleted {}, snapshots published {}, snapshot objects deleted {}, logs truncated {}, log entries deleted {}, "
        "tables purged {}, orphan scans finished {}, objects scanned {}, orphan candidates {}, orphaned objects deleted {}, "
        "unattributed objects {}, tombstones expired {}, errors {}",
        leader, latched, generation, tables, tables_unchanged, horizons_advanced, parts_collected, backlog,
        selection_ms, collect_ms, object_deletion_ms, node_removal_ms, snapshot_truncation_ms,
        preparation_ms, horizon_ms, global_cleanup_ms, orphan_scan_ms, round_ms, blobsets_deleted, blobsets_still_referenced,
        attempts_abandoned, objects_deleted, dedup_hashes_cleared, dedup_hashes_expired, operations_abandoned, operations_removed,
        operation_refs_released, released_records_processed, backups_deleted, snapshots_published, snapshot_objects_deleted,
        logs_truncated, log_entries_deleted, tables_purged, orphans.scans_finished, orphans.objects_scanned, orphans.candidates,
        orphans.objects_deleted, orphans.objects_unattributed, orphans.tombstones_expired, errors);
}

namespace
{

struct GcWorkerSession
{
    ZooKeeperWithFaultInjectionPtr zk;
    zkutil::ZooKeeperPtr owned_parent;

    ~GcWorkerSession()
    {
        if (owned_parent)
            owned_parent->finalize("GC worker round ended");
    }
};

struct GcWorkerSessions
{
    VectorWithMemoryTracking<std::unique_ptr<GcWorkerSession>> by_slot;
};

}

struct GcTablePurge
{
    GcTablePurge(const CatalogTablePaths & paths, const Coordination::Stat & stat)
        : dropped_path(paths.dropped()), version(stat.version), mzxid(stat.mzxid), mtime(stat.mtime)
    {
    }

    bool matches(const Coordination::Stat & stat) const
    {
        return stat.version == version && stat.mzxid == mzxid && stat.mtime == mtime;
    }

    Coordination::RequestPtr check() const
    {
        Coordination::Stat identity{
            .czxid = -1,
            .mzxid = mzxid,
            .ctime = -1,
            .mtime = mtime,
            .version = version,
            .cversion = -1,
            .aversion = -1,
            .ephemeralOwner = -1,
            .dataLength = -1,
            .numChildren = -1,
            .pzxid = -1,
        };
        return zkutil::makeCheckRequest(dropped_path, version, /*not_exists=*/ false, identity);
    }

    String dropped_path;
    int32_t version;
    Int64 mzxid;
    Int64 mtime;
};

struct GarbageCollector::Round
{
    bool skip_unchanged_tables = false;
    ZooKeeperWithFaultInjectionPtr zk;
    /// Shared by every worker Round, destroyed after the last one. No session belongs to a global-pool thread.
    std::shared_ptr<GcWorkerSessions> worker_sessions = std::make_shared<GcWorkerSessions>();
    std::shared_ptr<std::atomic<bool>> stop_requested = std::make_shared<std::atomic<bool>>(false);
    Coordination::RequestPtr leader_fence;
    /// `w_gen`: the version of `R/gc_generation` written by this round's `M-GC-GENERATION`.
    int32_t generation_version = -1;
    /// The zxid of that write: what this round may collect was removed from the catalog before it (`collectRemovedParts`).
    int64_t generation_zxid = 0;
    /// The round's Keeper time (`M-GC-CLOCK`), in milliseconds.
    Int64 clock_ms = 0;
    GarbageCollectorRoundStats stats;
    MapWithMemoryTracking<String, BlobsetStorage> storages;

    /// The regression checks: the content of `R/cluster_id`, and the value of `R/gc_generation` before this round's
    /// `M-GC-GENERATION`.
    String cluster_id;
    UInt64 previous_generation = 0;
    /// The meta stores that passed `useStorage`, and those that have the generation of this round, by identity.
    SetWithMemoryTracking<String> checked_stores;
    SetWithMemoryTracking<String> recorded_generation;
    /// The tables whose storage could not be checked, or does not have the generation of the round.
    SetWithMemoryTracking<UUID> skipped_tables;
    /// The pass over the current table, and the last version completed for each table of this round.
    std::optional<GcTablePass> pass;
    /// `PURGE-CHECK`: the identity of `T/dropped` established by step 1 of this purge, or read when this round resumed it.
    std::optional<GcTablePurge> purge;
    MapWithMemoryTracking<UUID, GcTablePass> table_passes;
    /// `probeTables`: `T/dropped` does not exist and `T/log` has the last entry that GC applied.
    SetWithMemoryTracking<UUID> tables_with_known_log_end;
    /// `probeTables`: of those, the tables whose log has no further entry and which have no operation.
    SetWithMemoryTracking<UUID> unchanged_tables;
};

struct GarbageCollector::TableState
{
    std::unique_ptr<CatalogLogTailer> tailer;
    /// The log entry at the position of the snapshot that the tailer started from.
    std::optional<CatalogLogEntryIdentity> snapshot_entry;
    /// The range drops (`removal_position/partition`) whose deduplication hashes GC cleared already.
    SetWithMemoryTracking<String> cleared_dedup;
    /// The next pass starts after this pending-removal UUID, wrapping at the end, so failures cannot starve later candidates.
    std::optional<UUID> collection_cursor;
    /// This collector deleted the log entries below this position. An entry that an earlier leader left is deleted too.
    UInt64 log_deleted_below = 0;
    /// The last pass over the table left nothing to do: `gc_horizon` is at the end of the log as applied, every removed part
    /// is collected, and the log is truncated up to the latest snapshot. Only a new log entry, an operation or a drop
    /// gives GC work again.
    bool nothing_left = false;
    /// Background rounds that may leave the table out before its next complete pass.
    UInt64 rounds_to_skip = 0;
    /// `cleanupDeduplication`: the window of the table, and the content of `T/metadata` that it is from.
    DeduplicationWindow dedup_window;
    String dedup_window_metadata;
    /// By partition, a lower bound of the `ctime` of its deduplication hashes.
    MapWithMemoryTracking<String, Int64> oldest_dedup_hash_ms;
};

namespace
{

/// A table without changes gets a complete pass after this many background rounds, plus or minus a half.
constexpr UInt64 ROUNDS_BETWEEN_COMPLETE_PASSES = 40;

}

GarbageCollector::GarbageCollector(
    String root_,
    NodeOwner owner_,
    ZooKeeperGetter get_zookeeper_,
    BlobsetStorageResolver resolve_storage_,
    TableStorageResolver resolve_table_storage_,
    GarbageCollectorSettings settings_,
    LoggerPtr log_,
    DeduplicationWindowResolver resolve_deduplication_window_)
    : root(std::move(root_))
    , owner(std::move(owner_))
    , get_zookeeper(std::move(get_zookeeper_))
    , resolve_storage(std::move(resolve_storage_))
    , resolve_table_storage(std::move(resolve_table_storage_))
    , resolve_deduplication_window(std::move(resolve_deduplication_window_))
    , settings(std::move(settings_))
    , log(std::move(log_))
    , election(root + "/leaders/gc", owner, log)
    , orphan_scanner(root, settings.orphans, log)
{
}

GarbageCollector::~GarbageCollector() = default;

void GarbageCollector::setWakeCallback(std::function<void()> callback)
{
    election.setWakeCallback(std::move(callback));
}

void GarbageCollector::resign() noexcept
{
    /// Wait for the round-owned worker sessions to close before leaving the leadership.
    std::lock_guard round_lock(round_mutex);
    try
    {
        auto zk = get_zookeeper();
        if (zk && !zk->expired())
            election.resign(*zk);
        else
            election.reset();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot resign as the GC leader");
        election.reset();
    }
}

Coordination::Requests GarbageCollector::fence(const Round & round) const
{
    if (round.purge)
    {
        auto ops = leaderFence(round);
        ops.emplace_back(round.purge->check());
        return ops;
    }
    return round.pass ? round.pass->check() : leaderFence(round);
}

Coordination::Requests GarbageCollector::leaderFence(const Round & round) const
{
    Coordination::Requests ops;
    ops.emplace_back(round.leader_fence);
    ops.emplace_back(zkutil::makeCheckRequest(CatalogPaths::gcGenerationPath(root), round.generation_version));
    ops.emplace_back(zkutil::makeCheckRequest(CatalogPaths::gcLatchPath(root), -1, /*not_exists=*/ true));
    return ops;
}

void GarbageCollector::stopRound(Round & round) const noexcept
{
    round.stop_requested->store(true);
}

void GarbageCollector::checkRoundRunning(Round & round) const
{
    if (stop_requested.load() || round.stop_requested->load())
    {
        stopRound(round);
        throw Exception(ErrorCodes::ABORTED, "The GC round stops");
    }
}

const GcTablePass * GarbageCollector::tablePass(Round & round, const UUID & table_uuid)
{
    if (const auto it = round.table_passes.find(table_uuid); it != round.table_passes.end())
        return &it->second;

    const CatalogTablePaths paths(CatalogPaths::tablePath(root, table_uuid));
    round.zk->sync(paths.readers());
    Coordination::Stat stat;
    if (!round.zk->exists(paths.readers(), &stat))
        return nullptr;
    const auto [it, inserted] = round.table_passes.emplace(table_uuid, GcTablePass(paths, leaderFence(round), stat.version));
    return &it->second;
}

Coordination::Error GarbageCollector::fencedMulti(
    Round & round, CatalogWriteId write_id, const Coordination::Requests & ops, size_t & failed, Coordination::Responses * responses_out)
{
    return fencedMultiForTables(round, {}, write_id, ops, failed, responses_out);
}

Coordination::Error GarbageCollector::fencedMultiForTables(
    Round & round, const SetWithMemoryTracking<UUID> & table_uuids, CatalogWriteId write_id, const Coordination::Requests & ops, size_t & failed, Coordination::Responses * responses_out)
{
    /// Every step of a round writes through here, and a round may end between any two writes.
    checkRoundRunning(round);

    Coordination::Requests all;
    if (table_uuids.empty())
    {
        all = fence(round);
    }
    else
    {
        all = leaderFence(round);
        const size_t leader_fence_size = all.size();
        for (const auto & table_uuid : table_uuids)
        {
            const auto * pass = tablePass(round, table_uuid);
            if (!pass)
                continue;
            auto check = pass->check();
            all.insert(all.end(), check.begin() + leader_fence_size, check.end());
        }
    }
    const size_t fence_size = all.size();
    all.insert(all.end(), ops.begin(), ops.end());

    Coordination::Responses responses;
    const auto code = catalogTryMulti(write_id, *round.zk, all, responses);
    if (code == Coordination::Error::ZOK)
    {
        if (responses_out)
            responses_out->assign(responses.begin() + fence_size, responses.end());
        return code;
    }

    const size_t index = zkutil::getFailedOpIndex(code, responses);
    if (index < fence_size)
    {
        stopRound(round);
        throw Exception(ErrorCodes::ABORTED,
            "GC-FENCE, PASS-CHECK, or PURGE-CHECK failed on `{}` ({}) in {}: this process is no longer the GC leader of this round, "
            "another round moved `gc_generation`, `gc/latch` is set, or Keeper was restored from an older state during the pass or purge "
            "over the table; the round stops",
            all[index]->getPath(), code, catalogWriteName(write_id));
    }
    failed = index - fence_size;
    return code;
}

void GarbageCollector::checkFence(Round & round)
{
    if (!round.zk || round.zk->expired())
    {
        stopRound(round);
        throw Exception(ErrorCodes::ABORTED, "The Keeper session of the GC round is gone; the round stops");
    }
    checkRoundRunning(round);
    round.zk->sync(root);
    Coordination::Stat generation_stat;
    Coordination::Stat dropped_stat;
    const bool fence_holds = round.zk->exists(round.leader_fence->getPath())
        && round.zk->exists(CatalogPaths::gcGenerationPath(root), &generation_stat)
        && generation_stat.version == round.generation_version
        && !round.zk->exists(CatalogPaths::gcLatchPath(root))
        && (!round.purge || (round.zk->exists(round.purge->dropped_path, &dropped_stat) && round.purge->matches(dropped_stat)));
    if (!fence_holds)
    {
        stopRound(round);
        throw Exception(ErrorCodes::ABORTED, "GC-FENCE or PURGE-CHECK no longer holds; the round stops");
    }
}

template <typename F>
auto GarbageCollector::retryUnknown(Round & round, std::string_view what, F && step)
{
    for (size_t attempt = 0;; ++attempt)
    {
        try
        {
            return step();
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code) || attempt >= settings.max_retries)
                throw;
            if (round.zk->expired())
            {
                stopRound(round);
                throw;
            }
            /// Unknown outcome (protocol section 3.7): the step reads the state after `sync` and issues what is missing.
            LOG_INFO(log, "Unknown outcome of {} (attempt {}), reading the state again: {}", what, attempt + 1, e.message());
        }
    }
}

void GarbageCollector::bumpGeneration(Round & round)
{
    const String path = CatalogPaths::gcGenerationPath(root);
    std::optional<UInt64> written;
    retryUnknown(round, "M-GC-GENERATION", [&]
    {
        round.zk->sync(path);
        Coordination::Stat stat;
        const UInt64 generation = parseGcGeneration(round.zk->get(path, &stat));
        /// Only the GC leader writes `gc_generation`: the value we wrote means our write applied (protocol section 3.7).
        if (written && generation == *written)
        {
            round.generation_version = stat.version;
            round.generation_zxid = stat.mzxid;
            round.stats.generation = generation;
            return;
        }

        Coordination::Requests ops;
        ops.emplace_back(round.leader_fence);
        ops.emplace_back(zkutil::makeCheckRequest(CatalogPaths::gcLatchPath(root), -1, /*not_exists=*/ true));
        ops.emplace_back(zkutil::makeSetRequest(path, serializeGcGeneration(generation + 1), stat.version));
        written = generation + 1;

        Coordination::Responses responses;
        const auto code = catalogTryMulti(CatalogWriteId::MGcGeneration, *round.zk, ops, responses);
        if (code != Coordination::Error::ZOK)
            throw Exception(ErrorCodes::ABORTED,
                "M-GC-GENERATION failed on `{}` ({}): the leadership was lost, the latch is set, or another leader wrote "
                "`gc_generation`; the round stops",
                ops[zkutil::getFailedOpIndex(code, responses)]->getPath(), code);
        const auto & written_stat = dynamic_cast<const Coordination::SetResponse &>(*responses.at(2)).stat;
        round.generation_version = written_stat.version;
        round.generation_zxid = written_stat.mzxid;
        round.stats.generation = generation + 1;
    });
}

void GarbageCollector::readClock(Round & round)
{
    retryUnknown(round, "M-GC-CLOCK", [&]
    {
        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeSetRequest(CatalogPaths::gcClockPath(root), "format version: 1\nleader: " + owner.node + "\n", -1));
        Coordination::Responses responses;
        size_t failed = 0;
        const auto code = fencedMulti(round, CatalogWriteId::MGcClock, ops, failed, &responses);
        if (code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(code, CatalogPaths::gcClockPath(root));
        round.clock_ms = dynamic_cast<const Coordination::SetResponse &>(*responses.at(0)).stat.mtime;
    });
}

void GarbageCollector::latch(Round & round, const String & reason, const String & details)
{
    /// Queued workers and workers already past their fenced transition stop before any further deletion.
    stopRound(round);
    const String path = CatalogPaths::gcLatchPath(root);
    LOG_ERROR(log, "GC stops deleting: {} ({}). Creating `{}`; an operator has to resolve the cause and remove it", details, reason, path);

    String one_line = details;
    std::ranges::replace(one_line, '\n', ' ');
    Coordination::Requests ops;
    ops.emplace_back(round.leader_fence);
    ops.emplace_back(zkutil::makeCreateRequest(
        path, fmt::format("format version: 1\nreason: {}\ndetails: {}\n", reason, one_line), zkutil::CreateMode::Persistent));

    Coordination::Requests late_copy;
    try
    {
        retryUnknown(round, "M-GC-LATCH", [&]
        {
            /// `scmt_m_gc_latch_late` (fault-injection test plan, section 3.2): the first `multi` is held back, and sent after the
            /// outcome is resolved.
            fiu_do_on(FailPoints::scmt_m_gc_latch_late, { late_copy = ops; });

            Coordination::Responses responses;
            const auto code = catalogTryMulti(CatalogWriteId::MGcLatch, *round.zk, ops, responses);
            /// `ZNODEEXISTS`: an attempt whose response was lost, or an operator, created it.
            if (code == Coordination::Error::ZOK || code == Coordination::Error::ZNODEEXISTS)
                return;
            if (zkutil::getFailedOpIndex(code, responses) == 0)
                throw Exception(ErrorCodes::ABORTED, "M-GC-LATCH failed: this process is no longer the GC leader; the round stops");
            throw zkutil::KeeperException::fromPath(code, path);
        });
    }
    catch (const Coordination::Exception & e)
    {
        /// The check failed, whether or not the latch exists. An exception of Keeper would only skip a table or a disk.
        throw Exception(ErrorCodes::ABORTED, "GC found that {}, and could not create `{}`: {}; the round stops", details, path, e.message());
    }
    if (!late_copy.empty())
        sendLateCopy(CatalogWriteId::MGcLatch, *round.zk, late_copy, UUIDHelpers::Nil, log);

    round.stats.latched = true;
    throw Exception(ErrorCodes::ABORTED, "GC is latched: {}; the round stops", details);
}

const BlobsetStorage & GarbageCollector::tableStorage(Round & round, const CatalogTablePaths & paths, const UUID & table_uuid)
{
    auto it = table_storages.find(table_uuid);
    if (it == table_storages.end())
        it = table_storages.emplace(table_uuid, resolve_table_storage(round.zk->get(paths.metadata()))).first;
    return it->second;
}

void GarbageCollector::useStorage(Round & round, const BlobsetStorage & storage)
{
    const String identity = storage.meta_store->identity();
    const bool first_in_round = !round.checked_stores.contains(identity);
    useMetaStore(round, storage.meta_store);
    if (first_in_round)
        known_storages.insert_or_assign(identity, storage);
}

void GarbageCollector::useMetaStore(Round & round, const std::shared_ptr<ICatalogMetaStore> & meta_store)
{
    const String identity = meta_store->identity();
    if (!round.checked_stores.contains(identity))
    {
        GcMetaState state(meta_store, root);
        if (state.getOrCreateClusterId(round.cluster_id) != round.cluster_id)
            latch(round, "cluster_id", fmt::format(
                "the `cluster_id` of `{}` in Keeper is not the one recorded in the meta store: Keeper was replaced", root));
        /// The rounds that could not read this store have raised the generation in Keeper, so it is compared with the one
        /// before them.
        const UInt64 known_generation = verified_stores.contains(identity) ? round.previous_generation : first_generation;
        if (const auto recorded = state.generation(); recorded && *recorded > known_generation)
            latch(round, "gc_generation", fmt::format(
                "`gc_generation` was {} in Keeper before this round, and the meta store has {}: Keeper was restored from an older state",
                known_generation, *recorded));
        verified_stores.insert(identity);
        round.checked_stores.insert(identity);
    }

    /// The generation of the round is not written yet while the round still checks the tables.
    if (round.generation_version >= 0)
        recordGeneration(round, meta_store);
}

void GarbageCollector::recordGeneration(Round & round, const std::shared_ptr<ICatalogMetaStore> & meta_store)
{
    const String identity = meta_store->identity();
    if (round.recorded_generation.contains(identity))
        return;
    GcMetaState state(meta_store, root);
    state.raiseGeneration(round.stats.generation);
    if (const auto recorded = state.generation(); recorded != round.stats.generation)
        latch(round, "gc_generation", fmt::format(
            "`gc_generation` of this round is {}, and the meta store has {}: Keeper was restored from an older state",
            round.stats.generation, recorded.value_or(0)));
    /// Only now: a store without the generation of the round is not used in it.
    round.recorded_generation.insert(identity);
}

bool GarbageCollector::keeperKnowsPosition(Round & round, const CatalogTablePaths & paths, UInt64 position)
{
    if (round.zk->exists(paths.logEntry(position)))
        return true;
    /// The entry may have been truncated: then the pointer names a snapshot at or after it, or there are later entries.
    if (CatalogSnapshotPointer::parse(round.zk->get(paths.snapshot())).position >= position)
        return true;
    const auto entries = listLogEntries(round, paths);
    return !entries.empty() && entries.back().first >= position;
}

void GarbageCollector::checkRegression(Round & round, const VectorWithMemoryTracking<UUID> & table_uuids)
{
    auto & zk = *round.zk;
    round.cluster_id = zk.get(CatalogPaths::clusterIdPath(root));
    round.previous_generation = parseGcGeneration(zk.get(CatalogPaths::gcGenerationPath(root)));
    if (last_generation != round.previous_generation)
    {
        /// The first round, or another process led GC since the last one: everything is checked anew.
        orphan_scanner.reset();
        verified_stores.clear();
        verified_tables.clear();
        collected_purge_parts.clear();
        first_generation = round.previous_generation;
        for (auto & [_, table] : tables)
            table->nothing_left = false;
    }

    probeTables(round, table_uuids);

    for (const auto & table_uuid : table_uuids)
    {
        const CatalogTablePaths paths(CatalogPaths::tablePath(root, table_uuid));
        try
        {
            const auto storage = tableStorage(round, paths, table_uuid);
            useStorage(round, storage);

            /// The checks below, already answered: the table is not being purged, and Keeper knows the position.
            if (verified_tables.contains(table_uuid) && round.tables_with_known_log_end.contains(table_uuid))
                continue;

            /// A purge removes the log before the snapshots (protocol section 11.4).
            String dropped;
            if (zk.tryGet(paths.dropped(), dropped) && CatalogDroppedRecord::parse(dropped).state == CatalogTableDropState::Purging)
                continue;

            std::optional<UInt64> known;
            if (const auto it = tables.find(table_uuid); it != tables.end())
                known = it->second->tailer->appliedPosition();
            /// What this process published since its last round is at or below the position it applied.
            if (!verified_tables.contains(table_uuid))
                for (const auto & key : storage.meta_store->listKeys(CatalogSnapshotKeys::table(table_uuid)))
                    known = std::max(known.value_or(0),
                        CatalogSnapshotKeys::positionOfDirectory(CatalogSnapshotKeys::directoryNameOf(table_uuid, key)));

            if (known && !keeperKnowsPosition(round, paths, *known))
                latch(round, "log_position", fmt::format(
                    "GC knows position {} of table {}, which is after the last entry of its log in Keeper: Keeper was restored from an older state",
                    *known, table_uuid));
            verified_tables.insert(table_uuid);
        }
        catch (const Exception & e)
        {
            if (isRoundEnding(e))
                throw;
            if (const auto * keeper_error = dynamic_cast<const Coordination::Exception *>(&e); keeper_error && isSessionGone(*keeper_error, zk))
                throw;
            ++round.stats.errors;
            round.skipped_tables.insert(table_uuid);
            tryLogCurrentException(log, fmt::format("GC skips table {} in this round, because its storage cannot be checked", table_uuid));
        }
    }
}

void GarbageCollector::probeTables(Round & round, const VectorWithMemoryTracking<UUID> & table_uuids)
{
    struct Probe
    {
        UUID table_uuid;
        CatalogTablePaths paths;
        UInt64 position;
        UInt64 next_sequence;
    };
    VectorWithMemoryTracking<Probe> probes;
    for (const auto & table_uuid : table_uuids)
    {
        const auto it = tables.find(table_uuid);
        if (it == tables.end())
            continue;
        if (const auto position = it->second->tailer->appliedPosition())
            probes.push_back({table_uuid, CatalogTablePaths(CatalogPaths::tablePath(root, table_uuid)), *position, it->second->tailer->nextExpectedSequence()});
    }

    constexpr size_t nodes_per_table = 4;
    constexpr size_t batch = 250;
    for (size_t begin = 0; begin < probes.size(); begin += batch)
    {
        if (stop_requested.load())
            throw Exception(ErrorCodes::ABORTED, "The GC round stops before the regression checks: this catalog node shuts down");
        const size_t end = std::min(probes.size(), begin + batch);
        std::vector<String> node_paths;
        node_paths.reserve((end - begin) * nodes_per_table);
        for (size_t i = begin; i < end; ++i)
        {
            node_paths.push_back(probes[i].paths.dropped());
            node_paths.push_back(probes[i].paths.logEntry(probes[i].position));
            node_paths.push_back(probes[i].paths.logEntry(probes[i].next_sequence));
            node_paths.push_back(probes[i].paths.ops());
        }

        auto responses = round.zk->exists(node_paths);
        for (size_t i = 0; i < node_paths.size(); ++i)
            if (responses[i].error != Coordination::Error::ZOK && responses[i].error != Coordination::Error::ZNONODE)
                throw zkutil::KeeperException::fromPath(responses[i].error, node_paths[i]);

        for (size_t i = begin; i < end; ++i)
        {
            const size_t first = (i - begin) * nodes_per_table;
            const auto exists = [&](size_t node) { return responses[first + node].error == Coordination::Error::ZOK; };
            if (exists(0) || !exists(1))
                continue;
            round.tables_with_known_log_end.insert(probes[i].table_uuid);
            if (!exists(2) && exists(3) && responses[first + 3].stat.numChildren == 0)
                round.unchanged_tables.insert(probes[i].table_uuid);
        }
    }
}

GarbageCollectorRoundStats GarbageCollector::runRound(bool skip_unchanged_tables)
{
    Stopwatch round_stopwatch;
    std::lock_guard round_lock(round_mutex);

    Round round;
    round.skip_unchanged_tables = skip_unchanged_tables;
    round.zk = get_zookeeper();
    if (!election.refresh(*round.zk))
        return round.stats;
    round.stats.leader = true;
    round.leader_fence = election.fence();

    round.zk->sync(root);
    if (round.zk->exists(CatalogPaths::gcLatchPath(root)))
    {
        /// Only an operator removes the latch (protocol section 8.5): no deletion until then.
        LOG_WARNING(log, "GC is latched (`{}` exists): no GC round until an operator removes it", CatalogPaths::gcLatchPath(root));
        round.stats.latched = true;
        /// After the latch is removed everything is checked anew.
        last_generation.reset();
        return round.stats;
    }

    try
    {
        runLedRound(round);
    }
    catch (const Exception &)
    {
        /// The round latched GC and ended there. The reason is in the log and in `R/gc/latch`.
        if (!round.stats.latched)
            throw;
        last_generation.reset();
    }
    round.stats.round_ms += round_stopwatch.elapsedMilliseconds();
    LOG_INFO(log, "GC round done: {}", round.stats.toString());
    return round.stats;
}

void GarbageCollector::runLedRound(Round & round)
{
    Strings table_names;
    const auto tables_code = round.zk->tryGetChildren(root + "/tables", table_names);
    if (tables_code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(tables_code, root + "/tables");

    VectorWithMemoryTracking<UUID> table_uuids;
    SetWithMemoryTracking<UUID> present;
    for (const auto & name : table_names)
    {
        UUID table_uuid;
        if (!tryParse(table_uuid, name))
        {
            LOG_WARNING(log, "Skipping `{}/tables/{}`: not a table UUID", root, name);
            continue;
        }
        table_uuids.push_back(table_uuid);
        present.insert(table_uuid);
    }
    /// Tables purged by an earlier leader, or never seen again.
    std::erase_if(tables, [&](const auto & item) { return !present.contains(item.first); });
    std::erase_if(table_storages, [&](const auto & item) { return !present.contains(item.first); });
    std::erase_if(collected_purge_parts, [&](const auto & item) { return !present.contains(item.first); });
    std::erase_if(purge_collection_cursors, [&](const auto & item) { return !present.contains(item.first); });

    Stopwatch preparation_stopwatch;
    checkRegression(round, table_uuids);
    bumpGeneration(round);
    last_generation = round.stats.generation;
    for (const auto & identity : round.checked_stores)
    {
        try
        {
            recordGeneration(round, known_storages.at(identity).meta_store);
        }
        catch (const Exception & e)
        {
            if (isRoundEnding(e))
                throw;
            /// As for a store that could not be checked: nothing is collected in it, and the tables of the other stores are
            /// not held up. Its blobsets are not deleted either, because `useStorage` records the generation first.
            ++round.stats.errors;
            for (const auto & [table_uuid, storage] : table_storages)
                if (storage.meta_store->identity() == identity)
                    round.skipped_tables.insert(table_uuid);
            tryLogCurrentException(log, fmt::format(
                "GC skips the tables of the meta store `{}` in this round, because the generation of the round cannot be recorded in it", identity));
        }
    }

    /// The adversary "zombie GC leader" (fault-injection plan section 3.3): the leader is paused after it took the
    /// generation, loses its candidate meanwhile, and continues; every later write of the round fails on `GC-FENCE`.
    FailPointInjection::pauseFailPoint(FailPoints::scmt_gc_zombie_leader);
    readClock(round);
    round.stats.preparation_ms += preparation_stopwatch.elapsedMilliseconds();

    for (const auto & table_uuid : table_uuids)
    {
        ++round.stats.tables;
        if (round.skipped_tables.contains(table_uuid))
            continue;
        if (canSkip(round, table_uuid))
        {
            ++round.stats.tables_unchanged;
            continue;
        }
        try
        {
            collectTable(round, table_uuid);
        }
        catch (const Exception & e)
        {
            if (isRoundEnding(e))
                throw;
            ++round.stats.errors;
            tryLogCurrentException(log, fmt::format("GC of table {} failed", table_uuid));
            /// A failed fence inside a shared primitive (`advanceGcHorizon`, `M-DEDUP-CLEAR`) ends the round here.
            checkFence(round);
        }
    }
    Stopwatch cleanup_stopwatch;
    collectAttempts(round);
    collectBackups(round);
    collectReleased(round);
    round.stats.global_cleanup_ms += cleanup_stopwatch.elapsedMilliseconds();
    Stopwatch orphan_stopwatch;
    scanForOrphans(round);
    round.stats.orphan_scan_ms += orphan_stopwatch.elapsedMilliseconds();
}

bool GarbageCollector::canSkip(const Round & round, const UUID & table_uuid)
{
    if (!round.skip_unchanged_tables || !round.unchanged_tables.contains(table_uuid))
        return false;
    /// It changes when a snapshot is due, which the last pass could not know.
    bool snapshot_every_commit = false;
    fiu_do_on(FailPoints::scmt_gc_snapshot_every_commit, { snapshot_every_commit = true; });
    auto & table = *tables.at(table_uuid);
    if (!table.nothing_left || table.rounds_to_skip == 0 || snapshot_every_commit)
        return false;
    --table.rounds_to_skip;
    return true;
}

void GarbageCollector::scanForOrphans(Round & round)
{
    OrphanScanner::Round scan;
    scan.clock_ms = round.clock_ms;
    scan.generation = round.stats.generation;
    scan.cluster_id = round.cluster_id;
    scan.use_meta_store = [&](const std::shared_ptr<ICatalogMetaStore> & meta_store) { useMetaStore(round, meta_store); };
    scan.exists = [&](const std::vector<String> & paths)
    {
        round.zk->sync(root);
        std::vector<bool> result;
        result.reserve(paths.size());
        constexpr size_t batch = 1000;
        for (size_t begin = 0; begin < paths.size(); begin += batch)
        {
            const std::vector<String> part(paths.begin() + begin, paths.begin() + std::min(paths.size(), begin + batch));
            auto responses = round.zk->exists(part);
            for (size_t i = 0; i < part.size(); ++i)
            {
                if (responses[i].error != Coordination::Error::ZOK && responses[i].error != Coordination::Error::ZNONODE)
                    throw zkutil::KeeperException::fromPath(responses[i].error, part[i]);
                result.push_back(responses[i].error == Coordination::Error::ZOK);
            }
        }
        return result;
    };
    scan.recheck = [&](const std::vector<String> & paths) { recheckOrphans(round, paths); };
    scan.latch = [&](const String & reason, const String & details) { latch(round, reason, details); };
    scan.check_stop = [&]
    {
        if (stop_requested.load())
            throw Exception(ErrorCodes::ABORTED, "The GC round stops in the orphan scan: this catalog node shuts down");
    };

    /// What one scan covers: a disk, or all disks with the same pools.
    MapWithMemoryTracking<String, VectorWithMemoryTracking<BlobsetStorage>> scans;
    for (const auto & [identity, storage] : known_storages)
        scans[storage.pools ? storage.pools->identity() : identity].push_back(storage);
    for (const auto & [identity, storages] : scans)
    {
        try
        {
            for (const auto & storage : storages)
                useMetaStore(round, storage.meta_store);
            orphan_scanner.run(storages, scan, round.stats.orphans);
        }
        catch (const Exception & e)
        {
            if (isRoundEnding(e))
                throw;
            if (const auto * keeper_error = dynamic_cast<const Coordination::Exception *>(&e); keeper_error && isSessionGone(*keeper_error, *round.zk))
                throw;
            ++round.stats.errors;
            tryLogCurrentException(log, fmt::format("The orphan scan of `{}` failed", identity));
        }
    }
}

void GarbageCollector::recheckOrphans(Round & round, const std::vector<String> & node_paths)
{
    Coordination::Requests ops;
    for (const auto & path : node_paths)
        ops.emplace_back(zkutil::makeCheckRequest(path, -1, /*not_exists=*/ true));

    Coordination::Requests late_copy;
    retryUnknown(round, "M-GC-ORPHAN-RECHECK", [&]
    {
        /// `scmt_m_gc_orphan_recheck_late` (fault-injection test plan, section 3.2).
        fiu_do_on(FailPoints::scmt_m_gc_orphan_recheck_late,
        {
            late_copy = fence(round);
            late_copy.insert(late_copy.end(), ops.begin(), ops.end());
        });

        size_t failed = 0;
        const auto code = fencedMulti(round, CatalogWriteId::MGcOrphanRecheck, ops, failed);
        if (code == Coordination::Error::ZOK)
            return;
        if (code == Coordination::Error::ZNODEEXISTS)
            latch(round, "orphan_recheck", fmt::format(
                "`{}` exists, and the orphan scan found an object of it when it did not: Keeper was restored from an older state",
                ops[failed]->getPath()));
        throw zkutil::KeeperException::fromPath(code, ops[failed]->getPath());
    });
    if (!late_copy.empty())
    {
        /// It only checks, so it may succeed, and changes nothing.
        Coordination::Responses responses;
        const auto code = catalogTryMulti(CatalogWriteId::MGcOrphanRecheck, *round.zk, late_copy, responses);
        LOG_INFO(log, "The late copy of M-GC-ORPHAN-RECHECK returned {}", code);
    }
}

void GarbageCollector::collectTable(Round & round, const UUID & table_uuid)
{
    /// Purges do not have the horizon condition, so a previous table's pass must not leak into this one.
    round.pass.reset();
    const CatalogTablePaths paths(CatalogPaths::tablePath(root, table_uuid));
    auto & zk = *round.zk;

    /// `T/readers` before anything else of the table (protocol section 8.5): without `MULTI_READ` the requests are sent in this order.
    const std::vector<String> node_paths{paths.readers(), paths.dropped(), paths.gcHorizon(), paths.log()};
    auto nodes = zk.tryGet(node_paths);
    for (size_t i = 0; i < node_paths.size(); ++i)
        if (nodes[i].error != Coordination::Error::ZOK && nodes[i].error != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(nodes[i].error, node_paths[i]);
    const auto exists = [&](size_t i) { return nodes[i].error == Coordination::Error::ZOK; };

    if (exists(1))
    {
        const auto dropped = CatalogDroppedRecord::parse(nodes[1].data);
        if (dropped.state == CatalogTableDropState::Purging)
        {
            purgeTable(round, table_uuid, nodes[1].data, nodes[1].stat, /*already_purging=*/ true);
            return;
        }
        /// The age of the drop in Keeper time (protocol section 11.4).
        if (dropped.state == CatalogTableDropState::Dropped && round.clock_ms - nodes[1].stat.mtime >= settings.drop_delay_ms)
        {
            purgeTable(round, table_uuid, nodes[1].data, nodes[1].stat, /*already_purging=*/ false);
            return;
        }
    }

    /// A table being purged by an earlier leader may have lost parts of its subtree already.
    if (!exists(0) || !exists(2) || !exists(3))
        return;

    round.pass.emplace(paths, leaderFence(round), nodes[0].stat.version);
    SCOPE_EXIT({ round.pass.reset(); });
    passOverTable(round, paths, table_uuid);
}

void GarbageCollector::passOverTable(Round & round, const CatalogTablePaths & paths, const UUID & table_uuid)
{
    auto & zk = *round.zk;
    Stopwatch horizon_stopwatch;

    auto & table = tables[table_uuid];
    if (!table)
    {
        auto created = std::make_unique<TableState>();
        /// A new leader continues from the latest snapshot, whose pending-removal list has the parts that its predecessors
        /// did not collect (protocol section 5.4).
        auto initial_state = loadPublishedState(round, paths, table_uuid, &created->snapshot_entry);
        CatalogLogTailer::FaultInjectingZooKeeperGetter getter = get_zookeeper;
        created->tailer = std::make_unique<CatalogLogTailer>(
            paths, getter, std::move(initial_state), 50, CatalogLogTailer::StatusCallback{},
            DEFAULT_WATCH_FALLBACK_INTERVAL_MS, created->snapshot_entry);
        table = std::move(created);
    }
    table->nothing_left = false;

    /// Before the horizon: an operation abandoned now no longer pins in this round (protocol section 9.6).
    collectOperations(round, paths, /*purge=*/ false);

    auto & tailer = *table->tailer;
    const GcApplyAtLeast apply_at_least = [&](UInt64 position) -> UInt64
    {
        auto status = tailer.syncAndApplyToTip(settings.max_retries);
        if (status == CatalogTailerStatus::LogLost)
        {
            /// Continue as far as `M-GC-PASS` and its own identity comparison, which returns `LogLost` and latches GC.
            /// No collection can happen before that comparison confirms the log.
            return std::max(position, tailer.appliedPosition().value_or(0));
        }
        if (status == CatalogTailerStatus::Truncated)
        {
            /// This collector was the leader before, and another one truncated the log since.
            tailer.resetFromState(loadPublishedState(round, paths, table_uuid, &table->snapshot_entry), table->snapshot_entry);
            status = tailer.syncAndApplyToTip(settings.max_retries);
        }
        if (status != CatalogTailerStatus::Running)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                "GC's applier of table {} stopped (status {}) below gc_horizon {}", table_uuid, static_cast<int>(status), position);
        return tailer.appliedPosition().value_or(0);
    };

    const GcLastAppliedEntry last_applied_entry = [&]
    {
        auto entry = tailer.lastAppliedEntry();
        return entry ? entry : table->snapshot_entry;
    };

    /// `M-HORIZON-ADVANCE` (protocol section 10.5). After a conflict (a registration in between) recompute; whatever
    /// value `gc_horizon` holds is safe to collect below (I-H1), so an unconfirmed advance falls back to the old value.
    HorizonAdvanceResult horizon;
    for (size_t attempt = 0; attempt < 3; ++attempt)
    {
        try
        {
            horizon = advanceGcHorizon(zk, paths, *round.pass, apply_at_least, last_applied_entry, parseOperationPin);
        }
        catch (const Exception & e)
        {
            /// GC's applier stopped: the table is being purged.
            if (e.code() == ErrorCodes::TABLE_IS_READ_ONLY)
            {
                LOG_INFO(log, "Skipping table {} in this round: {}", table_uuid, e.message());
                return;
            }
            throw;
        }
        if (horizon.status != HorizonAdvanceResult::Status::Conflict)
            break;
    }
    if (horizon.status == HorizonAdvanceResult::Status::LogLost)
    {
        const auto position = tailer.appliedPosition().value_or(0);
        /// After an operator removed the latch, GC starts from what Keeper has.
        tables.erase(table_uuid);
        latch(round, "log_entry", fmt::format(
            "The entry at position {} of the log of table {} is not the one that GC applied: Keeper was restored from an older state",
            position, table_uuid));
    }
    /// Registrations came in between every time: nothing says yet that what GC applied is what Keeper has.
    if (!round.pass->isLogConfirmed())
        return;
    UInt64 collect_below = horizon.old_horizon;
    if (horizon.status == HorizonAdvanceResult::Status::Advanced || horizon.status == HorizonAdvanceResult::Status::Unchanged)
        collect_below = horizon.new_horizon;
    if (horizon.status == HorizonAdvanceResult::Status::Advanced)
    {
        ++round.stats.horizons_advanced;
        LOG_DEBUG(log, "Advanced gc_horizon of table {} from {} to {}", table_uuid, horizon.old_horizon, horizon.new_horizon);
    }

    round.stats.horizon_ms += horizon_stopwatch.elapsedMilliseconds();
    /// Every worker captures this version by value after the last `PASS-MOVE` before its pool starts. The next moves of this
    /// table happen only after all its workers have joined.
    round.table_passes.erase(table_uuid);
    const auto [pass_it, inserted] = round.table_passes.emplace(table_uuid, *round.pass);
    SCOPE_EXIT({
        /// Truncation can move the pass before an ordinary error leaves this function. Global cleanup needs that moved version.
        if (round.pass)
        {
            static_assert(std::is_nothrow_move_assignable_v<GcTablePass>);
            pass_it->second = std::move(*round.pass);
        }
    });
    collectRemovedParts(round, table_uuid, *table, collect_below);

    /// After the collection, so that the pending-removal list of the snapshot is short.
    Stopwatch snapshot_stopwatch;
    const bool log_truncated = snapshotAndTruncate(round, table_uuid, *table);
    round.stats.snapshot_truncation_ms += snapshot_stopwatch.elapsedMilliseconds();

    cleanupDeduplication(round, paths, *table);

    /// The deduplication hashes that expire later wait for the next complete pass. An operation that exists already is found by the probe of the next round.
    table->nothing_left = log_truncated && collect_below == tailer.appliedPosition() && tailer.pendingRemovals().empty();
    table->rounds_to_skip = ROUNDS_BETWEEN_COMPLETE_PASSES / 2 + thread_local_rng() % (ROUNDS_BETWEEN_COMPLETE_PASSES + 1);
}

CatalogState GarbageCollector::loadPublishedState(
    Round & round, const CatalogTablePaths & paths, const UUID & table_uuid, std::optional<CatalogLogEntryIdentity> * entry)
{
    if (entry)
        entry->reset();
    const auto pointer = CatalogSnapshotPointer::parse(round.zk->get(paths.snapshot()));
    if (pointer.root.empty())
        return {};

    if (entry)
    {
        /// The entry at the position of a snapshot is never truncated (protocol section 10.2). The pointer is read again after it:
        /// then the entry is of the log that the snapshot was made from.
        const std::vector<String> node_paths{paths.logEntry(pointer.position), paths.snapshot()};
        auto nodes = round.zk->tryGet(node_paths);
        for (size_t i = 0; i < node_paths.size(); ++i)
            if (nodes[i].error != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(nodes[i].error, node_paths[i]);
        if (const auto again = CatalogSnapshotPointer::parse(nodes[1].data); again.position != pointer.position || again.root != pointer.root)
            throw Exception(ErrorCodes::ABORTED, "The snapshot of `{}` changed while GC read it; the round stops", paths.root);
        *entry = CatalogLogEntryIdentity{.position = pointer.position, .czxid = nodes[0].stat.czxid, .ctime = nodes[0].stat.ctime};
    }
    return loadCatalogSnapshot(*tableStorage(round, paths, table_uuid).meta_store, table_uuid, pointer);
}

void GarbageCollector::publishSnapshot(
    Round & round, const CatalogTablePaths & paths, const UUID & table_uuid, const CatalogState & state)
{
    auto & zk = *round.zk;
    const auto store = tableStorage(round, paths, table_uuid).meta_store;

    /// The objects first (protocol section 10.1, precondition). Until the pointer names them, no node reads them.
    const auto published = CatalogSnapshotPointer::parse(zk.get(paths.snapshot()));
    const auto written = writeCatalogSnapshot(
        *store, table_uuid, state, round.stats.generation, published.root, settings.snapshot_retention);

    fiu_do_on(FailPoints::scmt_snapshot_between_write_and_publish,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure before M-SNAPSHOT-PUBLISH of `{}`", written.root);
    });

    CatalogSnapshotPointer pointer;
    Coordination::Requests late_copy;
    retryUnknown(round, "M-SNAPSHOT-PUBLISH", [&]
    {
        for (size_t attempt = 0;; ++attempt)
        {
            zk.sync(paths.snapshot());
            Coordination::Stat stat;
            pointer = CatalogSnapshotPointer::parse(zk.get(paths.snapshot(), &stat));
            /// Our values mean that an earlier attempt applied (protocol section 3.7).
            if (pointer.root == written.root)
                return;
            if (pointer.root != published.root)
            {
                checkFence(round);
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Protocol violation: the snapshot `{}` of `{}` was published during a GC round of another leader", pointer.root, paths.root);
            }

            pointer.position = written.position;
            pointer.root = written.root;
            pointer.checksum = written.checksum;
            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeSetRequest(paths.snapshot(), pointer.serialize(), stat.version));

            /// `scmt_m_snapshot_publish_late` (fault-injection test plan, section 3.2): the first `multi` is held back, and sent
            /// after the outcome is resolved.
            bool lose = false;
            fiu_do_on(FailPoints::scmt_m_snapshot_publish_late, { lose = true; });
            if (lose)
            {
                late_copy = fence(round);
                late_copy.insert(late_copy.end(), ops.begin(), ops.end());
                continue;
            }

            size_t failed = 0;
            const auto code = fencedMulti(round, CatalogWriteId::MSnapshotPublish, ops, failed);
            if (code == Coordination::Error::ZOK)
                return;
            /// A registration or an operation pin in between: the objects stay valid (protocol section 10.1).
            if (code == Coordination::Error::ZBADVERSION && attempt < settings.max_retries)
                continue;
            throw zkutil::KeeperException::fromPath(code, paths.snapshot());
        }
    });
    if (!late_copy.empty())
        sendLateCopy(CatalogWriteId::MSnapshotPublish, zk, late_copy, UUIDHelpers::Nil, log);

    ++round.stats.snapshots_published;
    LOG_DEBUG(log, "Published the snapshot `{}` of table {}: {} partitions written, {} unchanged",
        written.root, table_uuid, written.partitions_written, written.partitions_reused);

    round.stats.snapshot_objects_deleted += removeOldCatalogSnapshots(*store, table_uuid, pointer, settings.snapshot_retention);
}

bool GarbageCollector::snapshotAndTruncate(Round & round, const UUID & table_uuid, TableState & table)
{
    const CatalogTablePaths paths(CatalogPaths::tablePath(root, table_uuid));
    auto & zk = *round.zk;

    UInt64 min_entries = settings.snapshot_min_log_entries;
    fiu_do_on(FailPoints::scmt_gc_snapshot_every_commit, { min_entries = 1; });

    auto pointer = CatalogSnapshotPointer::parse(zk.get(paths.snapshot()));
    if (const auto applied = table.tailer->appliedPosition(); applied && *applied > pointer.position && *applied - pointer.position >= min_entries)
        publishSnapshot(round, paths, table_uuid, table.tailer->stateSnapshot());

    /// `old_parts_lifetime` is measured from the `ctime` of the entry that removed a part (protocol section 8.6), so the entries
    /// of the parts that still wait for it are kept. Without this bound the parts would be collected earlier, which is not
    /// a matter of safety. The horizon is no bound: a long query does not hold the log.
    const TruncationLimiter limit = [&](UInt64 bound) -> UInt64
    {
        if (settings.old_parts_lifetime_ms <= 0)
            return bound;
        SetWithMemoryTracking<UInt64> positions;
        for (const auto & [_, removed] : table.tailer->pendingRemovals())
            if (removed.removal_position < bound)
                positions.insert(removed.removal_position);
        std::vector<String> entry_paths;
        for (const auto position : positions)
            entry_paths.push_back(paths.logEntry(position));
        if (entry_paths.empty())
            return bound;
        auto entries = zk.exists(entry_paths);
        size_t i = 0;
        for (const auto position : positions)
        {
            const auto & entry = entries[i++];
            if (entry.error == Coordination::Error::ZOK && round.clock_ms - entry.stat.ctime < settings.old_parts_lifetime_ms)
                return position;
        }
        return bound;
    };

    LogTruncationResult truncation;
    for (size_t attempt = 0; attempt < 3; ++attempt)
    {
        if (stop_requested.load())
            throw Exception(ErrorCodes::ABORTED, "The GC round stops before M-TRUNCATE: this catalog node shuts down");
        truncation = truncateCatalogLog(zk, paths, *round.pass, limit, parseOperationPin, log);
        if (truncation.status != LogTruncationResult::Status::Conflict)
            break;
    }
    if (truncation.status == LogTruncationResult::Status::Truncated)
    {
        ++round.stats.logs_truncated;
        LOG_DEBUG(log, "Truncated the log of table {} below {}", table_uuid, truncation.truncated_below);
    }
    /// `truncated_below` never moves back, so what the pointer had before a conflict or an unknown outcome is still announced.
    deleteTruncatedEntries(round, paths, table, truncation.truncated_below);
    return truncation.truncated_below >= truncation.snapshot_position;
}

void GarbageCollector::deleteTruncatedEntries(Round & round, const CatalogTablePaths & paths, TableState & table, UInt64 truncated_below)
{
    if (table.log_deleted_below >= truncated_below)
        return;
    std::vector<String> entry_paths;
    for (const auto & [sequence, entry_path] : listLogEntries(round, paths))
        if (sequence < truncated_below)
            entry_paths.push_back(entry_path);
    deleteLogEntries(round, entry_paths);
    table.log_deleted_below = truncated_below;
}

std::vector<std::pair<UInt64, String>> GarbageCollector::listLogEntries(Round & round, const CatalogTablePaths & paths)
{
    std::vector<std::pair<UInt64, String>> entries;
    for (const auto & name : round.zk->getChildren(paths.log()))
    {
        const auto sequence = CatalogPaths::tryParseLogEntrySequence(name);
        if (!sequence)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected child `{}` of {}", name, paths.log());
        entries.emplace_back(*sequence, paths.logEntry(*sequence));
    }
    std::sort(entries.begin(), entries.end());
    return entries;
}

void GarbageCollector::deleteLogEntries(Round & round, const std::vector<String> & entry_paths)
{
    round.stats.log_entries_deleted += removeNodes(round, CatalogWriteId::MLogDelete, entry_paths, []
    {
        bool lose = false;
        fiu_do_on(FailPoints::scmt_m_log_delete_late, { lose = true; });
        return lose;
    });
}

size_t GarbageCollector::removeNodes(
    Round & round, CatalogWriteId write_id, const std::vector<String> & node_paths, const std::function<bool()> & lose_late_copy)
{
    size_t removed = 0;
    for (size_t begin = 0; begin < node_paths.size(); begin += settings.remove_batch)
    {
        const size_t end = std::min(node_paths.size(), begin + settings.remove_batch);
        std::vector<String> batch(node_paths.begin() + begin, node_paths.begin() + end);
        Coordination::Requests late_copy;
        retryUnknown(round, catalogWriteName(write_id), [&]
        {
            while (!batch.empty())
            {
                Coordination::Requests ops;
                for (const auto & path : batch)
                    ops.emplace_back(zkutil::makeRemoveRequest(path, -1));

                if (lose_late_copy())
                {
                    late_copy = fence(round);
                    late_copy.insert(late_copy.end(), ops.begin(), ops.end());
                    continue;
                }

                size_t failed = 0;
                const auto code = fencedMulti(round, write_id, ops, failed);
                if (code == Coordination::Error::ZOK)
                {
                    removed += batch.size();
                    return;
                }
                /// Removed already: by an attempt whose response was lost, by an earlier leader, or by another write.
                if (code != Coordination::Error::ZNONODE)
                    throw zkutil::KeeperException::fromPath(code, ops[failed]->getPath());
                batch.erase(batch.begin() + failed);
            }
        });
        if (!late_copy.empty())
            sendLateCopy(write_id, *round.zk, late_copy, UUIDHelpers::Nil, log);
    }
    return removed;
}

void GarbageCollector::cleanupDeduplication(Round & round, const CatalogTablePaths & paths, TableState & table)
{
    auto & zk = *round.zk;
    Strings partitions;
    if (zk.tryGetChildren(paths.dedup(), partitions) == Coordination::Error::ZNONODE)
        return;
    std::erase_if(table.oldest_dedup_hash_ms, [known = SetWithMemoryTracking<String>(partitions.begin(), partitions.end())](const auto & entry)
    {
        return !known.contains(entry.first);
    });
    if (partitions.empty())
        return;

    const auto metadata = zk.get(paths.metadata());
    if (table.dedup_window_metadata != metadata)
    {
        table.dedup_window = resolve_deduplication_window(metadata);
        table.dedup_window_metadata = metadata;
    }
    const auto & window = table.dedup_window;
    /// Hashes may live a little longer, so that a partition with steady inserts is not listed in every round.
    const UInt64 max_hashes = window.hashes + window.hashes / 100;
    const auto age_seconds = [&](Int64 ctime) { return static_cast<UInt64>(std::max<Int64>(0, round.clock_ms - ctime)) / 1000; };
    const auto is_expired = [&](Int64 ctime, UInt64 slack) { return age_seconds(ctime) >= window.seconds && age_seconds(ctime) - window.seconds >= slack; };

    constexpr size_t read_batch = 1000;
    const auto exists = [&](const std::vector<String> & node_paths)
    {
        VectorWithMemoryTracking<std::optional<Coordination::Stat>> result;
        result.reserve(node_paths.size());
        for (size_t begin = 0; begin < node_paths.size(); begin += read_batch)
        {
            const std::vector<String> batch(node_paths.begin() + begin, node_paths.begin() + std::min(node_paths.size(), begin + read_batch));
            auto responses = zk.exists(batch);
            for (size_t i = 0; i < batch.size(); ++i)
            {
                if (responses[i].error == Coordination::Error::ZOK)
                    result.emplace_back(responses[i].stat);
                else if (responses[i].error == Coordination::Error::ZNONODE)
                    result.emplace_back(std::nullopt);
                else
                    throw zkutil::KeeperException::fromPath(responses[i].error, batch[i]);
            }
        }
        return result;
    };

    std::vector<String> partition_paths;
    partition_paths.reserve(partitions.size());
    for (const auto & partition_id : partitions)
        partition_paths.push_back(paths.dedupPartition(partition_id));
    const auto partition_stats = exists(partition_paths);

    for (size_t i = 0; i < partitions.size(); ++i)
    {
        if (!partition_stats[i])
            continue;
        const auto & partition_id = partitions[i];
        size_t hashes_left = partition_stats[i]->numChildren;
        const auto oldest = table.oldest_dedup_hash_ms.find(partition_id);
        /// Hashes that were created since are younger than the oldest one that was left.
        const bool is_due = oldest == table.oldest_dedup_hash_ms.end() || hashes_left > max_hashes || is_expired(oldest->second, window.seconds / 60);
        if (hashes_left != 0 && !is_due)
            continue;

        if (hashes_left != 0)
        {
            struct Hash
            {
                /// The Raft order of the commits.
                Int64 czxid;
                Int64 ctime;
                String path;
            };
            Strings names;
            if (zk.tryGetChildren(partition_paths[i], names) == Coordination::Error::ZNONODE)
                continue;
            std::vector<String> hash_paths;
            hash_paths.reserve(names.size());
            for (const auto & name : names)
                hash_paths.push_back(paths.dedupEntry(partition_id, name));
            const auto stats = exists(hash_paths);
            VectorWithMemoryTracking<Hash> hashes;
            hashes.reserve(hash_paths.size());
            for (size_t j = 0; j < hash_paths.size(); ++j)
                if (stats[j])
                    hashes.push_back({stats[j]->czxid, stats[j]->ctime, std::move(hash_paths[j])});
            std::ranges::sort(hashes, std::ranges::greater{}, &Hash::czxid);

            std::vector<String> to_remove;
            Int64 oldest_left = round.clock_ms;
            hashes_left = 0;
            for (size_t j = 0; j < hashes.size(); ++j)
            {
                if (j >= window.hashes || is_expired(hashes[j].ctime, /*slack=*/ 0))
                {
                    to_remove.push_back(std::move(hashes[j].path));
                    continue;
                }
                ++hashes_left;
                oldest_left = std::min(oldest_left, hashes[j].ctime);
            }
            const size_t removed = removeNodes(round, CatalogWriteId::MDedupCleanup, to_remove, []
            {
                bool lose = false;
                fiu_do_on(FailPoints::scmt_m_dedup_cleanup_late, { lose = true; });
                return lose;
            });
            round.stats.dedup_hashes_expired += removed;
            if (removed)
                LOG_DEBUG(log, "Removed {} deduplication hashes of partition {} of {}, left {}", removed, partition_id, paths.root, hashes_left);
            table.oldest_dedup_hash_ms.insert_or_assign(partition_id, oldest_left);
        }

        if (hashes_left == 0)
        {
            retryUnknown(round, catalogWriteName(CatalogWriteId::MDedupCleanup), [&]
            {
                size_t failed = 0;
                Coordination::Requests ops;
                ops.emplace_back(zkutil::makeRemoveRequest(partition_paths[i], -1));
                const auto code = fencedMulti(round, CatalogWriteId::MDedupCleanup, ops, failed);
                /// `ZNOTEMPTY`: an insert added a hash meanwhile, the node stays. `ZNONODE`: an attempt whose response was lost.
                if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNOTEMPTY && code != Coordination::Error::ZNONODE)
                    throw zkutil::KeeperException::fromPath(code, partition_paths[i]);
            });
            table.oldest_dedup_hash_ms.erase(partition_id);
        }
    }
}

void GarbageCollector::collectRemovedParts(Round & round, const UUID & table_uuid, TableState & table, UInt64 horizon)
{
    const CatalogTablePaths paths(CatalogPaths::tablePath(root, table_uuid));
    auto & zk = *round.zk;
    Stopwatch selection_stopwatch;

    MapWithMemoryTracking<UUID, VectorWithMemoryTracking<UUID>> candidates;
    const auto & pending = table.tailer->pendingRemovals();
    const auto first = table.collection_cursor ? pending.upper_bound(*table.collection_cursor) : pending.begin();
    auto select = [&](auto begin, auto end)
    {
        auto it = begin;
        while (it != end)
        {
            if (candidates.size() == settings.max_parts_per_table)
                return false;

            VectorWithMemoryTracking<decltype(it)> batch;
            SetWithMemoryTracking<UInt64> positions;
            for (; it != end && batch.size() < settings.remove_batch; ++it)
            {
                /// "Removed below `H`": by a group that ends at or before `H` (I-H2, protocol section 8.6).
                if (it->second.removal_position <= horizon)
                {
                    batch.push_back(it);
                    positions.insert(it->second.removal_position);
                }
            }
            if (batch.empty())
                continue;

            VectorWithMemoryTracking<UInt64> ordered_positions(positions.begin(), positions.end());
            std::vector<String> entry_paths;
            entry_paths.reserve(ordered_positions.size());
            for (const auto position : ordered_positions)
                entry_paths.push_back(paths.logEntry(position));
            auto entries = zk.exists(entry_paths);

            for (const auto pending_it : batch)
            {
                if (candidates.size() == settings.max_parts_per_table)
                    return false;
                const auto & [part_uuid, removed] = *pending_it;
                const size_t position_index = std::lower_bound(ordered_positions.begin(), ordered_positions.end(), removed.removal_position) - ordered_positions.begin();
                const auto & entry = entries[position_index];
                if (entry.error == Coordination::Error::ZOK)
                {
                    /// Safety: the group that removed the part must be older than this round. Then a restore of Keeper to a point before the
                    /// removal is before the generation of this round, and the regression checks find it. Otherwise a restore to a point
                    /// inside the round could undo a merge whose sources the round deleted (protocol sections 8.6, 8.11).
                    if (entry.stat.czxid > round.generation_zxid)
                        continue;
                    /// Hygiene: it must be older than `old_parts_lifetime` in Keeper time.
                    if (round.clock_ms - entry.stat.ctime < settings.old_parts_lifetime_ms)
                        continue;
                }
                else if (entry.error != Coordination::Error::ZNONODE)
                    throw zkutil::KeeperException::fromPath(entry.error, paths.logEntry(removed.removal_position));
                candidates.emplace(part_uuid, removed.blobsets);
            }
        }
        return true;
    };
    bool exhausted = select(first, pending.end());
    if (exhausted && candidates.size() < settings.max_parts_per_table)
        exhausted = select(pending.begin(), first);
    if (!exhausted)
        round.stats.backlog = true;
    if (candidates.empty())
        table.collection_cursor.reset();
    else
        table.collection_cursor = candidates.rbegin()->first;

    round.stats.selection_ms += selection_stopwatch.elapsedMilliseconds();
    const auto collected = collectParts(round, table_uuid, paths, candidates, /*purge=*/ false);

    /// The partitions of parts covered by a range drop, per removing group (`M-DEDUP-CLEAR`, protocol section 11.6).
    /// Reuse the selection snapshot instead of copying the whole pending-removal map again for every part.
    MapWithMemoryTracking<UInt64, SetWithMemoryTracking<String>> drops;
    for (const auto & part_uuid : collected)
    {
        const auto removed = pending.at(part_uuid);
        if (removed.covered_by_range_drop)
            drops[removed.removal_position].insert(removed.partition_id);
    }

    /// If the issuer of a range drop died before it cleared the deduplication hashes, GC does it (protocol section
    /// 11.6): the hashes created before the drop's group, with `GC-FENCE` in every `multi`.
    for (const auto & [position, partitions] : drops)
    {
        VectorWithMemoryTracking<String> to_clear;
        for (const auto & partition_id : partitions)
            if (!table.cleared_dedup.contains(fmt::format("{}/{}", position, partition_id)))
                to_clear.push_back(partition_id);
        if (to_clear.empty())
            continue;
        auto zk_ptr = round.zk;
        round.stats.dedup_hashes_cleared += DropCommit::clearDeduplication(
            [zk_ptr] { return zk_ptr; }, paths, position, /*table_wide=*/ false, to_clear, settings.max_retries, log, fence(round));
        for (const auto & partition_id : to_clear)
            table.cleared_dedup.insert(fmt::format("{}/{}", position, partition_id));
    }

    table.tailer->markPartsCollected(collected);
}

VectorWithMemoryTracking<UUID> GarbageCollector::collectParts(
    Round & round,
    const UUID & table_uuid,
    const CatalogTablePaths & paths,
    const MapWithMemoryTracking<UUID, VectorWithMemoryTracking<UUID>> & parts,
    bool purge)
{
    using Job = std::function<void(Round &)>;
    using Jobs = VectorWithMemoryTracking<Job>;
    using Errors = VectorWithMemoryTracking<std::exception_ptr>;

    if (const auto it = round.table_passes.find(table_uuid); it != round.table_passes.end())
        round.pass.emplace(it->second);
    else
        round.pass.reset();

    auto run_jobs = [&](const Jobs & jobs)
    {
        if (jobs.empty())
            return Errors{};

        const size_t num_threads = std::min(settings.collection_threads, jobs.size());
        VectorWithMemoryTracking<Round> rounds;
        rounds.reserve(num_threads);
        auto & sessions = round.worker_sessions->by_slot;
        if (sessions.size() < num_threads)
            sessions.resize(num_threads);
        for (size_t slot = 0; slot < num_threads; ++slot)
        {
            rounds.emplace_back(round);
            auto & worker = rounds.back();
            worker.stats.latched = false;
            worker.stats.parts_collected = 0;
            worker.stats.blobsets_deleted = 0;
            worker.stats.blobsets_still_referenced = 0;
            worker.stats.objects_deleted = 0;
            worker.stats.errors = 0;

            auto & session = sessions[slot];
            if (!session || session->zk->expired())
            {
                session = std::make_unique<GcWorkerSession>();
                session->zk = get_zookeeper();
                const auto parent = round.zk->getKeeper();
                if (!parent->getArgs().hosts.empty())
                {
                    session->owned_parent = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(parent->getArgs());
                    session->zk->setKeeper(session->owned_parent);
                }
            }
            worker.zk = session->zk;
        }

        Errors errors(jobs.size());
        auto run_one = [&](size_t slot, size_t i)
        {
            auto & worker = rounds[slot];
            auto component_guard = Coordination::setCurrentComponent("SharedCatalog::GarbageCollector");
            try
            {
                checkRoundRunning(worker);
                jobs[i](worker);
            }
            catch (...)
            {
                errors[i] = std::current_exception();
                if (purge)
                    stopRound(worker);
                else
                {
                    try
                    {
                        std::rethrow_exception(errors[i]);
                    }
                    catch (const Exception & e)
                    {
                        const auto * keeper_error = dynamic_cast<const Coordination::Exception *>(&e);
                        if (isRoundEnding(e) || (keeper_error && worker.zk->expired()))
                            stopRound(worker);
                    }
                    catch (...)
                    {
                        stopRound(worker);
                    }
                }
            }
        };

        if (num_threads == 1)
        {
            for (size_t i = 0; i < jobs.size() && !round.stop_requested->load(); ++i)
                run_one(0, i);
        }
        else
        {
            ThreadPool pool(CurrentMetrics::end(), CurrentMetrics::end(), CurrentMetrics::end(), num_threads);
            for (size_t slot = 0; slot < num_threads; ++slot)
            {
                pool.scheduleOrThrowOnError([&, slot]
                {
                    for (size_t i = slot; i < jobs.size() && !round.stop_requested->load(); i += num_threads)
                        run_one(slot, i);
                });
            }
            pool.wait();
        }

        for (const auto & worker : rounds)
        {
            round.stats.latched = round.stats.latched || worker.stats.latched;
            round.stats.blobsets_deleted += worker.stats.blobsets_deleted;
            round.stats.blobsets_still_referenced += worker.stats.blobsets_still_referenced;
            round.stats.objects_deleted += worker.stats.objects_deleted;
            round.stats.errors += worker.stats.errors;
        }
        return errors;
    };

    std::exception_ptr fatal;
    auto note_error = [&](const std::exception_ptr & error, const String & what)
    {
        auto end_round = [&]
        {
            if (!fatal)
                fatal = error;
            stopRound(round);
        };
        try
        {
            std::rethrow_exception(error);
        }
        catch (const Exception & e)
        {
            const auto * keeper_error = dynamic_cast<const Coordination::Exception *>(&e);
            if (purge || isRoundEnding(e) || round.stop_requested->load() || (keeper_error && isSessionGone(*keeper_error, *round.zk)))
            {
                end_round();
                return;
            }
            ++round.stats.errors;
            tryLogCurrentException(log, fmt::format("Cannot collect {} of table {}", what, table_uuid));
        }
        catch (...)
        {
            end_round();
        }
    };

    using PartBatch = MapWithMemoryTracking<UUID, VectorWithMemoryTracking<UUID>>;
    VectorWithMemoryTracking<PartBatch> part_batches;
    for (const auto & [part_uuid, blobsets] : parts)
    {
        if (part_batches.empty() || part_batches.back().size() == settings.remove_batch)
            part_batches.emplace_back();
        part_batches.back().emplace(part_uuid, blobsets);
    }

    VectorWithMemoryTracking<ItemErrors> part_failures(part_batches.size());
    Jobs part_jobs;
    part_jobs.reserve(part_batches.size());
    for (size_t batch_index = 0; batch_index < part_batches.size(); ++batch_index)
    {
        part_jobs.emplace_back([this, paths, batch = part_batches[batch_index], batch_index, purge, &part_failures](Round & worker)
        {
            part_failures[batch_index] = collectPartBatch(worker, paths, batch, purge);
        });
    }

    Stopwatch collect_stopwatch;
    const auto part_errors = run_jobs(part_jobs);
    round.stats.collect_ms += collect_stopwatch.elapsedMilliseconds();
    VectorWithMemoryTracking<UUID> collected_records;
    MapWithMemoryTracking<UUID, VectorWithMemoryTracking<UUID>> parts_by_blobset;
    SetWithMemoryTracking<UUID> blobset_candidates;
    for (size_t batch_index = 0; batch_index < part_batches.size(); ++batch_index)
    {
        const auto & batch = part_batches[batch_index];
        if (part_errors[batch_index])
        {
            note_error(part_errors[batch_index], fmt::format("a batch of {} parts", batch.size()));
            continue;
        }
        for (const auto & [part_uuid, blobsets] : batch)
        {
            const auto failure = part_failures[batch_index].find(part_uuid);
            if (failure != part_failures[batch_index].end())
            {
                note_error(failure->second, fmt::format("part {}", part_uuid));
                continue;
            }
            collected_records.push_back(part_uuid);
            for (const auto & blobset_uuid : blobsets)
            {
                blobset_candidates.insert(blobset_uuid);
                parts_by_blobset[blobset_uuid].push_back(part_uuid);
            }
        }
    }
    if (fatal)
        std::rethrow_exception(fatal);

    VectorWithMemoryTracking<VectorWithMemoryTracking<UUID>> blobset_batches;
    for (const auto & blobset_uuid : blobset_candidates)
    {
        if (blobset_batches.empty() || blobset_batches.back().size() == settings.remove_batch)
            blobset_batches.emplace_back();
        blobset_batches.back().push_back(blobset_uuid);
    }

    VectorWithMemoryTracking<BlobsetBatchResult> blobset_results(blobset_batches.size());
    Jobs blobset_jobs;
    blobset_jobs.reserve(blobset_batches.size());
    for (size_t batch_index = 0; batch_index < blobset_batches.size(); ++batch_index)
    {
        blobset_jobs.emplace_back([this, batch = blobset_batches[batch_index], batch_index, &blobset_results](Round & worker)
        {
            blobset_results[batch_index] = deleteUnreferencedBlobsetObjects(worker, batch);
        });
    }

    Stopwatch object_stopwatch;
    const auto blobset_errors = run_jobs(blobset_jobs);
    round.stats.object_deletion_ms += object_stopwatch.elapsedMilliseconds();
    SetWithMemoryTracking<UUID> completed;
    for (const auto & part_uuid : collected_records)
        completed.insert(part_uuid);
    for (size_t batch_index = 0; batch_index < blobset_batches.size(); ++batch_index)
    {
        const auto & batch = blobset_batches[batch_index];
        if (blobset_errors[batch_index])
            note_error(blobset_errors[batch_index], fmt::format("a batch of {} blobsets", batch.size()));
        for (const auto & blobset_uuid : batch)
        {
            if (blobset_errors[batch_index])
            {
                for (const auto & part_uuid : parts_by_blobset.at(blobset_uuid))
                    completed.erase(part_uuid);
                continue;
            }
            const auto failure = blobset_results[batch_index].errors.find(blobset_uuid);
            if (failure == blobset_results[batch_index].errors.end())
                continue;
            note_error(failure->second, fmt::format("blobset {}", blobset_uuid));
            for (const auto & part_uuid : parts_by_blobset.at(blobset_uuid))
                completed.erase(part_uuid);
        }
    }
    if (fatal)
        std::rethrow_exception(fatal);

    VectorWithMemoryTracking<size_t> removal_indices;
    VectorWithMemoryTracking<ItemErrors> removal_failures(blobset_results.size());
    Jobs remove_jobs;
    for (size_t batch_index = 0; batch_index < blobset_results.size(); ++batch_index)
    {
        if (blobset_results[batch_index].records.empty())
            continue;
        removal_indices.push_back(batch_index);
        remove_jobs.emplace_back([this, batch_index, &blobset_results, &removal_failures](Round & worker)
        {
            removal_failures[batch_index] = removeBlobsetNodes(worker, blobset_results[batch_index].records);
        });
    }

    Stopwatch removal_stopwatch;
    const auto remove_errors = run_jobs(remove_jobs);
    round.stats.node_removal_ms += removal_stopwatch.elapsedMilliseconds();
    for (size_t job_index = 0; job_index < removal_indices.size(); ++job_index)
    {
        const size_t batch_index = removal_indices[job_index];
        const auto & records = blobset_results[batch_index].records;
        if (remove_errors[job_index])
            note_error(remove_errors[job_index], fmt::format("a batch of {} blobset nodes", records.size()));
        else
            round.stats.blobsets_deleted += records.size() - removal_failures[batch_index].size();
        for (const auto & [blobset_uuid, _] : records)
        {
            if (remove_errors[job_index])
            {
                for (const auto & part_uuid : parts_by_blobset.at(blobset_uuid))
                    completed.erase(part_uuid);
                continue;
            }
            const auto failure = removal_failures[batch_index].find(blobset_uuid);
            if (failure == removal_failures[batch_index].end())
                continue;
            note_error(failure->second, fmt::format("blobset node {}", blobset_uuid));
            for (const auto & part_uuid : parts_by_blobset.at(blobset_uuid))
                completed.erase(part_uuid);
        }
    }
    if (fatal)
        std::rethrow_exception(fatal);

    VectorWithMemoryTracking<UUID> collected;
    for (const auto & part_uuid : collected_records)
        if (completed.contains(part_uuid))
            collected.push_back(part_uuid);
    round.stats.parts_collected += collected.size();
    return collected;
}

void GarbageCollector::collectPart(
    Round & round, const CatalogTablePaths & paths, const UUID & part_uuid, const VectorWithMemoryTracking<UUID> & blobsets, bool purge)
{
    const String record_path = paths.part(part_uuid);
    std::vector<String> ref_paths;
    ref_paths.reserve(blobsets.size());
    for (const auto & blobset_uuid : blobsets)
        ref_paths.push_back(CatalogPaths::blobsetRefPath(root, blobset_uuid, toString(part_uuid)));

    retryUnknown(round, "M-GC-COLLECT-PART", [&]
    {
        for (size_t attempt = 0;; ++attempt)
        {
            /// Existence is read after `sync`: only GC removes these records and references (protocol section 8.6).
            round.zk->sync(record_path);
            Coordination::Requests ops;
            Coordination::Stat record_stat;
            if (round.zk->exists(record_path, &record_stat))
            {
                /// A covered part cannot be detached (`M-DETACH` checks fences); only a purge finds detached records.
                if (!purge && record_stat.version != 0)
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Protocol violation: the record {} of a part removed from the catalog has version {}", record_path, record_stat.version);
                ops.emplace_back(zkutil::makeRemoveRequest(record_path, record_stat.version));
            }
            auto refs = round.zk->exists(ref_paths);
            for (size_t i = 0; i < ref_paths.size(); ++i)
            {
                if (refs[i].error == Coordination::Error::ZOK)
                    ops.emplace_back(zkutil::makeRemoveRequest(ref_paths[i], -1));
                else if (refs[i].error != Coordination::Error::ZNONODE)
                    throw zkutil::KeeperException::fromPath(refs[i].error, ref_paths[i]);
            }
            if (ops.empty())
                return;

            size_t failed = 0;
            const auto code = fencedMulti(round, CatalogWriteId::MGcCollectPart, ops, failed);
            if (code == Coordination::Error::ZOK)
                return;
            /// An earlier attempt of GC applied meanwhile: read again (protocol section 8.6).
            if (code == Coordination::Error::ZNONODE && attempt < settings.max_retries)
                continue;
            if (code == Coordination::Error::ZBADVERSION)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Protocol violation: {} changed its version while GC collected it", ops[failed]->getPath());
            throw zkutil::KeeperException::fromPath(code, ops[failed]->getPath());
        }
    });
}

GarbageCollector::ItemErrors GarbageCollector::collectPartBatch(
    Round & round, const CatalogTablePaths & paths, const MapWithMemoryTracking<UUID, VectorWithMemoryTracking<UUID>> & parts, bool purge)
{
    ItemErrors failures;
    auto remaining = parts;
    retryUnknown(round, "M-GC-COLLECT-PART", [&]
    {
        for (size_t attempt = 0;; ++attempt)
        {
            /// K9 applies to the session that performs these reads, not to the leader's session.
            round.zk->sync(root);
            std::vector<String> record_paths;
            std::vector<String> ref_paths;
            size_t ref_count = 0;
            record_paths.reserve(remaining.size());
            for (const auto & [part_uuid, blobsets] : remaining)
            {
                record_paths.push_back(paths.part(part_uuid));
                ref_count += blobsets.size();
            }
            ref_paths.reserve(ref_count);
            for (const auto & [part_uuid, blobsets] : remaining)
                for (const auto & blobset_uuid : blobsets)
                    ref_paths.push_back(CatalogPaths::blobsetRefPath(root, blobset_uuid, toString(part_uuid)));

            auto records = round.zk->exists(record_paths);
            auto refs = round.zk->exists(ref_paths);
            Coordination::Requests ops;
            VectorWithMemoryTracking<UUID> operation_parts;
            size_t record_index = 0;
            size_t ref_index = 0;
            for (const auto & [part_uuid, blobsets] : remaining)
            {
                const auto & record = records[record_index++];
                if (record.error == Coordination::Error::ZOK)
                {
                    if (!purge && record.stat.version != 0)
                    {
                        failures.insert_or_assign(part_uuid, std::make_exception_ptr(Exception(ErrorCodes::LOGICAL_ERROR,
                            "Protocol violation: the record {} of a part removed from the catalog has version {}", paths.part(part_uuid), record.stat.version)));
                        ref_index += blobsets.size();
                        continue;
                    }
                    ops.emplace_back(zkutil::makeRemoveRequest(paths.part(part_uuid), record.stat.version));
                    operation_parts.push_back(part_uuid);
                }
                else if (record.error != Coordination::Error::ZNONODE)
                    throw zkutil::KeeperException::fromPath(record.error, paths.part(part_uuid));

                for (size_t i = 0; i < blobsets.size(); ++i)
                {
                    const auto & ref = refs[ref_index++];
                    if (ref.error == Coordination::Error::ZOK)
                    {
                        ops.emplace_back(zkutil::makeRemoveRequest(ref_paths[ref_index - 1], -1));
                        operation_parts.push_back(part_uuid);
                    }
                    else if (ref.error != Coordination::Error::ZNONODE)
                        throw zkutil::KeeperException::fromPath(ref.error, ref_paths[ref_index - 1]);
                }
            }
            if (ops.empty())
                break;

            size_t failed = 0;
            const auto code = fencedMulti(round, CatalogWriteId::MGcCollectPart, ops, failed);
            if (code == Coordination::Error::ZOK)
                break;
            /// An earlier attempt of GC applied meanwhile: read again (protocol section 8.6).
            if (code == Coordination::Error::ZNONODE && attempt < settings.max_retries)
                continue;
            if (code == Coordination::Error::ZBADVERSION)
            {
                const UUID failed_part = operation_parts.at(failed);
                failures.insert_or_assign(failed_part, std::make_exception_ptr(zkutil::KeeperException::fromPath(code, ops[failed]->getPath())));
                remaining.erase(failed_part);
                continue;
            }
            throw zkutil::KeeperException::fromPath(code, ops[failed]->getPath());
        }
    });
    round.stats.parts_collected += parts.size() - failures.size();
    return failures;
}

bool GarbageCollector::deleteUnreferencedBlobset(Round & round, const UUID & blobset_uuid, UUID * table_uuid)
{
    const String path = CatalogPaths::blobsetPath(root, blobset_uuid);
    return retryUnknown(round, "M-GC-DELETE", [&]() -> bool
    {
        for (size_t attempt = 0;; ++attempt)
        {
            round.zk->sync(path);
            String data;
            Coordination::Stat stat;
            if (!round.zk->tryGet(path, data, &stat))
                return true;

            const auto record = BlobsetRecord::parse(data);
            if (table_uuid)
                *table_uuid = record.table;
            round.pass.reset();
            if (const auto * pass = tablePass(round, record.table))
                round.pass.emplace(*pass);
            switch (record.state)
            {
                case BlobsetState::Writing:
                case BlobsetState::Abandoned:
                    /// Not a blobset of a committed part: step 3 owns it, through its attempt entry.
                    return false;
                case BlobsetState::Deleting:
                    deleteBlobsetObjectsAndNode(round, blobset_uuid, record, stat.version);
                    ++round.stats.blobsets_deleted;
                    return true;
                case BlobsetState::Committed:
                    break;
            }

            /// `M-GC-DELETE` (protocol section 8.7): the plain `remove` of `refs` fails while a reference exists (R1).
            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeSetRequest(path, BlobsetRecord::withState(data, BlobsetState::Deleting), stat.version));
            ops.emplace_back(zkutil::makeRemoveRequest(CatalogPaths::blobsetRefsPath(root, blobset_uuid), -1));
            size_t failed = 0;
            const auto code = fencedMulti(round, CatalogWriteId::MGcDelete, ops, failed);
            if (code == Coordination::Error::ZOK)
                continue;
            if (failed == 1 && code == Coordination::Error::ZNOTEMPTY)
            {
                ++round.stats.blobsets_still_referenced;
                return false;
            }
            /// The state changed in between (an earlier attempt applied): read again.
            if (failed == 0 && (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE) && attempt < settings.max_retries)
                continue;
            throw zkutil::KeeperException::fromPath(code, ops[failed]->getPath());
        }
    });
}

GarbageCollector::BlobsetBatchResult GarbageCollector::deleteUnreferencedBlobsetObjects(
    Round & round, const VectorWithMemoryTracking<UUID> & blobset_uuids)
{
    BlobsetBatchResult result;
    auto capture_error = [&](const UUID & blobset_uuid)
    {
        try
        {
            std::rethrow_exception(std::current_exception());
        }
        catch (const Exception & e)
        {
            if (isRoundEnding(e))
                stopRound(round);
        }
        catch (...)
        {
            stopRound(round);
        }
        result.errors.insert_or_assign(blobset_uuid, std::current_exception());
    };

    retryUnknown(round, "M-GC-DELETE", [&]
    {
        VectorWithMemoryTracking<UUID> remaining = blobset_uuids;
        VectorWithMemoryTracking<UUID> individual;
        MapWithMemoryTracking<UUID, String> committed_data;

        for (size_t attempt = 0;; ++attempt)
        {
            if (remaining.empty())
                break;
            /// K9 applies to the session that performs these reads, not to the leader's session.
            round.zk->sync(root);
            std::vector<String> paths;
            paths.reserve(remaining.size());
            for (const auto & uuid : remaining)
                paths.push_back(CatalogPaths::blobsetPath(root, uuid));
            auto records = round.zk->tryGet(paths);

            Coordination::Requests ops;
            VectorWithMemoryTracking<UUID> operation_blobsets;
            for (size_t i = 0; i < remaining.size(); ++i)
            {
                const auto & response = records[i];
                if (response.error == Coordination::Error::ZNONODE)
                    continue;
                if (response.error != Coordination::Error::ZOK)
                    throw zkutil::KeeperException::fromPath(response.error, paths[i]);

                std::optional<BlobsetRecord> record;
                try
                {
                    record.emplace(BlobsetRecord::parse(response.data));
                }
                catch (...)
                {
                    capture_error(remaining[i]);
                    continue;
                }
                switch (record->state)
                {
                    case BlobsetState::Writing:
                        continue;
                    case BlobsetState::Abandoned:
                    case BlobsetState::Deleting:
                        result.records.insert_or_assign(remaining[i], *record);
                        continue;
                    case BlobsetState::Committed:
                        break;
                }
                committed_data.insert_or_assign(remaining[i], response.data);
                ops.emplace_back(zkutil::makeSetRequest(paths[i], BlobsetRecord::withState(response.data, BlobsetState::Deleting), response.stat.version));
                ops.emplace_back(zkutil::makeRemoveRequest(CatalogPaths::blobsetRefsPath(root, remaining[i]), -1));
                operation_blobsets.push_back(remaining[i]);
            }
            if (ops.empty())
                break;

            size_t failed = 0;
            const auto code = fencedMulti(round, CatalogWriteId::MGcDelete, ops, failed);
            if (code == Coordination::Error::ZOK)
            {
                for (const auto & uuid : operation_blobsets)
                    result.records.insert_or_assign(uuid, BlobsetRecord::parse(BlobsetRecord::withState(committed_data.at(uuid), BlobsetState::Deleting)));
                break;
            }

            const size_t operation = failed / 2;
            const UUID failed_uuid = operation_blobsets.at(operation);
            if (failed % 2 == 1 && code == Coordination::Error::ZNOTEMPTY)
            {
                ++round.stats.blobsets_still_referenced;
                std::erase(remaining, failed_uuid);
                continue;
            }
            std::erase(remaining, failed_uuid);
            if (failed % 2 == 0 && (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE)
                && attempt < settings.max_retries)
            {
                individual.push_back(failed_uuid);
                continue;
            }
            try
            {
                throw zkutil::KeeperException::fromPath(code, ops[failed]->getPath());
            }
            catch (...)
            {
                capture_error(failed_uuid);
            }
        }

        for (const auto & uuid : individual)
        {
            try
            {
                deleteUnreferencedBlobset(round, uuid);
            }
            catch (...)
            {
                capture_error(uuid);
            }
        }
        for (auto it = result.records.begin(); it != result.records.end();)
        {
            const auto blobset_uuid = it->first;
            const auto record = it->second;
            try
            {
                checkRoundRunning(round);
                deleteBlobsetObjects(round, blobset_uuid, record, record.state == BlobsetState::Abandoned ? 1 : 2);
                ++it;
            }
            catch (...)
            {
                capture_error(blobset_uuid);
                it = result.records.erase(it);
            }
        }
    });
    return result;
}

BlobsetStorage GarbageCollector::resolveStorage(Round & round, const String & storage, const String & objects_namespace)
{
    std::lock_guard lock(storage_mutex);
    const String key = storage + '\n' + objects_namespace;
    auto it = round.storages.find(key);
    if (it == round.storages.end())
        it = round.storages.emplace(key, resolve_storage(storage, objects_namespace)).first;
    /// The regression checks before the first deletion in this storage: a blobset can be on a disk that no table is on any more.
    useStorage(round, it->second);
    return it->second;
}

void GarbageCollector::deleteBlobsetObjects(Round & round, const UUID & blobset_uuid, const BlobsetRecord & record, int32_t version)
{
    checkRoundRunning(round);
    const bool abandoned = record.state == BlobsetState::Abandoned;
    if (!abandoned && record.state != BlobsetState::Deleting)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Deleting the objects of blobset {} that is neither `deleting` nor `abandoned`", blobset_uuid);
    if (version != (abandoned ? 1 : 2))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Protocol violation: blobset {} in state `{}` has version {}",
            blobset_uuid, static_cast<char>(record.state), version);

    const auto storage = resolveStorage(round, record.storage, record.objects_namespace);

    /// A commit that applied has a record before it is acknowledged, and its blobset is never abandoned afterwards, unless Keeper was
    /// restored to a point before the commit (protocol sections 8.8, 8.11).
    if (abandoned && CommitRecorder::exists(*storage.meta_store, blobset_uuid))
        latch(round, "lost_commit", fmt::format(
            "Blobset {} of table {} was abandoned, and the meta store has its commit record: Keeper was restored to a point before the commit",
            blobset_uuid, record.table));

    /// The blobset is `deleting` or `abandoned`, which by R1 has no reference and can never get one: a commit or a
    /// reference to it fails, whichever way this pause ends.
    FailPointInjection::pauseFailPoint(FailPoints::scmt_gc_between_deleting_and_object_delete);
    checkRoundRunning(round);

    /// Every object of the attempt is recorded in its journal before it is written (design section 5.6). Only keys
    /// that name this blobset are deleted: a journal naming another blobset's object fails closed.
    const String journal_key = "journals/" + toString(blobset_uuid);
    const String blob_prefix = toString(blobset_uuid) + "/";
    const String manifest_prefix = "manifests/" + toString(blobset_uuid) + "/";
    StoredObjects blobs;
    VectorWithMemoryTracking<String> manifests;
    for (const auto & [key, _] : storage.meta_store->mapRead(journal_key, std::nullopt))
    {
        if (key.starts_with(blob_prefix) && key.size() > blob_prefix.size())
            blobs.emplace_back(key);
        else if (key.starts_with(manifest_prefix) && key.size() > manifest_prefix.size())
            manifests.push_back(key);
        else
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The journal of blobset {} names the object `{}` of another blobset", blobset_uuid, key);
    }

    /// Deleting a missing object is not an error: a zombie leader, or an earlier round, deleted it already.
    for (size_t begin = 0; begin < blobs.size(); begin += settings.object_delete_batch)
    {
        const size_t end = std::min(blobs.size(), begin + settings.object_delete_batch);
        checkRoundRunning(round);
        storage.object_storage->removeObjectsIfExist(StoredObjects(blobs.begin() + begin, blobs.begin() + end));
        round.stats.objects_deleted += end - begin;
        fiu_do_on(FailPoints::scmt_gc_after_n_object_deletes,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after {} object deletes of blobset {}", end, blobset_uuid);
        });
    }
    for (const auto & manifest : manifests)
    {
        checkRoundRunning(round);
        storage.meta_store->remove(manifest);
        ++round.stats.objects_deleted;
    }
    checkRoundRunning(round);
    storage.meta_store->mapRemove(journal_key);
    if (!abandoned)
    {
        checkRoundRunning(round);
        CommitRecorder::remove(*storage.meta_store, blobset_uuid);
    }

    fiu_do_on(FailPoints::scmt_gc_between_object_delete_and_remove_blobset,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure before M-GC-REMOVE-BLOBSET of blobset {}", blobset_uuid);
    });

    /// Before the node is gone: the orphan scan takes a blobset without a node and without a tombstone for one that Keeper forgot.
    checkRoundRunning(round);
    GcMetaState(storage.meta_store, root).writeTombstone(GcMetaState::Kind::Blobset, blobset_uuid);

}

GarbageCollector::ItemErrors GarbageCollector::removeBlobsetNodes(Round & round, const MapWithMemoryTracking<UUID, BlobsetRecord> & records)
{
    ItemErrors failures;
    auto remaining = records;
    retryUnknown(round, "M-GC-REMOVE-BLOBSET", [&]
    {
        for (size_t attempt = 0;; ++attempt)
        {
            if (remaining.empty())
                break;
            /// K9 applies to the session that performs these reads, not to the leader's session.
            round.zk->sync(root);
            std::vector<String> paths;
            paths.reserve(remaining.size() * 2);
            for (const auto & [blobset_uuid, record] : remaining)
            {
                paths.push_back(CatalogPaths::blobsetPath(root, blobset_uuid));
                if (record.state == BlobsetState::Abandoned)
                    paths.push_back(CatalogPaths::nodeAttemptPath(root, record.owner.node, blobset_uuid));
            }
            auto responses = round.zk->exists(paths);

            Coordination::Requests ops;
            VectorWithMemoryTracking<UUID> operation_blobsets;
            size_t response_index = 0;
            for (const auto & [blobset_uuid, record] : remaining)
            {
                const bool abandoned = record.state == BlobsetState::Abandoned;
                const int32_t version = abandoned ? 1 : 2;
                const auto & response = responses[response_index++];
                if (response.error == Coordination::Error::ZOK)
                {
                    if (response.stat.version != version)
                    {
                        if (abandoned)
                            ++response_index;
                        failures.insert_or_assign(blobset_uuid, std::make_exception_ptr(Exception(ErrorCodes::LOGICAL_ERROR,
                            "Protocol violation: blobset {} changed its version from {} to {} after `{}`",
                            blobset_uuid, version, response.stat.version, abandoned ? "abandoned" : "deleting")));
                        continue;
                    }
                    ops.emplace_back(zkutil::makeRemoveRequest(CatalogPaths::blobsetPath(root, blobset_uuid), version));
                    operation_blobsets.push_back(blobset_uuid);
                }
                else if (response.error != Coordination::Error::ZNONODE)
                    throw zkutil::KeeperException::fromPath(response.error, CatalogPaths::blobsetPath(root, blobset_uuid));

                if (abandoned)
                {
                    const auto & attempt_response = responses[response_index++];
                    if (attempt_response.error == Coordination::Error::ZOK)
                    {
                        ops.emplace_back(zkutil::makeRemoveRequest(CatalogPaths::nodeAttemptPath(root, record.owner.node, blobset_uuid), -1));
                        operation_blobsets.push_back(blobset_uuid);
                    }
                    else if (attempt_response.error != Coordination::Error::ZNONODE)
                        throw zkutil::KeeperException::fromPath(attempt_response.error, CatalogPaths::nodeAttemptPath(root, record.owner.node, blobset_uuid));
                }
            }
            if (ops.empty())
                break;

            size_t failed = 0;
            const auto code = fencedMulti(round, CatalogWriteId::MGcRemoveBlobset, ops, failed);
            if (code == Coordination::Error::ZOK)
                break;
            if (code == Coordination::Error::ZNONODE && attempt < settings.max_retries)
                continue;
            const UUID failed_uuid = operation_blobsets.at(failed);
            failures.insert_or_assign(failed_uuid, std::make_exception_ptr(zkutil::KeeperException::fromPath(code, ops[failed]->getPath())));
            remaining.erase(failed_uuid);
        }
    });
    return failures;
}

void GarbageCollector::deleteBlobsetObjectsAndNodes(Round & round, const MapWithMemoryTracking<UUID, BlobsetRecord> & records)
{
    for (const auto & [blobset_uuid, record] : records)
        deleteBlobsetObjects(round, blobset_uuid, record, record.state == BlobsetState::Abandoned ? 1 : 2);
    const auto errors = removeBlobsetNodes(round, records);
    if (!errors.empty())
        std::rethrow_exception(errors.begin()->second);
}

void GarbageCollector::deleteBlobsetObjectsAndNode(Round & round, const UUID & blobset_uuid, const BlobsetRecord & record, int32_t version)
{
    deleteBlobsetObjects(round, blobset_uuid, record, version);
    const auto errors = removeBlobsetNodes(round, {{blobset_uuid, record}});
    if (!errors.empty())
        std::rethrow_exception(errors.begin()->second);
}

void GarbageCollector::collectOperations(Round & round, const CatalogTablePaths & paths, bool purge)
{
    round.zk->sync(paths.ops());
    Strings op_ids;
    const auto code = round.zk->tryGetChildren(paths.ops(), op_ids);
    if (code == Coordination::Error::ZNONODE)
        return;
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, paths.ops());

    for (const auto & op_id : op_ids)
    {
        try
        {
            collectOperation(round, paths, op_id, purge);
        }
        catch (const Exception & e)
        {
            if (purge || isRoundEnding(e))
                throw;
            if (const auto * keeper_error = dynamic_cast<const Coordination::Exception *>(&e); keeper_error && isSessionGone(*keeper_error, *round.zk))
                throw;
            ++round.stats.errors;
            tryLogCurrentException(log, fmt::format("Cannot collect multi-step operation {} of `{}`", op_id, paths.root));
        }
    }
}

void GarbageCollector::collectOperation(Round & round, const CatalogTablePaths & paths, const String & op_id, bool purge)
{
    const String path = paths.op(op_id);
    std::optional<int32_t> abandoned_version;
    retryUnknown(round, "M-GC-OP-ABANDON", [&]
    {
        for (size_t retry = 0;; ++retry)
        {
            round.zk->sync(path);
            String data;
            Coordination::Stat stat;
            if (!round.zk->tryGet(path, data, &stat))
                return;
            auto record = OperationRecord::parse(data);
            if (record.state == OperationState::Abandoned)
            {
                abandoned_version = stat.version;
                return;
            }

            /// Owner liveness in Keeper time, as for attempts (protocol section 8.4).
            if (!purge && !NodeRegistry::isOwnerDead(*round.zk, root, record.owner, round.clock_ms, settings.blobset_owner_timeout_ms))
                return;

            /// `M-GC-OP-ABANDON` (protocol section 9.6). The versioned `set` changes the operation version, so every later
            /// `multi` of the owner fails, including the final commit of a zombie owner.
            record.state = OperationState::Abandoned;
            record.reason = purge ? "table purged" : "owner dead";
            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeSetRequest(path, record.serialize(), stat.version));
            size_t failed = 0;
            const auto code = fencedMulti(round, CatalogWriteId::MGcOpAbandon, ops, failed);
            if (code == Coordination::Error::ZOK)
            {
                ++round.stats.operations_abandoned;
                LOG_INFO(log, "Abandoned multi-step operation {} of `{}` (owner `{}`, incarnation {}): {}",
                    op_id, paths.root, record.owner.node, record.owner.incarnation, record.reason);
                continue;
            }
            /// The owner changed the record meanwhile (a commit, its own abandonment, the finish): read again.
            if ((code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE) && retry < settings.max_retries)
                continue;
            throw zkutil::KeeperException::fromPath(code, path);
        }
    });

    if (abandoned_version)
        cleanupOperation(round, paths, op_id, *abandoned_version);
}

void GarbageCollector::cleanupOperation(Round & round, const CatalogTablePaths & paths, const String & op_id, int32_t abandoned_version)
{
    const String path = paths.op(op_id);
    const String ref_id = operationRefId(op_id);

    /// An in-place backup that the operation left `writing` is not complete and never becomes `active`: `M-BACKUP-ACTIVATE` sets
    /// the operation record at the version that the abandonment changed (protocol sections 9.6, 9.7). It is deleted before the
    /// record, which is what leads GC to it.
    retryUnknown(round, "M-BACKUP-DELETE", [&]
    {
        if (const String backup_id = OperationRecord::parse(round.zk->get(path)).backup_id; !backup_id.empty())
        {
            const String backup_path = CatalogPaths::backupPath(root, backup_id);
            round.zk->sync(backup_path);
            String data;
            if (round.zk->tryGet(backup_path, data))
            {
                const auto backup = CatalogBackupRecord::parse(data);
                if (backup.op_id == op_id && backup.state != CatalogBackupState::Active)
                    deleteBackup(round, backup_id);
            }
        }
    });

    /// `M-GC-OP-CLEANUP`, per batch. Only GC changes an `abandoned` record, and only the owner (whose writes now fail on
    /// the operation version) and GC create or remove the batch records and `op-<o>` references, so the reads after
    /// `sync` are exact.
    Strings batch_names;
    const auto list_code = round.zk->tryGetChildren(paths.opBatches(op_id), batch_names);
    if (list_code != Coordination::Error::ZOK && list_code != Coordination::Error::ZNONODE)
        throw zkutil::KeeperException::fromPath(list_code, paths.opBatches(op_id));

    for (const auto & name : batch_names)
    {
        UInt64 batch = 0;
        if (!tryParse(batch, name) || std::to_string(batch) != name)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected child `{}` of {}", name, paths.opBatches(op_id));
        const String batch_path = paths.opBatch(op_id, batch);
        retryUnknown(round, "M-GC-OP-CLEANUP", [&]
        {
            for (size_t retry = 0;; ++retry)
            {
                round.zk->sync(batch_path);
                String data;
                if (!round.zk->tryGet(batch_path, data))
                    return;
                const auto blobsets = BlobsetListRecord::parse(data).blobsets;

                std::vector<String> ref_paths;
                ref_paths.reserve(blobsets.size());
                for (const auto & blobset_uuid : blobsets)
                    ref_paths.push_back(CatalogPaths::blobsetRefPath(root, blobset_uuid, ref_id));
                auto refs = round.zk->exists(ref_paths);

                Coordination::Requests ops;
                ops.emplace_back(zkutil::makeCheckRequest(path, abandoned_version));
                BlobsetListRecord released;
                for (size_t i = 0; i < ref_paths.size(); ++i)
                {
                    if (refs[i].error == Coordination::Error::ZOK)
                    {
                        ops.emplace_back(zkutil::makeRemoveRequest(ref_paths[i], -1));
                        released.blobsets.push_back(blobsets[i]);
                    }
                    else if (refs[i].error != Coordination::Error::ZNONODE)
                        throw zkutil::KeeperException::fromPath(refs[i].error, ref_paths[i]);
                }
                ops.emplace_back(zkutil::makeRemoveRequest(batch_path, -1));
                if (!released.blobsets.empty())
                    ops.emplace_back(zkutil::makeCreateRequest(
                        CatalogPaths::gcReleasedPath(root, operationReleaseId(op_id, batch)), released.serialize(), zkutil::CreateMode::Persistent));

                size_t failed = 0;
                const auto code = fencedMulti(round, CatalogWriteId::MGcOpCleanup, ops, failed);
                if (code == Coordination::Error::ZOK)
                {
                    round.stats.operation_refs_released += released.blobsets.size();
                    return;
                }
                if (failed == 0)
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Protocol violation: the abandoned operation record {} changed from version {} during its cleanup ({})", path, abandoned_version, code);
                /// An earlier attempt of GC applied meanwhile: read again.
                if (code == Coordination::Error::ZNONODE && retry < settings.max_retries)
                    continue;
                throw zkutil::KeeperException::fromPath(code, ops[failed]->getPath());
            }
        });
    }

    /// Then the record, which releases nothing more: an `abandoned` record no longer pins (protocol section 9.6).
    retryUnknown(round, "M-GC-OP-CLEANUP", [&]
    {
        for (size_t retry = 0;; ++retry)
        {
            round.zk->sync(path);
            Coordination::Stat stat;
            if (!round.zk->exists(path, &stat))
                return;
            if (stat.version != abandoned_version)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Protocol violation: the abandoned operation record {} changed from version {} to {}", path, abandoned_version, stat.version);
            Coordination::Requests ops;
            if (round.zk->exists(paths.opBatches(op_id)))
                ops.emplace_back(zkutil::makeRemoveRequest(paths.opBatches(op_id), -1));
            ops.emplace_back(zkutil::makeRemoveRequest(path, abandoned_version));
            size_t failed = 0;
            const auto code = fencedMulti(round, CatalogWriteId::MGcOpCleanup, ops, failed);
            if (code == Coordination::Error::ZOK)
            {
                ++round.stats.operations_removed;
                LOG_INFO(log, "Removed the abandoned multi-step operation {} of `{}`", op_id, paths.root);
                return;
            }
            if (code == Coordination::Error::ZNOTEMPTY)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Protocol violation: `{}` of the abandoned operation {} got a batch during its cleanup", ops[failed]->getPath(), op_id);
            if (code == Coordination::Error::ZNONODE && retry < settings.max_retries)
                continue;
            throw zkutil::KeeperException::fromPath(code, ops[failed]->getPath());
        }
    });
}

void GarbageCollector::deleteBackup(Round & round, const String & id, const std::optional<UUID> & table_uuid)
{
    if (table_uuid)
    {
        round.pass.reset();
        if (const auto * pass = tablePass(round, *table_uuid))
            round.pass.emplace(*pass);
    }
    CatalogBackupDeletion deletion(
        root,
        [&] { return round.zk; },
        [&](CatalogWriteId write_id, const Coordination::Requests & ops, size_t & failed) { return fencedMulti(round, write_id, ops, failed); },
        settings.max_retries,
        log);
    if (deletion.run(id))
        ++round.stats.backups_deleted;
}

void GarbageCollector::collectBackups(Round & round)
{
    const String dir = root + "/backups";
    round.zk->sync(dir);
    Strings ids;
    const auto code = round.zk->tryGetChildren(dir, ids);
    if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNONODE)
        throw zkutil::KeeperException::fromPath(code, dir);

    for (const auto & id : ids)
    {
        try
        {
            String data;
            if (!round.zk->tryGet(CatalogPaths::backupPath(root, id), data))
                continue;
            const auto backup = CatalogBackupRecord::parse(data);
            if (backup.state == CatalogBackupState::Deleting)
                deleteBackup(round, id, backup.table);
        }
        catch (const Exception & e)
        {
            if (isRoundEnding(e))
                throw;
            if (const auto * keeper_error = dynamic_cast<const Coordination::Exception *>(&e); keeper_error && isSessionGone(*keeper_error, *round.zk))
                throw;
            ++round.stats.errors;
            tryLogCurrentException(log, fmt::format("Cannot finish the deletion of the in-place backup {}", id));
        }
    }
}

void GarbageCollector::collectReleased(Round & round)
{
    const String dir = CatalogPaths::gcReleasedDirPath(root);
    round.zk->sync(dir);
    Strings release_ids;
    const auto code = round.zk->tryGetChildren(dir, release_ids);
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, dir);

    for (const auto & release_id : release_ids)
    {
        const String path = CatalogPaths::gcReleasedPath(root, release_id);
        try
        {
            String data;
            if (!round.zk->tryGet(path, data))
                continue;
            /// Step 2 for every listed blobset; it returns once the blobset is still referenced, deleted completely, or
            /// owned by step 3 (protocol section 8.10). An error keeps the record for a later round.
            SetWithMemoryTracking<UUID> release_tables;
            for (const auto & blobset_uuid : BlobsetListRecord::parse(data).blobsets)
            {
                UUID table_uuid = UUIDHelpers::Nil;
                deleteUnreferencedBlobset(round, blobset_uuid, &table_uuid);
                if (table_uuid != UUIDHelpers::Nil)
                    release_tables.insert(table_uuid);
            }

            retryUnknown(round, "M-GC-RELEASED", [&]
            {
                Coordination::Requests ops;
                ops.emplace_back(zkutil::makeRemoveRequest(path, -1));
                size_t failed = 0;
                const auto remove_code = fencedMultiForTables(round, release_tables, CatalogWriteId::MGcReleased, ops, failed);
                if (remove_code != Coordination::Error::ZOK && remove_code != Coordination::Error::ZNONODE)
                    throw zkutil::KeeperException::fromPath(remove_code, path);
            });
            ++round.stats.released_records_processed;
        }
        catch (const Exception & e)
        {
            if (isRoundEnding(e))
                throw;
            if (const auto * keeper_error = dynamic_cast<const Coordination::Exception *>(&e); keeper_error && isSessionGone(*keeper_error, *round.zk))
                throw;
            ++round.stats.errors;
            tryLogCurrentException(log, fmt::format("Cannot process the release record `{}`", path));
        }
    }
}

void GarbageCollector::collectAttempts(Round & round)
{
    Strings nodes;
    const auto code = round.zk->tryGetChildren(root + "/nodes", nodes);
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, root + "/nodes");

    for (const auto & node_id : nodes)
    {
        Strings attempts;
        if (round.zk->tryGetChildren(CatalogPaths::nodeAttemptsPath(root, node_id), attempts) != Coordination::Error::ZOK)
            continue;
        for (const auto & attempt : attempts)
        {
            try
            {
                collectAttempt(round, node_id, attempt);
            }
            catch (const Exception & e)
            {
                if (isRoundEnding(e))
                    throw;
                if (const auto * keeper_error = dynamic_cast<const Coordination::Exception *>(&e); keeper_error && isSessionGone(*keeper_error, *round.zk))
                    throw;
                ++round.stats.errors;
                tryLogCurrentException(log, fmt::format("Cannot collect the attempt {} of node `{}`", attempt, node_id));
            }
        }
    }
}

void GarbageCollector::collectAttempt(Round & round, const String & node_id, const String & attempt)
{
    UUID blobset_uuid;
    if (!tryParse(blobset_uuid, attempt))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Attempt entry `{}` of node `{}` is not a blobset UUID", attempt, node_id);
    const String path = CatalogPaths::blobsetPath(root, blobset_uuid);
    const String attempt_path = CatalogPaths::nodeAttemptPath(root, node_id, blobset_uuid);

    retryUnknown(round, "M-GC-ABANDON", [&]
    {
        for (size_t retry = 0;; ++retry)
        {
            String data;
            Coordination::Stat stat;
            if (!round.zk->tryGet(path, data, &stat))
            {
                /// The listing and the read are not one snapshot: a removal may have happened in between (8.8).
                round.zk->sync(attempt_path);
                if (!round.zk->exists(attempt_path))
                    return;
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Protocol violation: attempt entry {} without its blobset node", attempt_path);
            }

            const auto record = BlobsetRecord::parse(data);
            if (record.owner.node != node_id)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Protocol violation: attempt entry {} names a blobset of node `{}`", attempt_path, record.owner.node);
            round.pass.reset();
            if (const auto * pass = tablePass(round, record.table))
                round.pass.emplace(*pass);

            switch (record.state)
            {
                case BlobsetState::Writing:
                {
                    if (stat.version != 0)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Protocol violation: `writing` blobset {} has version {}", blobset_uuid, stat.version);
                    /// Owner liveness in Keeper time: the heartbeat's `mtime` against the round's clock (protocol 8.4).
                    if (!NodeRegistry::isOwnerDead(*round.zk, root, record.owner, round.clock_ms, settings.blobset_owner_timeout_ms))
                        return;

                    /// `M-GC-ABANDON` (protocol section 8.8).
                    Coordination::Requests ops;
                    ops.emplace_back(zkutil::makeSetRequest(path, BlobsetRecord::withState(data, BlobsetState::Abandoned, "owner dead"), 0));
                    ops.emplace_back(zkutil::makeRemoveRequest(CatalogPaths::blobsetRefsPath(root, blobset_uuid), -1));
                    size_t failed = 0;
                    const auto code = fencedMulti(round, CatalogWriteId::MGcAbandon, ops, failed);
                    if (code == Coordination::Error::ZOK)
                    {
                        ++round.stats.attempts_abandoned;
                        LOG_INFO(log, "Abandoned blobset {} of dead owner `{}` (incarnation {})", blobset_uuid, record.owner.node, record.owner.incarnation);
                        continue;
                    }
                    /// The owner committed or abandoned meanwhile: read again.
                    if (failed == 0 && code == Coordination::Error::ZBADVERSION && retry < settings.max_retries)
                    {
                        round.zk->sync(path);
                        continue;
                    }
                    if (failed == 1 && code == Coordination::Error::ZNOTEMPTY)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Protocol violation: the `writing` blobset {} has references", blobset_uuid);
                    throw zkutil::KeeperException::fromPath(code, ops[failed]->getPath());
                }
                case BlobsetState::Abandoned:
                    deleteBlobsetObjectsAndNode(round, blobset_uuid, record, stat.version);
                    ++round.stats.blobsets_deleted;
                    return;
                case BlobsetState::Committed:
                case BlobsetState::Deleting:
                {
                    /// `COMMIT-BLOBSET` removes the entry in the same `multi`: re-read it after `sync` (8.8).
                    round.zk->sync(attempt_path);
                    if (!round.zk->exists(attempt_path))
                        return;
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Protocol violation: attempt entry {} next to a `{}` blobset",
                        attempt_path, record.state == BlobsetState::Committed ? "committed" : "deleting");
                }
            }
        }
    });
}

void GarbageCollector::purgeTable(Round & round, const UUID & table_uuid, const String & dropped_data, Coordination::Stat dropped_stat, bool already_purging)
{
    const CatalogTablePaths paths(CatalogPaths::tablePath(root, table_uuid));
    auto & zk = *round.zk;

    if (!already_purging)
    {
        collected_purge_parts[table_uuid].clear();
        purge_collection_cursors.erase(table_uuid);
        /// Step 1, the point of no return: `UNDROP` fails from here on (protocol section 11.4).
        auto record = CatalogDroppedRecord::parse(dropped_data);
        record.state = CatalogTableDropState::Purging;
        const bool proceed = retryUnknown(round, "M-TABLE-PURGE", [&]() -> bool
        {
            zk.sync(paths.dropped());
            String current;
            Coordination::Stat stat;
            if (!zk.tryGet(paths.dropped(), current, &stat))
                return false;
            const auto current_record = CatalogDroppedRecord::parse(current);
            if (current_record.state == CatalogTableDropState::Purging)
            {
                dropped_stat = stat;
                return true;
            }
            /// An `UNDROP` or a later `DROP` in between: decide again in a later round.
            if (stat.version != dropped_stat.version || current_record != CatalogDroppedRecord::parse(dropped_data))
                return false;

            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeSetRequest(paths.dropped(), record.serialize(), dropped_stat.version));
            size_t failed = 0;
            Coordination::Responses responses;
            const auto code = fencedMulti(round, CatalogWriteId::MTablePurge, ops, failed, &responses);
            if (code == Coordination::Error::ZOK)
            {
                dropped_stat = dynamic_cast<const Coordination::SetResponse &>(*responses.at(0)).stat;
                return true;
            }
            if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE)
                return false;
            throw zkutil::KeeperException::fromPath(code, paths.dropped());
        });
        if (!proceed)
            return;
        LOG_INFO(log, "Purging dropped table {}", table_uuid);
    }

    round.purge.emplace(paths, dropped_stat);
    SCOPE_EXIT({ round.purge.reset(); });

    fiu_do_on(FailPoints::scmt_table_purge_between_steps,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure in the purge of table {} after it became `purging`", table_uuid);
    });

    /// The applier of a table that is purged stops when the table is `purging`.
    tables.erase(table_uuid);

    /// Step 6 removes `T/snapshot` before the snapshots, and `T/metadata`, which says where they are, after them. Without the
    /// pointer an earlier round has done steps 2 to 5.
    if (zk.exists(paths.snapshot()))
    {
        const auto final_state = purgeLog(round, paths, table_uuid);

        fiu_do_on(FailPoints::scmt_table_purge_after_log_removed,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure in the purge of table {} after its log was removed", table_uuid);
        });

        /// Step 3: no operation can pin the table any more (`M-OP-PIN` checks `T/log`), so the listing of `T/ops/*` is
        /// complete. Every operation is abandoned, whether or not its owner is alive, and its references are released through
        /// `R/gc/released/*`, which this round's `M-GC-RELEASED` processes. An error stops the purge before the subtree is
        /// removed, so no batch record is lost while its references exist.
        collectOperations(round, paths, /*purge=*/ true);

        /// Steps 4 and 5, without the horizon condition: every part of the final state (active, detached, pending removal), and
        /// every record under `T/parts`. No commit can add a part any more: each creates a log entry, which fails with `ZNONODE`.
        MapWithMemoryTracking<UUID, VectorWithMemoryTracking<UUID>> parts;
        for (const auto & [part_uuid, part] : final_state.activeParts())
            parts.emplace(part_uuid, part.blobsets);
        for (const auto & [part_uuid, part] : final_state.detachedParts())
            parts.emplace(part_uuid, part.blobsets);
        for (const auto & [part_uuid, part] : final_state.pendingRemovals())
            parts.emplace(part_uuid, part.blobsets);

        Strings records;
        const auto records_code = zk.tryGetChildren(paths.parts(), records);
        if (records_code != Coordination::Error::ZOK && records_code != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(records_code, paths.parts());
        for (const auto & name : records)
        {
            UUID part_uuid;
            if (!tryParse(part_uuid, name))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected child `{}` of {}", name, paths.parts());
            String data;
            if (!parts.contains(part_uuid) && zk.tryGet(paths.part(part_uuid), data))
                parts.emplace(part_uuid, CatalogPartStateRecord::parse(data).blobsets);
        }

        MapWithMemoryTracking<UUID, VectorWithMemoryTracking<UUID>> remaining;
        const auto & already_collected = collected_purge_parts[table_uuid];
        for (const auto & [part_uuid, blobsets] : parts)
            if (!already_collected.contains(part_uuid))
                remaining.emplace(part_uuid, blobsets);

        MapWithMemoryTracking<UUID, VectorWithMemoryTracking<UUID>> selected;
        const auto cursor = purge_collection_cursors.find(table_uuid);
        const auto first = cursor == purge_collection_cursors.end() ? remaining.begin() : remaining.upper_bound(cursor->second);
        auto select = [&](auto begin, auto end)
        {
            for (auto it = begin; it != end && selected.size() < settings.max_parts_per_table; ++it)
                selected.emplace(it->first, it->second);
        };
        select(first, remaining.end());
        if (selected.size() < settings.max_parts_per_table)
            select(remaining.begin(), first);
        if (selected.empty())
            purge_collection_cursors.erase(table_uuid);
        else
            purge_collection_cursors[table_uuid] = selected.rbegin()->first;

        const auto collected = collectParts(round, table_uuid, paths, selected, /*purge=*/ true);
        for (const auto & part_uuid : collected)
            collected_purge_parts[table_uuid].insert(part_uuid);
        if (selected.size() < remaining.size())
        {
            round.stats.backlog = true;
            return;
        }
    }

    /// Step 6: the rest of the subtree, including the `readers/*` of lagging nodes, then the snapshots, then `T` with
    /// `T/dropped` and `T/metadata` in one `multi`: a round that stops in between leaves what the next one needs to go on.
    for (const auto & child : zk.getChildren(paths.root))
    {
        const String path = paths.root + "/" + child;
        if (path != paths.dropped() && path != paths.metadata())
            removeSubtree(round, path);
    }

    fiu_do_on(FailPoints::scmt_table_purge_before_snapshots_removed,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure in the purge of table {} before its snapshots were removed", table_uuid);
    });

    checkFence(round);
    const auto meta_store = tableStorage(round, paths, table_uuid).meta_store;
    GcMetaState(meta_store, root).writeTombstone(GcMetaState::Kind::Table, table_uuid);
    round.stats.snapshot_objects_deleted += removeAllCatalogSnapshots(*meta_store, table_uuid);
    removeSubtree(round, paths.root);
    collected_purge_parts.erase(table_uuid);
    purge_collection_cursors.erase(table_uuid);
    ++round.stats.tables_purged;
    LOG_INFO(log, "Purged dropped table {}", table_uuid);
}

CatalogState GarbageCollector::purgeLog(Round & round, const CatalogTablePaths & paths, const UUID & table_uuid)
{
    auto & zk = *round.zk;

    /// Step 2 (protocol section 11.4): the log is applied to its tip and a snapshot is published there before an entry is
    /// removed, so that the snapshot and the records under `T/parts` describe every part once the log is gone. The entries that a
    /// round removed before it stopped are at or below the position of the published snapshot.
    zk.sync(paths.snapshot());
    auto state = loadPublishedState(round, paths, table_uuid, /*entry=*/ nullptr);
    for (size_t pass = 0;; ++pass)
    {
        zk.sync(paths.log());
        if (!zk.exists(paths.log()))
            return state;

        const auto entries = listLogEntries(round, paths);
        applyLogEntries(round, entries, state);

        const auto pointer = CatalogSnapshotPointer::parse(zk.get(paths.snapshot()));
        if (state.hasPosition() && (pointer.root.empty() || *state.position() > pointer.position))
            publishSnapshot(round, paths, table_uuid, state);

        std::vector<String> entry_paths;
        for (const auto & [_, entry_path] : entries)
            entry_paths.push_back(entry_path);
        deleteLogEntries(round, entry_paths);

        const bool log_removed = retryUnknown(round, "M-TABLE-PURGE", [&]() -> bool
        {
            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeRemoveRequest(paths.log(), -1));
            size_t failed = 0;
            const auto code = fencedMulti(round, CatalogWriteId::MTablePurge, ops, failed);
            if (code == Coordination::Error::ZOK || code == Coordination::Error::ZNONODE)
                return true;
            if (code == Coordination::Error::ZNOTEMPTY)
                return false;
            throw zkutil::KeeperException::fromPath(code, paths.log());
        });
        if (log_removed)
            return state;
        LOG_INFO(log, "A node committed into table {} while it was purged (pass {}): applying its commits", table_uuid, pass + 1);
    }
}

void GarbageCollector::applyLogEntries(Round & round, const std::vector<std::pair<UInt64, String>> & entries, CatalogState & state)
{
    /// The entries the state does not have yet. Each group was created by one `multi`, so the listing has whole groups.
    std::vector<String> entry_paths;
    for (const auto & [sequence, entry_path] : entries)
        if (sequence >= state.nextExpectedSequence())
            entry_paths.push_back(entry_path);
    const UInt64 first = state.nextExpectedSequence();

    std::optional<CatalogLogHeader> header;
    UInt64 header_sequence = 0;
    VectorWithMemoryTracking<CatalogPartRecord> parts;
    for (size_t begin = 0; begin < entry_paths.size(); begin += settings.remove_batch)
    {
        const size_t end = std::min(entry_paths.size(), begin + settings.remove_batch);
        auto responses = round.zk->tryGet(std::vector<String>(entry_paths.begin() + begin, entry_paths.begin() + end));
        for (size_t i = 0; i < responses.size(); ++i)
        {
            const String & entry_path = entry_paths[begin + i];
            if (responses[i].error != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(responses[i].error, entry_path);
            const UInt64 sequence = CatalogPaths::parseLogEntrySequence(entry_path.substr(entry_path.rfind('/') + 1));
            if (sequence != first + begin + i)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "The log entry {} is missing before {}", first + begin + i, entry_path);

            if (!header)
            {
                header = CatalogLogHeader::parse(responses[i].data);
                header_sequence = sequence;
            }
            else
                parts.push_back(CatalogPartRecord::parse(responses[i].data));

            if (parts.size() < header->part_count)
                continue;
            try
            {
                state.applyGroup(header_sequence, *header, parts);
            }
            catch (const Exception & e)
            {
                /// A group that every applier skips (protocol section 5.3). The parts it adds have records under `T/parts`.
                if (e.code() != ErrorCodes::LOGICAL_ERROR || state.position() != header_sequence + header->part_count)
                    throw;
                tryLogCurrentException(log, "Skipped a log group while applying GC's log");
            }
            header.reset();
            parts.clear();
        }
    }
    if (header)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The last group of the log, at sequence {}, is not complete", header_sequence);
}

void GarbageCollector::removeSubtree(Round & round, const String & path)
{
    auto & zk = *round.zk;
    for (size_t pass = 0;; ++pass)
    {
        zk.sync(path);
        /// Post-order: children before their parent.
        std::vector<String> order;
        std::vector<std::pair<String, bool>> stack{{path, false}};
        while (!stack.empty())
        {
            auto [current, expanded] = stack.back();
            stack.pop_back();
            if (expanded)
            {
                order.push_back(current);
                continue;
            }
            Strings children;
            const auto code = zk.tryGetChildren(current, children);
            if (code == Coordination::Error::ZNONODE)
                continue;
            if (code != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(code, current);
            stack.emplace_back(current, true);
            for (const auto & child : children)
                stack.emplace_back(current + "/" + child, false);
        }
        if (order.empty())
            return;

        bool retry_listing = false;
        for (size_t begin = 0; begin < order.size() && !retry_listing; begin += settings.remove_batch)
        {
            const size_t end = std::min(order.size(), begin + settings.remove_batch);
            std::vector<String> batch(order.begin() + begin, order.begin() + end);
            retryUnknown(round, "M-TABLE-PURGE", [&]
            {
                while (!batch.empty())
                {
                    Coordination::Requests ops;
                    for (const auto & node_path : batch)
                        ops.emplace_back(zkutil::makeRemoveRequest(node_path, -1));
                    size_t failed = 0;
                    const auto code = fencedMulti(round, CatalogWriteId::MTablePurge, ops, failed);
                    if (code == Coordination::Error::ZOK)
                        return;
                    if (code == Coordination::Error::ZNONODE)
                    {
                        batch.erase(batch.begin() + failed);
                        continue;
                    }
                    /// A node appeared meanwhile (a lagging reader registered): list again.
                    if (code == Coordination::Error::ZNOTEMPTY && pass < settings.max_retries)
                    {
                        retry_listing = true;
                        return;
                    }
                    throw zkutil::KeeperException::fromPath(code, ops[failed]->getPath());
                }
            });
        }
        if (!retry_listing)
            return;
    }
}

}
