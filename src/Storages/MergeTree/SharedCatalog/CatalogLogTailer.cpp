#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/KeeperException.h>

#include <base/scope_guard.h>

#include <Poco/Event.h>

#include <algorithm>
#include <chrono>
#include <vector>

namespace DB
{
namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_FORMAT_VERSION;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace FailPoints
{
    extern const char scmt_catalog_tailer_drop_watch[];
    extern const char scmt_catalog_tailer_expire_mid_group[];
    extern const char scmt_catalog_tailer_fail_mid_group[];
    extern const char scmt_catalog_tailer_pause_background_apply[];
}
}

namespace DB::SharedCatalog
{

namespace
{

/// The number of log entries that one request reads beyond the group that is being read. The minimum covers the group of an
/// insert into one partition and shows that nothing follows it, so such an insert takes one request instead of three.
constexpr UInt64 MIN_READ_AHEAD_ENTRIES = 4;
constexpr UInt64 MAX_READ_AHEAD_ENTRIES = 512;
/// The size of the entries is known only after they were read, so the limit applies to the size that the average of the last
/// read predicts.
constexpr UInt64 MAX_READ_AHEAD_BYTES = 1024 * 1024;

}

CatalogLogTailer::CatalogLogTailer(
    CatalogTablePaths paths_,
    FaultInjectingZooKeeperGetter get_zookeeper_,
    CatalogState initial_state,
    UInt64 retry_backoff_ms_,
    StatusCallback status_callback_,
    UInt64 watch_fallback_poll_ms_,
    std::optional<CatalogLogEntryIdentity> initial_entry_)
    : paths(std::move(paths_))
    , get_zookeeper(std::move(get_zookeeper_))
    , retry_backoff_ms(retry_backoff_ms_)
    , watch_fallback_poll_ms(watch_fallback_poll_ms_)
    , status_callback(std::move(status_callback_))
    , log(getLogger("CatalogLogTailer"))
    , wake_event(std::make_shared<Poco::Event>())
    , read_ahead_entries(MIN_READ_AHEAD_ENTRIES)
    , state(std::move(initial_state))
    , last_applied_entry(std::move(initial_entry_))
{
}

CatalogLogTailer::CatalogLogTailer(
    CatalogTablePaths paths_,
    RawZooKeeperGetter get_zookeeper_,
    CatalogState initial_state,
    UInt64 retry_backoff_ms_,
    StatusCallback status_callback_,
    UInt64 watch_fallback_poll_ms_,
    std::optional<CatalogLogEntryIdentity> initial_entry_)
    : CatalogLogTailer(
        std::move(paths_),
        [raw_getter = std::move(get_zookeeper_)]() -> ZooKeeperWithFaultInjectionPtr
        {
            auto raw = raw_getter ? raw_getter() : nullptr;
            if (!raw)
                return nullptr;
            return std::make_shared<ZooKeeperWithFaultInjection>(raw);
        },
        std::move(initial_state),
        retry_backoff_ms_,
        std::move(status_callback_),
        watch_fallback_poll_ms_,
        std::move(initial_entry_))
{
}

CatalogLogTailer::~CatalogLogTailer()
{
    stop();
}

void CatalogLogTailer::setAppliedCallback(AppliedCallback callback)
{
    std::lock_guard lock(state_mutex);
    if (started)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The applied callback of CatalogLogTailer for `{}` is set after start", paths.root);
    applied_callback = std::move(callback);
}

void CatalogLogTailer::start()
{
    std::lock_guard lock(state_mutex);
    if (started)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "CatalogLogTailer for `{}` is already started", paths.root);
    stop_requested.store(false, std::memory_order_relaxed);
    started = true;
    markBehind();
    worker_thread = ThreadFromGlobalPool([this]() { workerLoop(); });
}

void CatalogLogTailer::stop() noexcept
{
    stop_requested.store(true, std::memory_order_relaxed);
    wake_event->set();
    state_cv.notify_all();
    if (worker_thread.joinable())
        worker_thread.join();
    {
        std::lock_guard lock(state_mutex);
        started = false;
    }
    state_cv.notify_all();
}

void CatalogLogTailer::notify()
{
    wake_event->set();
}

void CatalogLogTailer::markBehind()
{
    UInt64 at_tip = 0;
    behind_since_ns.compare_exchange_strong(at_tip, clock_gettime_ns(), std::memory_order_relaxed);
}

double CatalogLogTailer::lagSeconds() const
{
    const UInt64 since = behind_since_ns.load(std::memory_order_relaxed);
    if (since == 0 || status() == CatalogTailerStatus::Purging)
        return 0;
    return static_cast<double>(clock_gettime_ns() - since) / 1e9;
}

void CatalogLogTailer::transitionStatus(CatalogTailerStatus new_status, int error_code, String error_message)
{
    /// Nothing is applied in any other status.
    if (new_status != CatalogTailerStatus::Running)
        markBehind();
    bool changed = false;
    {
        std::lock_guard lock(state_mutex);
        if (tailer_status != new_status)
        {
            tailer_status = new_status;
            changed = true;
        }
        if (error_code != 0)
        {
            fatal_error_code = error_code;
            fatal_error_message = std::move(error_message);
        }
    }
    if (changed)
    {
        state_cv.notify_all();
        if (status_callback)
            status_callback(new_status);
    }
}

ZooKeeperWithFaultInjectionPtr CatalogLogTailer::ensureSession()
{
    auto is_same_raw = [this](const zkutil::ZooKeeperPtr & current)
    {
        return !last_raw_keeper.owner_before(current) && !current.owner_before(last_raw_keeper);
    };

    if (!active_zk || active_zk->expired())
    {
        active_zk = get_zookeeper ? get_zookeeper() : nullptr;
        if (!active_zk || active_zk->expired())
            throw zkutil::KeeperException(Coordination::Error::ZSESSIONEXPIRED);
        need_session_recheck = true;
    }
    else if (!has_established_session || !is_same_raw(active_zk->getKeeper()))
    {
        need_session_recheck = true;
    }
    return active_zk;
}

CatalogTailerStatus CatalogLogTailer::checkSnapshotAndLifecycle(
    ZooKeeperWithFaultInjection & zk,
    UInt64 next_seq,
    bool arm_watches)
{
    Coordination::EventPtr watch = arm_watches ? wake_event : nullptr;
    fiu_do_on(FailPoints::scmt_catalog_tailer_drop_watch, { watch = nullptr; });

    last_snapshot_node = {};
    last_dropped_node = {};

    String snapshot_data;
    Coordination::Stat snapshot_stat;
    if (!zk.tryGet(paths.snapshot(), snapshot_data, &snapshot_stat, watch))
    {
        transitionStatus(CatalogTailerStatus::Purging);
        return CatalogTailerStatus::Purging;
    }

    last_snapshot_node = {.exists = true, .czxid = snapshot_stat.czxid, .version = snapshot_stat.version};
    CatalogSnapshotPointer snapshot = CatalogSnapshotPointer::parse(snapshot_data);

    std::optional<CatalogDroppedRecord> dropped_record;
    if (zk.exists(paths.dropped(), nullptr, watch))
    {
        String dropped_data;
        Coordination::Stat dropped_stat;
        if (zk.tryGet(paths.dropped(), dropped_data, &dropped_stat, watch))
        {
            last_dropped_node = {.exists = true, .czxid = dropped_stat.czxid, .version = dropped_stat.version};
            dropped_record = CatalogDroppedRecord::parse(dropped_data);
        }
    }

    {
        std::lock_guard lock(state_mutex);
        latest_snapshot = snapshot;
        latest_dropped = dropped_record;
    }

    if (dropped_record.has_value() && dropped_record->state == CatalogTableDropState::Purging)
    {
        transitionStatus(CatalogTailerStatus::Purging);
        return CatalogTailerStatus::Purging;
    }

    if (!zk.exists(paths.log()))
    {
        transitionStatus(CatalogTailerStatus::Purging);
        return CatalogTailerStatus::Purging;
    }

    if (next_seq < snapshot.truncated_below)
    {
        transitionStatus(CatalogTailerStatus::Truncated);
        return CatalogTailerStatus::Truncated;
    }

    return CatalogTailerStatus::Running;
}

std::optional<bool> CatalogLogTailer::readAhead(
    ZooKeeperWithFaultInjection & zk, UInt64 next_seq, UInt64 missing_entries, DequeWithMemoryTracking<ReadEntry> & entries)
{
    const auto applied_entry = lastAppliedEntry();
    const size_t identity_reads = applied_entry ? 1 : 0;
    const UInt64 first_seq = next_seq + entries.size();
    /// The rest of a group is read with one request, however long it is.
    const UInt64 count = missing_entries + read_ahead_entries;
    std::vector<std::string> entry_paths;
    entry_paths.reserve(count + identity_reads);
    if (applied_entry)
        entry_paths.push_back(paths.logEntry(applied_entry->position));
    for (UInt64 i = 0; i < count; ++i)
        entry_paths.push_back(paths.logEntry(first_seq + i));

    auto responses = zk.tryGet(entry_paths);
    if (applied_entry)
    {
        const auto & response = responses[0];
        if (response.error != Coordination::Error::ZOK && response.error != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(response.error, entry_paths.front());
        const CatalogLogEntryIdentity current{
            .position = applied_entry->position, .czxid = response.stat.czxid, .ctime = response.stat.ctime};
        if (response.error == Coordination::Error::ZNONODE || current != *applied_entry)
        {
            if (response.error == Coordination::Error::ZNONODE)
            {
                const auto lifecycle = checkSnapshotAndLifecycle(zk, next_seq, /*arm_watches=*/false);
                if (lifecycle != CatalogTailerStatus::Running)
                    return std::nullopt;
            }
            LOG_WARNING(log,
                "The catalog log entry at position {} of `{}` is not the last entry this node applied: Keeper was restored "
                "from an older state; the applied state is not served and must be replaced from the published snapshot",
                applied_entry->position, paths.root);
            transitionStatus(CatalogTailerStatus::LogLost);
            return std::nullopt;
        }
    }

    UInt64 found = 0;
    size_t found_bytes = 0;
    for (; found < count; ++found)
    {
        auto & response = responses[found + identity_reads];
        /// The entries after a missing one are not used, even if they were found. `MULTI_READ` answers from one state, but without this
        /// feature the client sends the reads one by one, and an entry can be committed between two of them (protocol section 2, K14).
        if (response.error == Coordination::Error::ZNONODE)
            break;
        if (response.error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(response.error, entry_paths[found + identity_reads]);
        found_bytes += response.data.size();
        entries.push_back({.data = std::move(response.data), .czxid = response.stat.czxid, .ctime = response.stat.ctime});
    }

    /// The window doubles while the applier is behind, and gets small at the tip.
    UInt64 window = std::clamp<UInt64>(2 * found, MIN_READ_AHEAD_ENTRIES, MAX_READ_AHEAD_ENTRIES);
    if (found_bytes > 0)
        window = std::min<UInt64>(window, std::max<UInt64>(MAX_READ_AHEAD_BYTES * found / found_bytes, 1));
    read_ahead_entries = window;
    return found < count;
}

std::optional<CatalogLogTailer::IncompleteGroup>
CatalogLogTailer::applyCompleteGroups(UInt64 & next_seq, DequeWithMemoryTracking<ReadEntry> & entries)
{
    bool applied = false;
    /// One notification for all groups, after the lock is released. Also if a later group throws: the groups before it are applied.
    SCOPE_EXIT({
        if (applied)
        {
            state_cv.notify_all();
            if (applied_callback)
                applied_callback();
        }
    });

    std::lock_guard lock(state_mutex);
    while (!entries.empty())
    {
        const CatalogLogHeader header = CatalogLogHeader::parse(entries.front().data);
        const UInt64 read_parts = entries.size() - 1;
        if (read_parts < header.part_count)
            return IncompleteGroup{.part_count = header.part_count, .missing_entries = header.part_count - read_parts};

        VectorWithMemoryTracking<CatalogPartRecord> part_records;
        part_records.reserve(header.part_count);
        for (UInt64 i = 0; i < header.part_count; ++i)
            part_records.push_back(CatalogPartRecord::parse(entries[1 + i].data));

        applyGroup(next_seq, header, part_records);
        applied = true;
        const auto & last = entries[header.part_count];
        last_applied_entry = CatalogLogEntryIdentity{.position = next_seq + header.part_count, .czxid = last.czxid, .ctime = last.ctime};
        next_seq += header.part_count + 1;
        entries.erase(entries.begin(), entries.begin() + static_cast<ssize_t>(header.part_count) + 1);
    }
    return std::nullopt;
}

void CatalogLogTailer::applyGroup(
    UInt64 header_seq, const CatalogLogHeader & header, const VectorWithMemoryTracking<CatalogPartRecord> & part_records)
{
    const UInt64 end_seq = header_seq + header.part_count;
    const auto removals_it = recorded_removals.find(header.commit_id);
    VectorWithMemoryTracking<CatalogPartRecord> removed_parts;
    if (removals_it != recorded_removals.end())
        removed_parts = state.activePartsRemovedBy(header_seq, header);
    const auto reg_it = registered_commits.find(header.commit_id);
    MapWithMemoryTracking<UUID, UInt64> added_parts;
    if (reg_it != registered_commits.end() && !reg_it->second)
    {
        for (const auto & part : part_records)
            added_parts.emplace(part.part_uuid, 0);
    }

    bool applied_group = false;
    try
    {
        state.applyGroup(header_seq, header, part_records);
        applied_group = true;
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::LOGICAL_ERROR || state.position() != end_seq)
            throw;
        /// Defense-in-depth violation (protocol section 5.3): `state.applyGroup` skipped the group
        /// identically (`position() == end_seq`) and recorded `CatalogSkippedGroup`; log the
        /// `LOGICAL_ERROR` exception and continue tailing.
        tryLogCurrentException(log, "Catalog defense-in-depth violation while applying log group");
    }

    if (applied_group)
    {
        if (removals_it != recorded_removals.end())
            removals_it->second = std::move(removed_parts);
        if (reg_it != registered_commits.end() && !reg_it->second)
        {
            for (auto & [part_uuid, min_block] : added_parts)
            {
                const auto * applied = state.findActivePart(part_uuid);
                if (!applied)
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Part {} added by catalog log group at sequence {} is missing from active parts right after applying it",
                        part_uuid, header_seq);
                min_block = applied->min_block;
            }
            reg_it->second = RegisteredCommit{.position = end_seq, .added_parts = std::move(added_parts)};
        }
    }
}

CatalogTailerStatus CatalogLogTailer::stepImpl(bool arm_watches)
{
    /// Only the background thread marks: it tries again until it reaches the tip, and a query that fails here does not.
    if (arm_watches)
    {
        watched_nodes.reset();
        markBehind();
    }

    UInt64 next_seq = 0;
    {
        std::lock_guard lock(state_mutex);
        if (tailer_status != CatalogTailerStatus::Running)
            return tailer_status;
        next_seq = state.nextExpectedSequence();
    }

    try
    {
        auto zk = ensureSession();
        const zkutil::ZooKeeperPtr current_raw = zk->getKeeper();
        const bool same_raw = has_established_session
            && !last_raw_keeper.owner_before(current_raw)
            && !current_raw.owner_before(last_raw_keeper);
        const bool is_reestablished = has_established_session && !same_raw;
        const bool must_check_session = need_session_recheck || !same_raw;

        auto health = checkSnapshotAndLifecycle(*zk, next_seq, arm_watches);
        if (must_check_session)
        {
            last_raw_keeper = current_raw;
            has_established_session = true;
            need_session_recheck = false;
            if (is_reestablished)
            {
                {
                    std::lock_guard lock(state_mutex);
                    ++session_reestablishments;
                }
                state_cv.notify_all();
            }
        }
        if (health != CatalogTailerStatus::Running)
            return health;

        if (is_reestablished)
        {
            bool unverified_state = false;
            {
                std::lock_guard lock(state_mutex);
                unverified_state = state.hasPosition() && !last_applied_entry;
            }
            if (unverified_state)
            {
                LOG_WARNING(log, "The applied state of `{}` has no log entry identity to check after a Keeper session "
                    "re-establishment; it is not served and must be replaced from the published snapshot", paths.root);
                transitionStatus(CatalogTailerStatus::LogLost);
                return CatalogTailerStatus::LogLost;
            }
        }

        /// Log entries that were read and not applied yet, `entries.front()` is `next_seq`. The entries of a step only come from its
        /// session: an exception, such as the loss of the session, drops them.
        DequeWithMemoryTracking<ReadEntry> entries;
        /// The group at the front of `entries`, if its last entries were not read yet.
        std::optional<IncompleteGroup> incomplete_group;
        for (;;)
        {
            if (arm_watches && stop_requested.load(std::memory_order_relaxed))
                return status();

            const auto read_result = readAhead(*zk, next_seq, incomplete_group ? incomplete_group->missing_entries : 0, entries);
            if (!read_result)
                return status();
            const bool found_gap = *read_result;

            if (entries.size() > 1)
            {
                /// The read was answered, and nothing of it is applied yet.
                fiu_do_on(FailPoints::scmt_catalog_tailer_expire_mid_group,
                {
                    if (auto raw = zk->getKeeper())
                        raw->finalize("scmt_catalog_tailer_expire_mid_group");
                    throw zkutil::KeeperException(Coordination::Error::ZSESSIONEXPIRED);
                });
                fiu_do_on(FailPoints::scmt_catalog_tailer_fail_mid_group,
                {
                    throw zkutil::KeeperException(Coordination::Error::ZCONNECTIONLOSS);
                });
            }

            incomplete_group = applyCompleteGroups(next_seq, entries);
            if (!found_gap)
                continue;

            if (incomplete_group)
            {
                /// Whole-group application: never apply a partial group. A part node of an existing header can be
                /// absent only if truncation or purge deleted entries concurrently.
                auto mid_status = checkSnapshotAndLifecycle(*zk, next_seq, arm_watches);
                if (mid_status != CatalogTailerStatus::Running)
                    return mid_status;

                zk->sync(paths.log());
                mid_status = checkSnapshotAndLifecycle(*zk, next_seq, arm_watches);
                if (mid_status != CatalogTailerStatus::Running)
                    return mid_status;

                throw Exception(
                    ErrorCodes::CORRUPTED_DATA,
                    "Catalog log group at sequence {} is missing one of its {} part nodes without truncation or purge",
                    next_seq, incomplete_group->part_count);
            }

            /// Tailing uses an `exists` watch on `T/log/entry-<next_seq>`, never a child watch on `T/log`.
            Coordination::EventPtr entry_watch = arm_watches ? wake_event : nullptr;
            fiu_do_on(FailPoints::scmt_catalog_tailer_drop_watch, { entry_watch = nullptr; });
            if (entry_watch && zk->exists(paths.logEntry(next_seq), nullptr, entry_watch))
                continue;

            /// Re-check `T/snapshot`, `T/dropped`, and `T/log` after observing the missing entry on the same
            /// session so a concurrent truncation or purge is detected immediately (protocol sections 2 K9, 10.6).
            const auto tip_status = checkSnapshotAndLifecycle(*zk, next_seq, arm_watches);
            if (tip_status == CatalogTailerStatus::Running)
                behind_since_ns.store(0, std::memory_order_relaxed);
            if (arm_watches && tip_status == CatalogTailerStatus::Running)
                watched_nodes = WatchedNodes{.next_seq = next_seq, .snapshot = last_snapshot_node, .dropped = last_dropped_node};
            return tip_status;
        }
    }
    catch (const Coordination::Exception & e)
    {
        forgetSession(e);
        throw;
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::UNKNOWN_FORMAT_VERSION || e.code() == ErrorCodes::CORRUPTED_DATA)
            transitionStatus(CatalogTailerStatus::FailedClosed, e.code(), e.message());
        throw;
    }
}

void CatalogLogTailer::forgetSession(const Coordination::Exception & e)
{
    if (Coordination::isHardwareError(e.code))
    {
        active_zk.reset();
        need_session_recheck = true;
    }
}

bool CatalogLogTailer::watchedNodesUnchanged()
{
    /// The last step did not finish, or the session is gone (which fires the watches, but may not have yet).
    if (!watched_nodes || !active_zk || active_zk->expired())
        return false;
    const auto applied_entry = lastAppliedEntry();
    {
        /// Another thread applied the entry that this thread waits for, and the watch on it did not fire.
        std::lock_guard lock(state_mutex);
        if (tailer_status != CatalogTailerStatus::Running || state.nextExpectedSequence() != watched_nodes->next_seq)
            return false;
    }

    /// `T/log` has no watch: it is only removed after `T/dropped` changed. The last applied entry detects a restored
    /// log even when the watched nodes and the next sequence number look unchanged.
    std::vector<String> node_paths{paths.logEntry(watched_nodes->next_seq), paths.snapshot(), paths.dropped(), paths.log()};
    if (applied_entry)
        node_paths.push_back(paths.logEntry(applied_entry->position));
    std::vector<NodeState> nodes;
    auto responses = active_zk->exists(node_paths);
    for (size_t i = 0; i < 4; ++i)
    {
        const auto & response = responses[i];
        if (response.error == Coordination::Error::ZOK)
            nodes.push_back({.exists = true, .czxid = response.stat.czxid, .version = response.stat.version});
        else if (response.error == Coordination::Error::ZNONODE)
            nodes.emplace_back();
        else
            throw zkutil::KeeperException::fromPath(response.error, node_paths[i]);
    }
    if (applied_entry)
    {
        const auto & response = responses[4];
        if (response.error == Coordination::Error::ZNONODE)
            return false;
        if (response.error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(response.error, node_paths[4]);
        const CatalogLogEntryIdentity current{
            .position = applied_entry->position, .czxid = response.stat.czxid, .ctime = response.stat.ctime};
        if (*applied_entry != current)
            return false;
    }
    return !nodes[0].exists && nodes[1] == watched_nodes->snapshot && nodes[2] == watched_nodes->dropped && nodes[3].exists;
}

CatalogTailerStatus CatalogLogTailer::fallbackStep()
{
    try
    {
        if (watchedNodesUnchanged())
            return CatalogTailerStatus::Running;
    }
    catch (const Coordination::Exception & e)
    {
        forgetSession(e);
        throw;
    }
    if (watched_nodes)
        LOG_DEBUG(log, "The catalog `{}` changed and no watch fired in time, reading it again", paths.root);
    return stepImpl(/*arm_watches=*/true);
}

CatalogTailerStatus CatalogLogTailer::pollOnce()
{
    std::lock_guard io_lock(io_mutex);
    return stepImpl(/*arm_watches=*/false);
}

CatalogTailerStatus CatalogLogTailer::syncAndApplyToTip(size_t max_retries)
{
    std::lock_guard io_lock(io_mutex);
    size_t attempt = 0;
    for (;;)
    {
        {
            std::lock_guard lock(state_mutex);
            if (tailer_status != CatalogTailerStatus::Running)
                return tailer_status;
        }

        try
        {
            auto zk = ensureSession();
            zk->sync(paths.log());
            return stepImpl(/*arm_watches=*/false);
        }
        catch (const Coordination::Exception & e)
        {
            if (Coordination::isHardwareError(e.code))
            {
                active_zk.reset();
                need_session_recheck = true;
                if (attempt < max_retries)
                {
                    ++attempt;
                    continue;
                }
            }
            throw;
        }
    }
}

void CatalogLogTailer::resetFromState(CatalogState new_state, std::optional<CatalogLogEntryIdentity> new_last_applied_entry)
{
    std::lock_guard io_lock(io_mutex);
    {
        std::lock_guard lock(state_mutex);
        if (new_state.nextExpectedSequence() > state.nextExpectedSequence())
        {
            for (const auto & [commit_id, applied] : registered_commits)
                if (!applied)
                    overtaken_commits.insert(commit_id);
        }
        state = std::move(new_state);
        last_applied_entry = std::move(new_last_applied_entry);
        tailer_status = CatalogTailerStatus::Running;
        fatal_error_code = 0;
        fatal_error_message.clear();
    }
    need_session_recheck = true;
    state_cv.notify_all();
    wake_event->set();
    if (applied_callback)
        applied_callback();
}

void CatalogLogTailer::workerLoop()
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalog::CatalogLogTailer");
    /// Whether something woke the thread, or the last step failed. Otherwise only the time of the fallback check passed.
    bool woken = true;
    while (!stop_requested.load(std::memory_order_relaxed))
    {
        CatalogTailerStatus cur_status = CatalogTailerStatus::Running;
        bool had_transient_error = false;
        /// Before anything that can take long: the fail point, `io_mutex`, and the requests.
        if (woken)
            markBehind();

        /// A node that lags behind the catalog (work item `P1.15`): GC may then move `gc_horizon` above the applied
        /// position of a node without a reader node. Outside of `io_mutex`, so that `pollOnce` and the readers still work.
        FailPointInjection::pauseFailPoint(FailPoints::scmt_catalog_tailer_pause_background_apply);
        if (stop_requested.load(std::memory_order_relaxed))
            break;

        {
            std::lock_guard io_lock(io_mutex);
            try
            {
                cur_status = woken ? stepImpl(/*arm_watches=*/true) : fallbackStep();
            }
            catch (const Coordination::Exception & e)
            {
                if (Coordination::isHardwareError(e.code))
                {
                    had_transient_error = true;
                    LOG_TRACE(log, "Transient Keeper error while tailing `{}`: {}", paths.root, e.what());
                }
                else
                {
                    tryLogCurrentException(log, "Unexpected Keeper error while tailing catalog log");
                    transitionStatus(CatalogTailerStatus::FailedClosed, static_cast<int>(e.code), e.message());
                    break;
                }
            }
            catch (const Exception & e)
            {
                if (e.code() == ErrorCodes::UNKNOWN_FORMAT_VERSION || e.code() == ErrorCodes::CORRUPTED_DATA)
                {
                    tryLogCurrentException(log, "Stopping catalog log tailer (fail closed)");
                    break;
                }
                tryLogCurrentException(log, "Unexpected exception while tailing catalog log");
                had_transient_error = true;
            }
        }

        if (stop_requested.load(std::memory_order_relaxed))
            break;

        if (cur_status == CatalogTailerStatus::Purging || cur_status == CatalogTailerStatus::FailedClosed)
            break;

        if (had_transient_error)
        {
            if (retry_backoff_ms > 0)
                wake_event->tryWait(static_cast<long>(retry_backoff_ms));
            woken = true;
            continue;
        }

        /// Wait on the armed `exists` watch (`T/log/entry-<next_seq>`), `T/snapshot` watch, `T/dropped` watch,
        /// `resetFromState`, `notify`, session expiry, `stop`, or bounded lost-watch fallback if configured.
        if (watch_fallback_poll_ms > 0)
        {
            woken = wake_event->tryWait(static_cast<long>(jitteredWatchFallbackMs(watch_fallback_poll_ms)));
        }
        else
        {
            wake_event->wait();
            woken = true;
        }
    }
    state_cv.notify_all();
}

CatalogWaitResult CatalogLogTailer::waitForPosition(UInt64 target_position, std::optional<UInt64> timeout_ms) const
{
    std::unique_lock lock(state_mutex);

    auto classify = [&]() -> std::optional<CatalogWaitResult>
    {
        if (tailer_status == CatalogTailerStatus::Truncated)
            return CatalogWaitResult::Truncated;
        if (tailer_status == CatalogTailerStatus::LogLost)
            return CatalogWaitResult::LogLost;
        if (tailer_status == CatalogTailerStatus::Purging)
            return CatalogWaitResult::Purging;
        if (tailer_status == CatalogTailerStatus::FailedClosed)
            return CatalogWaitResult::FailedClosed;
        if (state.hasPosition() && *state.position() >= target_position)
            return CatalogWaitResult::Reached;
        if (stop_requested.load(std::memory_order_relaxed) || !started)
            return CatalogWaitResult::Stopped;
        return std::nullopt;
    };

    if (auto immediate = classify())
        return *immediate;

    if (!timeout_ms.has_value())
    {
        std::optional<CatalogWaitResult> result;
        state_cv.wait(lock, [&]()
        {
            result = classify();
            return result.has_value();
        });
        return *result;
    }

    std::optional<CatalogWaitResult> result;
    const bool done = state_cv.wait_for(lock, std::chrono::milliseconds(*timeout_ms), [&]()
    {
        result = classify();
        return result.has_value();
    });
    return done ? *result : CatalogWaitResult::Timeout;
}

bool CatalogLogTailer::waitForStatus(CatalogTailerStatus expected, std::optional<UInt64> timeout_ms) const
{
    std::unique_lock lock(state_mutex);
    auto pred = [&]() { return tailer_status == expected || stop_requested.load(std::memory_order_relaxed); };
    if (!timeout_ms.has_value())
    {
        state_cv.wait(lock, pred);
        return tailer_status == expected;
    }
    state_cv.wait_for(lock, std::chrono::milliseconds(*timeout_ms), pred);
    return tailer_status == expected;
}

bool CatalogLogTailer::waitForSessionReestablishments(UInt64 target_count, std::optional<UInt64> timeout_ms) const
{
    std::unique_lock lock(state_mutex);
    auto pred = [&]() { return session_reestablishments >= target_count || stop_requested.load(std::memory_order_relaxed); };
    if (!timeout_ms.has_value())
    {
        state_cv.wait(lock, pred);
        return session_reestablishments >= target_count;
    }
    state_cv.wait_for(lock, std::chrono::milliseconds(*timeout_ms), pred);
    return session_reestablishments >= target_count;
}

void CatalogLogTailer::registerCommitId(const UUID & commit_id)
{
    std::lock_guard lock(state_mutex);
    registered_commits.try_emplace(commit_id, std::nullopt);
}

void CatalogLogTailer::unregisterCommitId(const UUID & commit_id)
{
    std::lock_guard lock(state_mutex);
    registered_commits.erase(commit_id);
    overtaken_commits.erase(commit_id);
}

std::optional<UInt64> CatalogLogTailer::lookupRegisteredCommit(const UUID & commit_id, int unknown_outcome_error_code) const
{
    const auto commit = findRegisteredCommit(commit_id, unknown_outcome_error_code);
    return commit ? std::make_optional(commit->position) : std::nullopt;
}

std::optional<CatalogLogTailer::RegisteredCommit> CatalogLogTailer::findRegisteredCommit(
    const UUID & commit_id, int unknown_outcome_error_code) const
{
    std::lock_guard lock(state_mutex);
    auto it = registered_commits.find(commit_id);
    if (it == registered_commits.end())
        return std::nullopt;
    if (!it->second && overtaken_commits.contains(commit_id))
        throw Exception(unknown_outcome_error_code ? unknown_outcome_error_code : ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "The outcome of the commit {} on {} is unknown: this node loaded a snapshot of the catalog after it sent the commit, and "
            "the group of the commit may be among the log entries that the snapshot replaced; it may have applied",
            commit_id, paths.root);
    return it->second;
}

void CatalogLogTailer::recordRemovedParts(const UUID & commit_id)
{
    std::lock_guard lock(state_mutex);
    recorded_removals.try_emplace(commit_id);
}

VectorWithMemoryTracking<CatalogPartRecord> CatalogLogTailer::takeRemovedParts(const UUID & commit_id)
{
    std::lock_guard lock(state_mutex);
    auto node = recorded_removals.extract(commit_id);
    return node ? std::move(node.mapped()) : VectorWithMemoryTracking<CatalogPartRecord>{};
}

std::optional<CatalogCommitBasis> CatalogLogTailer::commitBasis() const
{
    std::lock_guard lock(state_mutex);
    if (!state.hasPosition())
        return std::nullopt;
    return state.commitBasis();
}

MapWithMemoryTracking<UUID, CatalogPartRecord> CatalogLogTailer::detachedParts() const
{
    std::lock_guard lock(state_mutex);
    return state.detachedParts();
}

size_t CatalogLogTailer::activePartsCount() const
{
    std::lock_guard lock(state_mutex);
    return state.activeParts().size();
}

std::pair<size_t, size_t> CatalogLogTailer::maxActivePartsCountAndSizeForPartition() const
{
    struct PartitionCounts
    {
        size_t count = 0;
        size_t bytes = 0;
    };

    MapWithMemoryTracking<String, PartitionCounts> by_partition;
    {
        std::lock_guard lock(state_mutex);
        for (const auto & [_, record] : state.activeParts())
        {
            /// As in `MergeTreeData`: patch parts do not delay inserts.
            if (record.kind != CatalogPartKind::Regular)
                continue;
            auto & entry = by_partition[record.partition_id];
            ++entry.count;
            entry.bytes += record.bytes;
        }
    }

    size_t max_parts_count = 0;
    size_t argmax_parts_size = 0;
    for (const auto & [_, entry] : by_partition)
    {
        if (entry.count > max_parts_count)
        {
            max_parts_count = entry.count;
            argmax_parts_size = entry.bytes;
        }
    }
    return {max_parts_count, argmax_parts_size};
}

MapWithMemoryTracking<UUID, CatalogRemovedPart> CatalogLogTailer::pendingRemovals() const
{
    std::lock_guard lock(state_mutex);
    return state.pendingRemovals();
}

void CatalogLogTailer::markPartsCollected(const VectorWithMemoryTracking<UUID> & part_uuids)
{
    std::lock_guard lock(state_mutex);
    for (const auto & uuid : part_uuids)
        state.markPartCollected(uuid);
}

CatalogState CatalogLogTailer::stateSnapshot() const
{
    std::lock_guard lock(state_mutex);
    return state;
}

std::pair<CatalogState, std::optional<CatalogLogEntryIdentity>> CatalogLogTailer::stateSnapshotAndLastAppliedEntry() const
{
    std::lock_guard lock(state_mutex);
    return {state, last_applied_entry};
}

std::optional<CatalogLogEntryIdentity> CatalogLogTailer::lastAppliedEntry() const
{
    std::lock_guard lock(state_mutex);
    return last_applied_entry;
}

std::optional<UInt64> CatalogLogTailer::appliedPosition() const
{
    std::lock_guard lock(state_mutex);
    return state.position();
}

UInt64 CatalogLogTailer::metadataVersion() const
{
    std::lock_guard lock(state_mutex);
    return state.metadataVersion();
}

CatalogLogTailer::Mutations CatalogLogTailer::mutations() const
{
    std::lock_guard lock(state_mutex);
    return {.pending = state.pendingMutations(), .finished = state.finishedMutations()};
}

CatalogMutationStatus CatalogLogTailer::waitForMutation(UInt64 version, UInt64 timeout_ms) const
{
    std::unique_lock lock(state_mutex);
    state_cv.wait_for(lock, std::chrono::milliseconds(timeout_ms), [&]
    {
        return state.mutationStatus(version) != CatalogMutationStatus::Pending || tailer_status != CatalogTailerStatus::Running
            || stop_requested.load(std::memory_order_relaxed);
    });
    return state.mutationStatus(version);
}

bool CatalogLogTailer::waitForEarlierMutations(UInt64 version, UInt64 timeout_ms) const
{
    std::unique_lock lock(state_mutex);
    const auto none_is_pending = [&]
    {
        const auto & pending = state.pendingMutations();
        return pending.empty() || pending.begin()->first >= version;
    };
    state_cv.wait_for(lock, std::chrono::milliseconds(timeout_ms), [&]
    {
        return none_is_pending() || tailer_status != CatalogTailerStatus::Running || stop_requested.load(std::memory_order_relaxed);
    });
    return none_is_pending();
}

VectorWithMemoryTracking<CatalogSkippedGroup> CatalogLogTailer::skippedGroups() const
{
    std::lock_guard lock(state_mutex);
    return state.skippedGroups();
}

UInt64 CatalogLogTailer::nextExpectedSequence() const
{
    std::lock_guard lock(state_mutex);
    return state.nextExpectedSequence();
}

CatalogTailerStatus CatalogLogTailer::status() const
{
    std::lock_guard lock(state_mutex);
    return tailer_status;
}

std::optional<CatalogSnapshotPointer> CatalogLogTailer::latestSnapshot() const
{
    std::lock_guard lock(state_mutex);
    return latest_snapshot;
}

std::optional<CatalogDroppedRecord> CatalogLogTailer::latestDropped() const
{
    std::lock_guard lock(state_mutex);
    return latest_dropped;
}

int CatalogLogTailer::fatalErrorCode() const
{
    std::lock_guard lock(state_mutex);
    return fatal_error_code;
}

String CatalogLogTailer::fatalErrorMessage() const
{
    std::lock_guard lock(state_mutex);
    return fatal_error_message;
}

UInt64 CatalogLogTailer::sessionReestablishments() const
{
    std::lock_guard lock(state_mutex);
    return session_reestablishments;
}

}
