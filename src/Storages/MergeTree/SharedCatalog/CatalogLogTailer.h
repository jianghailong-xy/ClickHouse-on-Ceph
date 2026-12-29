#pragma once

#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/WatchFallback.h>

#include <Common/DequeWithMemoryTracking.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/ThreadPool.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>

#include <atomic>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <optional>

namespace DB::SharedCatalog
{

/// Operational status of `CatalogLogTailer` (design sections 5.4, 5.8, 5.12; protocol sections 4.3, 10.6).
enum class CatalogTailerStatus : UInt8
{
    /// Actively tailing the log or ready to apply entries.
    Running = 0,
    /// Detected `nextExpectedSequence() < snapshot.truncated_below` (`applied + 1 < truncated_below`);
    /// serving must stop until a snapshot is loaded and `resetFromState` is called (protocol section 10.6).
    Truncated = 1,
    /// Detected `T/dropped` in state `purging`, or `T/snapshot` or `T/log` missing; the table is being purged
    /// and serving must stop (protocol sections 10.6, 11.4).
    Purging = 2,
    /// Stopped fail-closed due to an unsupported format version or corrupted catalog record (protocol section 4.3).
    FailedClosed = 3,
    /// The last applied log entry is absent or has another identity in Keeper: the applied state belongs to a lost
    /// history. Serving and operation source selection stop until the published snapshot is loaded (protocol section 10.6).
    LogLost = 4,
};

/// Outcome of waiting for the applier to reach a catalog log position.
enum class CatalogWaitResult : UInt8
{
    Reached = 0,
    Truncated = 1,
    Purging = 2,
    FailedClosed = 3,
    Stopped = 4,
    Timeout = 5,
    LogLost = 6,
};

/// One log entry of one Keeper history. After Keeper was restored from an older state the entry with the same sequence number is
/// another node: it has another `czxid` or was created at another time. It also stands for the entries before it.
struct CatalogLogEntryIdentity
{
    UInt64 position = 0;
    Int64 czxid = 0;
    Int64 ctime = 0;

    bool operator==(const CatalogLogEntryIdentity &) const = default;
};

/// Tails and applies a table's catalog log `T/log/entry-<seq>` into a `CatalogState` (work item `P1.4`;
/// design section 5.4; protocol specification, sections 3.6, 5.3, 10.6).
///
/// Protocol properties enforced:
///  - Waits for new commits with an `exists` watch on the exact next expected entry `T/log/entry-<next_seq>`,
///    never with a child watch (`getChildren`) on `T/log`.
///  - Reads forward and applies whole groups only (`header` and all `header.part_count` part nodes together).
///  - Reads several entries with one request (`readAhead`), more of them the further it is behind, and applies the complete groups
///    among them under one lock. It never uses an entry after a missing one.
///  - Watches `T/snapshot` and checks it on start, on every watch wake, after observing a missing entry, and
///    after every Keeper session re-establishment; transitions to `Truncated` when `applied + 1 < truncated_below`
///    (`0 < truncated_below` before entry 0 is applied).
///  - Includes the last applied entry in log reads and lost-watch fallback checks. If its `czxid` or `ctime` differs,
///    or if it is absent, transitions to `LogLost` before applying another entry: the whole applied state is from a
///    lost history and must be replaced from the published snapshot. An applied state without an entry identity is
///    also rejected on a session re-establishment.
///  - Watches `T/dropped` (`exists` watch while absent, data watch once present), re-reads it on every
///    `T/snapshot` watch event, and transitions to `Purging` when `T/dropped` is `Purging` or `T/snapshot` /
///    `T/log` is missing.
///  - Without an event the background thread sends nothing but one multi-read per `watch_fallback_poll_ms` (with jitter), which
///    compares the watched nodes with what the last step saw (`watchedNodesUnchanged`): a lost watch is noticed there.
///  - Tracks registered `commit_id`s so a committer resolving an unknown outcome (protocol section 3.6, step 4)
///    learns whether its header was applied after `syncAndApplyToTip`.
class CatalogLogTailer
{
public:
    using FaultInjectingZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;
    using RawZooKeeperGetter = std::function<zkutil::ZooKeeperPtr()>;
    using StatusCallback = std::function<void(CatalogTailerStatus)>;
    /// Called without locks after the applied state changed: groups were applied, or `resetFromState` replaced it.
    /// Must not throw and must not block (it runs on the tailing thread).
    using AppliedCallback = std::function<void()>;

    CatalogLogTailer(
        CatalogTablePaths paths_,
        FaultInjectingZooKeeperGetter get_zookeeper_,
        CatalogState initial_state = {},
        UInt64 retry_backoff_ms_ = 50,
        StatusCallback status_callback_ = {},
        UInt64 watch_fallback_poll_ms_ = DEFAULT_WATCH_FALLBACK_INTERVAL_MS,
        std::optional<CatalogLogEntryIdentity> initial_entry_ = {});

    CatalogLogTailer(
        CatalogTablePaths paths_,
        RawZooKeeperGetter get_zookeeper_,
        CatalogState initial_state = {},
        UInt64 retry_backoff_ms_ = 50,
        StatusCallback status_callback_ = {},
        UInt64 watch_fallback_poll_ms_ = DEFAULT_WATCH_FALLBACK_INTERVAL_MS,
        std::optional<CatalogLogEntryIdentity> initial_entry_ = {});

    ~CatalogLogTailer();

    CatalogLogTailer(const CatalogLogTailer &) = delete;
    CatalogLogTailer & operator=(const CatalogLogTailer &) = delete;

    /// Sets the callback of every change of the applied state (work item `P1.8`: the table rebuilds its working set
    /// of parts from the applied state). Must be called before `start`; whatever the callback uses must outlive `stop`.
    void setAppliedCallback(AppliedCallback callback);

    /// Starts the background tailing thread.
    void start();

    /// Stops and joins the background tailing thread. Safe to call multiple times.
    void stop() noexcept;

    /// Wakes the background tailer immediately (for example after a local commit).
    void notify();

    /// Performs one synchronous catch-up pass without arming background watches.
    CatalogTailerStatus pollOnce();

    /// Calls Keeper `sync` on `T/log` and applies all entries up to the tip, retrying transient Keeper hardware
    /// errors up to `max_retries` times by re-acquiring a session from `get_zookeeper`.
    CatalogTailerStatus syncAndApplyToTip(size_t max_retries = 10);

    /// Replaces the applied state after loading a snapshot at `new_state.position()` and resumes `Running`
    /// status so tailing continues from `new_state.nextExpectedSequence()`. `new_last_applied_entry` is the identity
    /// of the log entry at the snapshot position when it is available. If that skips log entries, the outcome of every
    /// registered commit that was not applied yet can no longer be learned from the log, unless its group follows.
    void resetFromState(CatalogState new_state, std::optional<CatalogLogEntryIdentity> new_last_applied_entry = {});

    /// Waits until `appliedPosition() >= target_position` or the tailer leaves `Running` / stops / times out.
    CatalogWaitResult waitForPosition(UInt64 target_position, std::optional<UInt64> timeout_ms = std::nullopt) const;

    /// Waits until `status() == expected` (returns `true`) or `timeout_ms` elapses (`false`).
    bool waitForStatus(CatalogTailerStatus expected, std::optional<UInt64> timeout_ms = std::nullopt) const;

    /// Waits until at least `target_count` session re-establishments have been completed by the tailer.
    bool waitForSessionReestablishments(UInt64 target_count, std::optional<UInt64> timeout_ms = std::nullopt) const;

    /// What the applier captured when a valid group with a registered `commit_id` was applied.
    struct RegisteredCommit
    {
        /// The applied group's end sequence number.
        UInt64 position = 0;
        /// The parts added by the group (`part_uuid` -> `min_block`), captured when the group was applied so that a
        /// committer resolving an unknown outcome still learns their block numbers if a later merge, drop or `DETACH`
        /// has already removed them from the active set.
        MapWithMemoryTracking<UUID, UInt64> added_parts;
    };

    /// Registers a `commit_id` before issuing a commit `multi` (protocol section 3.6, step 4).
    void registerCommitId(const UUID & commit_id);
    void unregisterCommitId(const UUID & commit_id);
    /// Returns the applied group end position if a valid group with `commit_id` was applied since registration. Throws
    /// if there was none, but `resetFromState` skipped log entries since the registration: the group may be one of them, and
    /// "not applied" would let the caller commit again (protocol section 3.6, step 5). The error code of that exception is
    /// `unknown_outcome_error_code`, or `UNKNOWN_STATUS_OF_TRANSACTION` if it is 0.
    std::optional<UInt64> lookupRegisteredCommit(const UUID & commit_id, int unknown_outcome_error_code = 0) const;
    /// Returns the end position and the parts added by the group; otherwise the same as `lookupRegisteredCommit`.
    std::optional<RegisteredCommit> findRegisteredCommit(const UUID & commit_id, int unknown_outcome_error_code = 0) const;

    /// Records the parts that the group of the commit `commit_id` removes (`CatalogState::activePartsRemovedBy`), for
    /// `system.part_log` of the node that commits (work item `P6.1`). Must be called before the commit is sent.
    void recordRemovedParts(const UUID & commit_id);
    /// Stops recording and returns the parts; none if the group was not applied since `recordRemovedParts`.
    VectorWithMemoryTracking<CatalogPartRecord> takeRemovedParts(const UUID & commit_id);

    CatalogState stateSnapshot() const;
    /// The applied state and the identity of its last log entry, copied under one lock so they cannot come from
    /// different histories when a restore is detected and a snapshot is reloaded concurrently.
    std::pair<CatalogState, std::optional<CatalogLogEntryIdentity>> stateSnapshotAndLastAppliedEntry() const;
    /// The pending and the remembered finished mutations, read together, without copying the parts (work item `P2.6`).
    struct Mutations
    {
        MapWithMemoryTracking<UInt64, CatalogPendingMutation> pending;
        MapWithMemoryTracking<UInt64, CatalogFinishedMutation> finished;
    };
    Mutations mutations() const;
    /// Waits until the mutation is no longer pending in the applied state, the tailer leaves `Running`, or the timeout.
    /// The mutation's group must be applied already.
    CatalogMutationStatus waitForMutation(UInt64 version, UInt64 timeout_ms) const;
    /// The same for the mutations before `version`. Returns whether none of them is pending.
    bool waitForEarlierMutations(UInt64 version, UInt64 timeout_ms) const;
    /// The log groups skipped by the defense-in-depth checks of protocol section 5.3 (`system.scmt_catalog`,
    /// work item `P1.22`), without copying the rest of the state.
    VectorWithMemoryTracking<CatalogSkippedGroup> skippedGroups() const;
    /// The parts removed from the catalog and not yet collected (protocol section 8.6), without copying the rest of
    /// the state. GC's own applier reads its candidates of step 1 from here (work item `P1.15`).
    MapWithMemoryTracking<UUID, CatalogRemovedPart> pendingRemovals() const;
    /// Drops parts from the pending-removal list once GC collected them and finished their blobsets (protocol
    /// section 8.10). Only GC's own applier does this; it is not part of the shared state (section 5.4).
    void markPartsCollected(const VectorWithMemoryTracking<UUID> & part_uuids);
    /// The versions and fences at the applied position (protocol section 3.2), without copying the parts. Empty
    /// before the `CREATE_TABLE` group is applied.
    std::optional<CatalogCommitBasis> commitBasis() const;
    /// The detached parts of the applied state (`system.detached_parts`, work item `P5.3`), without copying the active ones.
    MapWithMemoryTracking<UUID, CatalogPartRecord> detachedParts() const;
    /// Active parts statistics over the catalog index (`CatalogState::activeParts()`), without copying the state.
    size_t activePartsCount() const;
    std::pair<size_t, size_t> maxActivePartsCountAndSizeForPartition() const;
    std::optional<UInt64> appliedPosition() const;
    /// The entry at `appliedPosition`, or the identity supplied when its snapshot was loaded. Nullopt if this tailer
    /// has no log entry identity for the applied state.
    std::optional<CatalogLogEntryIdentity> lastAppliedEntry() const;
    /// The metadata version of the applied state, 0 before the first `ALTER_METADATA` group.
    UInt64 metadataVersion() const;
    UInt64 nextExpectedSequence() const;
    CatalogTailerStatus status() const;
    std::optional<CatalogSnapshotPointer> latestSnapshot() const;
    std::optional<CatalogDroppedRecord> latestDropped() const;
    int fatalErrorCode() const;
    String fatalErrorMessage() const;
    UInt64 sessionReestablishments() const;
    /// For how many seconds the applied state may have been behind the log: the time since the background thread learned of a
    /// change, lost its session or stopped applying, unless the state was at the tip after that. 0 at the tip, and for a table
    /// that is being purged. Sends nothing to Keeper (asynchronous metric `SharedCatalogMergeTreeMaxCatalogLagSeconds`, work item `P6.2`).
    double lagSeconds() const;

private:
    /// What tells one state of a node from another.
    struct NodeState
    {
        bool exists = false;
        Int64 czxid = 0;
        int32_t version = 0;

        bool operator==(const NodeState &) const = default;
    };

    /// What the last complete background step saw, after it set all its watches and found no entry `next_seq`.
    struct WatchedNodes
    {
        UInt64 next_seq = 0;
        NodeState snapshot;
        NodeState dropped;
    };

    /// A log entry that was read and not applied yet.
    struct ReadEntry
    {
        String data;
        Int64 czxid = 0;
        Int64 ctime = 0;
    };

    /// The first group of the entries that were read, whose last entries were not.
    struct IncompleteGroup
    {
        UInt64 part_count = 0;
        UInt64 missing_entries = 0;
    };

    CatalogTailerStatus stepImpl(bool arm_watches);
    /// Reads the log entries that follow `entries`, the first of which is `next_seq`, with one request. The request also
    /// checks the identity of the last applied entry when it is known. Adds the entries before the first missing one;
    /// returns whether one was missing, or nullopt if the identity/lifecycle checks stopped the tailer.
    std::optional<bool> readAhead(ZooKeeperWithFaultInjection & zk, UInt64 next_seq, UInt64 missing_entries, DequeWithMemoryTracking<ReadEntry> & entries);
    /// Applies the complete groups at the front of `entries`, removes them, and moves `next_seq` behind them. Returns the group that
    /// is left, if any.
    std::optional<IncompleteGroup> applyCompleteGroups(UInt64 & next_seq, DequeWithMemoryTracking<ReadEntry> & entries);
    /// Under `state_mutex`.
    void applyGroup(UInt64 header_seq, const CatalogLogHeader & header, const VectorWithMemoryTracking<CatalogPartRecord> & part_records);
    /// The background step without an event: a complete step only if a watched node changed, that is, a watch was lost.
    CatalogTailerStatus fallbackStep();
    bool watchedNodesUnchanged();
    /// After a hardware error: the next step takes a new session, or checks the session again.
    void forgetSession(const Coordination::Exception & e);
    ZooKeeperWithFaultInjectionPtr ensureSession();
    CatalogTailerStatus checkSnapshotAndLifecycle(ZooKeeperWithFaultInjection & zk, UInt64 next_seq, bool arm_watches);
    void transitionStatus(CatalogTailerStatus new_status, int error_code = 0, String error_message = {});
    /// The state may be behind the log from now on, unless it was already.
    void markBehind();
    void workerLoop();

    const CatalogTablePaths paths;
    const FaultInjectingZooKeeperGetter get_zookeeper;
    const UInt64 retry_backoff_ms;
    const UInt64 watch_fallback_poll_ms;
    const StatusCallback status_callback;
    AppliedCallback applied_callback;
    LoggerPtr log;
    Coordination::EventPtr wake_event;

    mutable std::mutex io_mutex;
    ZooKeeperWithFaultInjectionPtr active_zk;
    std::weak_ptr<zkutil::ZooKeeper> last_raw_keeper;
    bool has_established_session = false;
    bool need_session_recheck = true;
    /// How many entries the next request of `readAhead` reads.
    UInt64 read_ahead_entries;
    /// `T/snapshot` and `T/dropped` as the last `checkSnapshotAndLifecycle` read them.
    NodeState last_snapshot_node;
    NodeState last_dropped_node;
    /// Empty unless every watch of the background thread was set. Guarded by `io_mutex`, as everything above.
    std::optional<WatchedNodes> watched_nodes;

    mutable std::mutex state_mutex;
    mutable std::condition_variable state_cv;
    CatalogState state;
    std::optional<CatalogLogEntryIdentity> last_applied_entry;
    CatalogTailerStatus tailer_status = CatalogTailerStatus::Running;
    std::optional<CatalogSnapshotPointer> latest_snapshot;
    std::optional<CatalogDroppedRecord> latest_dropped;
    /// Value is `std::nullopt` while registered and not yet observed, or the applied group's end position and added parts.
    MapWithMemoryTracking<UUID, std::optional<RegisteredCommit>> registered_commits;
    /// Registered commits that were not observed before `resetFromState` skipped log entries.
    SetWithMemoryTracking<UUID> overtaken_commits;
    /// By `commit_id` (`recordRemovedParts`).
    MapWithMemoryTracking<UUID, VectorWithMemoryTracking<CatalogPartRecord>> recorded_removals;
    int fatal_error_code = 0;
    String fatal_error_message;
    UInt64 session_reestablishments = 0;

    /// When the state fell behind the log (`lagSeconds`), in nanoseconds of the monotonic clock; 0 at the tip.
    std::atomic<UInt64> behind_since_ns{0};

    std::atomic<bool> stop_requested{false};
    bool started = false;

    /// Declared last so every member above outlives `worker_thread` during destruction.
    ThreadFromGlobalPool worker_thread;
};

}
