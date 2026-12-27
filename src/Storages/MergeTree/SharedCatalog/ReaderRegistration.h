#pragma once

#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/CatalogWriteId.h>

#include <Common/MapWithMemoryTracking.h>
#include <Common/ThreadPool.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>

namespace DB::SharedCatalog
{

/// Reader registration and the GC horizon protocol (work item `P1.12`; design sections 5.8, 5.9; protocol
/// specification sections 10.3–10.5, 10.4.1 for the batching of `P0.7`).
///
/// Writes implemented here, by their identifiers in the protocol specification:
///  - `M-READER-REGISTER` (10.3): `ReaderRegistration::tryRegisterOnce`;
///  - `M-READER-UPDATE` (10.4, 10.4.1): `ReaderRegistry::flush` (batched, change-filtered, jittered interval) and
///    `ReaderRegistry::flushUrgent` (the immediate write of rule 4);
///  - `M-READER-UNREGISTER` (10.4): `ReaderRegistration::unregister`;
///  - `M-GC-PASS` (10.5): `GcTablePass::begin`;
///  - `M-HORIZON-ADVANCE` (10.5): `advanceGcHorizon`, the primitive the GC leader (`P1.15`) calls with its `GC-FENCE`.

/// The content of `T/gc_horizon` (protocol section 4.2): the position `H` below which GC may collect. Only GC writes a
/// new value; registrations and operation pins write the same value back to bump the Keeper data version.
struct CatalogGcHorizonRecord
{
    UInt64 position = 0;

    String serialize() const;
    static CatalogGcHorizonRecord parse(std::string_view data);

    bool operator==(const CatalogGcHorizonRecord &) const = default;
};

/// The positions a reader node publishes (protocol section 10.4). No field ever decreases for one reader node.
struct ReaderPositions
{
    /// The oldest catalog position used by a running query of the table on the node, or `applied` if none runs.
    UInt64 pinned = 0;
    /// The node's applied position of the table's catalog log (for log retention, design section 5.8).
    UInt64 applied = 0;
    /// The oldest bucket-map epoch used on the node (design section 7.3).
    UInt64 bucket_map_epoch = 0;

    bool operator==(const ReaderPositions &) const = default;
};

/// The content of the ephemeral `T/readers/<reader_id>` (protocol section 4.2).
struct CatalogReaderRecord
{
    String node;
    UInt64 incarnation = 0;
    ReaderPositions positions;

    String serialize() const;
    static CatalogReaderRecord parse(std::string_view data);

    bool operator==(const CatalogReaderRecord &) const = default;
};

/// A new reader ID: the node ID and a random suffix, unique per registration (protocol section 10.3), because the
/// reader node of a lost session can outlive the client's view of that session (K11).
String makeReaderId(const String & node_id);

/// The phase of one table's registration on one node.
enum class ReaderPhase : UInt8
{
    /// No reader node (not yet registered, or the last attempt failed and a new one is due).
    Unregistered = 0,
    /// Registered, but the applied position is below the pinned position: nothing is served (the serving gate).
    Gated = 1,
    /// Registered and the applied position reached the pinned position: queries may start.
    Serving = 2,
    /// The Keeper session of the registration was lost, the reader node vanished, the log was truncated past the
    /// applied position, or the applied log belongs to a lost Keeper history. New queries are refused, running ones are
    /// cancelled after `session_loss_query_grace`, and the node registers again (with a new reader ID) before serving again.
    Lost = 3,
    /// The table is being purged or the tailer failed closed: nothing is served and the node does not register again.
    Stopped = 4,
};

/// The result of one `M-READER-REGISTER` attempt.
enum class ReaderRegisterResult : UInt8
{
    Registered = 0,
    /// `ZBADVERSION` on `gc_horizon` or `snapshot`: GC advanced, truncated or published, or another reader registered
    /// or an operation pinned. Re-read and retry with random jitter.
    Conflict = 1,
    /// The outcome is unknown and the session is still alive, and reading after `sync` found no node: retry with the
    /// same reader ID (a late application of the lost `multi` and the retry exclude each other).
    RetrySameId = 2,
    /// The session is lost (or no session is available): retry in a new session with a new reader ID.
    SessionLost = 3,
    /// `T/snapshot`, `T/gc_horizon` or `T/readers` is missing, or the tailer is not running: the table is being
    /// purged or failed closed; never register again.
    Stopped = 4,
    /// A Keeper error before the `multi` was sent (nothing applied), session alive: retry with backoff.
    KeeperError = 5,
};

struct ReaderRegistrationSettings
{
    /// `session_loss_query_grace` (table setting of `P1.1`).
    UInt64 session_loss_query_grace_ms = 30'000;
    /// Jittered exponential backoff of registration retries after a conflict or a session loss. A retry waits a
    /// uniformly random time in `[0.5, 1.5)` times `min(max, initial * 2^k)`, `k` the number of consecutive failures.
    UInt64 register_backoff_initial_ms = 20;
    UInt64 register_backoff_max_ms = 5'000;
};

class ReaderRegistration;

/// The pin of one running query (design section 5.9: "the oldest catalog position used by any of its running
/// queries"). The query must read a catalog state at a position at least `position()`. While it lives, the node's
/// published `pinned` is at most `position()`, so GC does not collect a part the query can see. After a session loss
/// the pin is no longer protected; the registration cancels it when `session_loss_query_grace` expires.
class ReaderQueryPin
{
public:
    using CancelCallback = std::function<void()>;

    ~ReaderQueryPin();

    ReaderQueryPin(const ReaderQueryPin &) = delete;
    ReaderQueryPin & operator=(const ReaderQueryPin &) = delete;

    UInt64 position() const { return pin_position; }
    UInt64 generation() const { return pin_generation; }
    bool isCancelled() const { return cancelled.load(std::memory_order_acquire); }

    /// Called once, from a thread that runs registration upkeep, when the grace period after a session loss expires.
    /// If the pin is already cancelled, the callback is invoked at once.
    void setCancelCallback(CancelCallback callback);

private:
    friend class ReaderRegistration;

    ReaderQueryPin(std::weak_ptr<ReaderRegistration> owner_, UInt64 id_, UInt64 position_, UInt64 generation_);
    void cancel();

    const std::weak_ptr<ReaderRegistration> owner;
    const UInt64 pin_id;
    const UInt64 pin_position;
    const UInt64 pin_generation;
    std::atomic<bool> cancelled{false};
    std::mutex callback_mutex;
    CancelCallback cancel_callback;
};

using ReaderQueryPinPtr = std::shared_ptr<ReaderQueryPin>;

/// The registration of one node as a reader of one table: `M-READER-REGISTER`, the serving gate, query pins, the
/// positions for `M-READER-UPDATE`, session-loss handling, and `M-READER-UNREGISTER`.
///
/// The applied state lives in the table's `CatalogLogTailer` (`P1.4`). Wire the tailer's status callback to
/// `onTailerStatus`, so that truncation and purge detection (protocol section 10.6) reach the registration.
///
/// Thread safety: all methods may be called concurrently. Registration attempts are serialized. Lock order:
/// `attempt_mutex` before `mutex`, and `mutex` before the tailer's own mutexes; no callback is invoked while `mutex`
/// is held.
class ReaderRegistration : public std::enable_shared_from_this<ReaderRegistration>
{
public:
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;
    /// Loads the validated snapshot the pointer names and returns the state at `pointer.position` (`P1.17`).
    using SnapshotLoader = std::function<CatalogState(const CatalogSnapshotPointer & pointer)>;
    using BucketMapEpochGetter = std::function<UInt64()>;
    /// The highest position the node may publish as `applied` now, or nullopt for no limit (work item `P2.7`): the table
    /// limits it while the metadata of the applied state is not in use on the node yet, so that `alter_sync = 2` waits for
    /// that. A published position below the applied one is always safe (rule 1 of protocol section 10.4.1).
    using AppliedLimitGetter = std::function<std::optional<UInt64>()>;

    ReaderRegistration(
        CatalogTablePaths paths_,
        String node_id_,
        UInt64 incarnation_,
        ZooKeeperGetter get_zookeeper_,
        CatalogLogTailer & tailer_,
        SnapshotLoader snapshot_loader_,
        ReaderRegistrationSettings settings_ = {},
        BucketMapEpochGetter bucket_map_epoch_ = {},
        AppliedLimitGetter applied_limit_ = {});

    ~ReaderRegistration();

    ReaderRegistration(const ReaderRegistration &) = delete;
    ReaderRegistration & operator=(const ReaderRegistration &) = delete;

    /// One `M-READER-REGISTER` attempt (protocol section 10.3), including the snapshot reload when the node's own
    /// state is truncated (`A + 1 < truncated_below`), belongs to a lost log, or is absent. Does nothing and returns
    /// `Registered` if a registration is already in place.
    ReaderRegisterResult tryRegisterOnce();

    /// Retries `tryRegisterOnce` with jittered backoff until registered. Returns `false` if the table stopped, or
    /// `max_attempts` attempts failed, or `stop` was called.
    bool registerWithRetries(size_t max_attempts = 0);

    /// The serving gate (design section 5.8): promotes `Gated` to `Serving` once the applied position is at least the
    /// pinned position, and returns whether the table is served now. Detects an expired session itself.
    bool checkServingGate();

    /// Waits until the table is served (registered and through the serving gate), or the timeout expires.
    bool waitUntilServing(UInt64 timeout_ms);

    /// Pins the current applied position for a query (under `mutex`, so that a concurrent `pendingUpdate` either sees
    /// the pin or computes its positions before the pin was taken; rule 3 of protocol section 10.4.1). Throws the
    /// retryable `SCMT_TABLE_NOT_SERVED` when the table is not served: before registration, during the serving gate,
    /// after a session loss until the node registered again, or when the table stopped.
    ReaderQueryPinPtr acquireQueryPin();

    /// Whether `pin` still keeps garbage collection from its position: the registration it was taken under is in place, and its
    /// reader node exists in Keeper after `sync`. `CHECK TABLE` asks before it reports a missing blob (work item `P5.8`): without
    /// the reader node, the blob may have been collected. Throws if Keeper does not answer.
    bool isPinProtected(const ReaderQueryPin & pin);

    /// Upkeep, called by the node's `ReaderRegistry` thread: detects a lost session, cancels the pins of lost
    /// registrations whose grace expired, and registers again when an attempt is due. Never blocks on a backoff.
    /// Returns the time until the next due action, or nullopt if nothing is scheduled.
    std::optional<std::chrono::milliseconds> runUpkeep();

    /// The part of the upkeep that must not wait for Keeper, which may be unreachable after the session is lost: detects that
    /// the session of the registration expired, and cancels the pins of lost registrations whose grace expired. Only reads
    /// memory. Returns the time until the next grace expires, or nullopt if none runs.
    std::optional<std::chrono::milliseconds> runLocalUpkeep();

    /// Detects the loss of the registration's session or of its reader node, without writing anything. Asks for the current
    /// session of the server, which waits for a new connection if there is none.
    void checkSession();

    /// Reaction to the tailer's status (protocol section 10.6): `Truncated` and `LogLost` stop serving and lead to a
    /// snapshot reload and a new registration; `Purging` and `FailedClosed` stop the table.
    void onTailerStatus(CatalogTailerStatus status);

    /// Reaction to a vanished reader node (`ZNONODE` from `M-READER-UPDATE`, or the node's watch).
    void onReaderNodeVanished(const String & reader_id);

    /// `M-READER-UNREGISTER`: stops serving, cancels running pins at once and removes the reader node. No final update
    /// is written (rule 5 of protocol section 10.4.1). The registration never registers again.
    void unregister();

    /// The positions `M-READER-UPDATE` would write now, and the reader node they go to, or nullopt if they equal
    /// the last written value or the registration is not in place (rules 2 and 3 of protocol section 10.4.1).
    struct PendingUpdate
    {
        String reader_id;
        String path;
        UInt64 generation = 0;
        CatalogReaderRecord record;
        zkutil::ZooKeeperPtr keeper;
    };
    std::optional<PendingUpdate> pendingUpdate();
    /// Records that `update` was written; ignored if the registration changed since `pendingUpdate`.
    void markWritten(const PendingUpdate & update);

    ReaderPhase phase() const;
    String readerId() const;
    UInt64 generation() const;
    /// The pinned and applied positions written at registration (`max(A, H)` and `A`).
    std::optional<ReaderPositions> registeredPositions() const;
    std::optional<ReaderPositions> lastWrittenPositions() const;
    const CatalogTablePaths & tablePaths() const { return paths; }
    size_t runningPins() const;

    struct Stats
    {
        UInt64 attempts = 0;
        UInt64 registrations = 0;
        UInt64 conflicts = 0;
        UInt64 session_losses = 0;
        UInt64 snapshot_reloads = 0;
        UInt64 adopted_after_unknown_outcome = 0;
        UInt64 cancelled_pins = 0;
    };
    Stats stats() const;

    /// Called by the `ReaderRegistry` the registration is added to; wakes its thread on events.
    void setWakeCallback(std::function<void()> wake);

private:
    friend class ReaderQueryPin;

    struct LostGeneration
    {
        UInt64 generation = 0;
        std::chrono::steady_clock::time_point cancel_at;
    };

    /// `position`, which the caller read from the tailer before, or the limit of `applied_limit` if that is lower.
    UInt64 publishableApplied(UInt64 position) const;

    void releasePin(UInt64 pin_id);
    /// Moves the registration to `Lost` (requires `mutex`); returns whether it changed.
    bool markLostLocked(const char * reason);
    /// Marks the registration lost if its session has expired. Never waits for Keeper.
    void checkRegisteredSession();
    void cancelExpiredPins();
    void wake();
    std::chrono::milliseconds nextBackoffLocked();
    /// Selects the pins of lost generations whose grace expired; they are cancelled after `mutex` is released.
    VectorWithMemoryTracking<std::weak_ptr<ReaderQueryPin>> collectExpiredPinsLocked(std::chrono::steady_clock::time_point now);
    static void cancelPins(const VectorWithMemoryTracking<std::weak_ptr<ReaderQueryPin>> & to_cancel);
    void armReaderNodeWatch(const zkutil::ZooKeeperPtr & keeper, const String & reader_id);
    bool isSameKeeperLocked(const zkutil::ZooKeeperPtr & current) const;
    /// Installs a registration whose `multi` applied (requires `attempt_mutex`).
    void installRegistration(const zkutil::ZooKeeperPtr & keeper, const String & id, const ReaderPositions & positions);
    /// Reads `T/readers/<id>` after `sync`; returns its positions if it exists and belongs to this node.
    std::optional<ReaderPositions> readOwnReaderNode(ZooKeeperWithFaultInjection & zk, const String & id);

    const CatalogTablePaths paths;
    const String node_id;
    const UInt64 incarnation;
    const ZooKeeperGetter get_zookeeper;
    CatalogLogTailer & tailer;
    const SnapshotLoader snapshot_loader;
    const ReaderRegistrationSettings settings;
    const BucketMapEpochGetter bucket_map_epoch;
    const AppliedLimitGetter applied_limit;
    LoggerPtr log;

    std::mutex attempt_mutex;

    mutable std::mutex mutex;
    std::condition_variable serving_cv;
    ReaderPhase current_phase = ReaderPhase::Unregistered;
    bool unregistered = false;
    /// The reader ID of the current registration, or of the pending attempt whose outcome is unknown.
    String reader_id;
    /// Set when the outcome of the last attempt's `multi` is unknown while its session `pending_keeper` is alive: the
    /// next attempt in that session retries with the same reader ID; the positions are adopted only from the node.
    bool retry_same_id = false;
    std::weak_ptr<zkutil::ZooKeeper> pending_keeper;
    /// A reader node of this registration that must be removed before registering again (the log was truncated past
    /// the applied position while the node still existed, protocol section 10.6).
    String stale_reader_id;
    std::weak_ptr<zkutil::ZooKeeper> stale_reader_keeper;
    /// Incremented by every registration; query pins and pending updates carry it.
    UInt64 current_generation = 0;
    /// Whether the `exists` watch on the reader node is armed (it fires on our own updates too and is re-armed by upkeep).
    bool watch_armed = false;
    std::optional<ReaderPositions> registered_positions;
    std::optional<ReaderPositions> last_written;
    /// The raw Keeper session the reader node belongs to.
    std::weak_ptr<zkutil::ZooKeeper> registered_keeper;
    UInt64 consecutive_failures = 0;
    std::chrono::steady_clock::time_point next_attempt_at{};

    UInt64 next_pin_id = 1;
    /// The running pins. Their position and generation are kept here, so that no `weak_ptr` is locked under `mutex`:
    /// the last owner of a pin could then be this function, and the pin's destructor takes `mutex` (`releasePin`).
    struct PinEntry
    {
        UInt64 position = 0;
        UInt64 generation = 0;
        bool cancel_requested = false;
        std::weak_ptr<ReaderQueryPin> pin;
    };
    MapWithMemoryTracking<UInt64, PinEntry> pins;
    VectorWithMemoryTracking<LostGeneration> lost_generations;

    std::function<void()> wake_callback;
    Stats counters;
};

using ReaderRegistrationPtr = std::shared_ptr<ReaderRegistration>;

struct ReaderRegistrySettings
{
    /// `reader_position_update_interval` of protocol section 10.4.1 (default 60 s).
    UInt64 position_update_interval_ms = 60'000;
    /// The interval is jittered by this fraction per tick (±20%), so that nodes do not tick together.
    double position_update_jitter = 0.2;
    /// At most this many `set`s per `multi` (protocol section 10.4.1, rule 2).
    size_t max_ops_per_multi = 100;
    /// How often upkeep runs without an event (session checks; registration retries are scheduled precisely).
    UInt64 upkeep_interval_ms = 1'000;
};

/// The per-node half of reader registration: one thread per node writes the `M-READER-UPDATE`s of all its tables in
/// batched `multi`s on a jittered interval, only for tables whose positions changed (protocol section 10.4.1, the
/// decision of `P0.7`), and runs the upkeep of every registration (re-registration with jitter). A second thread runs the
/// local upkeep (lost sessions and their grace): the first one waits while Keeper is unreachable, and just then the queries
/// of the node lose the protection from GC.
class ReaderRegistry
{
public:
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;

    explicit ReaderRegistry(ZooKeeperGetter get_zookeeper_, ReaderRegistrySettings settings_ = {});
    ~ReaderRegistry();

    ReaderRegistry(const ReaderRegistry &) = delete;
    ReaderRegistry & operator=(const ReaderRegistry &) = delete;

    void add(const ReaderRegistrationPtr & registration);
    /// Removes the registration and waits until the threads no longer use it (a round of upkeep and flush in progress
    /// finishes first), so that the caller may destroy what the registration refers to, such as the table's applier.
    void remove(const ReaderRegistrationPtr & registration);

    void start();
    void stop() noexcept;
    void wake();

    struct FlushStats
    {
        size_t sets = 0;
        size_t multis = 0;
        size_t vanished = 0;
        size_t failed_multis = 0;
    };

    /// One flusher tick (rules 2 and 3 of protocol section 10.4.1).
    FlushStats flush();

    /// The immediate write of rule 4 (an `ALTER_METADATA` applied, a new bucket-map epoch): one `set`, outside the tick.
    /// Returns whether it was written.
    bool flushUrgent(ReaderRegistration & registration);

    /// Upkeep of every registration; returns the time until the earliest due action.
    std::optional<std::chrono::milliseconds> runUpkeep();

    /// The next tick delay: the interval times a uniformly random factor in `[1 - jitter, 1 + jitter]`.
    std::chrono::milliseconds nextTickDelay() const;

private:
    VectorWithMemoryTracking<ReaderRegistrationPtr> snapshotRegistrations() const;
    void workerLoop();
    void localUpkeepLoop();

    /// Shared with the wake callbacks of the registrations, which hold it weakly, so that a registration that outlives
    /// the registry never touches it.
    struct WakeState
    {
        std::mutex mutex;
        std::condition_variable cv;
        bool woken = false;
        bool stop_requested = false;

        void wake();
    };

    const ZooKeeperGetter get_zookeeper;
    const ReaderRegistrySettings settings;
    LoggerPtr log;
    const std::shared_ptr<WakeState> wake_state;

    /// Serializes `flush` and `flushUrgent`: two concurrent writers could apply an older value after a newer one, and a
    /// reader node's values must never decrease (protocol section 10.4).
    std::mutex write_mutex;

    /// Held by the worker for one round of upkeep and flush; `remove` takes it to wait for the round.
    std::mutex round_mutex;
    /// The same for one round of the local upkeep.
    std::mutex local_round_mutex;

    mutable std::mutex mutex;
    VectorWithMemoryTracking<ReaderRegistrationPtr> registrations;

    /// Declared last so that every member above outlives the threads.
    ThreadFromGlobalPool worker_thread;
    ThreadFromGlobalPool local_upkeep_thread;
};

/// `T/readers/*` with their data, read after `sync` (protocol sections 10.2, 10.5). A record that does not parse fails
/// closed (an exception); a reader that vanished between the listing and the read is left out.
MapWithMemoryTracking<String, CatalogReaderRecord> listReaders(ZooKeeperWithFaultInjection & zk, const CatalogTablePaths & paths);

/// The pass of a GC round over one table (protocol sections 3.4 and 8.5): the version of `T/readers`, whose data only GC writes.
/// Every `multi` of the pass that acts on what the round read of the table before checks this version, and `M-GC-PASS`,
/// `M-HORIZON-ADVANCE` and `M-TRUNCATE` raise it. So once Keeper is restored to a point before one of them, what the round
/// remembers of the table can no longer be used. The version of `T/gc_horizon` would not do: registrations and operation pins
/// raise it as well, and in the restored Keeper they bring it back to the one that the round knows.
class GcTablePass
{
public:
    /// `fence_ops_`: the caller's `GC-FENCE`. `version_`: the version of `T/readers`, read before anything else of the table.
    GcTablePass(const CatalogTablePaths & paths_, Coordination::Requests fence_ops_, int32_t version_);
    /// Reads the version.
    GcTablePass(ZooKeeperWithFaultInjection & zk, const CatalogTablePaths & paths_, Coordination::Requests fence_ops_);

    /// `GC-FENCE`, then `PASS-CHECK`: `check T/readers`.
    Coordination::Requests check() const;
    /// `GC-FENCE`, then `PASS-MOVE`: `set T/readers`. After a success `moved` must be called.
    Coordination::Requests move() const;
    void moved() { ++version; }
    /// The number of operations of `check` and `move`.
    size_t size() const { return fence_ops.size() + 1; }

    /// `M-GC-PASS`: `move`, and `check` of the node `path` at `guard_version`, before the readers and operations are listed. It
    /// is a write, so what is read next on this session is at least as new, without a `sync`. Returns false if the node
    /// has another version. A restore of Keeper to a point after this write leaves the version of the node at or above
    /// `guard_version`, so no later write in the restored Keeper brings it back to it.
    bool begin(ZooKeeperWithFaultInjection & zk, const String & path, int32_t guard_version);

    /// After an unknown outcome of a `multi` with `move` (protocol section 3.7): whether it applied. Throws `ABORTED` if the
    /// version is neither the one before nor the one after it.
    bool resolveMove(ZooKeeperWithFaultInjection & zk);

    /// Throws `ABORTED`: the version was moved by something else than this pass.
    [[noreturn]] void throwLost(CatalogWriteId write_id) const;

    /// Whether, after a `begin` of this pass, the log was found to be the one that GC applied (`advanceGcHorizon`).
    bool isLogConfirmed() const { return log_confirmed; }
    void confirmLog() { log_confirmed = true; }

private:
    const String readers_path;
    const Coordination::Requests fence_ops;
    int32_t version;
    bool log_confirmed = false;
};

/// The outcome of one `M-HORIZON-ADVANCE` round.
struct HorizonAdvanceResult
{
    enum class Status : UInt8
    {
        /// `gc_horizon` was set to `new_horizon`; GC may collect below it.
        Advanced = 0,
        /// `M == H`: nothing to write.
        Unchanged = 1,
        /// `ZBADVERSION` on `gc_horizon`: a registration or an operation pin in between; recompute.
        Conflict = 2,
        /// The response was lost and the session too: GC must not collect below `new_horizon` until a later round
        /// confirms it.
        Unknown = 3,
        /// The last log entry that GC applied is not in Keeper, or another entry is in its place: Keeper was restored from
        /// an older state. What GC applied must not be used.
        LogLost = 4,
    };

    Status status = Status::Unchanged;
    UInt64 old_horizon = 0;
    UInt64 new_horizon = 0;
};

/// Applies the log of the table at least up to the given position and returns GC's applied position.
using GcApplyAtLeast = std::function<UInt64(UInt64 position)>;
/// The log entry at the position that `GcApplyAtLeast` returned, or nullopt if GC applied none.
using GcLastAppliedEntry = std::function<std::optional<CatalogLogEntryIdentity>()>;
/// Returns the pinned position of a pinning operation `ops/<op_id>` that is not abandoned, or nullopt for an
/// abandoned one (protocol section 9.1; the record format comes with `P1.20`).
using OpPinParser = std::function<std::optional<UInt64>(const String & op_id, const String & data)>;

/// `M = min({pinned of every reader} ∪ {pinned of every pinning operation that is not abandoned} ∪ {GC's applied})`.
UInt64 computeGcHorizon(
    const MapWithMemoryTracking<String, CatalogReaderRecord> & readers,
    const VectorWithMemoryTracking<UInt64> & op_pins,
    UInt64 gc_applied);

/// `M-HORIZON-ADVANCE` (protocol section 10.5): read `gc_horizon` (`H`, version `u`), apply the log at least to `H`,
/// `M-GC-PASS`, list readers and operations, and read the last log entry that GC applied; compute `M`; `M < H` throws
/// `LOGICAL_ERROR` (GC stops); if `M > H`, one `multi` of `PASS-MOVE` and `set gc_horizon` with expected version `u` to `M`.
/// Operations without `op_pin_parser` fail closed (`NOT_IMPLEMENTED`), because their pins cannot be evaluated.
/// Only after a call that confirmed the log (`GcTablePass::isLogConfirmed`) may GC act on what it applied.
HorizonAdvanceResult advanceGcHorizon(
    ZooKeeperWithFaultInjection & zk,
    const CatalogTablePaths & paths,
    GcTablePass & pass,
    const GcApplyAtLeast & apply_at_least,
    const GcLastAppliedEntry & last_applied_entry,
    const OpPinParser & op_pin_parser);

/// The outcome of one `M-TRUNCATE` attempt.
struct LogTruncationResult
{
    enum class Status : UInt8
    {
        /// `truncated_below` was raised; the entries below it may be deleted.
        Truncated = 0,
        /// Nothing to truncate, nothing written.
        Unchanged = 1,
        /// `ZBADVERSION` on `T/snapshot`: a registration, an operation pin or a publication in between; recompute.
        Conflict = 2,
        /// The outcome is not known: nothing is deleted before a later round reads the pointer.
        Unknown = 3,
    };

    Status status = Status::Unchanged;
    /// `truncated_below` as the pointer is known to have it.
    UInt64 truncated_below = 0;
    /// The position of the latest snapshot, up to which the log may be truncated.
    UInt64 snapshot_position = 0;
};

/// Returns a position at most `bound` that the truncation may reach: what GC needs of the log for itself.
using TruncationLimiter = std::function<UInt64(UInt64 bound)>;

/// `M-TRUNCATE` (protocol section 10.2): reads `T/snapshot` (`S`, `T`, version `w`), `M-GC-PASS`, lists readers and operations;
/// `T' = min(S, applied of every reader, pinned of every operation that is not abandoned)`, lowered by `limit`; if `T' > T`,
/// one `multi` of `PASS-MOVE` and `set T/snapshot v<w> {S, truncated_below: T'}`.
LogTruncationResult truncateCatalogLog(
    ZooKeeperWithFaultInjection & zk,
    const CatalogTablePaths & paths,
    GcTablePass & pass,
    const TruncationLimiter & limit,
    const OpPinParser & op_pin_parser,
    LoggerPtr log);

}
