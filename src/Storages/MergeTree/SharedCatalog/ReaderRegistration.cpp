#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>
#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/thread_local_rng.h>

#include <fmt/format.h>

#include <algorithm>
#include <limits>
#include <random>

namespace DB
{
namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CORRUPTED_DATA;
    extern const int FILE_DOESNT_EXIST;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int NO_ZOOKEEPER;
    extern const int SCMT_TABLE_NOT_SERVED;
    extern const int UNKNOWN_FORMAT_VERSION;
}

namespace FailPoints
{
    extern const char scmt_node_start_before_snapshot_read[];
    extern const char scmt_reader_node_vanished[];
    extern const char scmt_gc_after_listing_readers[];
    extern const char scmt_gc_before_truncate[];
    extern const char scmt_m_truncate_late[];
    extern const char scmt_gc_before_horizon_advance[];
}
}

namespace DB::SharedCatalog
{

namespace
{

constexpr UInt8 FORMAT_VERSION_U8 = static_cast<UInt8>(CATALOG_FORMAT_VERSION);

void putVarUint(String & out, UInt64 value)
{
    while (value >= 0x80)
    {
        out.push_back(static_cast<char>((value & 0x7F) | 0x80));
        value >>= 7;
    }
    out.push_back(static_cast<char>(value));
}

void putString(String & out, std::string_view value)
{
    putVarUint(out, value.size());
    out.append(value);
}

/// The reader of the encodings of protocol Appendix A: every failure is `CORRUPTED_DATA` (fail closed).
class WireReader
{
public:
    WireReader(std::string_view data_, const char * what_) : data(data_), what(what_)
    {
    }

    UInt8 u8()
    {
        return static_cast<UInt8>(take(1)[0]);
    }

    UInt64 varUint()
    {
        UInt64 value = 0;
        unsigned shift = 0;
        for (;;)
        {
            const UInt8 byte = u8();
            if (shift >= 64 || (byte & 0x7F) > (shift < 63 ? std::numeric_limits<UInt64>::max() >> shift : 1))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog {}: varint overflows UInt64", what);
            value |= static_cast<UInt64>(byte & 0x7F) << shift;
            if (!(byte & 0x80))
                return value;
            shift += 7;
        }
    }

    String string()
    {
        return String(take(varUint()));
    }

    void checkFormatVersion()
    {
        const UInt8 version = u8();
        if (version != FORMAT_VERSION_U8)
            throw Exception(
                ErrorCodes::UNKNOWN_FORMAT_VERSION,
                "Catalog {} has format version {}, this server supports {} (the table cannot be served, fail closed)",
                what, static_cast<Int32>(version), static_cast<Int32>(FORMAT_VERSION_U8));
    }

    void checkEnd() const
    {
        if (position != data.size())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog {}: trailing bytes", what);
    }

private:
    std::string_view take(UInt64 length)
    {
        if (length > data.size() - position)
            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "Catalog {} is truncated or corrupted: need {} bytes at offset {}, have {}",
                what, length, position, data.size() - position);
        std::string_view slice = data.substr(position, length);
        position += length;
        return slice;
    }

    std::string_view data;
    const char * what;
    size_t position = 0;
};

bool isLive(ReaderPhase phase)
{
    return phase == ReaderPhase::Gated || phase == ReaderPhase::Serving;
}

double uniformFactor(double low, double high)
{
    std::uniform_real_distribution<double> distribution(low, high);
    return distribution(thread_local_rng);
}

[[noreturn]] void throwInjected(Coordination::Error code, const char * failpoint)
{
    throw zkutil::KeeperException::fromMessage(code, fmt::format("Injected by failpoint `{}`", failpoint));
}

}

String CatalogGcHorizonRecord::serialize() const
{
    String out;
    out.push_back(static_cast<char>(FORMAT_VERSION_U8));
    putVarUint(out, position);
    return out;
}

CatalogGcHorizonRecord CatalogGcHorizonRecord::parse(std::string_view data)
{
    WireReader reader(data, "gc_horizon");
    reader.checkFormatVersion();
    CatalogGcHorizonRecord result;
    result.position = reader.varUint();
    reader.checkEnd();
    return result;
}

String CatalogReaderRecord::serialize() const
{
    String out;
    out.push_back(static_cast<char>(FORMAT_VERSION_U8));
    putString(out, node);
    putVarUint(out, incarnation);
    putVarUint(out, positions.pinned);
    putVarUint(out, positions.applied);
    putVarUint(out, positions.bucket_map_epoch);
    return out;
}

CatalogReaderRecord CatalogReaderRecord::parse(std::string_view data)
{
    WireReader reader(data, "reader node");
    reader.checkFormatVersion();
    CatalogReaderRecord result;
    result.node = reader.string();
    result.incarnation = reader.varUint();
    result.positions.pinned = reader.varUint();
    result.positions.applied = reader.varUint();
    result.positions.bucket_map_epoch = reader.varUint();
    reader.checkEnd();
    return result;
}

String makeReaderId(const String & node_id)
{
    return fmt::format("{}-{:016x}", node_id, static_cast<UInt64>(thread_local_rng()));
}

/// ReaderQueryPin

ReaderQueryPin::ReaderQueryPin(std::weak_ptr<ReaderRegistration> owner_, UInt64 id_, UInt64 position_, UInt64 generation_)
    : owner(std::move(owner_)), pin_id(id_), pin_position(position_), pin_generation(generation_)
{
}

ReaderQueryPin::~ReaderQueryPin()
{
    if (auto registration = owner.lock())
        registration->releasePin(pin_id);
}

void ReaderQueryPin::setCancelCallback(CancelCallback callback)
{
    {
        std::lock_guard lock(callback_mutex);
        if (!isCancelled())
        {
            cancel_callback = std::move(callback);
            return;
        }
    }
    if (callback)
        callback();
}

void ReaderQueryPin::cancel()
{
    if (cancelled.exchange(true, std::memory_order_acq_rel))
        return;
    CancelCallback callback;
    {
        std::lock_guard lock(callback_mutex);
        callback = std::move(cancel_callback);
    }
    if (callback)
        callback();
}

/// ReaderRegistration

ReaderRegistration::ReaderRegistration(
    CatalogTablePaths paths_,
    String node_id_,
    UInt64 incarnation_,
    ZooKeeperGetter get_zookeeper_,
    CatalogLogTailer & tailer_,
    SnapshotLoader snapshot_loader_,
    ReaderRegistrationSettings settings_,
    BucketMapEpochGetter bucket_map_epoch_,
    AppliedLimitGetter applied_limit_)
    : paths(std::move(paths_))
    , node_id(std::move(node_id_))
    , incarnation(incarnation_)
    , get_zookeeper(std::move(get_zookeeper_))
    , tailer(tailer_)
    , snapshot_loader(std::move(snapshot_loader_))
    , settings(settings_)
    , bucket_map_epoch(std::move(bucket_map_epoch_))
    , applied_limit(std::move(applied_limit_))
    , log(getLogger("ReaderRegistration"))
{
}

ReaderRegistration::~ReaderRegistration() = default;

UInt64 ReaderRegistration::publishableApplied(UInt64 position) const
{
    const auto limit = applied_limit ? applied_limit() : std::nullopt;
    return limit ? std::min(position, *limit) : position;
}

void ReaderRegistration::setWakeCallback(std::function<void()> wake)
{
    std::lock_guard lock(mutex);
    wake_callback = std::move(wake);
}

void ReaderRegistration::wake()
{
    std::function<void()> callback;
    {
        std::lock_guard lock(mutex);
        callback = wake_callback;
    }
    if (callback)
        callback();
}

bool ReaderRegistration::isSameKeeperLocked(const zkutil::ZooKeeperPtr & current) const
{
    auto registered = registered_keeper.lock();
    return registered && current && registered.get() == current.get();
}

std::chrono::milliseconds ReaderRegistration::nextBackoffLocked()
{
    const UInt64 exponent = std::min<UInt64>(consecutive_failures, 20);
    const UInt64 base = std::min<UInt64>(settings.register_backoff_max_ms, settings.register_backoff_initial_ms << exponent);
    return std::chrono::milliseconds(static_cast<Int64>(static_cast<double>(base) * uniformFactor(0.5, 1.5)));
}

bool ReaderRegistration::markLostLocked(const char * reason)
{
    if (!isLive(current_phase))
        return false;
    current_phase = ReaderPhase::Lost;
    lost_generations.push_back(
        {current_generation, std::chrono::steady_clock::now() + std::chrono::milliseconds(settings.session_loss_query_grace_ms)});
    LOG_WARNING(log, "Reader `{}` of `{}` is lost ({}): no new queries; running ones are cancelled after {} ms; registering again",
        reader_id, paths.root, reason, settings.session_loss_query_grace_ms);
    registered_keeper.reset();
    registered_positions.reset();
    last_written.reset();
    reader_id.clear();
    retry_same_id = false;
    watch_armed = false;
    consecutive_failures = 0;
    next_attempt_at = std::chrono::steady_clock::now();
    ++counters.session_losses;
    serving_cv.notify_all();
    return true;
}

std::optional<ReaderPositions> ReaderRegistration::readOwnReaderNode(ZooKeeperWithFaultInjection & zk, const String & id)
{
    zk.sync(paths.readers());
    String data;
    if (!zk.tryGet(paths.reader(id), data))
        return std::nullopt;
    auto record = CatalogReaderRecord::parse(data);
    if (record.node != node_id || record.incarnation != incarnation)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Reader node `{}` belongs to node `{}` incarnation {}, not to `{}` incarnation {} (reader IDs are random per registration)",
            paths.reader(id), record.node, record.incarnation, node_id, incarnation);
    return record.positions;
}

void ReaderRegistration::installRegistration(const zkutil::ZooKeeperPtr & keeper, const String & id, const ReaderPositions & positions)
{
    {
        std::lock_guard lock(mutex);
        reader_id = id;
        registered_keeper = keeper;
        retry_same_id = false;
        pending_keeper.reset();
        ++current_generation;
        registered_positions = positions;
        last_written = positions;
        consecutive_failures = 0;
        ++counters.registrations;
        watch_armed = false;
        if (current_phase != ReaderPhase::Stopped)
            current_phase = ReaderPhase::Gated;
        LOG_INFO(log, "Registered reader `{}` of `{}`: pinned {}, applied {}; serving once the applied position reaches {}",
            id, paths.root, positions.pinned, positions.applied, positions.pinned);
    }
    armReaderNodeWatch(keeper, id);
    checkServingGate();
}

void ReaderRegistration::armReaderNodeWatch(const zkutil::ZooKeeperPtr & keeper, const String & id)
{
    {
        std::lock_guard lock(mutex);
        if (watch_armed || id != reader_id || !isLive(current_phase))
            return;
        watch_armed = true;
    }

    std::weak_ptr<ReaderRegistration> weak_self = weak_from_this();
    auto callback = std::make_shared<Coordination::WatchCallback>(
        [weak_self, id](const Coordination::WatchResponse & response)
        {
            auto self = weak_self.lock();
            if (!self)
                return;
            if (response.type == Coordination::DELETED)
            {
                self->onReaderNodeVanished(id);
                return;
            }
            {
                std::lock_guard lock(self->mutex);
                if (self->reader_id == id)
                    self->watch_armed = false;
            }
            /// `CHANGED` (our own update) needs a new watch; `SESSION` means the session may be gone. Upkeep handles
            /// both, never this callback, which runs on the Keeper client thread.
            self->wake();
        });

    bool exists = false;
    try
    {
        exists = keeper->existsWatch(paths.reader(id), nullptr, callback);
    }
    catch (const zkutil::KeeperException & e)
    {
        std::lock_guard lock(mutex);
        if (reader_id == id)
            watch_armed = false;
        LOG_INFO(log, "Cannot watch reader node `{}`: {}", paths.reader(id), e.message());
        return;
    }
    if (!exists)
        onReaderNodeVanished(id);
}

ReaderRegisterResult ReaderRegistration::tryRegisterOnce()
{
    std::lock_guard attempt_lock(attempt_mutex);

    {
        std::lock_guard lock(mutex);
        if (unregistered || current_phase == ReaderPhase::Stopped)
            return ReaderRegisterResult::Stopped;
        if (isLive(current_phase))
            return ReaderRegisterResult::Registered;
        ++counters.attempts;
    }

    auto stop_table = [&](const String & reason)
    {
        std::lock_guard lock(mutex);
        if (current_phase != ReaderPhase::Stopped)
            LOG_WARNING(log, "Table `{}` is not served any more: {}", paths.root, reason);
        current_phase = ReaderPhase::Stopped;
        lost_generations.push_back({current_generation, std::chrono::steady_clock::now()});
        serving_cv.notify_all();
        return ReaderRegisterResult::Stopped;
    };

    const auto tailer_status = tailer.status();
    if (tailer_status == CatalogTailerStatus::Purging || tailer_status == CatalogTailerStatus::FailedClosed)
        return stop_table("the catalog log tailer is purging or failed closed");

    auto zk = get_zookeeper ? get_zookeeper() : nullptr;
    if (!zk || zk->expired())
    {
        std::lock_guard lock(mutex);
        retry_same_id = false;
        return ReaderRegisterResult::SessionLost;
    }
    const zkutil::ZooKeeperPtr keeper = zk->getKeeper();

    String id;
    String stale_id;
    {
        std::lock_guard lock(mutex);
        auto pending = pending_keeper.lock();
        if (!retry_same_id || reader_id.empty() || !pending || pending.get() != keeper.get())
        {
            reader_id = makeReaderId(node_id);
            retry_same_id = false;
        }
        id = reader_id;
        auto stale_keeper = stale_reader_keeper.lock();
        if (!stale_reader_id.empty() && stale_keeper && stale_keeper.get() == keeper.get())
            stale_id = stale_reader_id;
        stale_reader_id.clear();
        stale_reader_keeper.reset();
    }

    /// Adversary "starting node older than `gc_horizon`" (fault-injection test plan, section 7): GC advances the horizon
    /// and truncates the log while the node is between its decision to register and its reads.
    FailPointInjection::pauseFailPoint(FailPoints::scmt_node_start_before_snapshot_read);

    bool loading_snapshot = false;
    std::optional<CatalogLogEntryIdentity> loaded_entry;
    try
    {
        /// A registration of a node that was truncated while its reader node existed (protocol section 10.6) removes
        /// the old node first; otherwise it would hold the horizon back for the lifetime of the session.
        if (!stale_id.empty())
            zk->tryRemove(paths.reader(stale_id));

        zk->sync(paths.root);

        Coordination::Stat snapshot_stat;
        Coordination::Stat horizon_stat;
        String snapshot_data;
        String horizon_data;
        if (!zk->tryGet(paths.snapshot(), snapshot_data, &snapshot_stat) || !zk->tryGet(paths.gcHorizon(), horizon_data, &horizon_stat))
            return stop_table("`snapshot` or `gc_horizon` is missing (the table is being purged)");

        const auto pointer = CatalogSnapshotPointer::parse(snapshot_data);
        const auto horizon = CatalogGcHorizonRecord::parse(horizon_data);

        /// `A` is the node's own applied position only if the entry identity read with it still exists in Keeper with
        /// the same `czxid` and `ctime`. Otherwise the node loads snapshot `S` and `A = S` (protocol section 10.3).
        UInt64 applied_position = 0;
        const auto [own_state, own_entry] = tailer.stateSnapshotAndLastAppliedEntry();
        const auto own_applied = own_state.position();
        bool use_own_state = tailer_status != CatalogTailerStatus::LogLost && own_applied && own_entry
            && *own_applied + 1 >= pointer.truncated_below;
        if (use_own_state)
        {
            Coordination::Stat entry_stat;
            const bool entry_exists = zk->exists(paths.logEntry(own_entry->position), &entry_stat);
            use_own_state = entry_exists && own_entry->czxid == entry_stat.czxid && own_entry->ctime == entry_stat.ctime;
            /// An entry below `truncated_below` may be legally absent. Loading the current snapshot is safe and does
            /// not trust a state whose history can no longer be verified.
        }
        if (use_own_state)
        {
            applied_position = *own_applied;
        }
        else
        {
            CatalogState loaded;
            if (pointer.root.empty())
            {
                /// `state(0)` is the `CREATE_TABLE` group: loading it means applying that entry, which is never truncated
                /// before a real snapshot exists (I-T1).
                if (pointer.position != 0 || pointer.truncated_below != 0)
                    throw Exception(ErrorCodes::CORRUPTED_DATA,
                        "Catalog snapshot pointer of `{}` has position {} and truncated_below {} without a snapshot root",
                        paths.root, pointer.position, pointer.truncated_below);
            }
            else
            {
                if (!snapshot_loader)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Reader registration of `{}` needs snapshot {} at position {}, but no snapshot loader is configured",
                        paths.root, pointer.root, pointer.position);
                try
                {
                    /// Read the identity before loading the object. If Keeper is restored while the object is loaded,
                    /// the next tailer pass compares the entry and snapshot of the same lost history and rejects both.
                    Coordination::Stat entry_stat;
                    if (zk->exists(paths.logEntry(pointer.position), &entry_stat))
                        loaded_entry = CatalogLogEntryIdentity{
                            .position = pointer.position, .czxid = entry_stat.czxid, .ctime = entry_stat.ctime};
                    loading_snapshot = true;
                    loaded = snapshot_loader(pointer);
                    loading_snapshot = false;
                }
                catch (const Exception & e)
                {
                    if (e.code() != ErrorCodes::FILE_DOESNT_EXIST)
                        throw;
                    /// GC published `snapshot_retention` snapshots while the node loaded this one: load the latest one.
                    zk->sync(paths.snapshot());
                    String current_data;
                    if (!zk->tryGet(paths.snapshot(), current_data))
                        return stop_table("`snapshot` is missing (the table is being purged)");
                    if (CatalogSnapshotPointer::parse(current_data).root == pointer.root)
                        throw;
                    LOG_INFO(log, "The snapshot `{}` of `{}` was deleted while it was loaded: loading the latest one", pointer.root, paths.root);
                    std::lock_guard lock(mutex);
                    ++counters.conflicts;
                    ++consecutive_failures;
                    return ReaderRegisterResult::Conflict;
                }
                if (loaded.position() != std::optional<UInt64>(pointer.position))
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Snapshot {} of `{}` loaded at position {}, expected {}",
                        pointer.root, paths.root, loaded.position() ? std::to_string(*loaded.position()) : String("none"), pointer.position);
                std::lock_guard lock(mutex);
                ++counters.snapshot_reloads;
            }
            tailer.resetFromState(std::move(loaded), std::move(loaded_entry));
            applied_position = pointer.position;
        }

        ReaderPositions positions;
        /// Never below the truncated part of the log, which the node does not need whatever metadata it uses: `T/snapshot`
        /// is checked against `truncated_below` by this `multi` (I-T1).
        positions.applied = std::max(publishableApplied(applied_position), pointer.truncated_below > 0 ? pointer.truncated_below - 1 : 0);
        positions.pinned = std::max(applied_position, horizon.position);
        positions.bucket_map_epoch = bucket_map_epoch ? bucket_map_epoch() : 0;

        CatalogReaderRecord record;
        record.node = node_id;
        record.incarnation = incarnation;
        record.positions = positions;

        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeCreateRequest(paths.reader(id), record.serialize(), zkutil::CreateMode::Ephemeral));
        ops.emplace_back(zkutil::makeSetRequest(paths.gcHorizon(), horizon_data, horizon_stat.version));
        ops.emplace_back(zkutil::makeSetRequest(paths.snapshot(), snapshot_data, snapshot_stat.version));

        Coordination::Responses responses;
        Coordination::Error code = Coordination::Error::ZOK;
        try
        {
            code = catalogTryMulti(CatalogWriteId::MReaderRegister, *zk, ops, responses);
        }
        catch (const zkutil::KeeperException & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;

            /// Unknown outcome (protocol section 10.3). Session lost: a node created by the lost `multi` belongs to the
            /// lost session and disappears with it; register in the new session with a new ID.
            auto current = get_zookeeper ? get_zookeeper() : nullptr;
            if (zk->expired() || !current || current->expired() || current->getKeeper().get() != keeper.get())
            {
                LOG_INFO(log, "Registration of reader `{}` of `{}` has an unknown outcome and the session is lost: {}",
                    id, paths.root, e.message());
                std::lock_guard lock(mutex);
                retry_same_id = false;
                ++consecutive_failures;
                return ReaderRegisterResult::SessionLost;
            }

            /// Session alive: `sync` and read the node. If it exists the registration applied; otherwise retry with
            /// the same ID.
            {
                std::lock_guard lock(mutex);
                retry_same_id = true;
                pending_keeper = keeper;
            }
            auto adopted = readOwnReaderNode(*zk, id);
            if (!adopted)
                return ReaderRegisterResult::RetrySameId;
            {
                std::lock_guard lock(mutex);
                ++counters.adopted_after_unknown_outcome;
            }
            installRegistration(keeper, id, *adopted);
            return ReaderRegisterResult::Registered;
        }

        if (code == Coordination::Error::ZOK)
        {
            installRegistration(keeper, id, positions);
            return ReaderRegisterResult::Registered;
        }

        const size_t failed = zkutil::getFailedOpIndex(code, responses);
        const auto failed_code = responses[failed]->error;
        if (failed == 0 && failed_code == Coordination::Error::ZNODEEXISTS)
        {
            /// The `multi` of an earlier attempt with the same ID applied late; it pinned with the horizon it read and
            /// serialized with GC through its own versioned `set`s. Adopt its values.
            auto adopted = readOwnReaderNode(*zk, id);
            if (!adopted)
                return ReaderRegisterResult::RetrySameId;
            {
                std::lock_guard lock(mutex);
                ++counters.adopted_after_unknown_outcome;
            }
            installRegistration(keeper, id, *adopted);
            return ReaderRegisterResult::Registered;
        }
        if (failed_code == Coordination::Error::ZNONODE)
            return stop_table("`readers`, `gc_horizon` or `snapshot` is missing (the table is being purged)");
        if ((failed == 1 || failed == 2) && failed_code == Coordination::Error::ZBADVERSION)
        {
            std::lock_guard lock(mutex);
            /// The `multi` did not apply, so the ID can be reused; a new one is cleaner for diagnostics.
            retry_same_id = false;
            ++counters.conflicts;
            ++consecutive_failures;
            return ReaderRegisterResult::Conflict;
        }
        throw zkutil::KeeperException::fromPath(failed_code, ops[failed]->getPath());
    }
    catch (const zkutil::KeeperException & e)
    {
        if (!Coordination::isHardwareError(e.code))
            throw;
        /// A Keeper error outside the `multi` (its reads, or the reads that resolve an unknown outcome). Nothing of
        /// this attempt is known to be applied beyond what `retry_same_id` records.
        LOG_INFO(log, "Registration of a reader of `{}` failed: {}", paths.root, e.message());
        std::lock_guard lock(mutex);
        ++consecutive_failures;
        if (zk->expired())
        {
            retry_same_id = false;
            return ReaderRegisterResult::SessionLost;
        }
        return ReaderRegisterResult::KeeperError;
    }
    catch (const Exception & e)
    {
        if (loading_snapshot)
        {
            /// Not a record of the catalog, whose bytes in Keeper are final: the object may be readable later, or GC may publish
            /// another snapshot. The node does not serve without a registration, and the next attempt loads the latest one.
            std::lock_guard lock(mutex);
            ++consecutive_failures;
        }
        else if (e.code() == ErrorCodes::UNKNOWN_FORMAT_VERSION || e.code() == ErrorCodes::CORRUPTED_DATA)
            stop_table(fmt::format("unreadable catalog record: {}", e.message()));
        throw;
    }
}

bool ReaderRegistration::registerWithRetries(size_t max_attempts)
{
    for (size_t attempt = 0; max_attempts == 0 || attempt < max_attempts; ++attempt)
    {
        ReaderRegisterResult result = ReaderRegisterResult::SessionLost;
        try
        {
            result = tryRegisterOnce();
        }
        catch (const zkutil::KeeperException & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            LOG_INFO(log, "Registration of a reader of `{}` failed: {}", paths.root, e.message());
        }

        if (result == ReaderRegisterResult::Registered)
            return true;
        if (result == ReaderRegisterResult::Stopped)
            return false;
        if (result == ReaderRegisterResult::RetrySameId)
            continue;

        std::unique_lock lock(mutex);
        const auto delay = nextBackoffLocked();
        serving_cv.wait_for(lock, delay, [this] { return unregistered; });
        if (unregistered)
            return false;
    }
    return false;
}

bool ReaderRegistration::checkServingGate()
{
    checkRegisteredSession();
    /// The tailer may have failed after `tryRegisterOnce` read its status but before `installRegistration` set `Gated`.
    /// Forward a terminal or reload status here so that this registration cannot remain `Gated` without another callback.
    const auto current_tailer_status = tailer.status();
    if (current_tailer_status != CatalogTailerStatus::Running)
        onTailerStatus(current_tailer_status);
    std::lock_guard lock(mutex);
    if (current_phase == ReaderPhase::Gated && registered_positions)
    {
        const auto applied = tailer.appliedPosition();
        if (tailer.status() == CatalogTailerStatus::Running && applied && *applied >= registered_positions->pinned)
        {
            current_phase = ReaderPhase::Serving;
            LOG_INFO(log, "Reader `{}` of `{}` passed the serving gate at applied position {} (pinned {})",
                reader_id, paths.root, *applied, registered_positions->pinned);
            serving_cv.notify_all();
        }
    }
    return current_phase == ReaderPhase::Serving && tailer.status() == CatalogTailerStatus::Running;
}

bool ReaderRegistration::waitUntilServing(UInt64 timeout_ms)
{
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (true)
    {
        if (checkServingGate())
            return true;

        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline)
            return false;
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now);

        std::optional<UInt64> gate_position;
        {
            std::lock_guard lock(mutex);
            if (current_phase == ReaderPhase::Stopped)
                return false;
            if (current_phase == ReaderPhase::Gated && registered_positions)
                gate_position = registered_positions->pinned;
        }

        if (gate_position)
        {
            /// The tailer signals every applied group; a phase change in between is seen on the next iteration.
            tailer.waitForPosition(*gate_position, std::min<UInt64>(remaining.count(), 100));
            continue;
        }

        std::unique_lock lock(mutex);
        serving_cv.wait_for(lock, std::min(remaining, std::chrono::milliseconds(100)),
            [this] { return isLive(current_phase) || current_phase == ReaderPhase::Stopped; });
    }
}

ReaderQueryPinPtr ReaderRegistration::acquireQueryPin()
{
    checkServingGate();

    std::lock_guard lock(mutex);
    const auto status = tailer.status();
    if (current_phase != ReaderPhase::Serving || status != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::SCMT_TABLE_NOT_SERVED,
            "Table `{}` is not served on this node now (reader phase {}, tailer status {}); retry the query",
            paths.root, static_cast<int>(current_phase), static_cast<int>(status));

    const auto applied = tailer.appliedPosition();
    if (!applied || !registered_positions || *applied < registered_positions->pinned)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Reader `{}` of `{}` is serving below its pinned position", reader_id, paths.root);

    const UInt64 id = next_pin_id++;
    ReaderQueryPinPtr pin(new ReaderQueryPin(weak_from_this(), id, *applied, current_generation));
    pins.emplace(id, PinEntry{.position = *applied, .generation = current_generation, .cancel_requested = false, .pin = pin});
    return pin;
}

bool ReaderRegistration::isPinProtected(const ReaderQueryPin & pin)
{
    String id;
    {
        std::lock_guard lock(mutex);
        if (!isLive(current_phase) || pin.generation() != current_generation)
            return false;
        id = reader_id;
    }
    auto zk = get_zookeeper ? get_zookeeper() : nullptr;
    if (!zk)
        throw Exception(ErrorCodes::NO_ZOOKEEPER, "No Keeper connection to check the reader `{}` of `{}`", id, paths.root);
    return readOwnReaderNode(*zk, id).has_value();
}

void ReaderRegistration::releasePin(UInt64 pin_id)
{
    std::lock_guard lock(mutex);
    pins.erase(pin_id);
}

size_t ReaderRegistration::runningPins() const
{
    std::lock_guard lock(mutex);
    return pins.size();
}

VectorWithMemoryTracking<std::weak_ptr<ReaderQueryPin>>
ReaderRegistration::collectExpiredPinsLocked(std::chrono::steady_clock::time_point now)
{
    VectorWithMemoryTracking<std::weak_ptr<ReaderQueryPin>> result;
    UInt64 cancel_up_to = 0;
    bool any = false;
    std::erase_if(lost_generations, [&](const LostGeneration & lost)
    {
        if (lost.cancel_at > now)
            return false;
        cancel_up_to = std::max(cancel_up_to, lost.generation);
        any = true;
        return true;
    });
    if (!any)
        return result;
    for (auto & [id, entry] : pins)
    {
        if (entry.generation <= cancel_up_to && !entry.cancel_requested)
        {
            entry.cancel_requested = true;
            result.push_back(entry.pin);
        }
    }
    counters.cancelled_pins += result.size();
    return result;
}

void ReaderRegistration::cancelPins(const VectorWithMemoryTracking<std::weak_ptr<ReaderQueryPin>> & to_cancel)
{
    for (const auto & weak_pin : to_cancel)
        if (auto pin = weak_pin.lock())
            pin->cancel();
}

void ReaderRegistration::cancelExpiredPins()
{
    VectorWithMemoryTracking<std::weak_ptr<ReaderQueryPin>> to_cancel;
    {
        std::lock_guard lock(mutex);
        to_cancel = collectExpiredPinsLocked(std::chrono::steady_clock::now());
    }
    if (to_cancel.empty())
        return;
    LOG_WARNING(log, "Cancelling {} queries of `{}`: their reader registration was lost more than {} ms ago",
        to_cancel.size(), paths.root, settings.session_loss_query_grace_ms);
    cancelPins(to_cancel);
}

void ReaderRegistration::checkRegisteredSession()
{
    bool changed = false;
    {
        std::lock_guard lock(mutex);
        if (!isLive(current_phase))
            return;
        auto registered = registered_keeper.lock();
        if (!registered || registered->expired())
            changed = markLostLocked("the Keeper session expired");
    }
    if (changed)
        wake();
}

std::optional<std::chrono::milliseconds> ReaderRegistration::runLocalUpkeep()
{
    checkRegisteredSession();
    cancelExpiredPins();

    std::lock_guard lock(mutex);
    std::optional<std::chrono::steady_clock::time_point> next;
    for (const auto & lost : lost_generations)
        next = next ? std::min(*next, lost.cancel_at) : lost.cancel_at;
    if (!next)
        return std::nullopt;
    return std::max(std::chrono::milliseconds(0),
        std::chrono::ceil<std::chrono::milliseconds>(*next - std::chrono::steady_clock::now()));
}

void ReaderRegistration::checkSession()
{
    /// First without `get_zookeeper`, which waits for a new connection.
    checkRegisteredSession();

    auto current = get_zookeeper ? get_zookeeper() : nullptr;
    const zkutil::ZooKeeperPtr current_keeper = current && !current->expired() ? current->getKeeper() : nullptr;

    bool changed = false;
    {
        std::lock_guard lock(mutex);
        if (!isLive(current_phase))
            return;
        auto registered = registered_keeper.lock();
        if (!registered || registered->expired())
            changed = markLostLocked("the Keeper session expired");
        else if (!isSameKeeperLocked(current_keeper))
            changed = markLostLocked("the node uses a new Keeper session");
    }
    if (changed)
        wake();
}

void ReaderRegistration::onReaderNodeVanished(const String & id)
{
    bool changed = false;
    {
        std::lock_guard lock(mutex);
        if (id == reader_id)
            changed = markLostLocked("the reader node vanished");
    }
    if (changed)
        wake();
}

void ReaderRegistration::onTailerStatus(CatalogTailerStatus status)
{
    bool changed = false;
    {
        std::lock_guard lock(mutex);
        if (status == CatalogTailerStatus::Truncated || status == CatalogTailerStatus::LogLost)
        {
            /// By I-T1 truncation happens only to a node whose reader node disappeared; a lost log can be found while
            /// it still exists. In both cases the old node is removed before the new registration, which reloads the snapshot.
            const String old_id = reader_id;
            auto old_keeper = registered_keeper;
            changed = markLostLocked(status == CatalogTailerStatus::LogLost
                ? "the last applied log entry belongs to a lost Keeper history"
                : "the log was truncated past the applied position");
            if (changed)
            {
                stale_reader_id = old_id;
                stale_reader_keeper = old_keeper;
            }
        }
        else if (status == CatalogTailerStatus::Purging || status == CatalogTailerStatus::FailedClosed)
        {
            if (current_phase != ReaderPhase::Stopped)
            {
                LOG_WARNING(log, "Table `{}` is not served any more: the tailer is {}", paths.root,
                    status == CatalogTailerStatus::Purging ? "purging" : "failed closed");
                current_phase = ReaderPhase::Stopped;
                lost_generations.push_back({current_generation, std::chrono::steady_clock::now()});
                serving_cv.notify_all();
                changed = true;
            }
        }
        else
        {
            changed = current_phase == ReaderPhase::Gated;
        }
    }
    if (changed)
        wake();
}

std::optional<std::chrono::milliseconds> ReaderRegistration::runUpkeep()
{
    checkSession();
    cancelExpiredPins();

    const auto now = std::chrono::steady_clock::now();
    bool attempt_due = false;
    bool rearm = false;
    zkutil::ZooKeeperPtr keeper;
    String id;
    {
        std::lock_guard lock(mutex);
        attempt_due = !unregistered
            && (current_phase == ReaderPhase::Unregistered || current_phase == ReaderPhase::Lost)
            && now >= next_attempt_at;
        if (isLive(current_phase) && !watch_armed)
        {
            keeper = registered_keeper.lock();
            id = reader_id;
            rearm = keeper != nullptr;
        }
    }

    if (rearm)
        armReaderNodeWatch(keeper, id);

    if (attempt_due)
    {
        ReaderRegisterResult result = ReaderRegisterResult::SessionLost;
        try
        {
            result = tryRegisterOnce();
        }
        catch (const Exception & e)
        {
            LOG_WARNING(log, "Registration of a reader of `{}` failed: {}", paths.root, e.message());
        }

        std::lock_guard lock(mutex);
        if (result == ReaderRegisterResult::RetrySameId)
            next_attempt_at = std::chrono::steady_clock::now();
        else if (result != ReaderRegisterResult::Registered && result != ReaderRegisterResult::Stopped)
            next_attempt_at = std::chrono::steady_clock::now() + nextBackoffLocked();
    }

    checkServingGate();

    std::lock_guard lock(mutex);
    std::optional<std::chrono::steady_clock::time_point> next;
    if (!unregistered && (current_phase == ReaderPhase::Unregistered || current_phase == ReaderPhase::Lost))
        next = next_attempt_at;
    for (const auto & lost : lost_generations)
        next = next ? std::min(*next, lost.cancel_at) : lost.cancel_at;
    if (!next)
        return std::nullopt;
    const auto after = std::chrono::steady_clock::now();
    return *next <= after ? std::chrono::milliseconds(0) : std::chrono::duration_cast<std::chrono::milliseconds>(*next - after);
}

void ReaderRegistration::unregister()
{
    std::lock_guard attempt_lock(attempt_mutex);

    VectorWithMemoryTracking<std::weak_ptr<ReaderQueryPin>> to_cancel;
    String id;
    zkutil::ZooKeeperPtr keeper;
    {
        std::lock_guard lock(mutex);
        if (unregistered)
            return;
        unregistered = true;
        id = reader_id;
        keeper = registered_keeper.lock();
        current_phase = ReaderPhase::Stopped;
        reader_id.clear();
        registered_keeper.reset();
        registered_positions.reset();
        last_written.reset();
        lost_generations.clear();
        for (auto & [pin_id, entry] : pins)
        {
            entry.cancel_requested = true;
            to_cancel.push_back(entry.pin);
        }
        serving_cv.notify_all();
    }

    cancelPins(to_cancel);

    /// `M-READER-UNREGISTER` (protocol section 10.4). The node of a lost session disappears with it.
    if (keeper && !keeper->expired() && !id.empty())
    {
        try
        {
            ZooKeeperWithFaultInjection wrapper(keeper);
            catalogTryRemove(CatalogWriteId::MReaderUnregister, wrapper, paths.reader(id));
        }
        catch (const zkutil::KeeperException & e)
        {
            LOG_INFO(log, "Cannot remove reader node `{}`, it disappears with the session: {}", paths.reader(id), e.message());
        }
    }
}

std::optional<ReaderRegistration::PendingUpdate> ReaderRegistration::pendingUpdate()
{
    std::lock_guard lock(mutex);
    if (!isLive(current_phase) || !last_written || !registered_positions)
        return std::nullopt;
    auto keeper = registered_keeper.lock();
    if (!keeper)
        return std::nullopt;

    const auto actual_applied = tailer.appliedPosition();
    ReaderPositions positions;
    positions.applied = std::max(last_written->applied, publishableApplied(actual_applied.value_or(0)));

    if (current_phase == ReaderPhase::Gated)
    {
        /// Before the serving gate no query runs, and the pin stays at `max(A, H)`; it is never lowered to the
        /// applied position.
        positions.pinned = last_written->pinned;
    }
    else
    {
        /// Rule 3: the minimum pin of the running queries of this registration, or `applied` if none runs. A query
        /// that starts after this point pins at least this `applied` (pins are taken under the same mutex).
        std::optional<UInt64> minimum;
        for (const auto & [id, entry] : pins)
        {
            if (entry.generation == current_generation)
                minimum = minimum ? std::min(*minimum, entry.position) : entry.position;
        }
        positions.pinned = minimum ? *minimum : actual_applied.value_or(last_written->applied);
        if (positions.pinned < last_written->pinned)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Reader `{}` of `{}` would lower its pinned position from {} to {} (forbidden, design section 5.9)",
                reader_id, paths.root, last_written->pinned, positions.pinned);
    }

    positions.bucket_map_epoch = last_written->bucket_map_epoch;
    if (bucket_map_epoch)
    {
        const UInt64 epoch = bucket_map_epoch();
        if (epoch < last_written->bucket_map_epoch)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Reader `{}` of `{}` would lower its bucket-map epoch from {} to {}",
                reader_id, paths.root, last_written->bucket_map_epoch, epoch);
        positions.bucket_map_epoch = epoch;
    }

    if (positions == *last_written)
        return std::nullopt;

    PendingUpdate update;
    update.reader_id = reader_id;
    update.path = paths.reader(reader_id);
    update.generation = current_generation;
    update.record.node = node_id;
    update.record.incarnation = incarnation;
    update.record.positions = positions;
    update.keeper = std::move(keeper);
    return update;
}

void ReaderRegistration::markWritten(const PendingUpdate & update)
{
    std::lock_guard lock(mutex);
    if (update.generation != current_generation || update.reader_id != reader_id || !isLive(current_phase) || !last_written)
        return;
    const auto & written = update.record.positions;
    if (written.pinned < last_written->pinned || written.applied < last_written->applied
        || written.bucket_map_epoch < last_written->bucket_map_epoch)
        return;
    last_written = written;
}

ReaderPhase ReaderRegistration::phase() const
{
    std::lock_guard lock(mutex);
    return current_phase;
}

String ReaderRegistration::readerId() const
{
    std::lock_guard lock(mutex);
    return reader_id;
}

UInt64 ReaderRegistration::generation() const
{
    std::lock_guard lock(mutex);
    return current_generation;
}

std::optional<ReaderPositions> ReaderRegistration::registeredPositions() const
{
    std::lock_guard lock(mutex);
    return registered_positions;
}

std::optional<ReaderPositions> ReaderRegistration::lastWrittenPositions() const
{
    std::lock_guard lock(mutex);
    return last_written;
}

ReaderRegistration::Stats ReaderRegistration::stats() const
{
    std::lock_guard lock(mutex);
    return counters;
}

/// ReaderRegistry

ReaderRegistry::ReaderRegistry(ZooKeeperGetter get_zookeeper_, ReaderRegistrySettings settings_)
    : get_zookeeper(std::move(get_zookeeper_))
    , settings(settings_)
    , log(getLogger("ReaderRegistry"))
    , wake_state(std::make_shared<WakeState>())
{
}

ReaderRegistry::~ReaderRegistry()
{
    stop();
    std::lock_guard lock(mutex);
    for (const auto & registration : registrations)
        registration->setWakeCallback({});
}

void ReaderRegistry::add(const ReaderRegistrationPtr & registration)
{
    std::weak_ptr<WakeState> weak_state = wake_state;
    registration->setWakeCallback([weak_state]
    {
        if (auto state = weak_state.lock())
            state->wake();
    });
    {
        std::lock_guard lock(mutex);
        registrations.push_back(registration);
    }
    wake();
}

void ReaderRegistry::remove(const ReaderRegistrationPtr & registration)
{
    registration->setWakeCallback({});
    {
        std::lock_guard lock(mutex);
        std::erase(registrations, registration);
    }
    /// Wait for the round of the worker that may still use the registration: the registration refers to the table's
    /// applier, which the table destroys after `remove` returns.
    std::lock_guard round_lock(round_mutex);
    std::lock_guard local_round_lock(local_round_mutex);
}

void ReaderRegistry::WakeState::wake()
{
    {
        std::lock_guard lock(mutex);
        woken = true;
    }
    cv.notify_all();
}

void ReaderRegistry::wake()
{
    wake_state->wake();
}

VectorWithMemoryTracking<ReaderRegistrationPtr> ReaderRegistry::snapshotRegistrations() const
{
    std::lock_guard lock(mutex);
    return registrations;
}

std::chrono::milliseconds ReaderRegistry::nextTickDelay() const
{
    const double factor = uniformFactor(1.0 - settings.position_update_jitter, 1.0 + settings.position_update_jitter);
    return std::chrono::milliseconds(static_cast<Int64>(static_cast<double>(settings.position_update_interval_ms) * factor));
}

ReaderRegistry::FlushStats ReaderRegistry::flush()
{
    std::lock_guard write_lock(write_mutex);
    FlushStats stats;

    auto zk = get_zookeeper ? get_zookeeper() : nullptr;
    if (!zk || zk->expired())
        return stats;
    const zkutil::ZooKeeperPtr keeper = zk->getKeeper();

    struct Item
    {
        ReaderRegistrationPtr registration;
        ReaderRegistration::PendingUpdate update;
    };
    VectorWithMemoryTracking<Item> items;
    for (const auto & registration : snapshotRegistrations())
    {
        std::optional<ReaderRegistration::PendingUpdate> update;
        try
        {
            update = registration->pendingUpdate();
        }
        catch (const Exception & e)
        {
            /// A pin that would decrease is a bug; nothing is written for that table (fail closed).
            LOG_ERROR(log, "Not updating the reader of `{}`: {}", registration->tablePaths().root, e.message());
            continue;
        }
        if (!update)
            continue;
        if (update->keeper.get() != keeper.get())
        {
            /// The registration belongs to an older session: it is lost, not updated.
            registration->checkSession();
            continue;
        }
        items.push_back({registration, std::move(*update)});
    }

    fiu_do_on(FailPoints::scmt_reader_node_vanished,
    {
        /// The reader node is removed while the node tails the log (fault-injection test plan, section 3.5).
        if (!items.empty())
            zk->tryRemove(items.front().update.path);
    });

    size_t begin = 0;
    while (begin < items.size())
    {
        const size_t end = std::min(items.size(), begin + settings.max_ops_per_multi);
        Coordination::Requests ops;
        for (size_t i = begin; i < end; ++i)
            ops.emplace_back(zkutil::makeSetRequest(items[i].update.path, items[i].update.record.serialize(), -1));

        Coordination::Responses responses;
        Coordination::Error code = Coordination::Error::ZOK;
        try
        {
            code = catalogTryMulti(CatalogWriteId::MReaderUpdate, *zk, ops, responses);
        }
        catch (const zkutil::KeeperException & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            /// Unknown outcome: the values are monotone and the next tick writes them again.
            LOG_INFO(log, "Reader position update failed, it is retried on the next tick: {}", e.message());
            ++stats.failed_multis;
            return stats;
        }

        if (code == Coordination::Error::ZOK)
        {
            for (size_t i = begin; i < end; ++i)
                items[i].registration->markWritten(items[i].update);
            stats.sets += end - begin;
            ++stats.multis;
            begin = end;
            continue;
        }

        const size_t failed = begin + zkutil::getFailedOpIndex(code, responses);
        if (responses[failed - begin]->error != Coordination::Error::ZNONODE)
        {
            LOG_ERROR(log, "Reader position update of `{}` failed: {}", items[failed].update.path, responses[failed - begin]->error);
            ++stats.failed_multis;
            return stats;
        }
        /// The reader node vanished (session loss seen by the server first, or the node was removed): that registration
        /// re-registers; the others are written again without it.
        items[failed].registration->onReaderNodeVanished(items[failed].update.reader_id);
        ++stats.vanished;
        items.erase(items.begin() + static_cast<std::ptrdiff_t>(failed));
    }

    return stats;
}

bool ReaderRegistry::flushUrgent(ReaderRegistration & registration)
{
    /// Runs on the thread that publishes a new bucket map epoch, not on the registry thread.
    auto component_guard = Coordination::setCurrentComponent("SharedCatalog::ReaderRegistry::flushUrgent");
    std::lock_guard write_lock(write_mutex);
    auto update = registration.pendingUpdate();
    if (!update)
        return false;
    auto zk = get_zookeeper ? get_zookeeper() : nullptr;
    if (!zk || zk->expired() || zk->getKeeper().get() != update->keeper.get())
    {
        registration.checkSession();
        return false;
    }

    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeSetRequest(update->path, update->record.serialize(), -1));
    Coordination::Responses responses;
    const auto code = catalogTryMulti(CatalogWriteId::MReaderUpdate, *zk, ops, responses);
    if (code == Coordination::Error::ZNONODE)
    {
        registration.onReaderNodeVanished(update->reader_id);
        return false;
    }
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, update->path);
    registration.markWritten(*update);
    return true;
}

std::optional<std::chrono::milliseconds> ReaderRegistry::runUpkeep()
{
    std::optional<std::chrono::milliseconds> next;
    for (const auto & registration : snapshotRegistrations())
    {
        std::optional<std::chrono::milliseconds> due;
        try
        {
            due = registration->runUpkeep();
        }
        catch (const Exception & e)
        {
            LOG_ERROR(log, "Upkeep of the reader of `{}` failed: {}", registration->tablePaths().root, e.message());
            due = std::chrono::milliseconds(settings.upkeep_interval_ms);
        }
        if (due)
            next = next ? std::min(*next, *due) : *due;
    }
    return next;
}

void ReaderRegistry::start()
{
    {
        std::lock_guard lock(wake_state->mutex);
        wake_state->stop_requested = false;
    }
    worker_thread = ThreadFromGlobalPool([this] { workerLoop(); });
    local_upkeep_thread = ThreadFromGlobalPool([this] { localUpkeepLoop(); });
}

void ReaderRegistry::stop() noexcept
{
    {
        std::lock_guard lock(wake_state->mutex);
        wake_state->stop_requested = true;
    }
    wake_state->cv.notify_all();
    if (worker_thread.joinable())
        worker_thread.join();
    if (local_upkeep_thread.joinable())
        local_upkeep_thread.join();
}

void ReaderRegistry::localUpkeepLoop()
{
    while (true)
    {
        auto delay = std::chrono::milliseconds(settings.upkeep_interval_ms);
        try
        {
            std::lock_guard round_lock(local_round_mutex);
            for (const auto & registration : snapshotRegistrations())
                if (auto due = registration->runLocalUpkeep())
                    delay = std::min(delay, std::max(*due, std::chrono::milliseconds(1)));
        }
        catch (...)
        {
            tryLogCurrentException(log, "Local upkeep of the readers failed");
        }

        std::unique_lock lock(wake_state->mutex);
        if (wake_state->cv.wait_for(lock, delay, [this] { return wake_state->stop_requested; }))
            return;
    }
}

void ReaderRegistry::workerLoop()
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalog::ReaderRegistry");
    auto next_tick = std::chrono::steady_clock::now() + nextTickDelay();
    while (true)
    {
        std::optional<std::chrono::milliseconds> upkeep_due;
        try
        {
            std::lock_guard round_lock(round_mutex);
            upkeep_due = runUpkeep();
            if (std::chrono::steady_clock::now() >= next_tick)
            {
                flush();
                next_tick = std::chrono::steady_clock::now() + nextTickDelay();
            }
        }
        catch (...)
        {
            tryLogCurrentException(log, "Reader registry iteration failed");
        }

        const auto now = std::chrono::steady_clock::now();
        auto wake_at = std::min(next_tick, now + std::chrono::milliseconds(settings.upkeep_interval_ms));
        if (upkeep_due)
            wake_at = std::min(wake_at, now + std::max(*upkeep_due, std::chrono::milliseconds(1)));

        std::unique_lock lock(wake_state->mutex);
        wake_state->cv.wait_until(lock, wake_at, [this] { return wake_state->woken || wake_state->stop_requested; });
        if (wake_state->stop_requested)
            return;
        wake_state->woken = false;
    }
}

/// GC horizon

namespace
{

/// `listReaders` without the `sync`. `log_entry`: also reads the `Stat` of this node, in the same request as the records; nullopt
/// if it does not exist.
MapWithMemoryTracking<String, CatalogReaderRecord> readReaders(
    ZooKeeperWithFaultInjection & zk, const CatalogTablePaths & paths, const String & log_entry, std::optional<Coordination::Stat> & log_entry_stat)
{
    const Strings children = zk.getChildren(paths.readers());
    std::vector<String> node_paths;
    node_paths.reserve(children.size() + 1);
    for (const auto & child : children)
        node_paths.push_back(paths.reader(child));
    if (!log_entry.empty())
        node_paths.push_back(log_entry);

    MapWithMemoryTracking<String, CatalogReaderRecord> result;
    if (node_paths.empty())
        return result;
    auto responses = zk.tryGet(node_paths);
    for (size_t i = 0; i < node_paths.size(); ++i)
    {
        const auto & response = responses[i];
        if (response.error == Coordination::Error::ZNONODE)
            continue;
        if (response.error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(response.error, node_paths[i]);
        if (i < children.size())
            result.emplace(children[i], CatalogReaderRecord::parse(response.data));
        else
            log_entry_stat = response.stat;
    }
    return result;
}

}

MapWithMemoryTracking<String, CatalogReaderRecord> listReaders(ZooKeeperWithFaultInjection & zk, const CatalogTablePaths & paths)
{
    zk.sync(paths.readers());
    std::optional<Coordination::Stat> unused;
    return readReaders(zk, paths, {}, unused);
}

namespace
{

/// The pinned positions of the operations `T/ops/*` that pin (protocol sections 10.2, 10.5).
VectorWithMemoryTracking<UInt64> listOperationPins(
    ZooKeeperWithFaultInjection & zk, const CatalogTablePaths & paths, const OpPinParser & op_pin_parser)
{
    VectorWithMemoryTracking<UInt64> op_pins;
    Strings ops_children;
    const auto ops_code = zk.tryGetChildren(paths.ops(), ops_children);
    if (ops_code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(ops_code, paths.ops());
    if (!ops_children.empty() && !op_pin_parser)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "GC of `{}` cannot evaluate the pins of {} multi-step operations", paths.root, ops_children.size());
    for (const auto & op_id : ops_children)
    {
        String data;
        if (!zk.tryGet(paths.op(op_id), data))
            continue;
        if (auto pin = op_pin_parser(op_id, data))
            op_pins.push_back(*pin);
    }
    return op_pins;
}

}

UInt64 computeGcHorizon(
    const MapWithMemoryTracking<String, CatalogReaderRecord> & readers,
    const VectorWithMemoryTracking<UInt64> & op_pins,
    UInt64 gc_applied)
{
    UInt64 result = gc_applied;
    for (const auto & [id, record] : readers)
        result = std::min(result, record.positions.pinned);
    for (const auto pin : op_pins)
        result = std::min(result, pin);
    return result;
}

GcTablePass::GcTablePass(const CatalogTablePaths & paths_, Coordination::Requests fence_ops_, int32_t version_)
    : readers_path(paths_.readers())
    , fence_ops(std::move(fence_ops_))
    , version(version_)
{
}

GcTablePass::GcTablePass(ZooKeeperWithFaultInjection & zk, const CatalogTablePaths & paths_, Coordination::Requests fence_ops_)
    : GcTablePass(paths_, std::move(fence_ops_), [&]
    {
        zk.sync(paths_.readers());
        Coordination::Stat stat;
        zk.get(paths_.readers(), &stat);
        return stat.version;
    }())
{
}

Coordination::Requests GcTablePass::check() const
{
    Coordination::Requests ops = fence_ops;
    ops.emplace_back(zkutil::makeCheckRequest(readers_path, version));
    return ops;
}

Coordination::Requests GcTablePass::move() const
{
    Coordination::Requests ops = fence_ops;
    ops.emplace_back(zkutil::makeSetRequest(readers_path, "", version));
    return ops;
}

void GcTablePass::throwLost(CatalogWriteId write_id) const
{
    throw Exception(ErrorCodes::ABORTED,
        "PASS-CHECK failed on `{}` in {}: the version is not {}, so Keeper was restored from an older state or another GC round "
        "passes over the table; the round stops",
        readers_path, catalogWriteName(write_id), version);
}

bool GcTablePass::resolveMove(ZooKeeperWithFaultInjection & zk)
{
    zk.sync(readers_path);
    Coordination::Stat stat;
    zk.get(readers_path, &stat);
    if (stat.version == version + 1)
    {
        moved();
        return true;
    }
    if (stat.version != version)
        throwLost(CatalogWriteId::MGcPass);
    return false;
}

bool GcTablePass::begin(ZooKeeperWithFaultInjection & zk, const String & path, int32_t guard_version)
{
    constexpr size_t max_attempts = 10;
    for (size_t attempt = 1;; ++attempt)
    {
        Coordination::Requests ops = move();
        ops.emplace_back(zkutil::makeCheckRequest(path, guard_version));
        Coordination::Responses responses;
        Coordination::Error code = Coordination::Error::ZOK;
        try
        {
            code = catalogTryMulti(CatalogWriteId::MGcPass, zk, ops, responses);
        }
        catch (const zkutil::KeeperException & e)
        {
            if (!Coordination::isHardwareError(e.code) || zk.expired() || attempt >= max_attempts)
                throw;
            if (resolveMove(zk))
                return true;
            continue;
        }
        if (code == Coordination::Error::ZOK)
        {
            moved();
            return true;
        }

        const size_t failed = zkutil::getFailedOpIndex(code, responses);
        if (failed == size() && responses[failed]->error == Coordination::Error::ZBADVERSION)
            return false;
        if (failed == size() - 1)
            throwLost(CatalogWriteId::MGcPass);
        throw zkutil::KeeperException::fromPath(responses[failed]->error, ops[failed]->getPath());
    }
}

HorizonAdvanceResult advanceGcHorizon(
    ZooKeeperWithFaultInjection & zk,
    const CatalogTablePaths & paths,
    GcTablePass & pass,
    const GcApplyAtLeast & apply_at_least,
    const GcLastAppliedEntry & last_applied_entry,
    const OpPinParser & op_pin_parser)
{
    HorizonAdvanceResult result;

    zk.sync(paths.gcHorizon());
    Coordination::Stat horizon_stat;
    const auto horizon = CatalogGcHorizonRecord::parse(zk.get(paths.gcHorizon(), &horizon_stat));
    result.old_horizon = horizon.position;
    result.new_horizon = horizon.position;

    /// Apply the log at least up to `H`, so that a new GC leader that lags behind its predecessor does not compute
    /// `M < H` (protocol section 10.5).
    const UInt64 gc_applied = apply_at_least(horizon.position);
    if (gc_applied < horizon.position)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "GC of `{}` applied the log only to {}, below gc_horizon {}", paths.root, gc_applied, horizon.position);

    if (!pass.begin(zk, paths.gcHorizon(), horizon_stat.version))
    {
        result.status = HorizonAdvanceResult::Status::Conflict;
        return result;
    }

    /// The entry is read after `M-GC-PASS`, so it is the one that every later write of the pass finds in the log.
    const auto applied_entry = last_applied_entry();
    std::optional<Coordination::Stat> entry_stat;
    const auto readers = readReaders(zk, paths, applied_entry ? paths.logEntry(applied_entry->position) : String{}, entry_stat);
    if (applied_entry
        && (!entry_stat
            || *applied_entry != CatalogLogEntryIdentity{.position = applied_entry->position, .czxid = entry_stat->czxid, .ctime = entry_stat->ctime}))
    {
        result.status = HorizonAdvanceResult::Status::LogLost;
        return result;
    }
    pass.confirmLog();

    const auto op_pins = listOperationPins(zk, paths, op_pin_parser);

    /// Adversary "GC lists readers before a reader registered" (design section 10).
    FailPointInjection::pauseFailPoint(FailPoints::scmt_gc_after_listing_readers);

    const UInt64 new_horizon = computeGcHorizon(readers, op_pins, gc_applied);
    if (new_horizon < horizon.position)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "GC horizon of `{}` would move backward from {} to {}: a reader or operation is pinned below the horizon "
            "(GC stops, design section 5.9)", paths.root, horizon.position, new_horizon);
    result.new_horizon = new_horizon;
    if (new_horizon == horizon.position)
    {
        result.status = HorizonAdvanceResult::Status::Unchanged;
        return result;
    }

    Coordination::Requests ops = pass.move();
    ops.emplace_back(zkutil::makeSetRequest(paths.gcHorizon(), CatalogGcHorizonRecord{new_horizon}.serialize(), horizon_stat.version));

    Coordination::Responses responses;
    Coordination::Error code = Coordination::Error::ZOK;
    try
    {
        fiu_do_on(FailPoints::scmt_gc_before_horizon_advance,
        {
            throwInjected(Coordination::Error::ZCONNECTIONLOSS, FailPoints::scmt_gc_before_horizon_advance);
        });
        code = catalogTryMulti(CatalogWriteId::MHorizonAdvance, zk, ops, responses);
    }
    catch (const zkutil::KeeperException & e)
    {
        if (!Coordination::isHardwareError(e.code))
            throw;
        /// Unknown outcome: the version of the pass, read after `sync`, says whether it applied. With the session gone the request
        /// may still apply late, which is safe, but GC must not collect below `M` now.
        if (zk.expired())
        {
            result.status = HorizonAdvanceResult::Status::Unknown;
            return result;
        }
        try
        {
            result.status = pass.resolveMove(zk) ? HorizonAdvanceResult::Status::Advanced : HorizonAdvanceResult::Status::Conflict;
        }
        catch (const zkutil::KeeperException & reread_error)
        {
            if (!Coordination::isHardwareError(reread_error.code))
                throw;
            result.status = HorizonAdvanceResult::Status::Unknown;
        }
        return result;
    }

    if (code == Coordination::Error::ZOK)
    {
        pass.moved();
        result.status = HorizonAdvanceResult::Status::Advanced;
        return result;
    }

    const size_t failed = zkutil::getFailedOpIndex(code, responses);
    if (failed == pass.size() - 1)
        pass.throwLost(CatalogWriteId::MHorizonAdvance);
    if (failed == pass.size() && responses[failed]->error == Coordination::Error::ZBADVERSION)
    {
        result.status = HorizonAdvanceResult::Status::Conflict;
        return result;
    }
    /// A failed `GC-FENCE`: this GC leader is fenced out; anything else is unexpected.
    throw zkutil::KeeperException::fromPath(responses[failed]->error, ops[failed]->getPath());
}

LogTruncationResult truncateCatalogLog(
    ZooKeeperWithFaultInjection & zk,
    const CatalogTablePaths & paths,
    GcTablePass & pass,
    const TruncationLimiter & limit,
    const OpPinParser & op_pin_parser,
    LoggerPtr log)
{
    LogTruncationResult result;

    /// The pointer before the lists: a reader or operation that registers after this read moves its version `w`.
    zk.sync(paths.snapshot());
    Coordination::Stat snapshot_stat;
    auto pointer = CatalogSnapshotPointer::parse(zk.get(paths.snapshot(), &snapshot_stat));
    result.truncated_below = pointer.truncated_below;
    result.snapshot_position = pointer.position;
    if (pointer.position <= pointer.truncated_below)
        return result;

    if (!pass.begin(zk, paths.snapshot(), snapshot_stat.version))
    {
        result.status = LogTruncationResult::Status::Conflict;
        return result;
    }

    UInt64 bound = pointer.position;
    std::optional<Coordination::Stat> unused;
    for (const auto & [_, record] : readReaders(zk, paths, {}, unused))
        bound = std::min(bound, record.positions.applied);
    for (const auto pin : listOperationPins(zk, paths, op_pin_parser))
        bound = std::min(bound, pin);

    /// Adversary "a reader registers while GC computes the truncation" (fault-injection test plan, section 7).
    FailPointInjection::pauseFailPoint(FailPoints::scmt_gc_before_truncate);

    if (bound > pointer.truncated_below && limit)
        bound = std::min(bound, limit(bound));
    /// A reader may have applied `truncated_below - 1` only (I-T1); then there is nothing to truncate.
    if (bound <= pointer.truncated_below)
        return result;

    pointer.truncated_below = bound;
    Coordination::Requests ops = pass.move();
    ops.emplace_back(zkutil::makeSetRequest(paths.snapshot(), pointer.serialize(), snapshot_stat.version));

    /// `scmt_m_truncate_late` (fault-injection test plan, section 3.2): Keeper applies a lost copy of the `multi` after this one.
    bool send_late_copy = false;
    bool move_resolved = false;
    fiu_do_on(FailPoints::scmt_m_truncate_late, { send_late_copy = true; });

    Coordination::Responses responses;
    Coordination::Error code = Coordination::Error::ZOK;
    try
    {
        code = catalogTryMulti(CatalogWriteId::MTruncate, zk, ops, responses);
    }
    catch (const zkutil::KeeperException & e)
    {
        if (!Coordination::isHardwareError(e.code))
            throw;
        /// Unknown outcome (protocol section 3.7): the version of the pass says whether it applied. With the session gone nothing is
        /// deleted now: the next round reads what the pointer says.
        result.status = LogTruncationResult::Status::Unknown;
        if (zk.expired())
            return result;
        try
        {
            if (!pass.resolveMove(zk))
            {
                result.status = LogTruncationResult::Status::Conflict;
                return result;
            }
            move_resolved = true;
        }
        catch (const zkutil::KeeperException & reread_error)
        {
            if (!Coordination::isHardwareError(reread_error.code))
                throw;
            return result;
        }
    }

    if (code != Coordination::Error::ZOK)
    {
        const size_t failed = zkutil::getFailedOpIndex(code, responses);
        if (failed == pass.size() - 1)
            pass.throwLost(CatalogWriteId::MTruncate);
        /// A registration, an operation pin or a publication in between: recompute.
        if (failed == pass.size() && responses[failed]->error == Coordination::Error::ZBADVERSION)
        {
            result.status = LogTruncationResult::Status::Conflict;
            return result;
        }
        throw zkutil::KeeperException::fromPath(responses[failed]->error, ops[failed]->getPath());
    }

    if (!move_resolved)
        pass.moved();
    if (send_late_copy)
        sendLateCopy(CatalogWriteId::MTruncate, zk, ops, UUIDHelpers::Nil, log);
    result.status = LogTruncationResult::Status::Truncated;
    result.truncated_below = bound;
    return result;
}

}
