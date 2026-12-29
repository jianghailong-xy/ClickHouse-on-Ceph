#pragma once

/// Test harness shared by the `SharedCatalogMergeTree` catalog gtests (work items `P1.4`, `P1.12`): several Keeper
/// sessions over one `Coordination::TestKeeper`, each of which can be expired, faulted or stripped of its watches on
/// its own, and a table subtree initialized as `M-TABLE-CREATE` does (protocol section 11.4).

#include <Storages/MergeTree/SharedCatalog/BucketMap.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>
#include <Storages/MergeTree/SharedCatalog/TableDefinition.h>

#include <Common/Exception.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>
#include <Common/ZooKeeper/TestKeeper.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Core/UUID.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <optional>
#include <span>

namespace scmt_test
{

using namespace DB;
using namespace DB::SharedCatalog;


/// The window of the tables of the tests, whose `T/metadata` has no settings: the defaults of the table settings.
inline DeduplicationWindow testDeduplicationWindow(const String & /*table_metadata*/)
{
    return {.hashes = 10000, .seconds = 3600};
}

inline UUID makeUUID(const String & seed)
{
    return UUIDHelpers::makeUUIDv4FromHash(seed);
}

template <typename Fn>
int errorCodeOf(Fn && fn)
{
    try
    {
        fn();
    }
    catch (const Exception & e)
    {
        return e.code();
    }
    return 0;
}

/// Shared state of a `SpyKeeper` session so tests can inspect every watch / list request and expire or fault
/// one session independently while another session continues writing to the shared `Coordination::TestKeeper`.
struct SpySessionControl
{
    mutable std::mutex mutex;
    bool expired = false;
    bool drop_watches = false;
    bool fail_next_get_or_multi = false;
    bool expire_next_get_or_multi = false;
    /// The next matching `multi` is applied, then the session expires and the caller gets `ZSESSIONEXPIRED`: a request
    /// applied with its response lost together with the session. The test removes the session's ephemeral nodes.
    bool expire_after_next_multi = false;
    String fail_on_path_substring;
    /// The next `set` fails with `ZCONNECTIONLOSS` without being applied (`P4.3`).
    bool fail_next_set = false;
    /// The next `set` is applied, and the caller gets `ZCONNECTIONLOSS`: a response lost in a live session (`P4.3`).
    bool lose_next_set_response = false;
    /// Called with every `multi` before it is sent. If it returns an error, the `multi` is not sent, and the caller gets the
    /// error. A test keeps the requests to send them later: a copy of a lost write that applies late (K12). Set it only
    /// while no other thread uses the session.
    std::function<std::optional<Coordination::Error>(std::span<const Coordination::RequestPtr>)> on_multi;
    VectorWithMemoryTracking<String> exists_watched_paths;
    std::condition_variable exists_watched;
    VectorWithMemoryTracking<String> get_watched_paths;
    VectorWithMemoryTracking<String> list_paths;
    Coordination::IKeeper::WatchCallbacks registered_watches;
    /// All requests of the session (a `multi` is one), and the `multi` requests among them.
    size_t requests = 0;
    size_t multi_requests = 0;
    size_t sync_requests = 0;

    void recordRequest(bool is_multi = false)
    {
        std::lock_guard lock(mutex);
        ++requests;
        multi_requests += is_multi;
    }

    void recordSync()
    {
        std::lock_guard lock(mutex);
        ++requests;
        ++sync_requests;
    }

    size_t requestCount() const
    {
        std::lock_guard lock(mutex);
        return requests;
    }

    size_t syncCount() const
    {
        std::lock_guard lock(mutex);
        return sync_requests;
    }

    void setDropWatches(bool value)
    {
        std::lock_guard lock(mutex);
        drop_watches = value;
    }

    /// Waits until the session has set an `exists` watch on `path`.
    bool waitForExistsWatch(const String & path, std::chrono::milliseconds timeout)
    {
        std::unique_lock lock(mutex);
        return exists_watched.wait_for(lock, timeout, [&]
        {
            return std::find(exists_watched_paths.begin(), exists_watched_paths.end(), path) != exists_watched_paths.end();
        });
    }

    bool shouldDropWatches() const
    {
        std::lock_guard lock(mutex);
        return drop_watches;
    }

    void recordWatch(const Coordination::WatchCallbackPtrOrEventPtr & watch)
    {
        if (!watch)
            return;
        std::lock_guard lock(mutex);
        registered_watches.insert(watch);
    }

    void expireSession()
    {
        Coordination::IKeeper::WatchCallbacks to_notify;
        {
            std::lock_guard lock(mutex);
            expired = true;
            to_notify = registered_watches;
            registered_watches.clear();
        }
        Coordination::WatchResponse response;
        response.type = Coordination::SESSION;
        response.state = Coordination::EXPIRED_SESSION;
        response.error = Coordination::Error::ZSESSIONEXPIRED;
        for (const auto & watch : to_notify)
            watch.invoke(response);
    }

    bool shouldExpirePath(const String & path)
    {
        {
            std::lock_guard lock(mutex);
            if (!expire_next_get_or_multi
                || (!fail_on_path_substring.empty() && path.find(fail_on_path_substring) == String::npos))
                return false;
            expire_next_get_or_multi = false;
        }
        expireSession();
        return true;
    }

    bool shouldExpireAfterMulti(const String & path)
    {
        std::lock_guard lock(mutex);
        if (expire_after_next_multi && (fail_on_path_substring.empty() || path.find(fail_on_path_substring) != String::npos))
        {
            expire_after_next_multi = false;
            return true;
        }
        return false;
    }

    bool shouldFailPath(const String & path)
    {
        std::lock_guard lock(mutex);
        if (fail_next_get_or_multi && (fail_on_path_substring.empty() || path.find(fail_on_path_substring) != String::npos))
        {
            fail_next_get_or_multi = false;
            return true;
        }
        return false;
    }
};

/// The features that the Keeper of the harness does not have, for all its sessions. As ClickHouse Keeper does
/// (`KeeperTCPHandler`: `Unsupported operation`), a `multi` with a request that needs one drops the session, and the
/// client sees `ZCONNECTIONLOSS`.
struct DisabledKeeperFeatures
{
    mutable std::mutex mutex;
    SetWithMemoryTracking<KeeperFeatureFlag> disabled;
    size_t unsupported_requests = 0;

    void disable(KeeperFeatureFlag feature)
    {
        std::lock_guard lock(mutex);
        disabled.insert(feature);
    }

    void enableAll()
    {
        std::lock_guard lock(mutex);
        disabled.clear();
    }

    bool isDisabled(KeeperFeatureFlag feature) const
    {
        std::lock_guard lock(mutex);
        return disabled.contains(feature);
    }

    size_t unsupportedRequests() const
    {
        std::lock_guard lock(mutex);
        return unsupported_requests;
    }

    bool refuses(std::span<const Coordination::RequestPtr> requests)
    {
        std::lock_guard lock(mutex);
        for (const auto & request : requests)
        {
            const auto * create = dynamic_cast<const Coordination::CreateRequest *>(request.get());
            const auto * check = dynamic_cast<const Coordination::CheckRequest *>(request.get());
            const auto * remove = dynamic_cast<const Coordination::RemoveRequest *>(request.get());
            if ((create && create->not_exists && disabled.contains(KeeperFeatureFlag::CREATE_IF_NOT_EXISTS))
                || (check && check->not_exists && disabled.contains(KeeperFeatureFlag::CHECK_NOT_EXISTS))
                || (check && check->stat_to_check && disabled.contains(KeeperFeatureFlag::CHECK_STAT))
                || (remove && remove->try_remove && disabled.contains(KeeperFeatureFlag::TRY_REMOVE))
                || (dynamic_cast<const Coordination::RemoveRecursiveRequest *>(request.get())
                    && disabled.contains(KeeperFeatureFlag::REMOVE_RECURSIVE)))
            {
                ++unsupported_requests;
                return true;
            }
        }
        return false;
    }
};

class SpyKeeper final : public Coordination::IKeeper
{
public:
    SpyKeeper(
        std::shared_ptr<Coordination::TestKeeper> backend_,
        std::shared_ptr<SpySessionControl> control_,
        std::shared_ptr<DisabledKeeperFeatures> features_)
        : backend(std::move(backend_)), control(std::move(control_)), features(std::move(features_))
    {
    }

    bool isExpired() const override
    {
        std::lock_guard lock(control->mutex);
        return control->expired || backend->isExpired();
    }

    silk::FiberEvent & getExpiredEvent() override { return backend->getExpiredEvent(); }
    std::optional<int8_t> getConnectedNodeIdx() const override { return backend->getConnectedNodeIdx(); }
    String getConnectedHostPort() const override { return backend->getConnectedHostPort(); }
    int64_t getConnectionXid() const override { return backend->getConnectionXid(); }
    int64_t getSessionID() const override { return backend->getSessionID(); }
    int64_t getLastZXIDSeen() const override { return backend->getLastZXIDSeen(); }
    bool isFeatureEnabled(KeeperFeatureFlag flag) const override { return !features->isDisabled(flag) && backend->isFeatureEnabled(flag); }
    const KeeperFeatureFlags * getKeeperFeatureFlags() const override { return backend->getKeeperFeatureFlags(); }

    void finalize(const String &) override
    {
        control->expireSession();
    }

    void create(
        const String & path,
        const String & data,
        bool is_ephemeral,
        bool is_sequential,
        const Coordination::ACLs & acls,
        Coordination::CreateCallback callback) override
    {
        control->recordRequest();
        if (isExpired())
        {
            Coordination::CreateResponse resp;
            resp.error = Coordination::Error::ZSESSIONEXPIRED;
            callback(resp);
            return;
        }
        backend->create(path, data, is_ephemeral, is_sequential, acls, std::move(callback));
    }

    void remove(const String & path, int32_t version, Coordination::RemoveCallback callback) override
    {
        control->recordRequest();
        if (isExpired())
        {
            Coordination::RemoveResponse resp;
            resp.error = Coordination::Error::ZSESSIONEXPIRED;
            callback(resp);
            return;
        }
        backend->remove(path, version, std::move(callback));
    }

    void removeRecursive(const String & path, uint32_t limit, Coordination::RemoveRecursiveCallback callback) override
    {
        control->recordRequest();
        if (isExpired())
        {
            Coordination::RemoveRecursiveResponse resp;
            resp.error = Coordination::Error::ZSESSIONEXPIRED;
            callback(resp);
            return;
        }
        backend->removeRecursive(path, limit, std::move(callback));
    }

    void listRecursive(const String & path, uint32_t limit, Coordination::ListRecursiveCallback callback) override
    {
        control->recordRequest();
        {
            std::lock_guard lock(control->mutex);
            control->list_paths.push_back(path);
        }
        backend->listRecursive(path, limit, std::move(callback));
    }

    void listWithOptions(
        const String & path,
        const Coordination::ListOptions & options,
        Coordination::ListWithOptionsCallback callback,
        Coordination::WatchCallbackPtrOrEventPtr watch) override
    {
        control->recordRequest();
        {
            std::lock_guard lock(control->mutex);
            control->list_paths.push_back(path);
        }
        control->recordWatch(watch);
        backend->listWithOptions(path, options, std::move(callback), std::move(watch));
    }

    void exists(
        const String & path,
        Coordination::ExistsCallback callback,
        Coordination::WatchCallbackPtrOrEventPtr watch) override
    {
        control->recordRequest();
        if (isExpired())
        {
            Coordination::ExistsResponse resp;
            resp.error = Coordination::Error::ZSESSIONEXPIRED;
            callback(resp);
            return;
        }
        if (watch)
        {
            std::lock_guard lock(control->mutex);
            control->exists_watched_paths.push_back(path);
            control->exists_watched.notify_all();
        }
        auto forwarded_watch = control->shouldDropWatches() ? Coordination::WatchCallbackPtrOrEventPtr{} : watch;
        control->recordWatch(forwarded_watch);
        backend->exists(path, std::move(callback), std::move(forwarded_watch));
    }

    void get(
        const String & path,
        Coordination::GetCallback callback,
        Coordination::WatchCallbackPtrOrEventPtr watch) override
    {
        control->recordRequest();
        if (isExpired() || control->shouldExpirePath(path))
        {
            Coordination::GetResponse resp;
            resp.error = Coordination::Error::ZSESSIONEXPIRED;
            callback(resp);
            return;
        }
        if (control->shouldFailPath(path))
        {
            Coordination::GetResponse resp;
            resp.error = Coordination::Error::ZCONNECTIONLOSS;
            callback(resp);
            return;
        }
        if (watch)
        {
            std::lock_guard lock(control->mutex);
            control->get_watched_paths.push_back(path);
        }
        auto forwarded_watch = control->shouldDropWatches() ? Coordination::WatchCallbackPtrOrEventPtr{} : watch;
        control->recordWatch(forwarded_watch);
        backend->get(path, std::move(callback), std::move(forwarded_watch));
    }

    void set(const String & path, const String & data, int32_t version, Coordination::SetCallback callback) override
    {
        control->recordRequest();
        if (isExpired())
        {
            Coordination::SetResponse resp;
            resp.error = Coordination::Error::ZSESSIONEXPIRED;
            callback(resp);
            return;
        }
        bool fail = false;
        bool lose = false;
        {
            std::lock_guard lock(control->mutex);
            std::swap(fail, control->fail_next_set);
            std::swap(lose, control->lose_next_set_response);
        }
        if (fail)
        {
            Coordination::SetResponse resp;
            resp.error = Coordination::Error::ZCONNECTIONLOSS;
            callback(resp);
            return;
        }
        if (lose)
        {
            backend->set(path, data, version, [callback](const Coordination::SetResponse & applied)
            {
                Coordination::SetResponse resp = applied;
                if (applied.error == Coordination::Error::ZOK)
                    resp.error = Coordination::Error::ZCONNECTIONLOSS;
                callback(resp);
            });
            return;
        }
        backend->set(path, data, version, std::move(callback));
    }

    void list(
        const String & path,
        Coordination::ListRequestType list_request_type,
        Coordination::ListCallback callback,
        Coordination::WatchCallbackPtrOrEventPtr watch,
        bool with_stat,
        bool with_data) override
    {
        control->recordRequest();
        {
            std::lock_guard lock(control->mutex);
            control->list_paths.push_back(path);
        }
        if (isExpired())
        {
            Coordination::ListResponse resp;
            resp.error = Coordination::Error::ZSESSIONEXPIRED;
            callback(resp);
            return;
        }
        auto forwarded_watch = control->shouldDropWatches() ? Coordination::WatchCallbackPtrOrEventPtr{} : watch;
        control->recordWatch(forwarded_watch);
        backend->list(path, list_request_type, std::move(callback), std::move(forwarded_watch), with_stat, with_data);
    }

    void check(const String & path, int32_t version, Coordination::CheckCallback callback) override
    {
        control->recordRequest();
        backend->check(path, version, std::move(callback));
    }

    void sync(const String & path, Coordination::SyncCallback callback) override
    {
        control->recordSync();
        if (isExpired())
        {
            Coordination::SyncResponse resp;
            resp.error = Coordination::Error::ZSESSIONEXPIRED;
            callback(resp);
            return;
        }
        backend->sync(path, std::move(callback));
    }

    void reconfig(
        std::string_view joining,
        std::string_view leaving,
        std::string_view new_members,
        int32_t version,
        Coordination::ReconfigCallback callback) override
    {
        backend->reconfig(joining, leaving, new_members, version, std::move(callback));
    }

    void multi(std::span<const Coordination::RequestPtr> requests, Coordination::MultiCallback callback) override
    {
        control->recordRequest(/*is_multi=*/ true);
        if (isExpired())
        {
            Coordination::MultiResponse resp;
            resp.error = Coordination::Error::ZSESSIONEXPIRED;
            callback(resp);
            return;
        }
        if (control->on_multi)
        {
            /// A copy: the callback may replace itself.
            const auto on_multi = control->on_multi;
            if (const auto error = on_multi(requests))
            {
                Coordination::MultiResponse resp;
                resp.error = *error;
                callback(resp);
                return;
            }
        }
        if (features->refuses(requests))
        {
            control->expireSession();
            Coordination::MultiResponse resp;
            resp.error = Coordination::Error::ZCONNECTIONLOSS;
            callback(resp);
            return;
        }
        for (const auto & req : requests)
        {
            if (control->shouldExpireAfterMulti(req->getPath()))
            {
                auto expire_control = control;
                backend->multi(requests, [expire_control, expired_callback = std::move(callback)](const Coordination::MultiResponse &)
                {
                    expire_control->expireSession();
                    Coordination::MultiResponse resp;
                    resp.error = Coordination::Error::ZSESSIONEXPIRED;
                    expired_callback(resp);
                });
                return;
            }
            if (control->shouldExpirePath(req->getPath()))
            {
                Coordination::MultiResponse resp;
                resp.error = Coordination::Error::ZSESSIONEXPIRED;
                callback(resp);
                return;
            }
            if (control->shouldFailPath(req->getPath()))
            {
                Coordination::MultiResponse resp;
                resp.error = Coordination::Error::ZCONNECTIONLOSS;
                callback(resp);
                return;
            }
        }
        backend->multi(requests, std::move(callback));
    }

    void multi(const Coordination::Requests & requests, Coordination::MultiCallback callback) override
    {
        multi(std::span<const Coordination::RequestPtr>(requests.data(), requests.size()), std::move(callback));
    }

    void getACL(const String & path, Coordination::GetACLCallback callback) override
    {
        backend->getACL(path, std::move(callback));
    }

private:
    std::shared_ptr<Coordination::TestKeeper> backend;
    std::shared_ptr<SpySessionControl> control;
    std::shared_ptr<DisabledKeeperFeatures> features;
};

struct SharedKeeperHarness
{
    const String catalog_root = "/clickhouse/scmt";
    const UUID table_uuid = makeUUID("table-1");
    const CatalogTablePaths table_paths{CatalogPaths::tablePath(catalog_root, table_uuid)};
    std::shared_ptr<Coordination::TestKeeper> backend;
    std::shared_ptr<DisabledKeeperFeatures> features = std::make_shared<DisabledKeeperFeatures>();
    std::shared_ptr<SpySessionControl> writer_control;
    zkutil::ZooKeeperPtr writer_zk;

    SharedKeeperHarness()
    {
        zkutil::ZooKeeperArgs args;
        args.implementation = "testkeeper";
        backend = std::make_shared<Coordination::TestKeeper>(args);
        writer_control = std::make_shared<SpySessionControl>();
        writer_zk = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(
            std::make_unique<SpyKeeper>(backend, writer_control, features));
    }

    /// Another table of the same catalog, in the same Keeper.
    SharedKeeperHarness(const SharedKeeperHarness & other, const String & table_seed)
        : table_uuid(makeUUID(table_seed))
        , backend(other.backend)
        , features(other.features)
        , writer_control(other.writer_control)
        , writer_zk(other.writer_zk)
    {
    }

    std::pair<zkutil::ZooKeeperPtr, std::shared_ptr<SpySessionControl>> newSession() const
    {
        auto ctrl = std::make_shared<SpySessionControl>();
        auto zk = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(
            std::make_unique<SpyKeeper>(backend, ctrl, features));
        return {std::move(zk), std::move(ctrl)};
    }

    /// Initializes the table subtree as `M-TABLE-CREATE` does (protocol section 11.4), with `CREATE_TABLE` at `entry-0000000000`.
    /// Step 7 (`P4.3`): the table's own initial map, or a reference to `R/bucket_maps/<shared_bucket_map>`, which
    /// `ensureSharedBucketMap` must have created first.
    void bootstrapTable(
        const String & metadata = "CREATE TABLE t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k",
        UInt64 bucket_count = 16,
        const String & shared_bucket_map = "") const
    {
        writer_zk->createAncestors(table_paths.root);

        CatalogLogHeader create_header;
        create_header.type = CatalogLogGroupType::CreateTable;
        create_header.part_count = 0;
        create_header.commit_id = makeUUID("commit-create");
        create_header.issuer_node = "n1";
        create_header.issuer_incarnation = 1;
        create_header.metadata = metadata;
        create_header.catalog_format = CATALOG_FORMAT_VERSION;

        CatalogSnapshotPointer initial_snapshot;
        initial_snapshot.position = 0;
        initial_snapshot.truncated_below = 0;

        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.root, "", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.metadata(), metadata, zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.layoutVersion(), "", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.mutationFence(), "", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.tableFence(), "", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.log(), "", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.logEntryPrefix(), create_header.serialize(), zkutil::CreateMode::PersistentSequential));
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.snapshot(), initial_snapshot.serialize(), zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.gcHorizon(), CatalogGcHorizonRecord{}.serialize(), zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.parts(), "", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.fences(), "", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.patchFences(), "", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.dedup(), "", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.readers(), "", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.root + "/attachments", "", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.ops(), "", zkutil::CreateMode::Persistent));
        for (auto & request : bucketMapCreateRequests(catalog_root, table_paths, bucket_count, shared_bucket_map))
            ops.emplace_back(std::move(request));
        writer_zk->multi(ops);
    }

    /// Appends one atomic group (`GROUP(header; part_nodes...)`) to `T/log` and returns `(header_seq, end_seq)`.
    std::pair<UInt64, UInt64> commitGroup(CatalogLogHeader header, const VectorWithMemoryTracking<CatalogPartRecord> & parts = {}) const
    {
        header.part_count = parts.size();
        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.logEntryPrefix(), header.serialize(), zkutil::CreateMode::PersistentSequential));
        for (const auto & part : parts)
            ops.emplace_back(zkutil::makeCreateRequest(table_paths.logEntryPrefix(), part.serialize(), zkutil::CreateMode::PersistentSequential));
        auto responses = writer_zk->multi(ops);
        const auto & first_created = dynamic_cast<const Coordination::CreateResponse &>(*responses.front()).path_created;
        const auto & last_created = dynamic_cast<const Coordination::CreateResponse &>(*responses.back()).path_created;
        const String prefix = table_paths.log() + "/";
        const UInt64 header_seq = CatalogPaths::parseLogEntrySequence(first_created.substr(prefix.size()));
        const UInt64 end_seq = CatalogPaths::parseLogEntrySequence(last_created.substr(prefix.size()));
        return {header_seq, end_seq};
    }
};

/// `M-HORIZON-ADVANCE` in a pass of its own over the table, by a GC whose applied log needs no comparison with Keeper.
inline HorizonAdvanceResult advanceGcHorizon(
    ZooKeeperWithFaultInjection & zk,
    const CatalogTablePaths & paths,
    const GcApplyAtLeast & apply_at_least,
    const Coordination::Requests & fence_ops = {},
    const OpPinParser & op_pin_parser = {})
{
    GcTablePass pass(zk, paths, fence_ops);
    return SharedCatalog::advanceGcHorizon(
        zk, paths, pass, apply_at_least, [] { return std::optional<CatalogLogEntryIdentity>{}; }, op_pin_parser);
}

inline CatalogLogHeader makeHeader(CatalogLogGroupType type, const String & commit_seed)
{
    CatalogLogHeader h;
    h.type = type;
    h.commit_id = makeUUID(commit_seed);
    h.issuer_node = "node-1";
    h.issuer_incarnation = 1;
    return h;
}

inline CatalogPartRecord makePart(const String & seed, const String & partition_id, UInt64 layout_version = 0, UInt64 rows = 100)
{
    CatalogPartRecord p;
    p.part_uuid = makeUUID(seed);
    p.partition_id = partition_id;
    p.bucket = 0;
    p.kind = CatalogPartKind::Regular;
    p.metadata_version = 0;
    p.layout_version = layout_version;
    p.rows = rows;
    p.bytes = rows * 16;
    p.manifest_blobset = makeUUID("bs-" + seed);
    p.manifest_checksum = 0x1234;
    p.blobsets = {p.manifest_blobset};
    return p;
}

}
