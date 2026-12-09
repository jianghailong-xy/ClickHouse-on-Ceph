#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/TestKeeper.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Core/UUID.h>

#include <gtest/gtest.h>

#include <atomic>
#include <mutex>

namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_FORMAT_VERSION;
}

using namespace DB;
using namespace DB::SharedCatalog;

namespace
{

UUID makeUUID(const String & seed)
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
    String fail_on_path_substring;
    VectorWithMemoryTracking<String> exists_watched_paths;
    VectorWithMemoryTracking<String> get_watched_paths;
    VectorWithMemoryTracking<String> list_paths;
    Coordination::IKeeper::WatchCallbacks registered_watches;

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

class SpyKeeper final : public Coordination::IKeeper
{
public:
    SpyKeeper(std::shared_ptr<Coordination::TestKeeper> backend_, std::shared_ptr<SpySessionControl> control_)
        : backend(std::move(backend_)), control(std::move(control_))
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
    bool isFeatureEnabled(KeeperFeatureFlag flag) const override { return backend->isFeatureEnabled(flag); }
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
        if (isExpired())
        {
            Coordination::SetResponse resp;
            resp.error = Coordination::Error::ZSESSIONEXPIRED;
            callback(resp);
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
        {
            std::lock_guard lock(control->mutex);
            control->list_paths.push_back(path);
        }
        control->recordWatch(watch);
        backend->list(path, list_request_type, std::move(callback), std::move(watch), with_stat, with_data);
    }

    void check(const String & path, int32_t version, Coordination::CheckCallback callback) override
    {
        backend->check(path, version, std::move(callback));
    }

    void sync(const String & path, Coordination::SyncCallback callback) override
    {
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
        if (isExpired())
        {
            Coordination::MultiResponse resp;
            resp.error = Coordination::Error::ZSESSIONEXPIRED;
            callback(resp);
            return;
        }
        for (const auto & req : requests)
        {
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
};

struct SharedKeeperHarness
{
    const String catalog_root = "/clickhouse/scmt";
    const UUID table_uuid = makeUUID("table-1");
    const CatalogTablePaths table_paths{CatalogPaths::tablePath(catalog_root, table_uuid)};
    std::shared_ptr<Coordination::TestKeeper> backend;
    std::shared_ptr<SpySessionControl> writer_control;
    zkutil::ZooKeeperPtr writer_zk;

    SharedKeeperHarness()
    {
        zkutil::ZooKeeperArgs args;
        args.implementation = "testkeeper";
        backend = std::make_shared<Coordination::TestKeeper>(args);
        writer_control = std::make_shared<SpySessionControl>();
        writer_zk = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(
            std::make_unique<SpyKeeper>(backend, writer_control));
    }

    std::pair<zkutil::ZooKeeperPtr, std::shared_ptr<SpySessionControl>> newSession() const
    {
        auto ctrl = std::make_shared<SpySessionControl>();
        auto zk = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(
            std::make_unique<SpyKeeper>(backend, ctrl));
        return {std::move(zk), std::move(ctrl)};
    }

    /// Initializes the table subtree as `M-TABLE-CREATE` does (protocol section 11.4), with `CREATE_TABLE` at `entry-0000000000`.
    void bootstrapTable(const String & metadata = "CREATE TABLE t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k") const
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
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.gcHorizon(), "0", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.parts(), "", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.fences(), "", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(table_paths.patchFences(), "", zkutil::CreateMode::Persistent));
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

CatalogLogHeader makeHeader(CatalogLogGroupType type, const String & commit_seed)
{
    CatalogLogHeader h;
    h.type = type;
    h.commit_id = makeUUID(commit_seed);
    h.issuer_node = "node-1";
    h.issuer_incarnation = 1;
    return h;
}

CatalogPartRecord makePart(const String & seed, const String & partition_id, UInt64 layout_version = 0, UInt64 rows = 100)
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

TEST(CatalogSnapshotAndDroppedRecords, RoundTripAndFailClosed)
{
    CatalogSnapshotPointer initial;
    EXPECT_EQ(CatalogSnapshotPointer::parse(initial.serialize()), initial);

    CatalogSnapshotPointer populated;
    populated.position = 1234;
    populated.root = "snapshots/table/1234/root";
    UInt128 sum;
    sum.items[0] = 0x1122334455667788ULL;
    sum.items[1] = 0x99AABBCCDDEEFF00ULL;
    populated.checksum = sum;
    populated.truncated_below = 900;
    EXPECT_EQ(CatalogSnapshotPointer::parse(populated.serialize()), populated);

    String bad_version = populated.serialize();
    bad_version[0] = static_cast<char>(CATALOG_FORMAT_VERSION + 1);
    EXPECT_EQ(errorCodeOf([&] { CatalogSnapshotPointer::parse(bad_version); }), ErrorCodes::UNKNOWN_FORMAT_VERSION);
    EXPECT_EQ(errorCodeOf([&] { CatalogSnapshotPointer::parse(populated.serialize() + "x"); }), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(errorCodeOf([&] { CatalogSnapshotPointer::parse(populated.serialize().substr(0, 3)); }), ErrorCodes::CORRUPTED_DATA);

    for (auto drop_state : {CatalogTableDropState::Live, CatalogTableDropState::Dropped, CatalogTableDropState::Purging})
    {
        CatalogDroppedRecord rec{drop_state, "queue-0000000042"};
        EXPECT_EQ(CatalogDroppedRecord::parse(rec.serialize()), rec);
    }
    CatalogDroppedRecord rec{CatalogTableDropState::Purging, "queue-0000000009"};
    String bad_drop = rec.serialize();
    bad_drop[0] = static_cast<char>(CATALOG_FORMAT_VERSION + 1);
    EXPECT_EQ(errorCodeOf([&] { CatalogDroppedRecord::parse(bad_drop); }), ErrorCodes::UNKNOWN_FORMAT_VERSION);
    String invalid_state = rec.serialize();
    invalid_state[1] = 99;
    EXPECT_EQ(errorCodeOf([&] { CatalogDroppedRecord::parse(invalid_state); }), ErrorCodes::CORRUPTED_DATA);
}

TEST(CatalogState, FullLifecycleAllGroupTypes)
{
    CatalogState state;
    EXPECT_FALSE(state.hasPosition());
    EXPECT_EQ(state.nextExpectedSequence(), 0ULL);

    /// 0: CREATE_TABLE at sequence 0.
    auto create_hdr = makeHeader(CatalogLogGroupType::CreateTable, "c0");
    create_hdr.metadata = "CREATE TABLE t (x UInt64) ENGINE = SharedCatalogMergeTree ORDER BY x";
    state.applyGroup(0, create_hdr);
    EXPECT_EQ(state.position(), 0ULL);
    EXPECT_EQ(state.metadata(), create_hdr.metadata);
    EXPECT_EQ(state.metadataVersion(), 0ULL);
    EXPECT_EQ(state.layoutVersion(), 0ULL);
    EXPECT_EQ(state.mutationFenceVersion(), 0ULL);
    EXPECT_EQ(state.tableFenceVersion(), 0ULL);

    /// 1..4: ADD_PARTS with 2 parts in "202612" and 1 part in "202611".
    auto add1 = makeHeader(CatalogLogGroupType::AddParts, "c1");
    add1.part_count = 3;
    add1.committing_blobset = makeUUID("bs1");
    auto p1 = makePart("p1", "202612");
    auto p2 = makePart("p2", "202612");
    auto p3 = makePart("p3", "202611");
    state.applyGroup(1, add1, std::array{p1, p2, p3});
    EXPECT_EQ(state.position(), 4ULL);
    EXPECT_EQ(state.activeParts().size(), 3UL);
    /// Sequence numbers of the part nodes are 2, 3, 4 -> block numbers 4, 6, 8.
    EXPECT_EQ(state.findActivePart(p1.part_uuid)->min_block, 4ULL);
    EXPECT_EQ(state.findActivePart(p2.part_uuid)->min_block, 6ULL);
    EXPECT_EQ(state.findActivePart(p3.part_uuid)->min_block, 8ULL);
    EXPECT_EQ(state.findActivePart(p3.part_uuid)->data_version, 8ULL);

    /// 5..6: REPLACE_PARTS (Merge) consuming p1 and p2 into m12.
    auto merge_hdr = makeHeader(CatalogLogGroupType::ReplaceParts, "c2");
    merge_hdr.part_count = 1;
    merge_hdr.replace_kind = CatalogReplaceKind::Merge;
    merge_hdr.source_parts = {p1.part_uuid, p2.part_uuid};
    auto m12 = makePart("m12", "202612", 0, 200);
    m12.has_explicit_range = true;
    m12.min_block = 4;
    m12.max_block = 6;
    m12.level = 1;
    m12.data_version = 6;
    state.applyGroup(5, merge_hdr, std::array{m12});
    EXPECT_EQ(state.position(), 6ULL);
    EXPECT_EQ(state.findActivePart(p1.part_uuid), nullptr);
    EXPECT_EQ(state.findActivePart(p2.part_uuid), nullptr);
    ASSERT_NE(state.findActivePart(m12.part_uuid), nullptr);
    EXPECT_EQ(state.findActivePart(m12.part_uuid)->level, 1U);
    EXPECT_EQ(state.pendingRemovals().at(p1.part_uuid).removal_position, 6ULL);
    EXPECT_FALSE(state.pendingRemovals().at(p1.part_uuid).covered_by_range_drop);

    /// 7..8: PATCH on "202611" linearized at P = 6 (version 2 * 6 + 1 = 13), in a patch partition `patch-<32-hex>-202611`.
    const String patch_partition = "patch-0123456789abcdef0123456789abcdef-202611";
    auto patch_hdr = makeHeader(CatalogLogGroupType::Patch, "c3");
    patch_hdr.part_count = 1;
    patch_hdr.patch_position = 6;
    patch_hdr.fence_versions = {{"202611", 1}};
    auto patch_part = makePart("patch1", patch_partition);
    patch_part.kind = CatalogPartKind::Patch;
    state.applyGroup(7, patch_hdr, std::array{patch_part});
    EXPECT_EQ(state.position(), 8ULL);
    EXPECT_EQ(state.patchFenceVersion("202611"), 1ULL);
    ASSERT_NE(state.findActivePart(patch_part.part_uuid), nullptr);
    EXPECT_EQ(state.findActivePart(patch_part.part_uuid)->data_version, 13ULL);

    /// 9: DROP_RANGE on "202611" bumps range fence 0 -> 1 and covers BOTH p3 and patch_part (patch partition of "202611"), leaving m12 untouched.
    auto drop_hdr = makeHeader(CatalogLogGroupType::DropRange, "c4");
    drop_hdr.fence_versions = {{"202611", 1}};
    state.applyGroup(9, drop_hdr);
    EXPECT_EQ(state.position(), 9ULL);
    EXPECT_EQ(state.rangeFenceVersion("202611"), 1ULL);
    EXPECT_EQ(state.rangeFenceVersion("202612"), std::nullopt);
    EXPECT_EQ(state.findActivePart(p3.part_uuid), nullptr);
    EXPECT_EQ(state.findActivePart(patch_part.part_uuid), nullptr);
    EXPECT_NE(state.findActivePart(m12.part_uuid), nullptr);
    EXPECT_TRUE(state.pendingRemovals().at(p3.part_uuid).covered_by_range_drop);
    EXPECT_TRUE(state.pendingRemovals().at(patch_part.part_uuid).covered_by_range_drop);

    /// 10..11: DROP_RANGE with a new part (`REPLACE PARTITION` on "202612"): drops m12 (max_block 6 < 20), adds r12 at seq 11 (block 22).
    auto replace_part_hdr = makeHeader(CatalogLogGroupType::DropRange, "c5");
    replace_part_hdr.part_count = 1;
    replace_part_hdr.fence_versions = {{"202612", 1}};
    auto r12 = makePart("r12", "202612");
    r12.has_explicit_range = true;
    r12.level = 2;
    state.applyGroup(10, replace_part_hdr, std::array{r12});
    EXPECT_EQ(state.position(), 11ULL);
    EXPECT_EQ(state.rangeFenceVersion("202612"), 1ULL);
    EXPECT_EQ(state.findActivePart(m12.part_uuid), nullptr);
    ASSERT_NE(state.findActivePart(r12.part_uuid), nullptr);
    EXPECT_EQ(state.findActivePart(r12.part_uuid)->min_block, 22ULL);
    EXPECT_EQ(state.findActivePart(r12.part_uuid)->level, 2U);

    /// 12: MUTATION on "202612" (version 24 > r12's data_version 22 -> pending).
    auto mut1 = makeHeader(CatalogLogGroupType::Mutation, "c6");
    mut1.mutation_commands = "UPDATE x = x + 1 WHERE 1";
    mut1.partition_filter = "202612";
    mut1.checked_metadata_version = 0;
    mut1.new_mutation_fence_version = 1;
    state.applyGroup(12, mut1);
    EXPECT_EQ(state.mutationFenceVersion(), 1ULL);
    ASSERT_TRUE(state.pendingMutations().contains(24ULL));

    /// 13..14: REPLACE_PARTS (Mutate) mutating r12 -> r12_mut with data_version 24 completes mutation 24 automatically.
    auto mut_exec = makeHeader(CatalogLogGroupType::ReplaceParts, "c7");
    mut_exec.part_count = 1;
    mut_exec.replace_kind = CatalogReplaceKind::Mutate;
    mut_exec.source_parts = {r12.part_uuid};
    auto r12_mut = makePart("r12_mut", "202612");
    r12_mut.has_explicit_range = true;
    r12_mut.min_block = 22;
    r12_mut.max_block = 22;
    r12_mut.level = 2;
    r12_mut.data_version = 24;
    state.applyGroup(13, mut_exec, std::array{r12_mut});
    EXPECT_TRUE(state.pendingMutations().empty());

    /// 15: Second MUTATION (version 30), then 16: KILL_MUTATION, then 17: repeated KILL_MUTATION (idempotent no-op).
    auto mut2 = makeHeader(CatalogLogGroupType::Mutation, "c8");
    mut2.mutation_commands = "DELETE WHERE x = 0";
    mut2.checked_metadata_version = 0;
    mut2.new_mutation_fence_version = 2;
    state.applyGroup(15, mut2);
    ASSERT_TRUE(state.pendingMutations().contains(30ULL));

    auto kill_hdr = makeHeader(CatalogLogGroupType::KillMutation, "c9");
    kill_hdr.killed_mutation_version = 30;
    state.applyGroup(16, kill_hdr);
    EXPECT_TRUE(state.pendingMutations().empty());
    state.applyGroup(17, kill_hdr);
    EXPECT_EQ(state.position(), 17ULL);

    /// 18: Metadata-only ALTER_METADATA; 19: layout-changing ALTER_METADATA with conversion commands (version 38).
    auto alter_meta = makeHeader(CatalogLogGroupType::AlterMetadata, "c10");
    alter_meta.alter_metadata = "CREATE TABLE t (x UInt64) ENGINE = SharedCatalogMergeTree ORDER BY x COMMENT 'v1'";
    alter_meta.new_metadata_version = 1;
    alter_meta.new_layout_version = 0;
    alter_meta.alter_mutation_fence_version = 2;
    state.applyGroup(18, alter_meta);
    EXPECT_EQ(state.metadataVersion(), 1ULL);
    EXPECT_EQ(state.layoutVersion(), 0ULL);
    EXPECT_EQ(state.lastConversionLayout(), 0ULL);

    auto alter_conv = makeHeader(CatalogLogGroupType::AlterMetadata, "c11");
    alter_conv.alter_metadata = "CREATE TABLE t (x UInt128) ENGINE = SharedCatalogMergeTree ORDER BY x";
    alter_conv.new_metadata_version = 2;
    alter_conv.new_layout_version = 1;
    alter_conv.alter_mutation_fence_version = 3;
    alter_conv.conversion_commands = "MODIFY COLUMN x UInt128";
    state.applyGroup(19, alter_conv);
    EXPECT_EQ(state.metadataVersion(), 2ULL);
    EXPECT_EQ(state.layoutVersion(), 1ULL);
    EXPECT_EQ(state.mutationFenceVersion(), 3ULL);
    EXPECT_EQ(state.lastConversionLayout(), 1ULL);
    ASSERT_TRUE(state.pendingMutations().contains(38ULL));
    EXPECT_TRUE(state.pendingMutations().at(38ULL).is_conversion);

    /// 20..21: Convert r12_mut to layout 1 (data_version 38), then 22: DETACH, then 23..24: ATTACH from detached.
    auto conv_exec = makeHeader(CatalogLogGroupType::ReplaceParts, "c12");
    conv_exec.part_count = 1;
    conv_exec.replace_kind = CatalogReplaceKind::Mutate;
    conv_exec.source_parts = {r12_mut.part_uuid};
    auto r12_v1 = makePart("r12_v1", "202612", /*layout_version=*/1);
    r12_v1.has_explicit_range = true;
    r12_v1.min_block = 22;
    r12_v1.max_block = 22;
    r12_v1.level = 2;
    r12_v1.data_version = 38;
    state.applyGroup(20, conv_exec, std::array{r12_v1});
    EXPECT_TRUE(state.pendingMutations().empty());

    const size_t removals_before_detach = state.pendingRemovals().size();
    auto detach_hdr = makeHeader(CatalogLogGroupType::Detach, "c13");
    detach_hdr.part_uuids = {r12_v1.part_uuid};
    detach_hdr.fence_versions = {{"202612", 1}};
    state.applyGroup(22, detach_hdr);
    EXPECT_TRUE(state.activeParts().empty());
    ASSERT_NE(state.findDetachedPart(r12_v1.part_uuid), nullptr);
    EXPECT_EQ(state.pendingRemovals().size(), removals_before_detach);
    EXPECT_EQ(state.patchFenceVersion("202612"), 1ULL);

    /// Table-wide TRUNCATE (23) does not touch detached parts and preserves partition range fences.
    auto trunc_hdr = makeHeader(CatalogLogGroupType::DropRange, "c14");
    trunc_hdr.table_wide_drop = true;
    trunc_hdr.new_table_fence_version = 1;
    state.applyGroup(23, trunc_hdr);
    EXPECT_EQ(state.tableFenceVersion(), 1ULL);
    EXPECT_EQ(state.rangeFenceVersion("202612"), 1ULL);
    EXPECT_NE(state.findDetachedPart(r12_v1.part_uuid), nullptr);

    /// 24..25: ATTACH from detached re-adds under a new UUID with block 2 * 25 = 50 and preserves source level 2.
    auto attach_hdr = makeHeader(CatalogLogGroupType::Attach, "c15");
    attach_hdr.part_count = 1;
    attach_hdr.attach_source = CatalogAttachSource::Detached;
    attach_hdr.detached_sources = {r12_v1.part_uuid};
    auto reattached = makePart("r12_reattached", "202612", /*layout_version=*/1);
    state.applyGroup(24, attach_hdr, std::array{reattached});
    EXPECT_EQ(state.findDetachedPart(r12_v1.part_uuid), nullptr);
    EXPECT_EQ(state.pendingRemovals().at(r12_v1.part_uuid).removal_position, 25ULL);
    ASSERT_NE(state.findActivePart(reattached.part_uuid), nullptr);
    EXPECT_EQ(state.findActivePart(reattached.part_uuid)->min_block, 50ULL);
    EXPECT_EQ(state.findActivePart(reattached.part_uuid)->level, 2U);

    /// 26: REPLACE_PARTS (DropPart) drops reattached without bumping fences.
    auto drop_part_hdr = makeHeader(CatalogLogGroupType::ReplaceParts, "c16");
    drop_part_hdr.part_count = 0;
    drop_part_hdr.replace_kind = CatalogReplaceKind::DropPart;
    drop_part_hdr.source_parts = {reattached.part_uuid};
    state.applyGroup(26, drop_part_hdr);
    EXPECT_TRUE(state.activeParts().empty());
    EXPECT_EQ(state.rangeFenceVersion("202612"), 1ULL);

    const auto basis = state.commitBasis();
    EXPECT_EQ(basis.position, 26ULL);
    EXPECT_EQ(basis.metadata_version, 2ULL);
    EXPECT_EQ(basis.layout_version, 1ULL);
    EXPECT_EQ(basis.mutation_fence_version, 3ULL);
    EXPECT_EQ(basis.table_fence_version, 1ULL);
    EXPECT_EQ(basis.rangeFenceVersion("202612"), 1ULL);
    EXPECT_EQ(basis.rangeFenceVersion("never-dropped"), std::nullopt);
}

TEST(CatalogState, SnapshotRoundTripAndSequenceBeyondTenDigits)
{
    /// Initialize from a snapshot past 10^10 (where string order of entry names diverges from numeric order).
    const UInt64 base_pos = 10000000005ULL;
    CatalogSnapshotData snap;
    snap.position = base_pos;
    snap.metadata = "CREATE TABLE t (x UInt64) ENGINE = SharedCatalogMergeTree ORDER BY x";
    snap.metadata_version = 3;
    snap.layout_version = 2;
    snap.mutation_fence_version = 4;
    snap.table_fence_version = 1;
    snap.last_conversion_layout = 2;
    snap.range_fences["202612"] = 5;

    auto existing = makePart("existing", "202612", 2);
    existing.deriveFromSequence(base_pos, 0);
    existing.has_explicit_range = true;
    snap.active_parts.emplace(existing.part_uuid, existing);
    snap.pending_removals.emplace(
        makeUUID("old-removed"),
        CatalogRemovedPart{makeUUID("old-removed"), "202612", base_pos - 1, false, {makeUUID("bs-old")}});

    CatalogState node_a = CatalogState::fromSnapshot(snap);
    CatalogState node_b = CatalogState::fromSnapshot(snap);

    /// GC collection of pending_removals on node_a must not change the shared state checksum (protocol section 5.4).
    node_a.markPartCollected(makeUUID("old-removed"));
    EXPECT_EQ(node_a.checksum(), node_b.checksum());
    EXPECT_TRUE(node_a.sharedStateEquals(node_b));

    auto add_hdr = makeHeader(CatalogLogGroupType::AddParts, "c-big");
    add_hdr.part_count = 1;
    auto big_part = makePart("big-part", "202612", 2);
    node_a.applyGroup(base_pos + 1, add_hdr, std::array{big_part});
    node_b.applyGroup(base_pos + 1, add_hdr, std::array{big_part});

    EXPECT_EQ(node_a.position(), base_pos + 2);
    EXPECT_EQ(node_a.findActivePart(big_part.part_uuid)->min_block, 2 * (base_pos + 2));
    EXPECT_EQ(node_a.checksum(), node_b.checksum());
}

#ifndef DEBUG_OR_SANITIZER_BUILD
/// `LOGICAL_ERROR` aborts in debug/sanitizer builds (`Exception.cpp`); in release builds it throws `Exception`
/// while `CatalogState` skips the violating group identically on all nodes (design section 5.5, protocol section 5.3).
TEST(CatalogState, DefenseInDepthOnReplacePartsAndConvergentSkip)
{
    CatalogState node_1;
    CatalogState node_2;

    auto create_hdr = makeHeader(CatalogLogGroupType::CreateTable, "c0");
    create_hdr.metadata = "CREATE TABLE t (x UInt64) ENGINE = SharedCatalogMergeTree ORDER BY x";
    node_1.applyGroup(0, create_hdr);
    node_2.applyGroup(0, create_hdr);

    auto add_hdr = makeHeader(CatalogLogGroupType::AddParts, "c1");
    add_hdr.part_count = 2;
    auto p_active = makePart("p_active", "202612");
    auto p_to_detach = makePart("p_to_detach", "202612");
    node_1.applyGroup(1, add_hdr, std::array{p_active, p_to_detach});
    node_2.applyGroup(1, add_hdr, std::array{p_active, p_to_detach});

    /// Detach `p_to_detach` at seq 4.
    auto detach_hdr = makeHeader(CatalogLogGroupType::Detach, "c2");
    detach_hdr.part_uuids = {p_to_detach.part_uuid};
    detach_hdr.fence_versions = {{"202612", 1}};
    node_1.applyGroup(4, detach_hdr);
    node_2.applyGroup(4, detach_hdr);

    /// 1) REPLACE_PARTS referencing an unknown source UUID -> LOGICAL_ERROR, group 5..6 skipped identically,
    /// `p_active` remains active and `bogus_res` is not added.
    auto bad_unknown = makeHeader(CatalogLogGroupType::ReplaceParts, "bad1");
    bad_unknown.part_count = 1;
    bad_unknown.replace_kind = CatalogReplaceKind::Merge;
    bad_unknown.source_parts = {p_active.part_uuid, makeUUID("missing-part")};
    auto bogus_res = makePart("bogus_res", "202612");
    bogus_res.has_explicit_range = true;
    bogus_res.min_block = 4;
    bogus_res.max_block = 6;
    bogus_res.level = 1;
    bogus_res.data_version = 6;

    EXPECT_EQ(errorCodeOf([&] { node_1.applyGroup(5, bad_unknown, std::array{bogus_res}); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(errorCodeOf([&] { node_2.applyGroup(5, bad_unknown, std::array{bogus_res}); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(node_1.position(), 6ULL);
    EXPECT_EQ(node_1.skippedGroupsCount(), 1ULL);
    EXPECT_NE(node_1.findActivePart(p_active.part_uuid), nullptr);
    EXPECT_EQ(node_1.findActivePart(bogus_res.part_uuid), nullptr);
    EXPECT_FALSE(node_1.isPartKnown(bogus_res.part_uuid));

    /// 2) REPLACE_PARTS referencing a detached source part (`p_to_detach`) -> LOGICAL_ERROR, group 7..8 skipped.
    auto bad_detached = makeHeader(CatalogLogGroupType::ReplaceParts, "bad2");
    bad_detached.part_count = 1;
    bad_detached.replace_kind = CatalogReplaceKind::Merge;
    bad_detached.source_parts = {p_active.part_uuid, p_to_detach.part_uuid};
    EXPECT_EQ(errorCodeOf([&] { node_1.applyGroup(7, bad_detached, std::array{bogus_res}); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(errorCodeOf([&] { node_2.applyGroup(7, bad_detached, std::array{bogus_res}); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(node_1.position(), 8ULL);
    EXPECT_EQ(node_1.skippedGroupsCount(), 2ULL);

    /// 3) Valid DROP_RANGE at seq 9 covers `p_active`, then REPLACE_PARTS at 10 referencing covered `p_active` -> LOGICAL_ERROR, skipped.
    auto drop_hdr = makeHeader(CatalogLogGroupType::DropRange, "c3");
    drop_hdr.fence_versions = {{"202612", 1}};
    node_1.applyGroup(9, drop_hdr);
    node_2.applyGroup(9, drop_hdr);

    auto bad_covered = makeHeader(CatalogLogGroupType::ReplaceParts, "bad3");
    bad_covered.part_count = 0;
    bad_covered.replace_kind = CatalogReplaceKind::DropPart;
    bad_covered.source_parts = {p_active.part_uuid};
    EXPECT_EQ(errorCodeOf([&] { node_1.applyGroup(10, bad_covered); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(errorCodeOf([&] { node_2.applyGroup(10, bad_covered); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(node_1.position(), 10ULL);

    /// 4) Known UUID re-added in ADD_PARTS (11..12), wrong DROP_RANGE fence version (13), PATCH with P >= s (14..15).
    auto dup_add = makeHeader(CatalogLogGroupType::AddParts, "bad4");
    dup_add.part_count = 1;
    EXPECT_EQ(errorCodeOf([&] { node_1.applyGroup(11, dup_add, std::array{p_active}); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(errorCodeOf([&] { node_2.applyGroup(11, dup_add, std::array{p_active}); }), ErrorCodes::LOGICAL_ERROR);

    auto bad_fence = makeHeader(CatalogLogGroupType::DropRange, "bad5");
    bad_fence.fence_versions = {{"202612", 99}};
    EXPECT_EQ(errorCodeOf([&] { node_1.applyGroup(13, bad_fence); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(errorCodeOf([&] { node_2.applyGroup(13, bad_fence); }), ErrorCodes::LOGICAL_ERROR);

    auto bad_patch = makeHeader(CatalogLogGroupType::Patch, "bad6");
    bad_patch.part_count = 1;
    bad_patch.patch_position = 14; /// P >= s (14 >= 14) violates P < s
    bad_patch.fence_versions = {{"202612", 2}};
    auto patch_p = makePart("patch_p", "patch-0123456789abcdef0123456789abcdef-202612");
    patch_p.kind = CatalogPartKind::Patch;
    EXPECT_EQ(errorCodeOf([&] { node_1.applyGroup(14, bad_patch, std::array{patch_p}); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(errorCodeOf([&] { node_2.applyGroup(14, bad_patch, std::array{patch_p}); }), ErrorCodes::LOGICAL_ERROR);

    /// 5) Subsequent valid ADD_PARTS at 16..17 applies cleanly, and both nodes have identical state and checksum.
    auto good_add = makeHeader(CatalogLogGroupType::AddParts, "c4");
    good_add.part_count = 1;
    auto fresh_part = makePart("fresh_part", "202612");
    node_1.applyGroup(16, good_add, std::array{fresh_part});
    node_2.applyGroup(16, good_add, std::array{fresh_part});

    EXPECT_EQ(node_1.position(), 17ULL);
    EXPECT_EQ(node_1.skippedGroupsCount(), 6ULL);
    EXPECT_NE(node_1.findActivePart(fresh_part.part_uuid), nullptr);
    EXPECT_TRUE(node_1.sharedStateEquals(node_2));
    EXPECT_EQ(node_1.checksum(), node_2.checksum());
    EXPECT_EQ(node_1.skippedGroups(), node_2.skippedGroups());
}
#endif

TEST(CatalogLogTailer, TailsWithExistsWatchOnNextNodeNeverListOnLog)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();

    auto [tailer_zk, tailer_spy] = harness.newSession();
    /// Set `watch_fallback_poll_ms_ = 0` so wakeups come strictly from Keeper watches with zero fallback polling.
    CatalogLogTailer tailer(
        harness.table_paths,
        [zk = tailer_zk]() { return zk; },
        {},
        /*retry_backoff_ms_=*/50,
        {},
        /*watch_fallback_poll_ms_=*/0);
    tailer.start();

    ASSERT_EQ(tailer.waitForPosition(0, 5000), CatalogWaitResult::Reached);

    /// Commit a 3-part ADD_PARTS group (header at 1, parts at 2, 3, 4 -> end_seq = 4).
    auto p1 = makePart("w1", "202612");
    auto p2 = makePart("w2", "202612");
    auto p3 = makePart("w3", "202612");
    auto [h1, e1] = harness.commitGroup(
        makeHeader(CatalogLogGroupType::AddParts, "cw1"),
        VectorWithMemoryTracking<CatalogPartRecord>{p1, p2, p3});
    EXPECT_EQ(h1, 1ULL);
    EXPECT_EQ(e1, 4ULL);
    ASSERT_EQ(tailer.waitForPosition(4, 5000), CatalogWaitResult::Reached);

    /// Commit a REPLACE_PARTS merge group (header at 5, result part at 6 -> end_seq = 6).
    auto merge_hdr = makeHeader(CatalogLogGroupType::ReplaceParts, "cw2");
    merge_hdr.replace_kind = CatalogReplaceKind::Merge;
    merge_hdr.source_parts = {p1.part_uuid, p2.part_uuid};
    auto m12 = makePart("wm12", "202612");
    m12.has_explicit_range = true;
    m12.min_block = 4;
    m12.max_block = 6;
    m12.level = 1;
    m12.data_version = 6;
    auto [h2, e2] = harness.commitGroup(merge_hdr, VectorWithMemoryTracking<CatalogPartRecord>{m12});
    EXPECT_EQ(h2, 5ULL);
    EXPECT_EQ(e2, 6ULL);
    ASSERT_EQ(tailer.waitForPosition(6, 5000), CatalogWaitResult::Reached);

    /// Commit a 0-part DROP_RANGE group at 7.
    auto drop_hdr = makeHeader(CatalogLogGroupType::DropRange, "cw3");
    drop_hdr.fence_versions = {{"202612", 1}};
    auto [h3, e3] = harness.commitGroup(drop_hdr);
    EXPECT_EQ(h3, 7ULL);
    EXPECT_EQ(e3, 7ULL);
    ASSERT_EQ(tailer.waitForPosition(7, 5000), CatalogWaitResult::Reached);

    tailer.stop();

    const CatalogState final_state = tailer.stateSnapshot();
    EXPECT_TRUE(final_state.activeParts().empty());
    EXPECT_EQ(final_state.rangeFenceVersion("202612"), 1ULL);

    /// Verify watch discipline: ZERO `list` / `getChildren` calls, and `exists` watches on `T/log/entry-*`
    /// were placed only on group boundaries (never on interior part nodes 2, 3, 4, or 6).
    std::lock_guard lock(tailer_spy->mutex);
    EXPECT_TRUE(tailer_spy->list_paths.empty());

    bool saw_entry_watch = false;
    for (const auto & watched : tailer_spy->exists_watched_paths)
    {
        if (watched.starts_with(harness.table_paths.log() + "/"))
        {
            saw_entry_watch = true;
            const UInt64 seq = CatalogPaths::parseLogEntrySequence(watched.substr(harness.table_paths.log().size() + 1));
            EXPECT_TRUE(seq == 1 || seq == 5 || seq == 7 || seq == 8) << "Unexpected exists watch on interior sequence " << seq;
        }
    }
    EXPECT_TRUE(saw_entry_watch);
    EXPECT_FALSE(tailer_spy->get_watched_paths.empty());
}

TEST(CatalogLogTailer, WholeGroupApplicationRejectsPartialGroupsAndDetectsMidGroupTruncation)
{
    /// Case A: a partial group (header declares 2 part nodes, only 1 part node exists, no truncation) fails closed
    /// without applying any part of the incomplete group.
    {
        SharedKeeperHarness harness;
        harness.bootstrapTable();

        CatalogLogHeader partial_hdr = makeHeader(CatalogLogGroupType::AddParts, "partial");
        partial_hdr.part_count = 2;
        auto p1 = makePart("part_only_1", "202612");
        harness.writer_zk->create(
            harness.table_paths.logEntryPrefix(), partial_hdr.serialize(), zkutil::CreateMode::PersistentSequential);
        harness.writer_zk->create(
            harness.table_paths.logEntryPrefix(), p1.serialize(), zkutil::CreateMode::PersistentSequential);

        auto [tailer_zk, _] = harness.newSession();
        CatalogLogTailer tailer(harness.table_paths, [zk = tailer_zk]() { return zk; });
        EXPECT_EQ(errorCodeOf([&] { tailer.pollOnce(); }), ErrorCodes::CORRUPTED_DATA);
        EXPECT_EQ(tailer.status(), CatalogTailerStatus::FailedClosed);
        EXPECT_EQ(tailer.appliedPosition(), 0ULL);
        EXPECT_TRUE(tailer.stateSnapshot().activeParts().empty());
    }

    /// Case B: header exists at seq 1 (part_count = 2), part node seq 2 was removed by concurrent truncation
    /// (`truncated_below = 4` in `T/snapshot`). State stays untouched at 0 and status becomes `Truncated`.
    {
        SharedKeeperHarness harness;
        harness.bootstrapTable();

        auto p1 = makePart("trunc_p1", "202612");
        auto p2 = makePart("trunc_p2", "202612");
        harness.commitGroup(
            makeHeader(CatalogLogGroupType::AddParts, "trunc_g1"),
            VectorWithMemoryTracking<CatalogPartRecord>{p1, p2});

        auto [tailer_zk, _] = harness.newSession();
        CatalogLogTailer tailer(harness.table_paths, [zk = tailer_zk]() { return zk; });

        /// Apply only entry-0 first by removing entry-2 after updating `T/snapshot.truncated_below = 4`.
        /// First start from an already-initialized state at position 0.
        CatalogState state_at_0;
        auto create_hdr = makeHeader(CatalogLogGroupType::CreateTable, "c0");
        create_hdr.metadata = "CREATE TABLE t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k";
        state_at_0.applyGroup(0, create_hdr);
        tailer.resetFromState(state_at_0);

        CatalogSnapshotPointer truncated_ptr;
        truncated_ptr.position = 3;
        truncated_ptr.root = "snapshots/t/3/root";
        truncated_ptr.truncated_below = 4;
        harness.writer_zk->set(harness.table_paths.snapshot(), truncated_ptr.serialize());
        harness.writer_zk->remove(harness.table_paths.logEntry(2));

        EXPECT_EQ(tailer.pollOnce(), CatalogTailerStatus::Truncated);
        EXPECT_EQ(tailer.appliedPosition(), 0ULL);
        EXPECT_TRUE(tailer.stateSnapshot().activeParts().empty());
    }
}

TEST(CatalogLogTailer, LostWatchRecoveryViaFailPointAndWatchDrop)
{
    struct FailPointGuard
    {
        ~FailPointGuard() { FailPointInjection::disableFailPoint("scmt_catalog_tailer_drop_watch"); }
    } fp_guard;

    /// 1) Inject lost watches through `FailPoint.cpp` (`scmt_catalog_tailer_drop_watch`): neither `T/log/entry-<next_seq>`
    /// nor `T/snapshot` registers a Keeper watch, yet bounded fallback re-checks and `syncAndApplyToTip` catch up
    /// atomically and detect truncation without stalling or losing groups.
    {
        SharedKeeperHarness harness;
        harness.bootstrapTable();
        FailPointInjection::enableFailPoint("scmt_catalog_tailer_drop_watch");

        auto [tailer_zk, tailer_spy] = harness.newSession();
        CatalogLogTailer tailer(
            harness.table_paths,
            [zk = tailer_zk]() { return zk; },
            {},
            /*retry_backoff_ms_=*/5,
            {},
            /*watch_fallback_poll_ms_=*/25);
        tailer.start();
        ASSERT_EQ(tailer.waitForPosition(0, 5000), CatalogWaitResult::Reached);

        auto p1 = makePart("lw_fp_1", "202612");
        auto p2 = makePart("lw_fp_2", "202612");
        harness.commitGroup(
            makeHeader(CatalogLogGroupType::AddParts, "lw_fp_c1"),
            VectorWithMemoryTracking<CatalogPartRecord>{p1, p2});
        ASSERT_EQ(tailer.waitForPosition(3, 5000), CatalogWaitResult::Reached);
        EXPECT_EQ(tailer.stateSnapshot().activeParts().size(), 2UL);

        /// Confirm the failpoint genuinely dropped every watch registration, and still zero `list` calls were made.
        {
            std::lock_guard lock(tailer_spy->mutex);
            EXPECT_TRUE(tailer_spy->exists_watched_paths.empty());
            EXPECT_TRUE(tailer_spy->get_watched_paths.empty());
            EXPECT_TRUE(tailer_spy->list_paths.empty());
        }

        /// Advance `T/snapshot.truncated_below` past `applied + 1` (4 < 6) while watches are still dropped:
        /// truncation is still detected through `T/snapshot`.
        CatalogSnapshotPointer snap_ptr;
        snap_ptr.position = 6;
        snap_ptr.root = "snapshots/t/6/root";
        snap_ptr.truncated_below = 6;
        harness.writer_zk->set(harness.table_paths.snapshot(), snap_ptr.serialize());
        ASSERT_TRUE(tailer.waitForStatus(CatalogTailerStatus::Truncated, 5000));
        tailer.stop();
        FailPointInjection::disableFailPoint("scmt_catalog_tailer_drop_watch");
    }

    /// 2) Inject a Keeper-side dropped watch (`SpySessionControl::drop_watches = true`) and verify both
    /// `syncAndApplyToTip` and background recovery apply multi-part groups cleanly.
    {
        SharedKeeperHarness harness;
        harness.bootstrapTable();

        auto [tailer_zk, tailer_spy] = harness.newSession();
        {
            std::lock_guard lock(tailer_spy->mutex);
            tailer_spy->drop_watches = true;
        }
        CatalogLogTailer tailer(
            harness.table_paths,
            [zk = tailer_zk]() { return zk; },
            {},
            /*retry_backoff_ms_=*/5,
            {},
            /*watch_fallback_poll_ms_=*/25);
        tailer.start();
        ASSERT_EQ(tailer.waitForPosition(0, 5000), CatalogWaitResult::Reached);

        auto p1 = makePart("lw_spy_1", "202612");
        auto p2 = makePart("lw_spy_2", "202612");
        harness.commitGroup(
            makeHeader(CatalogLogGroupType::AddParts, "lw_spy_c1"),
            VectorWithMemoryTracking<CatalogPartRecord>{p1, p2});
        ASSERT_EQ(tailer.waitForPosition(3, 5000), CatalogWaitResult::Reached);

        auto p3 = makePart("lw_spy_3", "202612");
        harness.commitGroup(
            makeHeader(CatalogLogGroupType::AddParts, "lw_spy_c2"),
            VectorWithMemoryTracking<CatalogPartRecord>{p3});
        EXPECT_EQ(tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);
        EXPECT_EQ(tailer.appliedPosition(), 5ULL);
        EXPECT_EQ(tailer.stateSnapshot().activeParts().size(), 3UL);
        tailer.stop();
    }
}

TEST(CatalogLogTailer, SessionExpiryMidGroupViaFailPointAndInjectedKeeperExpiry)
{
    struct FailPointGuard
    {
        ~FailPointGuard() { FailPointInjection::disableFailPoint("scmt_catalog_tailer_expire_mid_group"); }
    } fp_guard;

    /// 1) Failpoint `scmt_catalog_tailer_expire_mid_group` expires the Keeper session right after reading the header
    /// of a 3-part `ADD_PARTS` group (`1..4`) and before reading/applying its part nodes.
    {
        SharedKeeperHarness harness;
        harness.bootstrapTable();

        std::atomic<UInt64> sessions_created{0};
        CatalogLogTailer tailer(
            harness.table_paths,
            [&]()
            {
                sessions_created.fetch_add(1, std::memory_order_relaxed);
                return harness.newSession().first;
            },
            {},
            /*retry_backoff_ms_=*/5,
            {},
            /*watch_fallback_poll_ms_=*/0);

        EXPECT_EQ(tailer.pollOnce(), CatalogTailerStatus::Running);
        ASSERT_EQ(tailer.appliedPosition(), 0ULL);

        auto p1 = makePart("exp_fp_1", "202612");
        auto p2 = makePart("exp_fp_2", "202612");
        auto p3 = makePart("exp_fp_3", "202612");
        harness.commitGroup(
            makeHeader(CatalogLogGroupType::AddParts, "exp_fp_c1"),
            VectorWithMemoryTracking<CatalogPartRecord>{p1, p2, p3});

        FailPointInjection::enableFailPoint("scmt_catalog_tailer_expire_mid_group");
        EXPECT_THROW(tailer.pollOnce(), Coordination::Exception);

        /// Whole-group invariant: zero parts of group `1..4` were applied when the session expired mid-group.
        EXPECT_EQ(tailer.appliedPosition(), 0ULL);
        EXPECT_TRUE(tailer.stateSnapshot().activeParts().empty());

        /// Next pass re-establishes a new session, re-reads `T/snapshot`, and applies all 3 parts atomically.
        EXPECT_EQ(tailer.pollOnce(), CatalogTailerStatus::Running);
        EXPECT_EQ(tailer.sessionReestablishments(), 1ULL);
        EXPECT_EQ(tailer.appliedPosition(), 4ULL);
        EXPECT_EQ(tailer.stateSnapshot().activeParts().size(), 3UL);
    }

    /// 2) Injected `ZSESSIONEXPIRED` on the interior part-node read `entry-0000000003` of group `1..4` while the
    /// background tailer is running: partial group is discarded, new session checks `T/snapshot` and applies `1..4`.
    {
        SharedKeeperHarness harness;
        harness.bootstrapTable();

        auto p1 = makePart("exp_spy_1", "202612");
        auto p2 = makePart("exp_spy_2", "202612");
        auto p3 = makePart("exp_spy_3", "202612");
        harness.commitGroup(
            makeHeader(CatalogLogGroupType::AddParts, "exp_spy_c1"),
            VectorWithMemoryTracking<CatalogPartRecord>{p1, p2, p3});

        std::atomic<UInt64> sessions_created{0};
        CatalogLogTailer tailer(
            harness.table_paths,
            [&]()
            {
                const UInt64 idx = sessions_created.fetch_add(1, std::memory_order_relaxed);
                auto [zk, spy] = harness.newSession();
                if (idx == 0)
                {
                    std::lock_guard lock(spy->mutex);
                    spy->expire_next_get_or_multi = true;
                    spy->fail_on_path_substring = "entry-0000000003";
                }
                return zk;
            },
            {},
            /*retry_backoff_ms_=*/5,
            {},
            /*watch_fallback_poll_ms_=*/0);

        tailer.start();
        ASSERT_EQ(tailer.waitForPosition(4, 5000), CatalogWaitResult::Reached);
        tailer.stop();

        EXPECT_EQ(sessions_created.load(), 2ULL);
        EXPECT_EQ(tailer.sessionReestablishments(), 1ULL);
        EXPECT_EQ(tailer.stateSnapshot().activeParts().size(), 3UL);
    }
}

TEST(CatalogLogTailer, TruncationDetectionViaWatchAndSessionReestablishment)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();

    auto p1 = makePart("tp1", "202612");
    harness.commitGroup(makeHeader(CatalogLogGroupType::AddParts, "tc1"), VectorWithMemoryTracking<CatalogPartRecord>{p1});

    std::mutex session_mutex;
    auto [initial_zk, initial_spy] = harness.newSession();
    zkutil::ZooKeeperPtr current_zk = initial_zk;

    CatalogLogTailer tailer(
        harness.table_paths,
        [&]()
        {
            std::lock_guard lock(session_mutex);
            return current_zk;
        },
        {},
        /*retry_backoff_ms_=*/5);
    tailer.start();
    ASSERT_EQ(tailer.waitForPosition(2, 5000), CatalogWaitResult::Reached);

    /// Commit two more groups (`3..4` and `5..6`), then simulate the tailer losing its session BEFORE reading them,
    /// while GC publishes a snapshot at 6 and truncates below 5 (`applied + 1 = 3 < 5`).
    initial_spy->expireSession();

    auto p2 = makePart("tp2", "202612");
    auto p3 = makePart("tp3", "202612");
    harness.commitGroup(makeHeader(CatalogLogGroupType::AddParts, "tc2"), VectorWithMemoryTracking<CatalogPartRecord>{p2});
    harness.commitGroup(makeHeader(CatalogLogGroupType::AddParts, "tc3"), VectorWithMemoryTracking<CatalogPartRecord>{p3});

    CatalogSnapshotPointer snap_ptr;
    snap_ptr.position = 6;
    snap_ptr.root = "snapshots/t/6/root";
    snap_ptr.truncated_below = 5;
    harness.writer_zk->set(harness.table_paths.snapshot(), snap_ptr.serialize());
    harness.writer_zk->remove(harness.table_paths.logEntry(3));
    harness.writer_zk->remove(harness.table_paths.logEntry(4));

    /// Provide a re-established Keeper session; protocol section 10.6 requires reading `T/snapshot` upon session
    /// re-establishment and transitioning to `Truncated`.
    auto [reconnected_zk, _] = harness.newSession();
    {
        std::lock_guard lock(session_mutex);
        current_zk = reconnected_zk;
    }
    tailer.notify();

    ASSERT_TRUE(tailer.waitForSessionReestablishments(1, 5000));
    ASSERT_TRUE(tailer.waitForStatus(CatalogTailerStatus::Truncated, 5000));
    ASSERT_TRUE(tailer.latestSnapshot().has_value());
    EXPECT_EQ(tailer.latestSnapshot()->truncated_below, 5ULL);

    /// Simulate reloading snapshot at position 6 (`resetFromState`), then committing group `7..8` and verifying
    /// the tailer resumes tailing from sequence 7.
    CatalogSnapshotData reloaded_snap;
    reloaded_snap.position = 6;
    reloaded_snap.metadata = "CREATE TABLE t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k";
    p1.deriveFromSequence(2);
    p1.has_explicit_range = true;
    p2.deriveFromSequence(4);
    p2.has_explicit_range = true;
    p3.deriveFromSequence(6);
    p3.has_explicit_range = true;
    reloaded_snap.active_parts.emplace(p1.part_uuid, p1);
    reloaded_snap.active_parts.emplace(p2.part_uuid, p2);
    reloaded_snap.active_parts.emplace(p3.part_uuid, p3);

    tailer.resetFromState(CatalogState::fromSnapshot(reloaded_snap));
    auto p4 = makePart("tp4", "202612");
    harness.commitGroup(makeHeader(CatalogLogGroupType::AddParts, "tc4"), VectorWithMemoryTracking<CatalogPartRecord>{p4});
    ASSERT_EQ(tailer.waitForPosition(8, 5000), CatalogWaitResult::Reached);
    EXPECT_EQ(tailer.status(), CatalogTailerStatus::Running);
    EXPECT_EQ(tailer.stateSnapshot().activeParts().size(), 4UL);

    /// Now trigger truncation purely through the live `T/snapshot` watch while the session stays connected
    /// (`applied = 8`, `truncated_below = 10` -> `8 + 1 < 10`).
    snap_ptr.position = 10;
    snap_ptr.truncated_below = 10;
    harness.writer_zk->set(harness.table_paths.snapshot(), snap_ptr.serialize());
    ASSERT_TRUE(tailer.waitForStatus(CatalogTailerStatus::Truncated, 5000));

    tailer.stop();
}

TEST(CatalogLogTailer, PurgeDetectionViaDroppedWatchAndMissingNodes)
{
    /// 1) `T/dropped` transitions: absent -> `Dropped` (stays `Running`, upgrades watch to data watch) -> `Purging` (`Purging`).
    {
        SharedKeeperHarness harness;
        harness.bootstrapTable();

        auto [tailer_zk, _] = harness.newSession();
        CatalogLogTailer tailer(harness.table_paths, [zk = tailer_zk]() { return zk; });
        tailer.start();
        ASSERT_EQ(tailer.waitForPosition(0, 5000), CatalogWaitResult::Reached);

        CatalogDroppedRecord dropped{CatalogTableDropState::Dropped, "entry-0000000001"};
        harness.writer_zk->create(harness.table_paths.dropped(), dropped.serialize(), zkutil::CreateMode::Persistent);

        /// Commit an insert while table is `Dropped` (not yet `Purging`): tailer continues applying.
        auto p1 = makePart("dp1", "202612");
        harness.commitGroup(makeHeader(CatalogLogGroupType::AddParts, "dc1"), VectorWithMemoryTracking<CatalogPartRecord>{p1});
        ASSERT_EQ(tailer.waitForPosition(2, 5000), CatalogWaitResult::Reached);
        EXPECT_EQ(tailer.status(), CatalogTailerStatus::Running);

        /// Point of no return (`M-TABLE-PURGE` step 1): `T/dropped` becomes `Purging`.
        CatalogDroppedRecord purging{CatalogTableDropState::Purging, "entry-0000000001"};
        harness.writer_zk->set(harness.table_paths.dropped(), purging.serialize());
        ASSERT_TRUE(tailer.waitForStatus(CatalogTailerStatus::Purging, 5000));
        tailer.stop();
    }

    /// 2) Missing `T/log` (`M-TABLE-PURGE` step 2) stops the tailer with `Purging`.
    {
        SharedKeeperHarness harness;
        harness.bootstrapTable();
        harness.writer_zk->remove(harness.table_paths.logEntry(0));
        harness.writer_zk->remove(harness.table_paths.log());

        auto [tailer_zk, _] = harness.newSession();
        CatalogLogTailer tailer(harness.table_paths, [zk = tailer_zk]() { return zk; });
        EXPECT_EQ(tailer.pollOnce(), CatalogTailerStatus::Purging);
    }
}

#ifndef DEBUG_OR_SANITIZER_BUILD
TEST(CatalogLogTailer, RegisteredCommitIdResolutionAndDefenseInDepthSkip)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();

    auto [zk_a, _1] = harness.newSession();
    auto [zk_b, _2] = harness.newSession();
    CatalogLogTailer tailer_a(harness.table_paths, [zk = zk_a]() { return zk; });
    CatalogLogTailer tailer_b(harness.table_paths, [zk = zk_b]() { return zk; });

    const UUID bad_commit_id = makeUUID("commit-bad-replace");
    const UUID good_commit_id = makeUUID("commit-good-add");
    tailer_a.registerCommitId(bad_commit_id);
    tailer_a.registerCommitId(good_commit_id);

    /// Commit a violating `REPLACE_PARTS` (source part does not exist) followed by a valid `ADD_PARTS`.
    CatalogLogHeader bad_replace = makeHeader(CatalogLogGroupType::ReplaceParts, "unused");
    bad_replace.commit_id = bad_commit_id;
    bad_replace.replace_kind = CatalogReplaceKind::DropPart;
    bad_replace.source_parts = {makeUUID("nonexistent-part")};
    harness.commitGroup(bad_replace);

    CatalogLogHeader good_add = makeHeader(CatalogLogGroupType::AddParts, "unused");
    good_add.commit_id = good_commit_id;
    auto p1 = makePart("res_p1", "202612");
    auto [_, good_end] = harness.commitGroup(good_add, VectorWithMemoryTracking<CatalogPartRecord>{p1});

    EXPECT_EQ(tailer_a.syncAndApplyToTip(), CatalogTailerStatus::Running);
    EXPECT_EQ(tailer_b.syncAndApplyToTip(), CatalogTailerStatus::Running);

    /// Violating commit was skipped (not reported as applied), valid commit was applied and reported.
    EXPECT_EQ(tailer_a.lookupRegisteredCommit(bad_commit_id), std::nullopt);
    EXPECT_EQ(tailer_a.lookupRegisteredCommit(good_commit_id), good_end);

    const auto state_a = tailer_a.stateSnapshot();
    const auto state_b = tailer_b.stateSnapshot();
    EXPECT_EQ(state_a.skippedGroupsCount(), 1ULL);
    EXPECT_TRUE(state_a.sharedStateEquals(state_b));
    EXPECT_EQ(state_a.checksum(), state_b.checksum());
}
#endif

TEST(CatalogLogTailer, FaultInjectionUnderKeeperErrorsAndMidGroupDisconnects)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();

    CatalogState reference_state;
    {
        CatalogLogHeader create_hdr = makeHeader(CatalogLogGroupType::CreateTable, "commit-create");
        create_hdr.metadata = "CREATE TABLE t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k";
        reference_state.applyGroup(0, create_hdr);
    }

    /// Commit 20 mixed multi-part groups (`ADD_PARTS`, `REPLACE_PARTS`, `DROP_RANGE`, `MUTATION`, `ALTER_METADATA`, `PATCH`).
    VectorWithMemoryTracking<UUID> active_in_p0;
    UInt64 last_end_seq = 0;
    for (int step = 0; step < 12; ++step)
    {
        auto a = makePart("fi_a_" + std::to_string(step), "202612", reference_state.layoutVersion());
        auto b = makePart("fi_b_" + std::to_string(step), "202612", reference_state.layoutVersion());
        auto c = makePart("fi_c_" + std::to_string(step), "202611", reference_state.layoutVersion());
        auto add_hdr = makeHeader(CatalogLogGroupType::AddParts, "fi_add_" + std::to_string(step));
        auto [h_seq, e_seq] = harness.commitGroup(add_hdr, VectorWithMemoryTracking<CatalogPartRecord>{a, b, c});
        add_hdr.part_count = 3;
        reference_state.applyGroup(h_seq, add_hdr, std::array{a, b, c});
        active_in_p0.push_back(a.part_uuid);
        active_in_p0.push_back(b.part_uuid);
        last_end_seq = e_seq;

        if (step % 3 == 1 && active_in_p0.size() >= 2)
        {
            UUID s1 = active_in_p0[active_in_p0.size() - 2];
            UUID s2 = active_in_p0[active_in_p0.size() - 1];
            active_in_p0.resize(active_in_p0.size() - 2);

            const auto * r1 = reference_state.findActivePart(s1);
            const auto * r2 = reference_state.findActivePart(s2);
            auto merged = makePart("fi_m_" + std::to_string(step), "202612", reference_state.layoutVersion());
            merged.has_explicit_range = true;
            merged.min_block = std::min(r1->min_block, r2->min_block);
            merged.max_block = std::max(r1->max_block, r2->max_block);
            merged.level = std::max(r1->level, r2->level) + 1;
            merged.data_version = std::max(r1->data_version, r2->data_version);

            auto merge_hdr = makeHeader(CatalogLogGroupType::ReplaceParts, "fi_merge_" + std::to_string(step));
            merge_hdr.replace_kind = CatalogReplaceKind::Merge;
            merge_hdr.source_parts = {s1, s2};
            auto [mh_seq, me_seq] = harness.commitGroup(merge_hdr, VectorWithMemoryTracking<CatalogPartRecord>{merged});
            merge_hdr.part_count = 1;
            reference_state.applyGroup(mh_seq, merge_hdr, std::array{merged});
            active_in_p0.push_back(merged.part_uuid);
            last_end_seq = me_seq;
        }

        if (step == 5)
        {
            auto drop_hdr = makeHeader(CatalogLogGroupType::DropRange, "fi_drop");
            drop_hdr.fence_versions = {{"202611", 1}};
            auto [dh_seq, de_seq] = harness.commitGroup(drop_hdr);
            reference_state.applyGroup(dh_seq, drop_hdr);
            last_end_seq = de_seq;
        }

        if (step == 8)
        {
            auto alter_hdr = makeHeader(CatalogLogGroupType::AlterMetadata, "fi_alter");
            alter_hdr.alter_metadata = "CREATE TABLE t (k UInt64, v UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k";
            alter_hdr.new_metadata_version = reference_state.metadataVersion() + 1;
            alter_hdr.new_layout_version = reference_state.layoutVersion() + 1;
            alter_hdr.alter_mutation_fence_version = reference_state.mutationFenceVersion() + 1;
            auto [ah_seq, ae_seq] = harness.commitGroup(alter_hdr);
            reference_state.applyGroup(ah_seq, alter_hdr);
            last_end_seq = ae_seq;
        }
    }

    /// Run `CatalogLogTailer` over `ZooKeeperWithFaultInjection` with 20% fault probability across multiple seeds,
    /// plus an explicit mid-group connection loss injected on the part-node read of `entry-0000000003`.
    for (UInt64 seed : {101ULL, 2026ULL, 99991ULL})
    {
        std::atomic<UInt64> sessions_created{0};
        CatalogLogTailer tailer(
            harness.table_paths,
            [&, seed]() -> ZooKeeperWithFaultInjectionPtr
            {
                const UInt64 idx = sessions_created.fetch_add(1, std::memory_order_relaxed);
                auto [raw_zk, spy_ctrl] = harness.newSession();
                if (idx == 0)
                {
                    /// Force a mid-group `ZCONNECTIONLOSS` while reading interior part node `entry-0000000003`.
                    std::lock_guard lock(spy_ctrl->mutex);
                    spy_ctrl->fail_next_get_or_multi = true;
                    spy_ctrl->fail_on_path_substring = "entry-0000000003";
                }
                return ZooKeeperWithFaultInjection::createInstance(
                    /*fault_injection_probability=*/0.20,
                    seed + idx * 7919ULL,
                    raw_zk,
                    "scmt_tailer_fi",
                    nullptr);
            },
            {},
            /*retry_backoff_ms_=*/1);

        FailPointInjection::enableFailPoint("scmt_catalog_tailer_fail_mid_group");
        tailer.start();
        ASSERT_EQ(tailer.waitForPosition(last_end_seq, 15000), CatalogWaitResult::Reached) << "Seed " << seed;
        tailer.stop();
        FailPointInjection::disableFailPoint("scmt_catalog_tailer_fail_mid_group");

        EXPECT_GT(sessions_created.load(), 1ULL);
        EXPECT_GT(tailer.sessionReestablishments(), 0ULL);
        const CatalogState actual = tailer.stateSnapshot();
        EXPECT_TRUE(actual.sharedStateEquals(reference_state)) << "Seed " << seed;
        EXPECT_EQ(actual.checksum(), reference_state.checksum()) << "Seed " << seed;
        EXPECT_EQ(actual.skippedGroupsCount(), 0ULL);
    }
}
