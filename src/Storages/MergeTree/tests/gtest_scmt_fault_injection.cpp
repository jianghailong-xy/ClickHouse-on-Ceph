/// Fault-injection test suite for `SharedCatalogMergeTree` (work items `P0.8`, `P1.21`):
///  - `CatalogWriteId` / `CatalogKeeper` coverage of all 65 protocol writes and their `_before` / `_after` failpoints;
///  - `ZooKeeperWithFaultInjection` modes (`BeforeOnly`, `AfterOnly`, `BeforeAndAfter`) and `existsWatch`;
///  - `CatalogNode::bootstrap`, `NodeRegistry`, `Blobset`, `InsertCommit`, `CatalogLogTailer`, `ReaderRegistration`,
///    and `advanceGcHorizon` under failpoints and probabilistic Keeper fault injection;
///  - Section 2 resolution oracle (outcome truth, at-most-once commit, tree invariants R1/R2/I-BS1, no loss);
///  - `scmt_m_insert_after_unresolvable` (protocol 3.6 step 5), zombie writer after `M-INTENT`, `scmt_node_zombie`;
///  - `FaultInjectingObjectStorage` object-store fault paths (section 5 of `design/fault-injection-test-plan.md`).

#include <gtest/gtest.h>

#include <Storages/MergeTree/DataPartStorageFromManifest.h>
#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/BlobsetJournal.h>
#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/DetachCommit.h>
#include <Storages/MergeTree/SharedCatalog/FaultInjectingObjectStorage.h>
#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>
#include <Storages/MergeTree/SharedCatalog/InsertCommit.h>
#include <Storages/MergeTree/SharedCatalog/MergeCommit.h>
#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>
#include <Storages/MergeTree/SharedCatalog/PartManifestStorePlain.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>
#include <Storages/MergeTree/tests/scmt_test_keeper.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Core/ServerUUID.h>
#include <Core/UUID.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Cached/CachedObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <IO/BoundedReadBuffer.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadPipeline.h>
#include <IO/ReadSettings.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/FileCache/FileCache.h>
#include <Interpreters/FileCache/FileCacheFactory.h>
#include <Interpreters/FileCache/FileCacheSettings.h>
#include <base/scope_guard.h>

#include <filesystem>
#include <future>

using namespace DB;
using namespace DB::SharedCatalog;

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int SCMT_BLOB_MISSING;
    extern const int UNKNOWN_STATUS_OF_INSERT;
}

namespace DB::FileCacheSetting
{
    extern const FileCacheSettingsString path;
    extern const FileCacheSettingsUInt64 max_size;
    extern const FileCacheSettingsUInt64 max_elements;
    extern const FileCacheSettingsUInt64 max_file_segment_size;
    extern const FileCacheSettingsUInt64 boundary_alignment;
    extern const FileCacheSettingsUInt64 background_download_threads;
}

namespace
{

/// Verifies section 2 resolution oracle invariants (R1, R2, I-BS1, unique `commit_id` in log) on the Keeper tree.
void assertCatalogTreeInvariants(
    zkutil::ZooKeeper & zk,
    const String & root,
    const CatalogTablePaths & table_paths,
    size_t expected_active_parts)
{
    /// R1: `R/blobsets/{b}/refs` exists iff blobset `b` is `writing` or `committed`.
    const auto blobsets = zk.getChildren(root + "/blobsets");
    for (const auto & bs : blobsets)
    {
        const String bs_path = root + "/blobsets/" + bs;
        const String refs_path = bs_path + "/refs";
        Coordination::Stat stat;
        const String data = zk.get(bs_path, &stat);
        const auto state = Blobset::parseState(data);
        const bool has_refs = zk.exists(refs_path);
        if (state == BlobsetState::Writing || state == BlobsetState::Committed)
            EXPECT_TRUE(has_refs) << "R1 violated: blobset " << bs << " missing refs container";
        else
            EXPECT_FALSE(has_refs) << "R1 violated: blobset " << bs << " still has refs container";

        if (state == BlobsetState::Writing)
            EXPECT_EQ(stat.version, 0) << "I-BS1 violated: writing blobset " << bs << " has version " << stat.version;
        else if (state == BlobsetState::Committed || state == BlobsetState::Abandoned)
            EXPECT_EQ(stat.version, 1) << "I-BS1 violated: blobset " << bs << " has version " << stat.version;
    }

    /// R2: every `T/parts/{u}` has `R/blobsets/{b}/refs/{u}` for every `b` in its `blobsets`.
    const auto parts = zk.getChildren(table_paths.parts());
    EXPECT_EQ(parts.size(), expected_active_parts);
    for (const auto & part_id : parts)
    {
        const auto part_state = CatalogPartStateRecord::parse(zk.get(table_paths.parts() + "/" + part_id));
        for (const auto & bs_uuid : part_state.blobsets)
        {
            const String ref_path = CatalogPaths::blobsetRefPath(root, bs_uuid, part_id);
            EXPECT_TRUE(zk.exists(ref_path)) << "R2 violated: missing ref " << ref_path;
        }
    }

    /// At most once: every `commit_id` in `T/log` appears at most once.
    const auto log_entries = zk.getChildren(table_paths.log());
    VectorWithMemoryTracking<std::pair<UInt64, String>> ordered;
    ordered.reserve(log_entries.size());
    for (const auto & name : log_entries)
        ordered.emplace_back(CatalogPaths::parseLogEntrySequence(name), name);
    std::sort(ordered.begin(), ordered.end());

    SetWithMemoryTracking<UUID> seen_commits;
    size_t idx = 0;
    while (idx < ordered.size())
    {
        const auto hdr = CatalogLogHeader::parse(zk.get(table_paths.log() + "/" + ordered[idx].second));
        EXPECT_TRUE(seen_commits.insert(hdr.commit_id).second)
            << "Duplicate commit_id " << toString(hdr.commit_id) << " in catalog log";
        idx += 1 + hdr.part_count;
    }
    EXPECT_EQ(idx, ordered.size()) << "Truncated/malformed group in catalog log";
}

struct TempDirGuard
{
    std::filesystem::path path;

    explicit TempDirGuard(const String & prefix)
    {
        path = std::filesystem::temp_directory_path() / (prefix + "_" + toString(UUIDHelpers::generateV4()));
        std::filesystem::create_directories(path);
    }

    ~TempDirGuard()
    {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
    }
};

}

TEST(ScmtFaultInjection, CatalogWriteIdAndFailPointCoverage)
{
    const auto all_fps = FailPointInjection::getFailPoints();
    MapWithMemoryTracking<String, FailPointInjection::FailPointType> by_name;
    for (const auto & fp : all_fps)
        by_name.emplace(fp.name, fp.type);

    size_t write_count = 0;
#define CHECK_WRITE_FP(ENUM_NAME, PROTO_NAME, FP_PREFIX) \
    do \
    { \
        ++write_count; \
        EXPECT_EQ(catalogWriteName(CatalogWriteId::ENUM_NAME), std::string_view(PROTO_NAME)); \
        const String before_name = catalogWriteBeforeFailPoint(CatalogWriteId::ENUM_NAME); \
        const String after_name = catalogWriteAfterFailPoint(CatalogWriteId::ENUM_NAME); \
        EXPECT_EQ(before_name, String(#FP_PREFIX "_before")); \
        EXPECT_EQ(after_name, String(#FP_PREFIX "_after")); \
        ASSERT_TRUE(by_name.contains(before_name)) << "Missing failpoint " << before_name; \
        ASSERT_TRUE(by_name.contains(after_name)) << "Missing failpoint " << after_name; \
        EXPECT_EQ(by_name[before_name], FailPointInjection::FailPointType::Once); \
        EXPECT_EQ(by_name[after_name], FailPointInjection::FailPointType::Once); \
    } while (false);

    APPLY_FOR_SCMT_PROTOCOL_WRITES(CHECK_WRITE_FP)
#undef CHECK_WRITE_FP

    EXPECT_EQ(write_count, 66u);

    /// Verify key named P0.8 failpoints (sections 3.1-3.5, Class L, object storage) are registered with expected types.
    const std::pair<const char *, FailPointInjection::FailPointType> expected_named[] = {
        {"scmt_insert_before_intent", FailPointInjection::FailPointType::Once},
        {"scmt_insert_after_intent", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_insert_pause_before_blob_write", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_insert_before_blob_write", FailPointInjection::FailPointType::Once},
        {"scmt_insert_after_blob_write", FailPointInjection::FailPointType::Once},
        {"scmt_insert_blob_write_fail_after_n", FailPointInjection::FailPointType::Once},
        {"scmt_insert_between_blobs_and_manifest", FailPointInjection::FailPointType::Once},
        {"scmt_insert_after_manifest_write", FailPointInjection::FailPointType::Once},
        {"scmt_insert_before_ack", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_commit_record_before_write", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_commit_record_write_error", FailPointInjection::FailPointType::Once},
        {"scmt_insert_dedup_conflict", FailPointInjection::FailPointType::Regular},
        {"scmt_insert_commit_before_resolve", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_m_insert_late", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_m_part_drop_late", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_m_detach_late", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_m_drop_detached_late", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_m_attach_detached_late", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_detach_after_basis", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_m_mutation_late", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_m_alter_late", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_m_merge_leader_lost", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_patch_after_basis", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_patch_between_p_and_q", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_gc_after_listing_readers", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_gc_between_deleting_and_object_delete", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_gc_orphan_fraction_trip", FailPointInjection::FailPointType::Regular},
        {"scmt_gc_zombie_leader", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_op_after_pin", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_node_zombie", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_leader_paused_after_win", FailPointInjection::FailPointType::PauseableOnce},
        {"keeper_dispatcher_pause_multi_request", FailPointInjection::FailPointType::PauseableOnce},
        {"keeper_dispatcher_pause_ephemeral_create", FailPointInjection::FailPointType::PauseableOnce},
        {"scmt_object_storage_write_error", FailPointInjection::FailPointType::Once},
        {"scmt_object_storage_write_lost_reply", FailPointInjection::FailPointType::Once},
        {"scmt_object_storage_read_error", FailPointInjection::FailPointType::Once},
        {"scmt_object_storage_delete_error", FailPointInjection::FailPointType::Once},
        {"scmt_object_storage_list_omit_recent", FailPointInjection::FailPointType::Regular},
    };
    for (const auto & [name, type] : expected_named)
    {
        ASSERT_TRUE(by_name.contains(name)) << "Missing named failpoint " << name;
        EXPECT_EQ(by_name[name], type) << "Unexpected type for " << name;
    }
}

TEST(ScmtFaultInjection, ZooKeeperWithFaultInjectionModesAndExistsWatch)
{
    scmt_test::SharedKeeperHarness harness;
    auto make_raw = [&]() -> zkutil::ZooKeeperPtr
    {
        return harness.newSession().first;
    };

    /// BeforeOnly mode with probability 1.0: throws ZSESSIONEXPIRED without applying the create.
    {
        auto zk = ZooKeeperWithFaultInjection::createInstance(
            1.0, 42, make_raw(), "test_before", nullptr, RandomFaultInjection::Mode::BeforeOnly);
        EXPECT_THROW(zk->create("/before_only", "v", zkutil::CreateMode::Persistent), zkutil::KeeperException);
        EXPECT_TRUE(zk->expired());
        EXPECT_FALSE(make_raw()->exists("/before_only"));
    }

    /// AfterOnly mode with probability 1.0: applies the create, then throws ZOPERATIONTIMEOUT.
    {
        auto zk = ZooKeeperWithFaultInjection::createInstance(
            1.0, 42, make_raw(), "test_after", nullptr, RandomFaultInjection::Mode::AfterOnly);
        EXPECT_THROW(zk->create("/after_only", "v", zkutil::CreateMode::Persistent), zkutil::KeeperException);
        EXPECT_TRUE(zk->expired());
        EXPECT_TRUE(make_raw()->exists("/after_only"));
    }

    /// existsWatch goes through ZooKeeperWithFaultInjection.
    {
        auto zk = ZooKeeperWithFaultInjection::createInstance(
            0.0, 1, make_raw(), "test_watch", nullptr, RandomFaultInjection::Mode::BeforeAndAfter);
        bool watched = false;
        auto cb = std::make_shared<Coordination::WatchCallback>([&](const Coordination::WatchResponse &) { watched = true; });
        EXPECT_TRUE(zk->existsWatch("/after_only", nullptr, cb));
        make_raw()->set("/after_only", "v2");
        EXPECT_TRUE(watched);
    }
}

TEST(ScmtFaultInjection, BootstrapAndNodeRegistryFaults)
{
    scmt_test::SharedKeeperHarness harness;
    auto make_raw = [&]() -> zkutil::ZooKeeperPtr
    {
        return harness.newSession().first;
    };

    const String root = "/scmt_fi";

    SCOPE_EXIT({
        FailPointInjection::disableAllFailPoints();
    });

    /// M-BOOTSTRAP: `_before` retries and succeeds; `_after` resolves via `sync` + `exists(cluster_id)`.
    {
        auto getter = [&]() { return std::make_shared<ZooKeeperWithFaultInjection>(make_raw()); };
        FailPointInjection::enableFailPoint("scmt_m_bootstrap_before");
        CatalogNode::bootstrap(getter, root);
        EXPECT_TRUE(make_raw()->exists(CatalogPaths::clusterIdPath(root)));
    }
    {
        const String root2 = "/scmt_fi_after";
        auto getter = [&]() { return std::make_shared<ZooKeeperWithFaultInjection>(make_raw()); };
        FailPointInjection::enableFailPoint("scmt_m_bootstrap_after");
        CatalogNode::bootstrap(getter, root2);
        EXPECT_TRUE(make_raw()->exists(CatalogPaths::clusterIdPath(root2)));
    }
    {
        const String root3 = "/scmt_fi_prob";
        auto wrapper = ZooKeeperWithFaultInjection::createInstance(0.35, 1337, make_raw(), "bootstrap_prob", nullptr);
        auto getter = [&]()
        {
            if (wrapper->expired())
                wrapper->setKeeper(make_raw());
            return wrapper;
        };
        CatalogNode::bootstrap(getter, root3, /*max_retries=*/ 50);
        EXPECT_TRUE(make_raw()->exists(CatalogPaths::clusterIdPath(root3)));
    }

    /// M-NODE-START, M-NODE-HEARTBEAT, M-NODE-REMOVE under `_before`, `_after`, and `scmt_node_zombie`.
    {
        auto getter = [&]() { return std::make_shared<ZooKeeperWithFaultInjection>(make_raw()); };
        NodeRegistry node1(root, "node-a", "proc-1", "host", "query");

        FailPointInjection::enableFailPoint("scmt_m_node_start_before");
        node1.start(getter);
        EXPECT_EQ(node1.incarnation(), 1u);

        FailPointInjection::enableFailPoint("scmt_m_node_heartbeat_before");
        node1.heartbeat(getter);
        FailPointInjection::enableFailPoint("scmt_m_node_heartbeat_after");
        node1.heartbeat(getter);

        /// Restart with `_after` fault: adopts own applied incarnation 2.
        NodeRegistry node2(root, "node-a", "proc-2", "host", "query");
        FailPointInjection::enableFailPoint("scmt_m_node_start_after");
        node2.start(getter);
        EXPECT_EQ(node2.incarnation(), 2u);

        /// `scmt_node_zombie`: pause node2's heartbeat while node3 takes over, then resume -> ABORTED.
        FailPointInjection::enableFailPoint("scmt_node_zombie");
        auto hb_future = std::async(std::launch::async, [&] { node2.heartbeat(getter); });
        FailPointInjection::waitForPause("scmt_node_zombie");

        NodeRegistry node3(root, "node-a", "proc-3", "host", "query");
        node3.start(getter);
        EXPECT_EQ(node3.incarnation(), 3u);

        FailPointInjection::notifyFailPoint("scmt_node_zombie");
        EXPECT_EQ(scmt_test::errorCodeOf([&] { hb_future.get(); }), ErrorCodes::ABORTED);

        /// M-NODE-REMOVE under `_after` resolves via `readAfterSync`.
        FailPointInjection::enableFailPoint("scmt_m_node_remove_after");
        node3.remove(getter);
        EXPECT_FALSE(make_raw()->exists(node3.nodePath()));
    }
}

TEST(ScmtFaultInjection, InsertCommitFaultClassesAndResolutionOracle)
{
    scmt_test::SharedKeeperHarness harness;
    auto make_raw = [&]() -> zkutil::ZooKeeperPtr
    {
        return harness.newSession().first;
    };

    const String & root = harness.catalog_root;
    const UUID & table_uuid = harness.table_uuid;
    const CatalogTablePaths & table_paths = harness.table_paths;

    auto raw_getter = [&]() { return std::make_shared<ZooKeeperWithFaultInjection>(make_raw()); };
    CatalogNode::bootstrap(raw_getter, root);
    NodeRegistry registry(root, "node-1", "proc-1", "host", "query");
    registry.start(raw_getter);

    /// Initialize table subtree (entry 0 = CREATE_TABLE).
    harness.bootstrapTable();

    CatalogLogTailer tailer(table_paths, [&]() { return make_raw(); });
    ASSERT_EQ(tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);

    SCOPE_EXIT({
        FailPointInjection::disableAllFailPoints();
    });

    size_t expected_parts = 0;

    auto make_request = [&](const Blobset & bs, const String & part_seed, const String & dedup_hash)
    {
        InsertCommitPart part;
        part.record.part_uuid = scmt_test::makeUUID(part_seed);
        part.record.partition_id = "0";
        part.record.kind = CatalogPartKind::Regular;
        part.record.storage_type = CatalogPartStorageType::PlainObject;
        part.record.manifest_blobset = bs.id();
        part.record.blobsets.push_back(bs.id());
        part.record.rows = 10;
        part.record.bytes = 100;
        if (!dedup_hash.empty())
            part.dedup_hashes.push_back(dedup_hash);

        auto basis = tailer.commitBasis();
        return InsertCommitRequest{
            .root = root,
            .paths = table_paths,
            .blobset = bs,
            .owner_node = registry.nodeId(),
            .owner_incarnation = registry.incarnation(),
            .basis_position = basis ? basis->position : 0,
            .layout_version = basis ? basis->layout_version : 0,
            .commit_id = UUIDHelpers::generateV4(),
            .parts = {std::move(part)},
        };
    };

    /// 1. `scmt_m_insert_before`: request never reached Keeper, re-issued and committed once.
    {
        auto zk_ptr = raw_getter();
        auto bs = Blobset::create(*zk_ptr, root, registry, table_uuid, "insert", "local", "");
        FailPointInjection::enableFailPoint("scmt_m_insert_before");
        InsertCommit commit(make_request(bs, "part-before", "h-before"), raw_getter, tailer, /*max_retries=*/ 5);
        auto res = commit.run();
        ASSERT_TRUE(res.position.has_value());
        EXPECT_EQ(res.unknown_outcomes, 1u);
        ++expected_parts;
        ASSERT_EQ(tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);
        assertCatalogTreeInvariants(*make_raw(), root, table_paths, expected_parts);
    }

    /// 2. `scmt_m_insert_after`: request applied, response lost -> resolved via guard + applier, no duplicate.
    {
        auto zk_ptr = raw_getter();
        auto bs = Blobset::create(*zk_ptr, root, registry, table_uuid, "insert", "local", "");
        FailPointInjection::enableFailPoint("scmt_m_insert_after");
        InsertCommit commit(make_request(bs, "part-after", "h-after"), raw_getter, tailer, /*max_retries=*/ 5);
        auto res = commit.run();
        ASSERT_TRUE(res.position.has_value());
        EXPECT_EQ(res.unknown_outcomes, 1u);
        EXPECT_EQ(res.parts.at(0).outcome, InsertCommitPartOutcome::Committed);
        ++expected_parts;
        assertCatalogTreeInvariants(*make_raw(), root, table_paths, expected_parts);
    }

    /// 3. `scmt_insert_dedup_conflict` + `scmt_m_abandon_own_after`: dedup conflict drops part and abandons blobset;
    ///    `_after` on `M-ABANDON-OWN` resolves as abandoned.
    {
        auto zk_ptr = raw_getter();
        auto bs = Blobset::create(*zk_ptr, root, registry, table_uuid, "insert", "local", "");
        FailPointInjection::enableFailPoint("scmt_insert_dedup_conflict");
        FailPointInjection::enableFailPoint("scmt_m_abandon_own_after");
        InsertCommit commit(make_request(bs, "part-dedup", "h-dedup-conflict"), raw_getter, tailer, /*max_retries=*/ 5);
        auto res = commit.run();
        FailPointInjection::disableFailPoint("scmt_insert_dedup_conflict");
        EXPECT_FALSE(res.position.has_value());
        EXPECT_EQ(res.parts.at(0).outcome, InsertCommitPartOutcome::Deduplicated);
        assertCatalogTreeInvariants(*make_raw(), root, table_paths, expected_parts);
    }

    /// 4. Zombie writer abandoned after `M-INTENT` (`I-NO-COMMIT-AFTER-ABANDON`): commit fails definitively with ABORTED.
    {
        auto zk_ptr = raw_getter();
        auto bs = Blobset::create(*zk_ptr, root, registry, table_uuid, "insert", "local", "");
        /// Simulate GC abandoning the `writing` blobset (v0 -> v1 `abandoned` + remove `refs`).
        auto gc_zk = make_raw();
        Coordination::Requests abandon_ops;
        abandon_ops.emplace_back(zkutil::makeSetRequest(CatalogPaths::blobsetPath(root, bs.id()), bs.recordWithState(BlobsetState::Abandoned, "gc"), 0));
        abandon_ops.emplace_back(zkutil::makeRemoveRequest(CatalogPaths::blobsetRefsPath(root, bs.id()), -1));
        gc_zk->multi(abandon_ops);

        InsertCommit commit(make_request(bs, "part-zombie", "h-zombie"), raw_getter, tailer, /*max_retries=*/ 5);
        EXPECT_EQ(scmt_test::errorCodeOf([&] { commit.run(); }), ErrorCodes::ABORTED);
        assertCatalogTreeInvariants(*make_raw(), root, table_paths, expected_parts);
    }

    /// 5. Probabilistic `ZooKeeperWithFaultInjection` across BeforeOnly, AfterOnly, and BeforeAndAfter modes.
    const RandomFaultInjection::Mode modes[] = {
        RandomFaultInjection::Mode::BeforeOnly,
        RandomFaultInjection::Mode::AfterOnly,
        RandomFaultInjection::Mode::BeforeAndAfter,
    };
    for (size_t m = 0; m < std::size(modes); ++m)
    {
        for (size_t i = 0; i < 6; ++i)
        {
            auto wrapper = ZooKeeperWithFaultInjection::createInstance(0.25, 9000 + m * 100 + i, make_raw(), "ic_prob", nullptr, modes[m]);
            auto getter = [&]()
            {
                if (wrapper->expired())
                    wrapper->setKeeper(make_raw());
                return wrapper;
            };
            std::optional<Blobset> bs;
            for (size_t attempt = 0; attempt < 20; ++attempt)
            {
                try
                {
                    bs.emplace(Blobset::create(*getter(), root, registry, table_uuid, "insert", "local", ""));
                    break;
                }
                catch (const Coordination::Exception & e)
                {
                    if (!Coordination::isHardwareError(e.code))
                        throw;
                }
            }
            ASSERT_TRUE(bs.has_value());
            InsertCommit commit(
                make_request(*bs, fmt::format("part-prob-{}-{}", m, i), fmt::format("h-prob-{}-{}", m, i)),
                getter,
                tailer,
                /*max_retries=*/ 25);
            auto res = commit.run();
            ASSERT_TRUE(res.position.has_value());
            ++expected_parts;
            ASSERT_EQ(tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);
        }
    }
    assertCatalogTreeInvariants(*make_raw(), root, table_paths, expected_parts);

    /// 6. `scmt_m_insert_after_unresolvable` (protocol 3.6 step 5): blobset removed AND log truncated past applied
    ///    position before resolution -> MUST throw `UNKNOWN_STATUS_OF_INSERT`.
    {
        auto zk_ptr = raw_getter();
        auto bs = Blobset::create(*zk_ptr, root, registry, table_uuid, "insert", "local", "");
        const UUID bs_id = bs.id();

        /// Intercept the first `get_zookeeper` call after `scmt_m_insert_after` to simulate GC removing the blobset
        /// and truncating the log past the applied position before the writer resolves.
        bool injected_truncation = false;
        size_t calls = 0;
        InsertCommit::ZooKeeperGetter truncating_getter = [&]()
        {
            ++calls;
            if (calls == 2 && !injected_truncation)
            {
                injected_truncation = true;
                auto admin = make_raw();
                /// Delete the blobset (simulating GC completing deletion after the commit).
                const String refs_path = CatalogPaths::blobsetRefsPath(root, bs_id);
                if (admin->exists(refs_path))
                {
                    for (const auto & child : admin->getChildren(refs_path))
                        admin->tryRemove(refs_path + "/" + child);
                    admin->tryRemove(refs_path);
                }
                admin->tryRemove(CatalogPaths::blobsetPath(root, bs_id));
                /// Truncate the log pointer past the new commit and delete the unapplied log entries.
                const UInt64 applied_pos = tailer.appliedPosition().value_or(0);
                CatalogSnapshotPointer snap;
                snap.position = applied_pos + 100;
                snap.truncated_below = applied_pos + 100;
                admin->set(table_paths.snapshot(), snap.serialize());
                for (const auto & entry : admin->getChildren(table_paths.log()))
                {
                    if (CatalogPaths::parseLogEntrySequence(entry) > applied_pos)
                        admin->tryRemove(table_paths.log() + "/" + entry);
                }
            }
            return std::make_shared<ZooKeeperWithFaultInjection>(make_raw());
        };

        FailPointInjection::enableFailPoint("scmt_m_insert_after");
        InsertCommit commit(make_request(bs, "part-unresolvable", "h-unresolvable"), truncating_getter, tailer, /*max_retries=*/ 5);
        EXPECT_EQ(scmt_test::errorCodeOf([&] { commit.run(); }), ErrorCodes::UNKNOWN_STATUS_OF_INSERT);
    }
}

TEST(ScmtFaultInjection, InsertCommitResolvedAfterMergeOrDetach)
{
    scmt_test::SharedKeeperHarness harness;
    auto make_raw = [&]() -> zkutil::ZooKeeperPtr
    {
        return harness.newSession().first;
    };

    const String & root = harness.catalog_root;
    const UUID & table_uuid = harness.table_uuid;
    const CatalogTablePaths & table_paths = harness.table_paths;

    auto raw_getter = [&]() { return std::make_shared<ZooKeeperWithFaultInjection>(make_raw()); };
    CatalogNode::bootstrap(raw_getter, root);
    NodeRegistry registry(root, "node-1", "proc-1", "host", "query");
    registry.start(raw_getter);
    harness.bootstrapTable();

    CatalogLogTailer writer_tailer(table_paths, [&]() { return make_raw(); });
    CatalogLogTailer other_tailer(table_paths, [&]() { return make_raw(); });
    ASSERT_EQ(writer_tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);
    ASSERT_EQ(other_tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);

    SCOPE_EXIT({
        FailPointInjection::disableAllFailPoints();
    });

    auto make_part = [&](const Blobset & bs, const String & part_seed, const String & partition_id, const String & dedup_hash)
    {
        InsertCommitPart part;
        part.record.part_uuid = scmt_test::makeUUID(part_seed);
        part.record.partition_id = partition_id;
        part.record.kind = CatalogPartKind::Regular;
        part.record.storage_type = CatalogPartStorageType::PlainObject;
        part.record.manifest_blobset = bs.id();
        part.record.blobsets.push_back(bs.id());
        part.record.rows = 10;
        part.record.bytes = 100;
        if (!dedup_hash.empty())
            part.dedup_hashes.push_back(dedup_hash);
        return part;
    };

    auto make_request = [&](const Blobset & bs, CatalogLogTailer & tailer, VectorWithMemoryTracking<InsertCommitPart> parts)
    {
        auto basis = tailer.commitBasis();
        return InsertCommitRequest{
            .root = root,
            .paths = table_paths,
            .blobset = bs,
            .owner_node = registry.nodeId(),
            .owner_incarnation = registry.incarnation(),
            .basis_position = basis ? basis->position : 0,
            .layout_version = basis ? basis->layout_version : 0,
            .commit_id = UUIDHelpers::generateV4(),
            .parts = std::move(parts),
        };
    };

    /// Case 1: a merge consumes the committed part before `InsertCommit` resolves its lost response.
    {
        auto bs0 = Blobset::create(*raw_getter(), root, registry, table_uuid, "insert", "local", "");
        const UUID p0_uuid = scmt_test::makeUUID("part-m0");
        InsertCommit initial(make_request(bs0, writer_tailer, {make_part(bs0, "part-m0", "0", "h-m0")}), raw_getter, writer_tailer, /*max_retries=*/ 5);
        ASSERT_TRUE(initial.run().position.has_value());
        ASSERT_EQ(writer_tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);
        ASSERT_EQ(other_tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);

        auto bs1 = Blobset::create(*raw_getter(), root, registry, table_uuid, "insert", "local", "");
        const UUID p1_uuid = scmt_test::makeUUID("part-m1");
        const UUID merged_uuid = scmt_test::makeUUID("part-m01");
        bool merged = false;
        UInt64 expected_p1_block = 0;

        InsertCommit::ZooKeeperGetter merging_getter = [&]()
        {
            if (!merged && other_tailer.syncAndApplyToTip() == CatalogTailerStatus::Running)
            {
                const auto other_state = other_tailer.stateSnapshot();
                const auto * p0 = other_state.findActivePart(p0_uuid);
                const auto * p1 = other_state.findActivePart(p1_uuid);
                if (p0 && p1)
                {
                    merged = true;
                    expected_p1_block = p1->min_block;
                    auto bs_merge = Blobset::create(*raw_getter(), root, registry, table_uuid, "merge", "local", "");
                    CatalogPartRecord result_part;
                    result_part.part_uuid = merged_uuid;
                    result_part.partition_id = "0";
                    result_part.kind = CatalogPartKind::Regular;
                    result_part.has_explicit_range = true;
                    result_part.min_block = p0->min_block;
                    result_part.max_block = p1->max_block;
                    result_part.level = 1;
                    result_part.data_version = p1->data_version;
                    result_part.layout_version = other_state.layoutVersion();
                    result_part.rows = p0->rows + p1->rows;
                    result_part.bytes = p0->bytes + p1->bytes;
                    result_part.storage_type = CatalogPartStorageType::PlainObject;
                    result_part.manifest_blobset = bs_merge.id();
                    result_part.blobsets = {bs_merge.id(), bs0.id(), bs1.id()};

                    MergeCommitRequest merge_req{
                        .root = root,
                        .paths = table_paths,
                        .blobset = bs_merge,
                        .owner_node = registry.nodeId(),
                        .owner_incarnation = registry.incarnation(),
                        .basis = other_state.commitBasis(),
                        .commit_id = UUIDHelpers::generateV4(),
                        .source_parts = {p0_uuid, p1_uuid},
                        .applied_patches = {},
                        .base_partition_id = "0",
                        .result_part = std::move(result_part),
                        .replace_kind = CatalogReplaceKind::Merge,
                        .scheduler_candidate_path = std::nullopt,
                        .assignment_name = std::nullopt,
                    };
                    MergeCommit merge_commit(std::move(merge_req), raw_getter, other_tailer, /*max_retries=*/ 5);
                    EXPECT_GT(merge_commit.run().position, 0u);
                }
            }
            return raw_getter();
        };

        FailPointInjection::enableFailPoint("scmt_insert_commit_lose_response");
        InsertCommit commit(make_request(bs1, writer_tailer, {make_part(bs1, "part-m1", "0", "h-m1")}), merging_getter, writer_tailer, /*max_retries=*/ 5);
        const auto res = commit.run();
        FailPointInjection::disableFailPoint("scmt_insert_commit_lose_response");

        EXPECT_TRUE(merged);
        ASSERT_TRUE(res.position.has_value());
        EXPECT_EQ(res.unknown_outcomes, 1u);
        ASSERT_EQ(res.parts.size(), 1u);
        EXPECT_EQ(res.parts[0].outcome, InsertCommitPartOutcome::Committed);
        EXPECT_EQ(res.parts[0].block_number, expected_p1_block);
        const auto writer_state = writer_tailer.stateSnapshot();
        EXPECT_EQ(writer_state.findActivePart(p1_uuid), nullptr);
        EXPECT_NE(writer_state.findActivePart(merged_uuid), nullptr);
    }

    /// Case 2: `DETACH` removes the committed part (without deduplication) before outcome resolution.
    {
        ASSERT_EQ(writer_tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);
        auto bs2 = Blobset::create(*raw_getter(), root, registry, table_uuid, "insert", "local", "");
        const UUID p2_uuid = scmt_test::makeUUID("part-d1");
        bool detached = false;
        UInt64 expected_p2_block = 0;

        InsertCommit::ZooKeeperGetter detaching_getter = [&]()
        {
            if (!detached && other_tailer.syncAndApplyToTip() == CatalogTailerStatus::Running)
            {
                const auto other_state = other_tailer.stateSnapshot();
                if (const auto * p2 = other_state.findActivePart(p2_uuid))
                {
                    detached = true;
                    expected_p2_block = p2->min_block;
                    DetachCommitRequest detach_req;
                    detach_req.kind = DetachCommitRequest::Kind::Detach;
                    detach_req.root = root;
                    detach_req.table_root = table_paths.root;
                    detach_req.issuer_node = registry.nodeId();
                    detach_req.issuer_incarnation = registry.incarnation();
                    detach_req.commit_id = UUIDHelpers::generateV4();
                    detach_req.select = [p2_uuid](const CatalogState &) { return VectorWithMemoryTracking<UUID>{p2_uuid}; };
                    detach_req.max_parts = 10;
                    detach_req.command = "DETACH PART";
                    DetachCommit detach_commit(std::move(detach_req), raw_getter, other_tailer, /*max_retries=*/ 5);
                    EXPECT_TRUE(detach_commit.run().position.has_value());
                }
            }
            return raw_getter();
        };

        FailPointInjection::enableFailPoint("scmt_insert_commit_lose_response");
        InsertCommit commit(make_request(bs2, writer_tailer, {make_part(bs2, "part-d1", "1", "")}), detaching_getter, writer_tailer, /*max_retries=*/ 5);
        const auto res = commit.run();
        FailPointInjection::disableFailPoint("scmt_insert_commit_lose_response");

        EXPECT_TRUE(detached);
        ASSERT_TRUE(res.position.has_value());
        EXPECT_EQ(res.unknown_outcomes, 1u);
        ASSERT_EQ(res.parts.size(), 1u);
        EXPECT_EQ(res.parts[0].outcome, InsertCommitPartOutcome::Committed);
        EXPECT_EQ(res.parts[0].block_number, expected_p2_block);
        const auto writer_state = writer_tailer.stateSnapshot();
        EXPECT_EQ(writer_state.findActivePart(p2_uuid), nullptr);
        EXPECT_NE(writer_state.findDetachedPart(p2_uuid), nullptr);
    }

    /// Case 3: a multi-part commit drops one duplicate on attempt 1, loses the response of attempt 2,
    /// and the committed part is detached before resolution.
    {
        auto bs_dup = Blobset::create(*raw_getter(), root, registry, table_uuid, "insert", "local", "");
        InsertCommit seed(make_request(bs_dup, writer_tailer, {make_part(bs_dup, "part-dup-seed", "2", "h-dup")}), raw_getter, writer_tailer, /*max_retries=*/ 5);
        ASSERT_TRUE(seed.run().position.has_value());
        ASSERT_EQ(writer_tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);
        ASSERT_EQ(other_tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);

        auto bs3 = Blobset::create(*raw_getter(), root, registry, table_uuid, "insert", "local", "");
        const UUID fresh_uuid = scmt_test::makeUUID("part-multi-fresh");
        bool detached = false;
        size_t calls = 0;
        UInt64 expected_fresh_block = 0;

        InsertCommit::ZooKeeperGetter detaching_getter = [&]()
        {
            ++calls;
            /// Attempt 1 hits `ZNODEEXISTS` on `h-dup` (call 1), `removeDuplicates` drops part 0 (call 2),
            /// and attempt 2 sends only part 1 (call 3). Arm the `ONCE` failpoint for attempt 2 so attempt 1
            /// does not consume it before `code == ZOK`.
            if (calls == 3)
                FailPointInjection::enableFailPoint("scmt_insert_commit_lose_response");

            if (!detached && other_tailer.syncAndApplyToTip() == CatalogTailerStatus::Running)
            {
                const auto other_state = other_tailer.stateSnapshot();
                if (const auto * fresh = other_state.findActivePart(fresh_uuid))
                {
                    detached = true;
                    expected_fresh_block = fresh->min_block;
                    DetachCommitRequest detach_req;
                    detach_req.kind = DetachCommitRequest::Kind::Detach;
                    detach_req.root = root;
                    detach_req.table_root = table_paths.root;
                    detach_req.issuer_node = registry.nodeId();
                    detach_req.issuer_incarnation = registry.incarnation();
                    detach_req.commit_id = UUIDHelpers::generateV4();
                    detach_req.select = [fresh_uuid](const CatalogState &) { return VectorWithMemoryTracking<UUID>{fresh_uuid}; };
                    detach_req.max_parts = 10;
                    detach_req.command = "DETACH PART";
                    DetachCommit detach_commit(std::move(detach_req), raw_getter, other_tailer, /*max_retries=*/ 5);
                    EXPECT_TRUE(detach_commit.run().position.has_value());
                }
            }
            return raw_getter();
        };

        VectorWithMemoryTracking<InsertCommitPart> parts{
            make_part(bs3, "part-multi-dup", "2", "h-dup"),
            make_part(bs3, "part-multi-fresh", "3", "h-fresh"),
        };
        InsertCommit commit(make_request(bs3, writer_tailer, std::move(parts)), detaching_getter, writer_tailer, /*max_retries=*/ 5);
        const auto res = commit.run();
        FailPointInjection::disableFailPoint("scmt_insert_commit_lose_response");

        EXPECT_TRUE(detached);
        ASSERT_TRUE(res.position.has_value());
        EXPECT_EQ(res.unknown_outcomes, 1u);
        ASSERT_EQ(res.parts.size(), 2u);
        EXPECT_EQ(res.parts[0].outcome, InsertCommitPartOutcome::Deduplicated);
        EXPECT_EQ(res.parts[0].block_number, 0u);
        EXPECT_EQ(res.parts[1].outcome, InsertCommitPartOutcome::Committed);
        EXPECT_EQ(res.parts[1].block_number, expected_fresh_block);
        const auto writer_state = writer_tailer.stateSnapshot();
        EXPECT_EQ(writer_state.findActivePart(fresh_uuid), nullptr);
        EXPECT_NE(writer_state.findDetachedPart(fresh_uuid), nullptr);
    }
}

/// Asynchronous inserts (`P1.10`, protocol section 7.1, operation 2): a part with several deduplication hashes, of which some exist,
/// is rewritten into the same blobset, also after an unknown outcome of the `multi` with its previous version.
TEST(ScmtFaultInjection, InsertCommitRewritesPartsWithDuplicates)
{
    enum class LateCopy
    {
        None,
        /// The first copy of the `multi` arrives after the part was rewritten and the hash that it failed on was removed.
        BeforeRewritten,
        /// It arrives after the rewritten part was committed.
        AfterCommit,
    };

    for (const auto late : {LateCopy::None, LateCopy::BeforeRewritten, LateCopy::AfterCommit})
    {
        SCOPED_TRACE(static_cast<int>(late));
        scmt_test::SharedKeeperHarness harness;
        const auto & paths = harness.table_paths;
        const auto & root = harness.catalog_root;
        const auto getter = [&] { return std::make_shared<ZooKeeperWithFaultInjection>(harness.newSession().first); };
        CatalogNode::bootstrap(getter, root);
        NodeRegistry registry(root, "node-1", "proc-1", "host", "query");
        registry.start(getter);
        harness.bootstrapTable();
        CatalogLogTailer tailer(paths, [&] { return harness.newSession().first; });
        ASSERT_EQ(tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);

        const auto make_part = [&](const Blobset & blobset, const String & seed, std::initializer_list<const char *> hashes)
        {
            InsertCommitPart part;
            part.record = scmt_test::makePart(seed, "0");
            part.record.manifest_blobset = blobset.id();
            part.record.blobsets = {blobset.id()};
            part.dedup_hashes.assign(hashes.begin(), hashes.end());
            return part;
        };
        const auto make_request = [&](const Blobset & blobset, InsertCommitPart part)
        {
            const auto basis = tailer.commitBasis();
            InsertCommitRequest request{
                .root = root,
                .paths = paths,
                .blobset = blobset,
                .owner_node = registry.nodeId(),
                .owner_incarnation = registry.incarnation(),
                .basis_position = basis->position,
                .layout_version = basis->layout_version,
                .commit_id = UUIDHelpers::generateV4(),
                .parts = {},
            };
            request.parts.push_back(std::move(part));
            return request;
        };
        const auto new_blobset = [&] { return Blobset::create(*getter(), root, registry, harness.table_uuid, "insert", "local", ""); };
        const auto commit_first = [&]
        {
            const auto blobset = new_blobset();
            InsertCommit first(make_request(blobset, make_part(blobset, "first", {"h-a"})), getter, tailer, /*max_retries=*/ 0);
            EXPECT_TRUE(first.run().position.has_value());
            return blobset.id();
        };

        UUID first_blobset{};
        if (late == LateCopy::None)
            first_blobset = commit_first();
        const auto blobset = new_blobset();

        /// The session keeps the first `multi` of the insert instead of sending it.
        auto [session, control] = harness.newSession();
        Coordination::Requests kept;
        size_t inserts_seen = 0;
        control->on_multi = [&](std::span<const Coordination::RequestPtr> ops) -> std::optional<Coordination::Error>
        {
            if (late == LateCopy::None || ops.front()->getPath() != CatalogPaths::blobsetPath(root, blobset.id()))
                return std::nullopt;
            ++inserts_seen;
            if (inserts_seen == 1)
            {
                kept.assign(ops.begin(), ops.end());
                first_blobset = commit_first();
                return Coordination::Error::ZCONNECTIONLOSS;
            }
            if (inserts_seen == 3 && late == LateCopy::BeforeRewritten)
            {
                /// The window cleanup, or `DROP PARTITION`.
                auto other = harness.newSession().first;
                other->remove(paths.dedupEntry("0", "h-a"));
                Coordination::Responses responses;
                EXPECT_EQ(other->tryMulti(kept, responses), Coordination::Error::ZOK);
            }
            return std::nullopt;
        };
        const auto session_getter = [&] { return std::make_shared<ZooKeeperWithFaultInjection>(session); };

        size_t rewrites = 0;
        const auto rewrite = [&](size_t index, const VectorWithMemoryTracking<String> & existing) -> std::optional<InsertCommitPart>
        {
            ++rewrites;
            EXPECT_EQ(index, 0u);
            EXPECT_EQ(existing, VectorWithMemoryTracking<String>{"h-a"});
            return make_part(blobset, "rewritten", {"h-b", "h-c"});
        };
        /// The attempt that finds the duplicate is not a failed one: one retry is for the lost `multi`.
        InsertCommit commit(make_request(blobset, make_part(blobset, "original", {"h-a", "h-b", "h-c"})), session_getter, tailer,
            /*max_retries=*/ late == LateCopy::None ? 0 : (late == LateCopy::BeforeRewritten ? 2 : 1), {}, rewrite);
        const auto result = commit.run();
        EXPECT_EQ(rewrites, 1u);
        ASSERT_TRUE(result.position.has_value());
        ASSERT_EQ(result.parts.size(), 1u);
        EXPECT_EQ(result.parts[0].outcome, InsertCommitPartOutcome::Committed);
        EXPECT_EQ(result.parts[0].version, late == LateCopy::BeforeRewritten ? 0u : 1u);
        EXPECT_EQ(result.duplicated_blobsets, VectorWithMemoryTracking<UUID>{first_blobset});

        if (late == LateCopy::AfterCommit)
        {
            auto other = harness.newSession().first;
            Coordination::Responses responses;
            EXPECT_EQ(other->tryMulti(kept, responses), Coordination::Error::ZBADVERSION);
        }

        /// Exactly one version is in the catalog, with the block number of the result.
        ASSERT_EQ(tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);
        const auto state = tailer.stateSnapshot();
        const auto * original = state.findActivePart(scmt_test::makePart("original", "0").part_uuid);
        const auto * rewritten = state.findActivePart(scmt_test::makePart("rewritten", "0").part_uuid);
        EXPECT_EQ(original != nullptr, late == LateCopy::BeforeRewritten);
        EXPECT_EQ(rewritten != nullptr, late != LateCopy::BeforeRewritten);
        EXPECT_EQ((original ? original : rewritten)->min_block, result.parts[0].block_number);
        for (const char * hash : {"h-a", "h-b", "h-c"})
            EXPECT_TRUE(getter()->exists(paths.dedupEntry("0", hash)));
        EXPECT_EQ(getter()->getChildren(CatalogPaths::blobsetRefsPath(root, blobset.id())).size(), 1u);
    }
}

/// The rows that are left after the filtering vanish in the insert-time merge: nothing is committed, and the blobset is abandoned.
TEST(ScmtFaultInjection, InsertCommitDropsPartsThatAreEmptyWithoutDuplicates)
{
    scmt_test::SharedKeeperHarness harness;
    const auto getter = [&] { return std::make_shared<ZooKeeperWithFaultInjection>(harness.newSession().first); };
    CatalogNode::bootstrap(getter, harness.catalog_root);
    NodeRegistry registry(harness.catalog_root, "node-1", "proc-1", "host", "query");
    registry.start(getter);
    harness.bootstrapTable();
    CatalogLogTailer tailer(harness.table_paths, [&] { return harness.newSession().first; });
    ASSERT_EQ(tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);

    const auto insert = [&](const String & seed, std::initializer_list<const char *> hashes, UUID & blobset_id)
    {
        const auto blobset = Blobset::create(*getter(), harness.catalog_root, registry, harness.table_uuid, "insert", "local", "");
        blobset_id = blobset.id();
        InsertCommitPart part;
        part.record = scmt_test::makePart(seed, "0");
        part.record.manifest_blobset = blobset.id();
        part.record.blobsets = {blobset.id()};
        part.dedup_hashes.assign(hashes.begin(), hashes.end());
        InsertCommitRequest request{
            .root = harness.catalog_root,
            .paths = harness.table_paths,
            .blobset = blobset,
            .owner_node = registry.nodeId(),
            .owner_incarnation = registry.incarnation(),
            .basis_position = 0,
            .layout_version = tailer.commitBasis()->layout_version,
            .commit_id = UUIDHelpers::generateV4(),
            .parts = {},
        };
        request.parts.push_back(std::move(part));
        InsertCommit commit(std::move(request), getter, tailer, /*max_retries=*/ 0, {},
            [](size_t, const VectorWithMemoryTracking<String> &) -> std::optional<InsertCommitPart> { return std::nullopt; });
        return commit.run();
    };

    UUID first{};
    UUID second{};
    ASSERT_TRUE(insert("first", {"h-a"}, first).position.has_value());
    const auto result = insert("second", {"h-a", "h-b"}, second);
    EXPECT_FALSE(result.position.has_value());
    ASSERT_EQ(result.parts.size(), 1u);
    EXPECT_EQ(result.parts[0].outcome, InsertCommitPartOutcome::Empty);
    EXPECT_EQ(result.duplicated_blobsets, VectorWithMemoryTracking<UUID>{first});
    EXPECT_EQ(Blobset::parseState(getter()->get(CatalogPaths::blobsetPath(harness.catalog_root, second))), BlobsetState::Abandoned);
    EXPECT_FALSE(getter()->exists(harness.table_paths.dedupEntry("0", "h-b")));
}

TEST(ScmtFaultInjection, ObjectStorageFaultPaths)
{
    TempDirGuard dir("scmt_obj_faults");
    auto local = std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("local_fi", dir.path.string(), false));
    auto faulty = std::make_shared<FaultInjectingObjectStorage>(local);
    auto meta_store = createPlainCatalogMetaStore(faulty, "scmt/");
    auto manifest_store = std::make_shared<PartManifestStorePlain>(meta_store);

    scmt_test::SharedKeeperHarness harness;
    auto raw_zk = harness.newSession().first;
    auto getter = [&]() { return std::make_shared<ZooKeeperWithFaultInjection>(raw_zk); };

    const String root = "/scmt_obj";
    const UUID table_uuid = scmt_test::makeUUID("table-obj");
    CatalogNode::bootstrap(getter, root);
    NodeRegistry registry(root, "node-obj", "proc-obj", "host", "query");
    registry.start(getter);

    SCOPE_EXIT({
        FailPointInjection::disableAllFailPoints();
    });

    /// 1. Write error before object write: fails and manifest is never written.
    {
        auto bs = Blobset::create(*getter(), root, registry, table_uuid, "insert", "local", "");
        BlobsetJournal journal(bs, meta_store);
        const UUID part_uuid = UUIDHelpers::generateV4();
        DataPartStorageFromManifest storage("data", "part_1", manifest_store, journal, part_uuid, faulty);
        FailPointInjection::enableFailPoint("scmt_object_storage_write_error");
        EXPECT_EQ(
            scmt_test::errorCodeOf([&] { storage.writeFile("data.bin", DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, {}); }),
            ErrorCodes::ABORTED);
        EXPECT_FALSE(meta_store->size(bs.manifestKey(part_uuid)).has_value());
    }

    /// 2. Write acknowledged, reply lost: object exists in underlying storage, finalize throws, manifest NOT sealed.
    ///    Arm after `writeFile` has recorded the journal entry so the fault fires on the blob's own `finalize`.
    {
        auto bs = Blobset::create(*getter(), root, registry, table_uuid, "insert", "local", "");
        BlobsetJournal journal(bs, meta_store);
        const UUID part_uuid = UUIDHelpers::generateV4();
        DataPartStorageFromManifest storage("data", "part_2", manifest_store, journal, part_uuid, faulty);
        auto out = storage.writeFile("data.bin", DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, {});
        writeString("hello-lost-reply", *out);
        FailPointInjection::enableFailPoint("scmt_object_storage_write_lost_reply");
        EXPECT_EQ(scmt_test::errorCodeOf([&] { out->finalize(); }), ErrorCodes::ABORTED);
        /// Manifest cannot be sealed because the pending file slot never completed.
#ifndef DEBUG_OR_SANITIZER_BUILD
        /// `LOGICAL_ERROR` aborts in debug and sanitizer builds; check the exception only in Release.
        EXPECT_THROW(storage.commitTransaction(), Exception);
#endif
        EXPECT_FALSE(meta_store->size(bs.manifestKey(part_uuid)).has_value());
        /// The journal has the key of the persisted object, the others of its block, and the key of the manifest.
        const auto journal_entries = meta_store->mapRead(bs.journalKey(), std::nullopt);
        EXPECT_EQ(journal_entries.size(), BlobsetJournal::FIRST_BLOCK_SIZE + 1);
        EXPECT_TRUE(journal_entries.contains(bs.manifestKey(part_uuid)));
        EXPECT_EQ(std::ranges::count_if(journal_entries, [&](const auto & entry) { return local->exists(StoredObject(entry.first)); }), 1);
    }

    /// 2a. A write to the journal fails, before or after it is applied: no key of its block is ever returned, no object is
    ///     written, and the next write records a new block.
    for (const char * failpoint : {"scmt_object_storage_write_error", "scmt_object_storage_write_lost_reply"})
    {
        SCOPED_TRACE(failpoint);
        const bool applied = std::string_view(failpoint) == "scmt_object_storage_write_lost_reply";
        auto bs = Blobset::create(*getter(), root, registry, table_uuid, "insert", "local", "");
        BlobsetJournal journal(bs, meta_store);
        const UUID part_uuid = UUIDHelpers::generateV4();
        DataPartStorageFromManifest storage("data", "part_2a", manifest_store, journal, part_uuid, faulty);
        FailPointInjection::enableFailPoint(failpoint);
        EXPECT_EQ(
            scmt_test::errorCodeOf([&] { storage.writeFile("data.bin", DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, {}); }),
            ErrorCodes::ABORTED);
        const auto entries_of_failed_write = meta_store->mapRead(bs.journalKey(), std::nullopt);
        EXPECT_EQ(entries_of_failed_write.size(), applied ? BlobsetJournal::FIRST_BLOCK_SIZE + 1 : 0);
        EXPECT_EQ(std::ranges::count_if(entries_of_failed_write, [&](const auto & entry) { return local->exists(StoredObject(entry.first)); }), 0);

        const String key = journal.allocateBlob();
        EXPECT_FALSE(entries_of_failed_write.contains(key));
        EXPECT_TRUE(meta_store->mapRead(bs.journalKey(), std::nullopt).contains(key));
    }

    /// 3. `scmt_insert_blob_write_fail_after_n` with N=2: 1st blob succeeds, 2nd fails, manifest never sealed.
    {
        auto bs = Blobset::create(*getter(), root, registry, table_uuid, "insert", "local", "");
        BlobsetJournal journal(bs, meta_store);
        const UUID part_uuid = UUIDHelpers::generateV4();
        DataPartStorageFromManifest storage("data", "part_3", manifest_store, journal, part_uuid, faulty, /*fail_blob_write_after_n_=*/ 2);
        FailPointInjection::enableFailPoint("scmt_insert_blob_write_fail_after_n");
        auto out1 = storage.writeFile("col1.bin", DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, {});
        writeString("blob-one", *out1);
        out1->finalize();
        EXPECT_EQ(
            scmt_test::errorCodeOf([&] { storage.writeFile("col2.bin", DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, {}); }),
            ErrorCodes::ABORTED);
        EXPECT_FALSE(meta_store->size(bs.manifestKey(part_uuid)).has_value());
    }

    /// 4. Read error, delete error, and eventual listing (`scmt_object_storage_list_omit_recent`).
    {
        FailPointInjection::enableFailPoint("scmt_object_storage_list_omit_recent");
        {
            auto out = faulty->writeObject(StoredObject("recent_dir/obj1"), WriteMode::Rewrite);
            writeString("payload-123456", *out);
            out->finalize();
        }
        RelativePathsWithMetadata listed;
        faulty->listObjects("recent_dir", listed, 0);
        EXPECT_TRUE(listed.empty()) << "Eventual listing failpoint should omit recently written object";

        FailPointInjection::disableFailPoint("scmt_object_storage_list_omit_recent");
        listed.clear();
        faulty->listObjects("recent_dir", listed, 0);
        ASSERT_EQ(listed.size(), 1u);

        /// Read error: never returns a silently short result.
        FailPointInjection::enableFailPoint("scmt_object_storage_read_error");
        EXPECT_EQ(
            scmt_test::errorCodeOf([&] { faulty->readObject(StoredObject("recent_dir/obj1"), {}); }),
            ErrorCodes::ABORTED);

        /// Delete error: throws ABORTED and leaves object intact; retry succeeds.
        FailPointInjection::enableFailPoint("scmt_object_storage_delete_error");
        EXPECT_EQ(
            scmt_test::errorCodeOf([&] { faulty->removeObjectIfExists(StoredObject("recent_dir/obj1")); }),
            ErrorCodes::ABORTED);
        EXPECT_TRUE(local->exists(StoredObject("recent_dir/obj1")));

        faulty->removeObjectIfExists(StoredObject("recent_dir/obj1"));
        EXPECT_FALSE(local->exists(StoredObject("recent_dir/obj1")));
    }
}

TEST(ScmtFaultInjection, PrepareReadPreservesCachingSettingsAndFaults)
{
    namespace fs = std::filesystem;
    ServerUUID::setRandomForUnitTests();
    TempDirGuard dir("scmt_prepare_read_cache");
    const auto data_dir = dir.path / "data";
    const auto cache_dir = dir.path / "cache";
    fs::create_directories(data_dir);
    fs::create_directories(cache_dir);

    FileCacheSettings cache_settings;
    cache_settings[FileCacheSetting::path] = cache_dir / "";
    cache_settings[FileCacheSetting::max_size] = 1024 * 1024;
    cache_settings[FileCacheSetting::max_elements] = 100;
    cache_settings[FileCacheSetting::max_file_segment_size] = 1024 * 1024;
    cache_settings[FileCacheSetting::boundary_alignment] = 0;
    cache_settings[FileCacheSetting::background_download_threads] = 0;

    const String cache_name = "scmt_prepare_read_test_cache";
    auto cache = FileCacheFactory::instance().getOrCreate(cache_name, cache_settings, "");
    cache->initialize();

    SCOPE_EXIT({
        FailPointInjection::disableAllFailPoints();
        FileCacheFactory::instance().clear();
    });

    auto local = std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("local_pr", data_dir.string(), false));
    auto cached = std::make_shared<CachedObjectStorage>(local, cache, cache_settings, cache_name);
    auto faulty = std::make_shared<FaultInjectingObjectStorage>(cached);
    auto meta_store = createPlainCatalogMetaStore(faulty, "scmt/");
    auto manifest_store = std::make_shared<PartManifestStorePlain>(meta_store);

    scmt_test::SharedKeeperHarness harness;
    auto raw_zk = harness.newSession().first;
    auto getter = [&]() { return std::make_shared<ZooKeeperWithFaultInjection>(raw_zk); };
    const String root = "/scmt_prepare_read";
    const UUID table_uuid = scmt_test::makeUUID("table-prepare-read");
    CatalogNode::bootstrap(getter, root);
    NodeRegistry registry(root, "node-pr", "proc-pr", "host", "query");
    registry.start(getter);

    const String payload = "cached-manifest-blob-payload-0123456789";
    const UUID part_uuid = UUIDHelpers::generateV4();
    String manifest_key;
    String blob_key;
    {
        auto bs = Blobset::create(*getter(), root, registry, table_uuid, "insert", "local", "");
        BlobsetJournal journal(bs, meta_store);
        DataPartStorageFromManifest writer("data", "part_pr", manifest_store, journal, part_uuid, faulty);
        WriteSettings ws;
        ws.enable_filesystem_cache_on_write_operations = false;
        auto out = writer.writeFile("data.bin", DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, ws);
        out->write(payload.data(), payload.size());
        out->finalize();
        writer.commitTransaction();
        manifest_key = bs.manifestKey(part_uuid);
        blob_key = manifest_store->read(manifest_key).files.at("data.bin").blob_key;
    }

    /// `FaultInjectingObjectStorage::patchSettings` forwards inner storage settings tweaks
    /// (e.g. `LocalObjectStorage` forcing `pread` and disabling O_DIRECT).
    ReadSettings base_settings;
    base_settings.local_fs_settings.direct_io_threshold = 1;
    const auto patched = faulty->patchSettings(base_settings);
    EXPECT_EQ(patched.local_fs_settings.method, LocalFSReadMethod::pread);
    EXPECT_EQ(patched.local_fs_settings.direct_io_threshold, 0u);

    /// Reading through `DataPartStorageFromManifest::prepareRead` uses `CachedObjectStorage` to
    /// populate the filesystem cache and still forwards bounds/offsets through `MissingBlobCheckingReadBuffer`.
    ReadSettings cached_read_settings;
    cached_read_settings.enable_filesystem_cache = true;
    cached_read_settings.remote_fs_settings.method = RemoteFSReadMethod::read;
    cached_read_settings.remote_fs_settings.large_buffer_size = 1024 * 1024;
    cached_read_settings.filesystem_cache_settings.read_if_exists_otherwise_bypass = false;

    DataPartStorageFromManifest reader("data", "part_pr", manifest_store, manifest_key, faulty);
    /// A disk with a cache has the name of its cache layer.
    EXPECT_EQ(reader.getDiskName(), cache_name);
    EXPECT_EQ(cache->getUsedCacheSize(), 0u);
    {
        ReadPipeline pipeline;
        reader.prepareRead("data.bin", cached_read_settings, std::nullopt, pipeline);
        auto buf = pipeline.build();
        String actual;
        readStringUntilEOF(actual, *buf);
        EXPECT_EQ(actual, payload);
    }
    EXPECT_GT(cache->getUsedCacheSize(), 0u);

    /// `BoundedReadBuffer` over `FaultInjectingObjectStorage::readObject` verifies `MissingBlobCheckingReadBuffer::getFileOffsetOfBufferEnd`.
    {
        auto bounded = std::make_unique<BoundedReadBuffer>(
            faulty->readObject(StoredObject(blob_key, "data.bin", payload.size()), patched));
        bounded->setReadUntilPosition(6);
        char prefix[16]{};
        const size_t n = bounded->read(prefix, sizeof(prefix));
        EXPECT_EQ(String(prefix, n), "cached");
        EXPECT_EQ(bounded->getFileOffsetOfBufferEnd(), 6u);
    }

    /// Cold-cache `prepareRead` still surfaces `FaultInjectingObjectStorage` failpoints and missing blobs.
    cache->removeAllReleasable(FileCache::getCommonOrigin().user_id);
    ASSERT_EQ(cache->getUsedCacheSize(), 0u);

    FailPointInjection::enableFailPoint("scmt_object_storage_read_error");
    EXPECT_EQ(
        scmt_test::errorCodeOf([&]
        {
            ReadPipeline pipeline;
            reader.prepareRead("data.bin", cached_read_settings, std::nullopt, pipeline);
            auto buf = pipeline.build();
            String actual;
            readStringUntilEOF(actual, *buf);
        }),
        ErrorCodes::ABORTED);
    FailPointInjection::disableFailPoint("scmt_object_storage_read_error");

    local->removeObjectIfExists(StoredObject(blob_key));
    EXPECT_EQ(
        scmt_test::errorCodeOf([&]
        {
            ReadPipeline pipeline;
            reader.prepareRead("data.bin", cached_read_settings, std::nullopt, pipeline);
            auto buf = pipeline.build();
            String actual;
            readStringUntilEOF(actual, *buf);
        }),
        ErrorCodes::SCMT_BLOB_MISSING);
}
