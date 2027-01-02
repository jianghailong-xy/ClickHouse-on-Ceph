/// Step 4 of the garbage collection (work item `P1.16`; protocol sections 8.5, 8.9): what the stateless tests
/// `06367_scmt_orphan_scan` and `06368_scmt_gc_keeper_regression` cannot reach, because each of their rounds is a new
/// process: a scan over several rounds, a latch in the middle of a round, the expiry of tombstones, and what a process
/// remembers from its last round.

#include <Storages/MergeTree/SharedCatalog/GcMetaState.h>
#include <Storages/MergeTree/SharedCatalog/OrphanScanner.h>
#include <Storages/MergeTree/SharedCatalog/RadosGcPools.h>
#include <Storages/MergeTree/tests/scmt_test_operations.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosMetaObjects.h>

#include <future>
#include <set>

using namespace DB;
using namespace DB::SharedCatalog;
using namespace scmt_test;

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int ACCESS_DENIED;
    extern const int NETWORK_ERROR;
}

namespace
{

constexpr Int64 HOUR = 3600 * 1000;

struct OrphanEnv : OpEnv
{
    GcMetaState state{meta_store, root};
    /// The reason of the last latch of `run`.
    String latched;

    /// The objects of a blobset that GC deleted, which a zombie wrote again: no node, and a tombstone.
    UUID zombieBlobset()
    {
        const UUID blobset = committedBlobset(/*part_ref=*/ false);
        state.writeTombstone(GcMetaState::Kind::Blobset, blobset);
        forget(blobset);
        return blobset;
    }

    /// Keeper loses the blobset.
    void forget(const UUID & blobset) const { zk->removeRecursive(CatalogPaths::blobsetPath(root, blobset)); }

    bool journalExists(const UUID & blobset) const { return !meta_store->mapRead("journals/" + toString(blobset), std::nullopt).empty(); }

    /// One call of `scanner` at the Keeper time `clock_ms`.
    OrphanScannerStats run(OrphanScanner & scanner, Int64 clock_ms) { return run(scanner, clock_ms, {{object_storage, meta_store}}); }

    OrphanScannerStats run(OrphanScanner & scanner, Int64 clock_ms, const VectorWithMemoryTracking<BlobsetStorage> & storages)
    {
        OrphanScanner::Round round;
        round.clock_ms = clock_ms;
        round.generation = 1;
        round.cluster_id = "this cluster";
        round.use_meta_store = [&](const std::shared_ptr<ICatalogMetaStore> & used) { used_stores.insert(used->identity()); };
        round.exists = [&](const std::vector<String> & nodes)
        {
            std::vector<bool> result;
            for (const auto & node : nodes)
                result.push_back(zk->exists(node));
            return result;
        };
        round.recheck = [&](const std::vector<String> & nodes)
        {
            for (const auto & node : nodes)
                if (refuse_recheck || zk->exists(node))
                    throw Exception(ErrorCodes::ABORTED, "The recheck fails");
        };
        round.latch = [&](const String & reason, const String &)
        {
            latched = reason;
            throw Exception(ErrorCodes::ABORTED, "Latched");
        };
        round.check_stop = [] {};
        OrphanScannerStats stats;
        scanner.run(storages, round, stats);
        return stats;
    }
    std::set<String> used_stores;
    bool refuse_recheck = false;

    OrphanScanner scanner(const OrphanScannerSettings & settings) const { return OrphanScanner(root, settings, getLogger("OrphanScannerTest")); }

    /// A GC leader with a scan in every round, and no grace.
    std::unique_ptr<GarbageCollector> scanningGc(
        TableStorageResolver table_storage = {}, BlobsetStorageResolver blobset_storage = {}, size_t max_retries = 10) const
    {
        GarbageCollectorSettings settings;
        settings.max_retries = max_retries;
        settings.interval_ms = 0;
        settings.old_parts_lifetime_ms = 0;
        settings.orphans.scan_interval_ms = 1;
        settings.orphans.grace_ms = 0;
        const BlobsetStorage storage{object_storage, meta_store};
        if (!table_storage)
            table_storage = [storage](const String &) { return storage; };
        if (!blobset_storage)
            blobset_storage = [storage](const String &, const String &) { return storage; };
        return std::make_unique<GarbageCollector>(
            root, gc_registry.owner(), getter(), blobset_storage, table_storage, settings, getLogger("OrphanScannerTest"), testDeduplicationWindow);
    }

    /// Until the Keeper time has passed `scan_interval_ms`: without it a fast round finds that the next scan is not due.
    void waitForNextScan() const
    {
        const String path = root + "/clock_of_test";
        zk->createOrUpdate(path, "", zkutil::CreateMode::Persistent);
        Coordination::Stat first;
        zk->get(path, &first);
        Coordination::Stat now = first;
        while (now.mtime <= first.mtime + 1)
        {
            zk->set(path, "");
            zk->get(path, &now);
        }
    }

    String latch() const
    {
        String data;
        zk->tryGet(CatalogPaths::gcLatchPath(root), data);
        return data;
    }
};

template <typename F>
bool aborts(F && f)
{
    try
    {
        f();
        return false;
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::ABORTED) << e.message();
        return true;
    }
}

}

template <typename Store>
class CatalogOrphanScan : public MetaStoreTest<Store>
{
};
TYPED_TEST_SUITE(CatalogOrphanScan, MetaStoreTypes, MetaStoreTypeNames);

TYPED_TEST(CatalogOrphanScan, OverSeveralRounds)
{
    OrphanEnv env;
    const UUID used = env.committedBlobset(/*part_ref=*/ true);
    VectorWithMemoryTracking<UUID> zombies;
    for (size_t i = 0; i < 3; ++i)
        zombies.push_back(env.zombieBlobset());

    /// Four blobs and four journals.
    OrphanScannerSettings settings;
    settings.grace_ms = HOUR;
    settings.objects_per_round = 3;
    auto scanner = env.scanner(settings);
    size_t rounds = 0;
    size_t scanned = 0;
    OrphanScannerStats stats;
    while (stats.scans_finished == 0)
    {
        ASSERT_LT(++rounds, 20u);
        EXPECT_EQ(stats.candidates, 0u);
        stats = env.run(scanner, 1000);
        /// RADOS keeps the size of a page on average only.
        if (!TypeParam::on_rados)
            EXPECT_LE(stats.objects_scanned, 3u);
        /// The background goes on at once until the scan is finished.
        EXPECT_EQ(stats.has_more, stats.scans_finished == 0);
        scanned += stats.objects_scanned;
        /// Another leader in between: the scan starts again.
        if (rounds == 1)
        {
            scanner.reset();
            scanned = 0;
        }
    }
    EXPECT_GE(rounds, 4u);
    EXPECT_EQ(scanned, 8u);
    EXPECT_EQ(stats.candidates, 6u);

    /// The next scan is not due, and the grace has not passed.
    stats = env.run(scanner, 1000 + HOUR - 1);
    EXPECT_FALSE(stats.has_more);
    EXPECT_EQ(stats.objects_scanned, 0u);
    EXPECT_EQ(stats.objects_deleted, 0u);
    EXPECT_EQ(stats.candidates, 6u);

    /// The next leader finds the candidates. A recheck that fails deletes nothing, and the round after it goes on.
    auto next = env.scanner(settings);
    env.refuse_recheck = true;
    EXPECT_TRUE(aborts([&] { env.run(next, 1000 + HOUR); }));
    for (const auto & zombie : zombies)
    {
        EXPECT_TRUE(env.blobExists(zombie));
        EXPECT_TRUE(env.journalExists(zombie));
    }
    env.refuse_recheck = false;
    stats = env.run(next, 1000 + HOUR);
    EXPECT_EQ(stats.objects_deleted, 6u);
    EXPECT_EQ(stats.candidates, 0u);
    for (const auto & zombie : zombies)
    {
        EXPECT_FALSE(env.blobExists(zombie));
        EXPECT_FALSE(env.journalExists(zombie));
    }
    EXPECT_TRUE(env.blobExists(used));
    EXPECT_TRUE(env.journalExists(used));
}

class CatalogOrphanScanOnRados : public MetaStoreTest<RadosMetaStore>
{
};

/// The listing of a directory on RADOS walks the objects of all directories. They count for `objects_per_round`: otherwise one
/// round of a scan would walk the whole pool as many times as there are directories.
TEST_F(CatalogOrphanScanOnRados, ObjectsOfOtherDirectoriesCountForTheRound)
{
    OrphanEnv env;
    const UUID zombie = env.zombieBlobset();
    constexpr size_t others = 60;
    for (size_t i = 0; i < others; ++i)
        env.meta_store->putIfAbsent("other/" + toString(i), "");

    OrphanScannerSettings settings;
    settings.grace_ms = HOUR;
    settings.objects_per_round = 10;
    auto scanner = env.scanner(settings);
    size_t rounds = 0;
    OrphanScannerStats stats;
    while (stats.scans_finished == 0)
    {
        ASSERT_LT(++rounds, 200u);
        stats = env.run(scanner, 1000);
    }
    /// At least the listing of `journals` takes several rounds on its own.
    EXPECT_GE(rounds, 4u);
    EXPECT_EQ(stats.candidates, 2u);
    EXPECT_TRUE(env.blobExists(zombie));
}

TYPED_TEST(CatalogOrphanScan, UnfinishedRecordIsNotUsed)
{
    OrphanEnv env;
    const UUID zombie = env.zombieBlobset();
    OrphanScannerSettings settings;
    settings.grace_ms = 0;
    auto scanner = env.scanner(settings);
    EXPECT_EQ(env.run(scanner, 1000).candidates, 2u);

    /// A leader stopped before it wrote `done`: its candidates are dropped, and found by the next scan.
    const auto keys = env.meta_store->listKeys(env.state.orphansDirectory());
    ASSERT_EQ(keys.size(), 2u);
    for (const auto & key : keys)
        if (key.ends_with("/done"))
            env.meta_store->remove(key);
    auto next = env.scanner(settings);
    auto stats = env.run(next, 2000);
    EXPECT_EQ(stats.objects_deleted, 0u);
    EXPECT_EQ(stats.scans_finished, 1u);
    EXPECT_EQ(stats.candidates, 2u);
    EXPECT_TRUE(env.blobExists(zombie));
    EXPECT_EQ(env.run(next, 3000).objects_deleted, 2u);
    EXPECT_FALSE(env.blobExists(zombie));
}

/// Without its tombstone an object is never deleted: after the expiry a late zombie looks like a blobset that Keeper forgot.
TYPED_TEST(CatalogOrphanScan, ExpiredTombstone)
{
    OrphanEnv env;
    const UUID zombie = env.zombieBlobset();
    const Int64 now = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    OrphanScannerSettings settings;
    settings.grace_ms = 1000 * HOUR;
    settings.scan_interval_ms = 1;
    settings.tombstone_lifetime_ms = HOUR;
    auto scanner = env.scanner(settings);

    auto stats = env.run(scanner, now);
    EXPECT_EQ(stats.tombstones_expired, 0u);
    EXPECT_EQ(stats.candidates, 2u);
    stats = env.run(scanner, now + 2 * HOUR);
    EXPECT_EQ(stats.tombstones_expired, 1u);
    EXPECT_FALSE(env.state.hasTombstone(GcMetaState::Kind::Blobset, zombie));

    EXPECT_TRUE(aborts([&] { env.run(scanner, now + 3 * HOUR); }));
    EXPECT_EQ(env.latched, "lost_blobset");
    EXPECT_TRUE(env.blobExists(zombie));
}

/// Two catalogs share a bucket. The scan of one deletes nothing of the other, and does not take it for a loss.
TYPED_TEST(CatalogOrphanScan, BlobsetOfAnotherCatalogRoot)
{
    OrphanEnv env;
    const UUID other = env.committedBlobset(/*part_ref=*/ false);
    env.forget(other);
    const String journal = "journals/" + toString(other);
    ASSERT_EQ(env.meta_store->mapRemove(journal), 1u);
    env.meta_store->mapAppend(journal, {{env.blobs.at(other), "/clickhouse/another_root"}});

    OrphanScannerSettings settings;
    settings.grace_ms = 0;
    settings.scan_interval_ms = 1;
    auto scanner = env.scanner(settings);
    for (Int64 clock : {1000, 2000, 3000})
    {
        const auto stats = env.run(scanner, clock);
        EXPECT_EQ(stats.objects_unattributed, 2u);
        EXPECT_EQ(stats.candidates, 0u);
        EXPECT_EQ(stats.objects_deleted, 0u);
    }
    EXPECT_TRUE(env.blobExists(other));
}

/// `M-GC-ORPHAN-RECHECK`: only a Keeper that was restored has the node again.
TYPED_TEST(CatalogOrphanScan, NodeOfACandidateCameBack)
{
    OrphanEnv env;
    const UUID zombie = env.zombieBlobset();
    auto gc = env.scanningGc();
    auto stats = gc->runRound();
    ASSERT_TRUE(stats.leader);
    ASSERT_EQ(stats.orphans.candidates, 2u);

    env.zk->create(CatalogPaths::blobsetPath(env.root, zombie), "", zkutil::CreateMode::Persistent);
    EXPECT_TRUE(gc->runRound().latched);
    EXPECT_NE(env.latch().find("reason: orphan_recheck\n"), String::npos) << env.latch();
    EXPECT_TRUE(env.blobExists(zombie));
    EXPECT_TRUE(gc->runRound().latched);
    EXPECT_TRUE(env.blobExists(zombie));
}

/// The latch stops a round that is in the orphan scan already: the recheck has `GC-FENCE`.
TYPED_TEST(CatalogOrphanScan, LatchInTheMiddleOfARound)
{
    OrphanEnv env;
    TempDirGuard second_dir("scmt_orphans_second");
    const ObjectStoragePtr second_storage = std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("second_disk", second_dir.path.string(), false));
    const BlobsetStorage first{env.object_storage, env.meta_store};
    const BlobsetStorage second{second_storage, createTestMetaStore(second_storage)};

    /// The round goes over the disks by identity, so the orphans of the later one are deleted after the scan of the earlier one.
    const bool first_is_earlier = first.meta_store->identity() < second.meta_store->identity();
    const auto & later = first_is_earlier ? second : first;
    const UUID zombie = UUIDHelpers::generateV4();
    const String blob = toString(zombie) + "/blob";
    {
        auto out = later.object_storage->writeObject(StoredObject(blob), WriteMode::Rewrite);
        writeString("x", *out);
        out->finalize();
    }
    GcMetaState(later.meta_store, env.root).writeTombstone(GcMetaState::Kind::Blobset, zombie);

    /// GC knows the second disk from an abandoned blobset on it.
    {
        auto session = env.getter()();
        auto abandoned = Blobset::create(*session, env.root, env.owner_registry, env.harness.table_uuid, "insert", "second_disk", "");
        const String node = CatalogPaths::blobsetPath(env.root, abandoned.id());
        env.zk->multi({
            zkutil::makeSetRequest(node, abandoned.recordWithState(BlobsetState::Abandoned), 0),
            zkutil::makeRemoveRequest(node + "/refs", -1)});
    }
    auto gc = env.scanningGc([&](const String &) { return first; }, [&](const String &, const String &) { return second; });
    const auto stats = gc->runRound();
    ASSERT_TRUE(stats.leader);
    ASSERT_EQ(stats.orphans.scans_finished, 2u);
    ASSERT_EQ(stats.orphans.candidates, 1u);

    env.waitForNextScan();
    FailPointInjection::enableFailPoint("scmt_gc_orphan_scan_between_list_and_recheck");
    auto round = std::async(std::launch::async, [&] { return aborts([&] { gc->runRound(); }); });
    FailPointInjection::waitForPause("scmt_gc_orphan_scan_between_list_and_recheck");
    env.zk->create(CatalogPaths::gcLatchPath(env.root), "operator", zkutil::CreateMode::Persistent);
    FailPointInjection::disableFailPoint("scmt_gc_orphan_scan_between_list_and_recheck");
    EXPECT_TRUE(round.get());
    EXPECT_TRUE(later.object_storage->exists(StoredObject(blob)));

    env.zk->remove(CatalogPaths::gcLatchPath(env.root));
    gc->runRound();
    EXPECT_FALSE(later.object_storage->exists(StoredObject(blob)));
}

/// An object of a blobset that started while the scan runs is not an orphan.
TYPED_TEST(CatalogOrphanScan, BlobsetStartedDuringTheScan)
{
    OrphanEnv env;
    env.committedBlobset(/*part_ref=*/ true);
    auto gc = env.scanningGc();
    FailPointInjection::enableFailPoint("scmt_gc_orphan_scan_between_list_and_recheck");
    auto round = std::async(std::launch::async, [&] { return gc->runRound(); });
    FailPointInjection::waitForPause("scmt_gc_orphan_scan_between_list_and_recheck");
    const UUID started = env.committedBlobset(/*part_ref=*/ true);
    FailPointInjection::disableFailPoint("scmt_gc_orphan_scan_between_list_and_recheck");

    const auto stats = round.get();
    EXPECT_FALSE(stats.latched);
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.orphans.scans_finished, 1u);
    EXPECT_EQ(stats.orphans.candidates, 0u);
    /// The blob of the first blobset, and the journals of both.
    EXPECT_EQ(stats.orphans.objects_scanned, 3u);
    EXPECT_TRUE(env.blobExists(started));
}

/// A restore to a point after the last `M-GC-GENERATION`, with no snapshot in the meta store: the leader itself knows how far
/// it applied the log.
TYPED_TEST(CatalogOrphanScan, LogEndsBeforeTheAppliedPosition)
{
    OrphanEnv env;
    auto gc = env.scanningGc();
    env.appendGroups(1);
    const UInt64 tip = env.appendGroups(1);
    ASSERT_FALSE(gc->runRound().latched);

    env.zk->remove(env.paths.logEntry(tip));
    env.zk->remove(env.paths.logEntry(tip - 1));
    EXPECT_TRUE(gc->runRound().latched);
    EXPECT_NE(env.latch().find("reason: log_position\n"), String::npos) << env.latch();
}

/// A failed check ends the round even if the latch cannot be created. Otherwise the round would skip the table, raise the
/// generation above the recorded one, and so hide the restore from the next round.
TYPED_TEST(CatalogOrphanScan, LatchCannotBeCreated)
{
    OrphanEnv env;
    const UUID zombie = env.zombieBlobset();
    env.state.raiseGeneration(100);
    const String generation_path = CatalogPaths::gcGenerationPath(env.root);
    const String generation = env.zk->get(generation_path);
    auto gc = env.scanningGc({}, {}, /*max_retries=*/ 0);
    {
        FailPointGuard lost("scmt_m_gc_latch_before");
        EXPECT_TRUE(aborts([&] { gc->runRound(); }));
    }
    EXPECT_EQ(env.latch(), "");
    EXPECT_EQ(env.zk->get(generation_path), generation);
    EXPECT_TRUE(env.blobExists(zombie));

    EXPECT_TRUE(gc->runRound().latched);
    EXPECT_NE(env.latch().find("reason: gc_generation\n"), String::npos) << env.latch();
}

/// The rounds that cannot read a meta store go on with the other tables and raise the generation. Once the store is back, it is
/// compared with what Keeper had before them.
TYPED_TEST(CatalogOrphanScan, MetaStoreIsUnavailableForSomeRounds)
{
    for (const bool generation : {true, false})
    {
        OrphanEnv env;
        if (generation)
            env.state.raiseGeneration(2);
        else
            env.meta_store->putIfAbsent("snapshots/" + toString(env.harness.table_uuid) + "/1000-1/root.bin", "");

        bool available = false;
        const BlobsetStorage storage{env.object_storage, env.meta_store};
        auto gc = env.scanningGc([&](const String &) -> BlobsetStorage
        {
            if (!available)
                throw Exception(ErrorCodes::NETWORK_ERROR, "The disk is unavailable");
            return storage;
        });
        for (size_t i = 0; i < 3; ++i)
        {
            const auto stats = gc->runRound();
            EXPECT_FALSE(stats.latched);
            EXPECT_EQ(stats.errors, 1u);
        }

        available = true;
        EXPECT_TRUE(gc->runRound().latched);
        EXPECT_NE(env.latch().find(generation ? "reason: gc_generation\n" : "reason: log_position\n"), String::npos) << env.latch();
    }
}

/// A meta store that can be read but not written does not get the generation of the round: nothing is collected in it, and the
/// round goes on with the table of another store (`P5.7`).
TEST(CatalogOrphanScanStores, MetaStoreIsReadOnly)
{
    OrphanEnv env;
    env.appendGroups(2);

    /// A second table with the same catalog: only its metadata differs.
    const CatalogTablePaths other(CatalogPaths::tablePath(env.root, makeUUID("other-table")));
    const std::function<void(const String &, const String &)> copy = [&](const String & from, const String & to)
    {
        env.zk->create(to, env.zk->get(from), zkutil::CreateMode::Persistent);
        for (const auto & child : env.zk->getChildren(from))
            copy(from + "/" + child, to + "/" + child);
    };
    copy(env.paths.root, other.root);
    env.zk->set(other.metadata(), env.zk->get(env.paths.metadata()) + " COMMENT 'other'");

    const TempDirGuard dir{"scmt_read_only"};
    const auto storageOf = [&](bool read_only) -> BlobsetStorage
    {
        ObjectStoragePtr storage = std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("read_only_disk", dir.path.string(), read_only));
        return {storage, createCatalogMetaStore(storage, "scmt/")};
    };
    /// A round before the disk became read-only wrote the state of GC.
    GcMetaState state(storageOf(false).meta_store, env.root);
    state.getOrCreateClusterId(env.zk->get(CatalogPaths::clusterIdPath(env.root)));

    const auto horizonOf = [&](const CatalogTablePaths & table) { return CatalogGcHorizonRecord::parse(env.zk->get(table.gcHorizon())).position; };
    const auto gcOf = [&](bool read_only)
    {
        const BlobsetStorage writable{env.object_storage, env.meta_store};
        const auto storage = storageOf(read_only);
        return env.scanningGc([=](const String & metadata) { return metadata.contains("COMMENT 'other'") ? writable : storage; });
    };

    {
        auto gc = gcOf(/*read_only=*/ true);
        for (size_t i = 0; i < 3; ++i)
        {
            const auto stats = gc->runRound();
            EXPECT_FALSE(stats.latched);
            EXPECT_GE(stats.errors, 1u);
        }
    }
    EXPECT_EQ(horizonOf(env.paths), 0u);
    EXPECT_GT(horizonOf(other), 0u);
    EXPECT_FALSE(state.generation().has_value());

    const auto stats = gcOf(/*read_only=*/ false)->runRound();
    EXPECT_FALSE(stats.latched);
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(horizonOf(env.paths), horizonOf(other));
    EXPECT_TRUE(state.generation().has_value());
}

namespace
{

/// The pools of a Ceph cluster with the objects of several tenants (work item `P3.2`). The stateless test `*_scmt_rados_orphan_scan` and the
/// integration test `test_shared_catalog_rados` use a real cluster.
struct PoolsEnv : OrphanEnv
{
    std::shared_ptr<RadosCluster> cluster = std::make_shared<RadosCluster>(RadosSettings{}, FakeRados::api());
    std::shared_ptr<RadosGcPools> pools = std::make_shared<RadosGcPools>(cluster, "data", "meta", /*max_inflight_ops_=*/ 4);
    FakeRados & fake = FakeRados::of(cluster->getIoCtx("data", "alice"));

    RadosMetaObjects data(const String & tenant) const { return {cluster, cluster->getIoCtx("data", tenant), "data/" + tenant}; }
    GcMetaState stateOf(const String & tenant) const { return {pools->metaStore(tenant), root}; }
    BlobsetStorage disk(const String & tenant) const { return {object_storage, pools->metaStore(tenant), pools, tenant}; }

    /// The RADOS objects `blob` with these suffixes, and a journal, of a new blobset. `node`: Keeper has the blobset. `tombstone`: GC deleted it.
    UUID blobset(const String & tenant, bool node, bool tombstone, const Strings & suffixes = {""}) const
    {
        const UUID id = UUIDHelpers::generateV4();
        const String blob = toString(id) + "/blob";
        for (const auto & suffix : suffixes)
            data(tenant).create(blob + suffix, "x");
        pools->metaStore(tenant)->mapAppend("journals/" + toString(id), {{blob, root}});
        if (node)
            zk->create(CatalogPaths::blobsetPath(root, id), "", zkutil::CreateMode::Persistent);
        if (tombstone)
            stateOf(tenant).writeTombstone(GcMetaState::Kind::Blobset, id);
        return id;
    }

    bool rawExists(const String & tenant, const UUID & id, const String & suffix = "") const
    {
        return data(tenant).size(toString(id) + "/blob" + suffix).has_value();
    }
    bool journalOf(const String & tenant, const UUID & id) const
    {
        return !pools->metaStore(tenant)->mapRead("journals/" + toString(id), std::nullopt).empty();
    }

    /// Calls `run` until a scan has finished and its tombstones were visited.
    OrphanScannerStats scanCompletely(OrphanScanner & scanner, Int64 clock_ms, const VectorWithMemoryTracking<BlobsetStorage> & disks)
    {
        OrphanScannerStats total;
        for (size_t i = 0; i < 1000; ++i)
        {
            const auto stats = run(scanner, clock_ms, disks);
            total.scans_finished += stats.scans_finished;
            total.objects_scanned += stats.objects_scanned;
            total.objects_deleted += stats.objects_deleted;
            total.objects_unattributed += stats.objects_unattributed;
            total.tombstones_expired += stats.tombstones_expired;
            total.candidates = stats.candidates;
            if (total.scans_finished && stats.scans_finished == 0 && stats.objects_scanned == 0)
                return total;
        }
        ADD_FAILURE() << "The scan does not end";
        return total;
    }
};

OrphanScannerSettings poolSettings()
{
    OrphanScannerSettings settings;
    settings.grace_ms = HOUR;
    settings.scan_interval_ms = 24 * HOUR;
    return settings;
}

}

/// One scan finds the orphans of every tenant, also stripes without a head, and leaves everything else alone.
TEST(CatalogOrphanScanPools, OneScanForAllTenants)
{
    for (const UInt64 objects_per_slice : {1, 3, 10'000})
    {
        PoolsEnv env;
        const UUID used = env.blobset("alice", /*node=*/ true, /*tombstone=*/ false, {"", ".1", ".2"});
        const UUID whole = env.blobset("alice", false, true, {"", ".1", ".12"});
        const UUID headless = env.blobset("bob", false, true, {".1", ".7"});
        env.data("alice").create(".ch.layout", "");
        env.data("alice").create("abc/abcdefghijklmnopqrstuvwxyzabc", "x");
        const VectorWithMemoryTracking<BlobsetStorage> disks{env.disk("alice"), env.disk("bob")};

        auto settings = poolSettings();
        settings.objects_per_slice = objects_per_slice;
        settings.objects_per_round = objects_per_slice == 1 ? 1 : 100'000;
        settings.listing_threads = 3;
        auto scanner = env.scanner(settings);
        auto stats = env.scanCompletely(scanner, 1000, disks);
        EXPECT_EQ(stats.scans_finished, 1u);
        /// Eight RADOS objects of blobs, and three journals: each of them once, however the pools are divided.
        EXPECT_EQ(stats.objects_scanned, 11u);
        EXPECT_EQ(stats.candidates, 7u);
        EXPECT_EQ(stats.objects_deleted, 0u);

        /// Another leader, which knows only one of the disks, finds the candidates of both tenants.
        env.stateOf("bob").getOrCreateClusterId("this cluster");
        auto next = env.scanner(settings);
        env.used_stores.clear();
        stats = env.run(next, 1000 + HOUR, {env.disk("alice")});
        EXPECT_EQ(stats.objects_deleted, 7u);
        EXPECT_EQ(stats.candidates, 0u);
        EXPECT_TRUE(env.used_stores.contains(env.pools->metaStore("bob")->identity()));
        for (const auto * suffix : {"", ".1", ".12"})
            EXPECT_FALSE(env.rawExists("alice", whole, suffix));
        for (const auto * suffix : {".1", ".7"})
            EXPECT_FALSE(env.rawExists("bob", headless, suffix));
        EXPECT_FALSE(env.journalOf("alice", whole));
        EXPECT_FALSE(env.journalOf("bob", headless));
        for (const auto * suffix : {"", ".1", ".2"})
            EXPECT_TRUE(env.rawExists("alice", used, suffix));
        EXPECT_TRUE(env.journalOf("alice", used));
        EXPECT_TRUE(env.data("alice").size(".ch.layout"));
        EXPECT_TRUE(env.data("alice").size("abc/abcdefghijklmnopqrstuvwxyzabc"));
    }
}

/// A tenant without a disk is scanned if GC of this very catalog used it before. A catalog of another Keeper with the same root is left alone,
/// although Keeper has none of its blobsets, and its journals name the same root.
TEST(CatalogOrphanScanPools, TenantsWithoutADisk)
{
    PoolsEnv env;
    env.stateOf("bob").getOrCreateClusterId("this cluster");
    env.stateOf("carol").getOrCreateClusterId("another cluster");
    const UUID bob = env.blobset("bob", false, true);
    const UUID carol_used = env.blobset("carol", false, false);
    const UUID carol_deleted = env.blobset("carol", false, true);
    /// GC never used this namespace.
    const UUID dave = env.blobset("dave", false, true);

    auto settings = poolSettings();
    settings.grace_ms = 0;
    auto scanner = env.scanner(settings);
    const auto stats = env.scanCompletely(scanner, 1000, {env.disk("alice")});
    EXPECT_EQ(stats.scans_finished, 1u);
    EXPECT_EQ(stats.objects_deleted, 2u);
    EXPECT_EQ(stats.objects_unattributed, 0u);
    EXPECT_EQ(env.latched, "");
    EXPECT_FALSE(env.rawExists("bob", bob));
    EXPECT_TRUE(env.rawExists("carol", carol_used));
    EXPECT_TRUE(env.rawExists("carol", carol_deleted));
    EXPECT_TRUE(env.rawExists("dave", dave));
    EXPECT_TRUE(env.pools->metaStore("carol")->listKeys("orphans").empty());
    EXPECT_FALSE(env.used_stores.contains(env.pools->metaStore("carol")->identity()));

    /// A tenant whose first table is created later is due at once.
    const auto later = env.scanCompletely(scanner, 2000, {env.disk("alice"), env.disk("dave")});
    EXPECT_EQ(later.scans_finished, 1u);
    EXPECT_FALSE(env.rawExists("dave", dave));
}

/// A blobset that Keeper forgot latches GC, whichever tenant it is of.
TEST(CatalogOrphanScanPools, LostBlobsetOfOneTenant)
{
    PoolsEnv env;
    const UUID zombie = env.blobset("alice", false, true);
    const UUID lost = env.blobset("bob", false, false, {".1"});
    auto scanner = env.scanner(poolSettings());
    EXPECT_TRUE(aborts([&] { env.scanCompletely(scanner, 1000, {env.disk("alice"), env.disk("bob")}); }));
    EXPECT_EQ(env.latched, "lost_blobset");
    EXPECT_TRUE(env.rawExists("alice", zombie));
    EXPECT_TRUE(env.rawExists("bob", lost, ".1"));
}

/// The number of requests of a walk depends on the size of the pool, not on what was left for the round when it began.
TEST(CatalogOrphanScanPools, RequestsWhenTheBudgetEndsBeforeAWalk)
{
    constexpr size_t meta_objects = 3000;
    PoolsEnv env;
    for (size_t i = 0; i < 99; ++i)
        env.data("alice").create("other/" + toString(i), "");
    for (size_t i = 0; i < meta_objects; ++i)
        env.pools->metaStore("alice")->putIfAbsent("other/" + toString(i), "");

    auto settings = poolSettings();
    settings.objects_per_slice = 1000;
    settings.listing_threads = 1;
    /// The walk over the data pool leaves 1.
    settings.objects_per_round = 100;
    auto scanner = env.scanner(settings);
    size_t rounds = 1;
    while (env.run(scanner, 1000, {env.disk("alice")}).scans_finished == 0)
        ASSERT_LT(++rounds, 20u);
    /// One slice of the data pool and three of the meta pool, which is also walked by `loadPools`; a slice of more than 1000 objects takes two requests.
    EXPECT_LE(env.fake.list_requests, 1u + 2 * 3 * 2);

    /// An empty slice counts for the round too: a round makes no more requests than it may look at objects.
    PoolsEnv empty;
    for (size_t i = 0; i < 50; ++i)
        empty.data("alice").create("other/" + toString(i), "");
    settings.objects_per_slice = 1;
    settings.objects_per_round = 10;
    auto next = empty.scanner(settings);
    empty.run(next, 1000, {empty.disk("alice")});
    /// The walk keeps its number of slices, so the rest of them are empty now.
    for (size_t i = 0; i < 50; ++i)
        empty.data("alice").remove("other/" + toString(i));
    const size_t before = empty.fake.list_requests;
    empty.run(next, 1000, {empty.disk("alice")});
    EXPECT_GT(empty.fake.list_requests, before);
    EXPECT_LE(empty.fake.list_requests, before + 10);
}

TEST(CatalogOrphanScanPools, TombstonesOfAllTenantsExpire)
{
    PoolsEnv env;
    env.stateOf("bob").getOrCreateClusterId("this cluster");
    env.stateOf("carol").getOrCreateClusterId("another cluster");
    std::map<String, UUID> ids;
    for (const auto * tenant : {"alice", "bob", "carol"})
        ids[tenant] = env.blobset(tenant, false, true, {});
    const auto exists = [&](const String & tenant) { return env.stateOf(tenant).hasTombstone(GcMetaState::Kind::Blobset, ids.at(tenant)); };

    const Int64 now = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    auto settings = poolSettings();
    settings.grace_ms = 0;
    settings.scan_interval_ms = HOUR;
    settings.tombstone_lifetime_ms = 10 * HOUR;
    auto scanner = env.scanner(settings);
    EXPECT_EQ(env.scanCompletely(scanner, now + 9 * HOUR, {env.disk("alice")}).tombstones_expired, 0u);
    EXPECT_TRUE(exists("alice") && exists("bob") && exists("carol"));
    EXPECT_EQ(env.scanCompletely(scanner, now + 11 * HOUR, {env.disk("alice")}).tombstones_expired, 2u);
    EXPECT_FALSE(exists("alice") || exists("bob"));
    EXPECT_TRUE(exists("carol"));
}

/// The fraction is that of each tenant, and the stripes of one blob count once.
TEST(CatalogOrphanScanPools, OrphanFraction)
{
    const auto latched = [](size_t zombies, const Strings & suffixes)
    {
        PoolsEnv env;
        for (size_t i = 0; i < 40; ++i)
            env.blobset("alice", /*node=*/ true, false);
        for (size_t i = 0; i < zombies; ++i)
            env.blobset("bob", false, true, suffixes);
        auto settings = poolSettings();
        settings.fraction_min_count = 5;
        settings.max_fraction = 0.5;
        auto scanner = env.scanner(settings);
        aborts([&] { env.scanCompletely(scanner, 1000, {env.disk("alice"), env.disk("bob")}); });
        return env.latched;
    };
    /// Of all objects these are fewer than a half.
    EXPECT_EQ(latched(3, {""}), "orphan_fraction");
    /// A blob and a journal per blobset.
    EXPECT_EQ(latched(2, {""}), "");
    EXPECT_EQ(latched(2, {".1", ".2", ".3", ".4", ".5"}), "");
}

/// An error of Ceph does not say that an object is gone: the scan neither latches nor deletes, and goes on when Ceph answers again.
TEST(CatalogOrphanScanPools, ErrorsOfCeph)
{
    PoolsEnv env;
    const UUID zombie = env.blobset("alice", false, true);
    auto scanner = env.scanner(poolSettings());
    const auto fails = [&]
    {
        try
        {
            env.run(scanner, 1000, {env.disk("alice")});
            return false;
        }
        catch (const Exception & e)
        {
            return e.message().contains("Input/output error");
        }
    };

    env.fake.list_error = -EIO;
    EXPECT_TRUE(fails());
    env.fake.list_error = 0;
    /// Taken for absent, the tombstone would be a lost blobset.
    env.fake.read_error = [](const std::string & name) { return name.contains("tombstones/") ? -EIO : 0; };
    EXPECT_TRUE(fails());
    EXPECT_EQ(env.latched, "");
    EXPECT_TRUE(env.pools->metaStore("alice")->listKeys("orphans").empty());

    env.fake.read_error = nullptr;
    EXPECT_EQ(env.scanCompletely(scanner, 1000, {env.disk("alice")}).candidates, 2u);
    EXPECT_TRUE(env.rawExists("alice", zombie));
    EXPECT_EQ(env.run(scanner, 1000 + HOUR, {env.disk("alice")}).objects_deleted, 2u);
    EXPECT_FALSE(env.rawExists("alice", zombie));
}

/// The meta store of the tables on a `rados` disk deletes nothing.
TEST(CatalogOrphanScanPools, OnlyGcRemoves)
{
    PoolsEnv env;
    const auto store = createRadosCatalogMetaStore(env.cluster, {.pool = "meta", .nspace = "alice", .allow_removals = false});
    ASSERT_TRUE(store->putIfAbsent("manifests/m", "x"));
    store->mapAppend("journals/j", {{"a", "b"}});
    const auto denied = [](auto && remove)
    {
        try
        {
            remove();
            return false;
        }
        catch (const Exception & e)
        {
            return e.code() == ErrorCodes::ACCESS_DENIED;
        }
    };
    EXPECT_TRUE(denied([&] { store->remove("manifests/m"); }));
    EXPECT_TRUE(denied([&] { store->removeKeys({"manifests/m"}); }));
    EXPECT_TRUE(denied([&] { store->mapRemove("journals/j"); }));
    EXPECT_TRUE(denied([&] { store->removeDirectory("manifests"); }));
    EXPECT_TRUE(store->size("manifests/m"));
    EXPECT_TRUE(env.pools->metaStore("alice")->remove("manifests/m"));
}

/// A complete round of the collector over two disks in the same pools.
TEST(CatalogOrphanScanPools, RoundOfTheCollector)
{
    PoolsEnv env;
    const UUID alice = env.blobset("alice", false, true);
    const UUID bob = env.blobset("bob", false, true, {".3"});
    /// GC knows the disk of `bob` from an abandoned blobset on it.
    {
        auto session = env.getter()();
        auto abandoned = Blobset::create(*session, env.root, env.owner_registry, env.harness.table_uuid, "insert", "bob_disk", "");
        const String node = CatalogPaths::blobsetPath(env.root, abandoned.id());
        env.zk->multi({
            zkutil::makeSetRequest(node, abandoned.recordWithState(BlobsetState::Abandoned), 0),
            zkutil::makeRemoveRequest(node + "/refs", -1)});
    }
    auto gc = env.scanningGc([&](const String &) { return env.disk("alice"); }, [&](const String &, const String &) { return env.disk("bob"); });
    auto stats = gc->runRound();
    EXPECT_EQ(stats.errors, 0u);
    /// One scan for both disks.
    EXPECT_EQ(stats.orphans.scans_finished, 1u);
    EXPECT_EQ(stats.orphans.candidates, 4u);
    stats = gc->runRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.orphans.objects_deleted, 4u);
    EXPECT_FALSE(env.rawExists("alice", alice));
    EXPECT_FALSE(env.rawExists("bob", bob, ".3"));
}
