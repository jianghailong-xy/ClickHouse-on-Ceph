#include <Storages/MergeTree/SharedCatalog/BucketMap.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>
#include <Storages/MergeTree/tests/scmt_test_keeper.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <gtest/gtest.h>

#include <limits>

/// Tests of work item `P4.3`: the bucket map (design sections 7.3–7.5; protocol specification sections 4.1, 11.4,
/// 11.7, 11.8 and Appendix A) against `Coordination::TestKeeper`. The engine does not read the map from Keeper before
/// the catalog is wired into the storage (`P1.8`, `P1.19`); the SQL side (`system.bucket_map`, shared maps, the
/// `shared_bucket_map` setting) is the stateless test `05984_scmt_bucket_map`.

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_FORMAT_VERSION;
}

using namespace scmt_test;

namespace
{

ZooKeeperWithFaultInjectionPtr wrap(const zkutil::ZooKeeperPtr & zk)
{
    return std::make_shared<ZooKeeperWithFaultInjection>(zk);
}

VectorWithMemoryTracking<BucketMapShard> shardsNamed(std::initializer_list<const char *> names)
{
    VectorWithMemoryTracking<BucketMapShard> shards;
    for (const char * name : names)
        shards.push_back(BucketMapShard{.name = name, .replicas = {String(name) + "-r1", String(name) + "-r2"}});
    return shards;
}

/// A second table of the same catalog, with only the nodes the bucket map needs.
CatalogTablePaths createBareTable(SharedKeeperHarness & harness, const String & seed, UInt64 bucket_count, const String & shared_name)
{
    CatalogTablePaths paths(CatalogPaths::tablePath(harness.catalog_root, makeUUID(seed)));
    harness.writer_zk->createAncestors(paths.root);
    harness.writer_zk->create(paths.root, "", zkutil::CreateMode::Persistent);
    harness.writer_zk->create(paths.readers(), "", zkutil::CreateMode::Persistent);
    harness.writer_zk->multi(bucketMapCreateRequests(harness.catalog_root, paths, bucket_count, shared_name));
    return paths;
}

}

/// Appendix A encoding: round trip, the initial layout, and fail-closed parsing.
TEST(BucketMap, FormatRoundTripAndFailClosed)
{
    const BucketMap initial = makeInitialBucketMap(16);
    EXPECT_EQ(initial.epoch, 1u);
    ASSERT_EQ(initial.shards.size(), 1u);
    EXPECT_EQ(initial.shards[0].name, INITIAL_BUCKET_MAP_SHARD);
    EXPECT_TRUE(initial.shards[0].replicas.empty());
    EXPECT_EQ(initial.bucketsOfShard("all").size(), 16u);
    EXPECT_EQ(BucketMap::parse(initial.serialize()), initial);

    /// Contiguous ranges: 16 buckets over 3 shards are 5, 5 and 6 buckets.
    const BucketMap three = makeInitialBucketMap(16, shardsNamed({"a", "b", "c"}));
    EXPECT_EQ(three.bucketsOfShard("a"), (VectorWithMemoryTracking<UInt64>{0, 1, 2, 3, 4}));
    EXPECT_EQ(three.bucketsOfShard("b").size(), 5u);
    EXPECT_EQ(three.bucketsOfShard("c").size(), 6u);
    EXPECT_EQ(three.shardOfBucket(15).name, "c");
    EXPECT_TRUE(three.bucketsOfShard("missing").empty());
    EXPECT_EQ(errorCodeOf([&] { three.shardOfBucket(16); }), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(BucketMap::parse(three.serialize()), three);

    /// A table's own map and a reference: the own form is byte-identical to a map node.
    TableBucketMapRecord own;
    own.own = three;
    EXPECT_EQ(own.serialize(), three.serialize());
    EXPECT_EQ(TableBucketMapRecord::parse(own.serialize()), own);
    TableBucketMapRecord reference;
    reference.shared_name = "orders";
    reference.shared_bucket_count = 16;
    EXPECT_EQ(TableBucketMapRecord::parse(reference.serialize()), reference);
    EXPECT_TRUE(TableBucketMapRecord::parse(reference.serialize()).isShared());
    /// A reference is not a map: `R/bucket_maps/<name>` always holds a map.
    EXPECT_EQ(errorCodeOf([&] { BucketMap::parse(reference.serialize()); }), ErrorCodes::CORRUPTED_DATA);

    String wrong_version = three.serialize();
    wrong_version[0] = 2;
    EXPECT_EQ(errorCodeOf([&] { BucketMap::parse(wrong_version); }), ErrorCodes::UNKNOWN_FORMAT_VERSION);
    EXPECT_EQ(errorCodeOf([&] { BucketMap::parse(three.serialize() + "x"); }), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(errorCodeOf([&] { BucketMap::parse(three.serialize().substr(0, 9)); }), ErrorCodes::CORRUPTED_DATA);

    /// Invalid maps are refused on write and on read.
    auto expect_invalid = [](BucketMap map)
    {
        EXPECT_EQ(errorCodeOf([&] { map.serialize(); }), ErrorCodes::CORRUPTED_DATA);
    };
    BucketMap bad = three;
    bad.epoch = 0;
    expect_invalid(bad);
    bad = three;
    bad.assignment.pop_back(); /// 15 buckets
    expect_invalid(bad);
    bad = three;
    bad.assignment[3] = 3; /// no shard 3
    expect_invalid(bad);
    bad = three;
    bad.shards[1].name = "a"; /// duplicate shard
    expect_invalid(bad);
    bad = three;
    bad.shards[1].replicas.push_back("a-r1"); /// one node in two shards
    expect_invalid(bad);
    bad = three;
    bad.shards[2].name = "c/d"; /// not a node name
    expect_invalid(bad);

    /// A count larger than the remaining data is refused before allocating.
    String huge = initial.serialize().substr(0, 19); /// version, kind, epoch, change_id
    huge += "\xff\xff\xff\x0f";
    EXPECT_EQ(errorCodeOf([&] { BucketMap::parse(huge); }), ErrorCodes::CORRUPTED_DATA);

    EXPECT_EQ(errorCodeOf([] { makeInitialBucketMap(12); }), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_TRUE(isValidBucketMapName("orders_2026-12"));
    EXPECT_FALSE(isValidBucketMapName(""));
    EXPECT_FALSE(isValidBucketMapName("a/b"));
    EXPECT_FALSE(isValidBucketMapName(String(129, 'x')));
}

/// `M-TABLE-CREATE` step 7 for a table with its own map, and `M-BUCKET-MAP` with its version check.
/// The buckets are equal ranges of the hash that follow each other, from the first hash to the last: every row is in exactly one bucket.
TEST(BucketMap, HashRanges)
{
    constexpr UInt64 max_hash = std::numeric_limits<UInt64>::max();
    for (const UInt64 bucket_count : {1, 2, 4, 256, 65536})
    {
        UInt64 next = 0;
        for (UInt64 bucket = 0; bucket < bucket_count; ++bucket)
        {
            const HashRange range = hashRangeOfBuckets(bucket, bucket, bucket_count);
            ASSERT_EQ(range.min, next) << "bucket " << bucket << " of " << bucket_count;
            ASSERT_EQ(range.max - range.min, max_hash / bucket_count) << "bucket " << bucket << " of " << bucket_count;
            next = range.max + 1;
        }
        EXPECT_EQ(next, 0u) << "the last bucket of " << bucket_count << " ends at the last hash";
        EXPECT_EQ(hashRangeOfBuckets(0, bucket_count - 1, bucket_count), (HashRange{0, max_hash}));
    }
    /// A run is one range from the first hash of its first bucket to the last hash of its last one.
    EXPECT_EQ(hashRangeOfBuckets(3, 5, 8), (HashRange{hashRangeOfBuckets(3, 3, 8).min, hashRangeOfBuckets(5, 5, 8).max}));
}

TEST(BucketMap, OwnMapCreateLoadAndCommit)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    auto zk = wrap(harness.writer_zk);

    const LoadedBucketMap loaded = loadBucketMap(*zk, harness.catalog_root, harness.table_paths);
    EXPECT_EQ(loaded.path, harness.table_paths.bucketMap());
    EXPECT_TRUE(loaded.shared_name.empty());
    EXPECT_EQ(loaded.version, 0);
    EXPECT_EQ(*loaded.map, makeInitialBucketMap(16));

    const BucketMap target = makeInitialBucketMap(16, shardsNamed({"s1", "s2"}));
    const auto result = commitBucketMap(*zk, loaded, target.shards, target.assignment);
    ASSERT_EQ(result.status, BucketMapCommitStatus::Committed);
    EXPECT_EQ(result.committed.map->epoch, 2u);
    EXPECT_EQ(result.committed.version, 1);

    const LoadedBucketMap after = loadBucketMap(*zk, harness.catalog_root, harness.table_paths);
    EXPECT_EQ(after.map->epoch, 2u);
    EXPECT_EQ(after.map->shards, target.shards);
    EXPECT_EQ(after.map->assignment, target.assignment);

    /// A concurrent rebalance that read epoch 1 fails and writes nothing (protocol 11.7, `ZBADVERSION`).
    const auto stale = commitBucketMap(*zk, loaded, shardsNamed({"x"}), VectorWithMemoryTracking<UInt32>(16, 0));
    EXPECT_EQ(stale.status, BucketMapCommitStatus::Conflict);
    EXPECT_EQ(*loadBucketMap(*zk, harness.catalog_root, harness.table_paths).map, *after.map);

    /// `bucket_count` never changes, and an invalid map is never written.
    EXPECT_EQ(errorCodeOf([&] { commitBucketMap(*zk, after, shardsNamed({"x"}), VectorWithMemoryTracking<UInt32>(8, 0)); }),
        ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(errorCodeOf([&] { commitBucketMap(*zk, after, shardsNamed({"x"}), VectorWithMemoryTracking<UInt32>(16, 1)); }),
        ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(loadBucketMap(*zk, harness.catalog_root, harness.table_paths).version, 1);

    /// A corrupted node fails closed.
    harness.writer_zk->set(harness.table_paths.bucketMap(), "\x01Mgarbage");
    EXPECT_EQ(errorCodeOf([&] { loadBucketMap(*zk, harness.catalog_root, harness.table_paths); }), ErrorCodes::CORRUPTED_DATA);
}

/// Unknown outcomes of `M-BUCKET-MAP` are decided by the map it writes (protocol 3.7, model `Decide`): our
/// `change_id` in the node means applied; otherwise not applied, and the same `set` is never issued again.
TEST(BucketMap, CommitUnknownOutcome)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    auto [session, control] = harness.newSession();
    auto zk = wrap(session);
    auto writer = wrap(harness.writer_zk);

    /// The `set` applied and its response was lost: adopted.
    LoadedBucketMap current = loadBucketMap(*zk, harness.catalog_root, harness.table_paths);
    const BucketMap two = makeInitialBucketMap(16, shardsNamed({"s1", "s2"}));
    {
        std::lock_guard lock(control->mutex);
        control->lose_next_set_response = true;
    }
    auto result = commitBucketMap(*zk, current, two.shards, two.assignment);
    ASSERT_EQ(result.status, BucketMapCommitStatus::Committed);
    EXPECT_EQ(result.committed.map->epoch, 2u);
    EXPECT_EQ(result.committed.version, 1);
    EXPECT_NE(result.committed.map->change_id, UUIDHelpers::Nil);
    EXPECT_EQ(loadBucketMap(*zk, harness.catalog_root, harness.table_paths).map->change_id, result.committed.map->change_id);

    /// The `set` was not applied: `NotApplied`, and nothing is written.
    current = result.committed;
    const BucketMap three = makeInitialBucketMap(16, shardsNamed({"s1", "s2", "s3"}));
    {
        std::lock_guard lock(control->mutex);
        control->fail_next_set = true;
    }
    EXPECT_EQ(commitBucketMap(*zk, current, three.shards, three.assignment).status, BucketMapCommitStatus::NotApplied);
    EXPECT_EQ(loadBucketMap(*zk, harness.catalog_root, harness.table_paths).version, 1);

    /// Not applied, while a concurrent rebalance wrote the very same assignment: still not ours, `NotApplied`.
    {
        std::lock_guard lock(control->mutex);
        control->fail_next_set = true;
    }
    ASSERT_EQ(commitBucketMap(*writer, current, three.shards, three.assignment).status, BucketMapCommitStatus::Committed);
    EXPECT_EQ(commitBucketMap(*zk, current, three.shards, three.assignment).status, BucketMapCommitStatus::NotApplied);

    /// From a new read the rebalance can commit.
    current = loadBucketMap(*zk, harness.catalog_root, harness.table_paths);
    EXPECT_EQ(current.map->epoch, 3u);
    result = commitBucketMap(*zk, current, two.shards, two.assignment);
    ASSERT_EQ(result.status, BucketMapCommitStatus::Committed);
    EXPECT_EQ(result.committed.map->epoch, 4u);
}

/// Shared maps (`R/bucket_maps/<name>`, `M-BUCKET-MAP-SHARED-CREATE`): created once, used by several tables with the
/// same `bucket_count`, and one `M-BUCKET-MAP` changes the map of all of them at once.
TEST(BucketMap, SharedMapForColocatedTables)
{
    SharedKeeperHarness harness;
    auto zk = wrap(harness.writer_zk);

    /// The reference requires the shared map to exist (the `check` of step 7).
    harness.writer_zk->createAncestors(harness.table_paths.root);
    EXPECT_THROW(harness.bootstrapTable("CREATE TABLE t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k", 16, "orders"),
        zkutil::KeeperException);
    EXPECT_FALSE(harness.writer_zk->exists(harness.table_paths.root));

    const LoadedBucketMap created = ensureSharedBucketMap(*zk, harness.catalog_root, "orders", 16);
    EXPECT_EQ(created.path, harness.catalog_root + "/bucket_maps/orders");
    EXPECT_EQ(*created.map, makeInitialBucketMap(16));
    /// Idempotent: a second table (or a retry) finds the map.
    EXPECT_EQ(ensureSharedBucketMap(*zk, harness.catalog_root, "orders", 16).version, created.version);
    /// Co-located tables have the same buckets.
    EXPECT_EQ(errorCodeOf([&] { ensureSharedBucketMap(*zk, harness.catalog_root, "orders", 32); }), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(errorCodeOf([&] { ensureSharedBucketMap(*zk, harness.catalog_root, "../x", 16); }), ErrorCodes::BAD_ARGUMENTS);

    harness.bootstrapTable("CREATE TABLE t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k", 16, "orders");
    const CatalogTablePaths customers = createBareTable(harness, "table-customers", 16, "orders");

    const LoadedBucketMap a = loadBucketMap(*zk, harness.catalog_root, harness.table_paths);
    const LoadedBucketMap b = loadBucketMap(*zk, harness.catalog_root, customers);
    EXPECT_EQ(a.path, created.path);
    EXPECT_EQ(b.path, created.path);
    EXPECT_EQ(a.shared_name, "orders");
    EXPECT_EQ(*a.map, *b.map);

    const BucketMap target = makeInitialBucketMap(16, shardsNamed({"s1", "s2", "s3", "s4"}));
    ASSERT_EQ(commitBucketMap(*zk, a, target.shards, target.assignment).status, BucketMapCommitStatus::Committed);
    /// The tables' own nodes are unchanged; both see epoch 2.
    EXPECT_EQ(loadBucketMap(*zk, harness.catalog_root, harness.table_paths).map->epoch, 2u);
    EXPECT_EQ(loadBucketMap(*zk, harness.catalog_root, customers).map->epoch, 2u);
    EXPECT_EQ(loadBucketMap(*zk, harness.catalog_root, customers).map->assignment, target.assignment);
    Coordination::Stat stat;
    harness.writer_zk->get(customers.bucketMap(), &stat);
    EXPECT_EQ(stat.version, 0);

    /// A reference whose `bucket_count` differs from the shared map fails closed.
    const CatalogTablePaths odd = createBareTable(harness, "table-odd", 8, "orders");
    EXPECT_EQ(errorCodeOf([&] { loadBucketMap(*zk, harness.catalog_root, odd); }), ErrorCodes::CORRUPTED_DATA);
}

/// The holder: leases pin the epoch of their snapshot, `oldestEpochInUse` never decreases, and `update` refuses to go
/// back.
TEST(BucketMapHolder, OldestEpochInUse)
{
    auto holder = std::make_shared<BucketMapHolder>("tables/t/bucket_map", "", makeInitialBucketMap(4));
    EXPECT_EQ(holder->oldestEpochInUse(), 1u);

    UInt64 notified = 0;
    const UInt64 listener = holder->addEpochListener([&](UInt64 epoch) { notified = epoch; });

    auto old_query = holder->acquire();
    EXPECT_EQ(old_query->epoch(), 1u);

    BucketMap next = makeInitialBucketMap(4, shardsNamed({"s1", "s2"}));
    next.epoch = 2;
    EXPECT_TRUE(holder->update(next));
    EXPECT_EQ(notified, 2u);
    EXPECT_FALSE(holder->update(next)); /// same epoch, same map: nothing happens
    EXPECT_EQ(holder->currentEpoch(), 2u);
    /// The running query still holds epoch 1, and keeps reading its own snapshot.
    EXPECT_EQ(holder->oldestEpochInUse(), 1u);
    EXPECT_EQ(old_query->map().shards.size(), 1u);

    auto new_query = holder->acquire();
    EXPECT_EQ(new_query->epoch(), 2u);
    EXPECT_EQ((holder->leasesByEpoch()), (MapWithMemoryTracking<UInt64, size_t>{{1, 1}, {2, 1}}));

    old_query.reset();
    EXPECT_EQ(holder->oldestEpochInUse(), 2u);
    new_query.reset();
    EXPECT_EQ(holder->oldestEpochInUse(), 2u);
    EXPECT_TRUE(holder->leasesByEpoch().empty());

    holder->removeEpochListener(listener);
    next.epoch = 3;
    EXPECT_TRUE(holder->update(next));
    EXPECT_EQ(notified, 2u);

#ifndef DEBUG_OR_SANITIZER_BUILD
    /// Going back, two maps at one epoch, or another `bucket_count` are `LOGICAL_ERROR` exceptions (which abort debug
    /// builds); the map is unchanged.
    BucketMap older = next;
    older.epoch = 2;
    EXPECT_EQ(errorCodeOf([&] { holder->update(older); }), ErrorCodes::LOGICAL_ERROR);
    BucketMap different = makeInitialBucketMap(4);
    different.epoch = 3;
    EXPECT_EQ(errorCodeOf([&] { holder->update(different); }), ErrorCodes::LOGICAL_ERROR);
    BucketMap wider = makeInitialBucketMap(8);
    wider.epoch = 4;
    EXPECT_EQ(errorCodeOf([&] { holder->update(wider); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(holder->currentEpoch(), 3u);
#endif
}

/// Co-located joins: tables of one shared map get one lease, so both sides route every bucket to the same shard.
TEST(BucketMapHolder, SharedRegistryAndColocatedLeases)
{
    auto & registry = SharedBucketMapRegistry::instance();
    auto initial = [] { return makeInitialBucketMap(16); };
    auto orders = registry.getOrCreate("gtest_orders", 16, initial);
    auto customers = registry.getOrCreate("gtest_orders", 16, initial);
    EXPECT_EQ(orders, customers);
    EXPECT_EQ(orders->path(), "bucket_maps/gtest_orders");
    EXPECT_EQ(errorCodeOf([&] { registry.getOrCreate("gtest_orders", 8, [] { return makeInitialBucketMap(8); }); }), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(errorCodeOf([&] { registry.getOrCreate("a/b", 16, initial); }), ErrorCodes::BAD_ARGUMENTS);

    auto own = std::make_shared<BucketMapHolder>("tables/x/bucket_map", "", makeInitialBucketMap(16));

    {
        auto join = acquireColocated({orders, customers});
        EXPECT_TRUE(join.colocated);
        ASSERT_EQ(join.leases.size(), 2u);
        EXPECT_EQ(join.leases[0], join.leases[1]);

        /// A rebalance during the join does not change what the join reads.
        BucketMap next = makeInitialBucketMap(16, shardsNamed({"s1", "s2"}));
        next.epoch = 2;
        orders->update(next);
        EXPECT_EQ(join.leases[1]->epoch(), 1u);
        EXPECT_EQ(customers->oldestEpochInUse(), 1u);
    }
    EXPECT_EQ(customers->oldestEpochInUse(), 2u);

    auto join = acquireColocated({orders, own});
    EXPECT_FALSE(join.colocated);
    EXPECT_NE(join.leases[0], join.leases[1]);

    /// The registry keeps a holder only while a table uses it.
    join = {};
    orders.reset();
    customers.reset();
    auto fresh = registry.getOrCreate("gtest_orders", 8, [] { return makeInitialBucketMap(8); });
    EXPECT_EQ(fresh->bucketCount(), 8u);
}

/// The oldest epoch in use is what `M-READER-UPDATE` publishes in `readers/*`, and what a shard removal waits for
/// (design 7.5).
TEST(BucketMap, OldestEpochPublishedInReaders)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();

    auto holder = std::make_shared<BucketMapHolder>(
        tableBucketMapRelativePath(harness.table_uuid), "", *loadBucketMap(*wrap(harness.writer_zk), harness.catalog_root, harness.table_paths).map);

    zkutil::ZooKeeperPtr session = harness.newSession().first;
    CatalogLogTailer tailer(
        harness.table_paths, CatalogLogTailer::RawZooKeeperGetter([&] { return session; }), CatalogState{}, /*retry_backoff_ms_=*/5, {});
    ASSERT_EQ(tailer.pollOnce(), CatalogTailerStatus::Running);
    auto registration = std::make_shared<ReaderRegistration>(
        harness.table_paths, "n1", 1, [&] { return wrap(session); }, tailer,
        [](const CatalogSnapshotPointer &) -> CatalogState { throw Exception(ErrorCodes::LOGICAL_ERROR, "No snapshot in this test"); },
        ReaderRegistrationSettings{},
        [holder] { return holder->oldestEpochInUse(); });
    ASSERT_EQ(registration->tryRegisterOnce(), ReaderRegisterResult::Registered);

    ReaderRegistry registry([&] { return wrap(session); });
    registry.add(registration);
    /// The urgent write on a new epoch (protocol 10.4.1, rule 4).
    holder->addEpochListener([&](UInt64) { registry.flushUrgent(*registration); });

    auto zk = wrap(harness.writer_zk);
    EXPECT_EQ(minReaderBucketMapEpoch(*zk, {harness.table_paths}), 1u);

    auto running_query = holder->acquire();
    LoadedBucketMap loaded = loadBucketMap(*zk, harness.catalog_root, harness.table_paths);
    const BucketMap target = makeInitialBucketMap(16, shardsNamed({"s1", "s2"}));
    const auto committed = commitBucketMap(*zk, loaded, target.shards, target.assignment);
    ASSERT_EQ(committed.status, BucketMapCommitStatus::Committed);
    holder->update(*committed.committed.map);

    /// The query that started at epoch 1 holds the published epoch back: the old owners keep their state, and a shard
    /// removal keeps waiting.
    registry.flush();
    auto readers = listReaderBucketMapEpochs(*zk, harness.table_paths);
    ASSERT_EQ(readers.size(), 1u);
    EXPECT_EQ(readers[0].node, "n1");
    EXPECT_EQ(readers[0].bucket_map_epoch, 1u);
    EXPECT_EQ(minReaderBucketMapEpoch(*zk, {harness.table_paths}), 1u);

    running_query.reset();
    EXPECT_EQ(registry.flush().sets, 1u);
    EXPECT_EQ(minReaderBucketMapEpoch(*zk, {harness.table_paths}), 2u);

    /// No readers: nothing to wait for.
    registry.remove(registration);
    registration->unregister();
    EXPECT_EQ(minReaderBucketMapEpoch(*zk, {harness.table_paths}), std::nullopt);
    tailer.stop();
}
