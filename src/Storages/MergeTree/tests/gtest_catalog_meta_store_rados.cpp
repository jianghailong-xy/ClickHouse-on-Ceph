/// The RADOS layout of the meta store (work item `P1R.14`). `CatalogSnapshot*` and `CatalogOrphanScan` run over both layouts; the
/// stateless tests `*_catalog_meta_store_*` compare the layouts on real storages. Here is what depends on a large number of
/// objects, on requests that fail, or on the state of the store between two requests.

#include <Storages/MergeTree/SharedCatalog/CatalogSnapshot.h>
#include <Storages/MergeTree/SharedCatalog/GcMetaState.h>
#include <Storages/MergeTree/tests/scmt_test_operations.h>

#include <gtest/gtest.h>

#include <set>
#include <thread>

using namespace DB;
using namespace DB::SharedCatalog;
using namespace scmt_test;

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int FILE_ALREADY_EXISTS;
    extern const int SOCKET_TIMEOUT;
    extern const int TABLE_IS_READ_ONLY;
}

namespace
{

using Fault = FakeRados::Fault;

struct RadosEnv
{
    std::shared_ptr<RadosCluster> cluster = std::make_shared<RadosCluster>(RadosSettings{}, FakeRados::api());
    std::shared_ptr<ICatalogMetaStore> store = createRadosCatalogMetaStore(cluster, {.pool = "meta", .nspace = "tenant"});
    FakeRados & fake = FakeRados::of(cluster->getIoCtx("meta", "tenant"));

    std::multiset<String> listByPages(const String & directory, size_t limit, size_t & pages) const
    {
        std::multiset<String> result;
        String cursor;
        pages = 0;
        do
        {
            const auto page = store->listPage(directory, cursor, limit, /*with_time=*/ false);
            for (const auto & object : page.objects)
                result.insert(object.key);
            cursor = page.next;
            ++pages;
        } while (!cursor.empty());
        return result;
    }
};

CatalogState stateWithParts(size_t count)
{
    CatalogSnapshotData data;
    data.position = 10;
    data.metadata = "columns:\nk UInt64\n";
    for (size_t i = 0; i < count; ++i)
    {
        auto part = makePart("part" + toString(i), "202612", /*layout_version=*/ 0);
        data.active_parts.emplace(part.part_uuid, part);
    }
    return CatalogState::fromSnapshot(std::move(data));
}

}

TEST(CatalogMetaStoreRados, PagesHaveEveryObjectOnce)
{
    RadosEnv env;
    /// Another namespace of the pool is walked, but not returned.
    const auto other = createRadosCatalogMetaStore(env.cluster, {.pool = "meta", .nspace = "other"});
    std::multiset<String> expected;
    for (size_t i = 0; i < 500; ++i)
    {
        const String key = "tombstones/root/blobsets/" + toString(i);
        ASSERT_TRUE(env.store->putIfAbsent(key, "x"));
        expected.insert(key);
        env.store->putIfAbsent("tombstones/root2/" + toString(i), "x");
        other->putIfAbsent(key, "x");
    }

    /// The budget of a round of the orphan scan counts what was walked: here twice as many objects as there are in the directory.
    EXPECT_EQ(env.store->listPage("tombstones/root", "", 100'000, false).walked, 1000u);

    size_t pages = 0;
    EXPECT_EQ(env.listByPages("tombstones/root", 100, pages), expected);
    EXPECT_EQ(pages, 15u);
    EXPECT_EQ(env.listByPages("tombstones/root", 100'000, pages), expected);
    EXPECT_EQ(pages, 1u);
    EXPECT_EQ(env.listByPages("tombstones/root", 1, pages), expected);
    const auto keys = env.store->listKeys("tombstones/root");
    EXPECT_EQ(std::multiset<String>(keys.begin(), keys.end()), expected);

    /// The cursor of a page works in another process, after objects were removed and created.
    const auto first = env.store->listPage("tombstones/root", "", 100, /*with_time=*/ true);
    ASSERT_FALSE(first.next.empty());
    std::set<String> seen;
    for (const auto & object : first.objects)
    {
        EXPECT_TRUE(object.last_modified_ms);
        seen.insert(object.key);
        env.store->remove(object.key);
    }
    for (size_t i = 0; i < 1000; ++i)
        env.store->putIfAbsent("manifests/" + toString(i), "x");
    const auto next_process = createRadosCatalogMetaStore(env.cluster, {.pool = "meta", .nspace = "tenant"});
    for (String cursor = first.next; !cursor.empty();)
    {
        const auto page = next_process->listPage("tombstones/root", cursor, 100, false);
        for (const auto & object : page.objects)
            EXPECT_TRUE(seen.insert(object.key).second) << object.key;
        cursor = page.next;
    }
    EXPECT_EQ(seen, std::set<String>(expected.begin(), expected.end()));

    for (const String cursor : {"5", "5/", "/5", "5/5", "x/10", "tombstones/root/blobsets/1"})
        EXPECT_EQ(errorCodeOf([&] { env.store->listPage("tombstones/root", cursor, 100, false); }), ErrorCodes::BAD_ARGUMENTS) << cursor;
}

/// GC lists the snapshots of every table after each of its snapshots: without a walk over the pool.
TEST(CatalogMetaStoreRados, SnapshotsOfATableHaveAnIndex)
{
    RadosEnv env;
    const auto keys_of = [&](const String & directory)
    {
        const auto keys = env.store->listKeys(directory);
        return std::set<String>(keys.begin(), keys.end());
    };
    env.store->putIfAbsent("snapshots/t1/10-1/root.bin", "x");
    env.store->mapCreate("snapshots/t1/10-1/all", {{"h", "x"}}, "");
    env.store->putIfAbsent("snapshots/t2/10-1/root.bin", "x");
    EXPECT_EQ(keys_of("snapshots/t1"), (std::set<String>{"snapshots/t1/10-1/root.bin", "snapshots/t1/10-1/all"}));

    /// An object that was not created may be listed, but one that was created is never missing: the entry is written first.
    env.fake.write_fault = [](const std::string & key) { return key == "snapshots/t1/20-2/root.bin" ? Fault::LostRequest : Fault::None; };
    EXPECT_EQ(errorCodeOf([&] { env.store->putIfAbsent("snapshots/t1/20-2/root.bin", "x"); }), ErrorCodes::SOCKET_TIMEOUT);
    EXPECT_TRUE(keys_of("snapshots/t1").contains("snapshots/t1/20-2/root.bin"));
    env.fake.write_fault = [](const std::string & key) { return key == "snapshots/t1" ? Fault::LostRequest : Fault::None; };
    EXPECT_EQ(errorCodeOf([&] { env.store->putIfAbsent("snapshots/t1/30-3/root.bin", "x"); }), ErrorCodes::SOCKET_TIMEOUT);
    EXPECT_FALSE(env.store->size("snapshots/t1/30-3/root.bin"));
    /// And the entry of an object is removed last.
    EXPECT_EQ(errorCodeOf([&] { env.store->remove("snapshots/t1/10-1/root.bin"); }), ErrorCodes::SOCKET_TIMEOUT);
    EXPECT_FALSE(env.store->size("snapshots/t1/10-1/root.bin"));
    EXPECT_TRUE(keys_of("snapshots/t1").contains("snapshots/t1/10-1/root.bin"));
    env.fake.write_fault = nullptr;

    EXPECT_FALSE(env.store->remove("snapshots/t1/20-2/root.bin"));
    env.store->removeKeys({"snapshots/t1/10-1/root.bin"});
    EXPECT_EQ(keys_of("snapshots/t1"), (std::set<String>{"snapshots/t1/10-1/all"}));

    EXPECT_EQ(env.store->removeDirectory("snapshots/t1"), 1u);
    /// Nothing is left, the index included, and the other table has its snapshot.
    EXPECT_EQ(keys_of("snapshots"), (std::set<String>{"snapshots/t2", "snapshots/t2/10-1/root.bin"}));
}

TEST(CatalogMetaStoreRados, SnapshotOfALargePartition)
{
    RadosEnv env;
    const UUID table = makeUUID("table");
    const auto state = stateWithParts(3500);
    const auto written = writeCatalogSnapshot(*env.store, table, state, 1, "", 3);
    CatalogSnapshotPointer pointer;
    pointer.position = written.position;
    pointer.root = written.root;
    pointer.checksum = written.checksum;
    EXPECT_EQ(loadCatalogSnapshot(*env.store, table, pointer).toSnapshotData(), state.toSnapshotData());
    const String key = CatalogSnapshotKeys::partition(table, "10-1", "202612");
    EXPECT_EQ(env.store->mapRead(key, std::nullopt).size(), 3501u);

    /// The attempt stops between two requests for the partition: it has no root, and the same attempt can complete it.
    size_t requests = 0;
    env.fake.write_fault = [&](const std::string & name) { return name.ends_with("/202612") && ++requests > 2 ? Fault::LostRequest : Fault::None; };
    EXPECT_EQ(errorCodeOf([&] { writeCatalogSnapshot(*env.store, table, state, 2, "", 3); }), ErrorCodes::SOCKET_TIMEOUT);
    env.fake.write_fault = nullptr;
    const auto incomplete = env.store->mapRead(CatalogSnapshotKeys::partition(table, "10-2", "202612"), std::nullopt).size();
    EXPECT_GT(incomplete, 1u);
    EXPECT_LT(incomplete, 3501u);
    EXPECT_FALSE(env.store->size(CatalogSnapshotKeys::root(table, "10-2")));
    EXPECT_EQ(errorCodeOf([&] { writeCatalogSnapshot(*env.store, table, stateWithParts(5), 2, "", 3); }), ErrorCodes::FILE_ALREADY_EXISTS);
    EXPECT_EQ(writeCatalogSnapshot(*env.store, table, state, 2, "", 3).root, CatalogSnapshotKeys::root(table, "10-2"));
}

TEST(CatalogMetaStoreRados, GenerationNeverDecreases)
{
    RadosEnv env;
    GcMetaState state(env.store, "/clickhouse/scmt");
    EXPECT_EQ(state.generation(), std::nullopt);
    state.raiseGeneration(9);
    state.raiseGeneration(10);
    state.raiseGeneration(9);
    EXPECT_EQ(state.generation(), 10u);

    std::vector<std::thread> threads;
    for (size_t thread = 0; thread < 8; ++thread)
        threads.emplace_back([&, thread]
        {
            for (UInt64 value = 1; value <= 200; ++value)
                state.raiseGeneration(value * 8 + thread);
        });
    for (auto & thread : threads)
        thread.join();
    EXPECT_EQ(state.generation(), 1607u);
}

TEST(CatalogMetaStoreRados, ReadOnlyDiskWritesNothing)
{
    RadosEnv env;
    env.store->putIfAbsent("manifests/a", "x");
    env.store->raiseMonotonic("gc_state/g", 5);
    const size_t before = env.fake.write_requests;
    const auto store = createRadosCatalogMetaStore(env.cluster, {.pool = "meta", .nspace = "tenant", .read_only = true});
    const std::vector<std::function<void()>> writes{
        [&] { store->putIfAbsent("manifests/b", "x"); },
        [&] { store->remove("manifests/a"); },
        [&] { store->mapCreate("journals/a", {{"k", "v"}}, ""); },
        [&] { store->mapAppend("journals/a", {{"k", "v"}}); },
        [&] { store->mapRemove("journals/a"); },
        [&] { store->removeKeys({"manifests/a"}); },
        [&] { store->removeDirectory("manifests"); },
        [&] { store->raiseMonotonic("gc_state/g", 6); }};
    for (size_t i = 0; i < writes.size(); ++i)
        EXPECT_EQ(errorCodeOf(writes[i]), ErrorCodes::TABLE_IS_READ_ONLY) << i;
    EXPECT_EQ(env.fake.write_requests, before);
    EXPECT_EQ(store->get("manifests/a"), "x");
    EXPECT_EQ(store->readMonotonic("gc_state/g"), 5u);
}
