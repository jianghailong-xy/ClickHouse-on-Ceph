#include <Storages/MergeTree/SharedCatalog/CatalogChecker.h>
#include <Storages/MergeTree/SharedCatalog/CatalogSnapshot.h>
#include <Storages/MergeTree/SharedCatalog/GcMetaState.h>
#include <Storages/MergeTree/SharedCatalog/InsertCommit.h>
#include <Storages/MergeTree/SharedCatalog/MutationCommit.h>
#include <Storages/MergeTree/SharedCatalog/TableLifecycle.h>
#include <Storages/MergeTree/tests/scmt_test_operations.h>

#include <fmt/ranges.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <thread>

/// Snapshots of the catalog and log truncation (work item `P1.17`; design section 5.8; protocol sections 5.4, 10.1, 10.2,
/// 11.4 and 11.6): the objects, and the rounds of the GC leader that publish, truncate and purge.

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int CORRUPTED_DATA;
    extern const int FILE_ALREADY_EXISTS;
    extern const int FILE_DOESNT_EXIST;
    extern const int UNKNOWN_STATUS_OF_INSERT;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
    extern const int UNKNOWN_TABLE;
}

using namespace scmt_test;

namespace
{

/// A state with every field that a snapshot carries, over three partitions, one of which is of patch parts.
CatalogState richState(UInt64 position = 100)
{
    CatalogSnapshotData data;
    data.position = position;
    data.metadata = "columns:\nk UInt64\n";
    data.metadata_version = 3;
    data.layout_version = 1;
    data.mutation_fence_version = 4;
    data.table_fence_version = 2;
    data.last_conversion_layout = 1;
    data.range_fences = {{"202611", 5}, {"202612", 1}};
    data.patch_fences = {{"202612", 7}};
    const auto add = [](auto & parts, const String & seed, const String & partition_id)
    {
        auto part = makePart(seed, partition_id, /*layout_version=*/ 1);
        part.has_explicit_range = true;
        part.min_block = 2;
        part.max_block = 8;
        part.level = 3;
        part.data_version = 8;
        part.ttl_infos = "ttl format version: 1\n";
        part.projections = {"p1", "p2"};
        parts.emplace(part.part_uuid, part);
    };
    add(data.active_parts, "a1", "202611");
    add(data.active_parts, "a2", "202612");
    add(data.active_parts, "a3", "202612");
    add(data.active_parts, "a4", "a/b.c-\xff");
    add(data.detached_parts, "d1", "202612");
    for (const bool covered : {false, true})
    {
        CatalogRemovedPart removed;
        removed.part_uuid = makeUUID(covered ? "r1" : "r2");
        removed.partition_id = covered ? "202611" : "gone";
        removed.removal_position = 60 + covered;
        removed.covered_by_range_drop = covered;
        removed.blobsets = {makeUUID("rb1"), makeUUID("rb2")};
        data.pending_removals.emplace(removed.part_uuid, removed);
    }
    data.pending_mutations.emplace(90, CatalogPendingMutation{
        .version = 90, .commands = "UPDATE v = 1 WHERE 1", .partition_ids = {"202611", "202612"}, .is_conversion = false, .layout_version = 1, .create_time_sec = 11, .affected_rows = {{0, 3}, {2, 5}}});
    for (const bool killed : {false, true})
    {
        const UInt64 version = 70 + killed;
        data.finished_mutations.emplace(version, CatalogFinishedMutation{
            .mutation = {.version = version, .commands = "DELETE WHERE k = 1", .partition_ids = {}, .is_conversion = !killed, .layout_version = 0, .create_time_sec = 12, .affected_rows = {}},
            .finish_time_sec = 13,
            .is_killed = killed,
            .is_hidden = !killed});
    }
    return CatalogState::fromSnapshot(std::move(data));
}

struct SnapshotObjects
{
    TempDirGuard dir{"scmt_snapshots"};
    ObjectStoragePtr object_storage = std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("test_disk", dir.path.string(), false));
    std::shared_ptr<ICatalogMetaStore> store = createTestMetaStore(object_storage);
    const UUID table = makeUUID("table");

    static CatalogSnapshotPointer pointerTo(const WrittenCatalogSnapshot & written)
    {
        CatalogSnapshotPointer pointer;
        pointer.position = written.position;
        pointer.root = written.root;
        pointer.checksum = written.checksum;
        return pointer;
    }

    Strings keys() const
    {
        const auto listed = store->listKeys(CatalogSnapshotKeys::table(table));
        Strings result(listed.begin(), listed.end());
        std::sort(result.begin(), result.end());
        return result;
    }

    void overwrite(const String & key, const String & bytes) const
    {
        store->remove(key);
        ASSERT_TRUE(store->putIfAbsent(key, bytes));
    }

    void overwrite(const String & key, const CatalogMap & entries) const
    {
        store->remove(key);
        ASSERT_TRUE(store->mapCreate(key, entries, ""));
    }

    /// Whether the object is a partition in a store with maps.
    bool isMap(const String & key) const { return store->hasNativeMaps() && !key.ends_with("/root.bin"); }
};

/// `state` with one more active part in `partition_id`, at `position`.
CatalogState withPart(const CatalogState & state, const String & seed, const String & partition_id, UInt64 position)
{
    auto data = state.toSnapshotData();
    data.position = position;
    auto part = makePart(seed, partition_id, /*layout_version=*/ 1);
    part.has_explicit_range = true;
    data.active_parts.emplace(part.part_uuid, part);
    return CatalogState::fromSnapshot(std::move(data));
}

}

template <typename Store>
class CatalogSnapshotObjects : public MetaStoreTest<Store>
{
};
TYPED_TEST_SUITE(CatalogSnapshotObjects, MetaStoreTypes, MetaStoreTypeNames);

template <typename Store>
class CatalogSnapshotGc : public MetaStoreTest<Store>
{
};
TYPED_TEST_SUITE(CatalogSnapshotGc, MetaStoreTypes, MetaStoreTypeNames);

template <typename Store>
class CatalogSnapshotCheck : public MetaStoreTest<Store>
{
};
TYPED_TEST_SUITE(CatalogSnapshotCheck, MetaStoreTypes, MetaStoreTypeNames);

TYPED_TEST(CatalogSnapshotObjects, CarryTheWholeState)
{
    SnapshotObjects objects;
    const auto state = richState();
    ASSERT_EQ(state.pendingMutations().size(), 1u);

    const auto written = writeCatalogSnapshot(*objects.store, objects.table, state, /*generation=*/ 7, /*published_root=*/ "", /*retention=*/ 3);
    EXPECT_EQ(written.position, 100u);
    EXPECT_EQ(written.partitions_written, 4u);
    EXPECT_EQ(written.partitions_reused, 0u);
    EXPECT_EQ(written.root, CatalogSnapshotKeys::root(objects.table, "100-7"));
    EXPECT_EQ(objects.keys().size(), 5u);

    const auto loaded = loadCatalogSnapshot(*objects.store, objects.table, SnapshotObjects::pointerTo(written));
    /// Everything, with the lists that are not part of the shared state.
    EXPECT_EQ(loaded.toSnapshotData(), state.toSnapshotData());
    EXPECT_EQ(loaded.checksum(), state.checksum());
    EXPECT_EQ(loaded.pendingRemovals().size(), 2u);
    EXPECT_EQ(loaded.finishedMutations().size(), 2u);

    /// A request that the object storage client sent twice, then an attempt that is not the same.
    EXPECT_EQ(writeCatalogSnapshot(*objects.store, objects.table, state, 7, "", 3).root, written.root);
    EXPECT_EQ(errorCodeOf([&] { writeCatalogSnapshot(*objects.store, objects.table, withPart(state, "x", "202612", 100), 7, "", 3); }),
        ErrorCodes::FILE_ALREADY_EXISTS);
}

TYPED_TEST(CatalogSnapshotObjects, UnchangedPartitionsAreNotWrittenAgain)
{
    SnapshotObjects objects;
    const auto first_state = richState();
    const auto first = writeCatalogSnapshot(*objects.store, objects.table, first_state, 1, "", 3);

    const auto second_state = withPart(first_state, "new", "202611", 102);
    const auto second = writeCatalogSnapshot(*objects.store, objects.table, second_state, 2, first.root, 3);
    EXPECT_EQ(second.partitions_written, 1u);
    EXPECT_EQ(second.partitions_reused, 3u);
    EXPECT_EQ(objects.keys().size(), 7u);

    /// The pending removals belong to the content of a partition too.
    auto data = second_state.toSnapshotData();
    data.position = 104;
    std::erase_if(data.pending_removals, [](const auto & item) { return item.second.partition_id == "gone"; });
    const auto third_state = CatalogState::fromSnapshot(std::move(data));
    const auto third = writeCatalogSnapshot(*objects.store, objects.table, third_state, 3, second.root, 3);
    EXPECT_EQ(third.partitions_written, 0u);
    EXPECT_EQ(third.partitions_reused, 3u);

    for (const auto & [written, state] : {std::pair(first, &first_state), std::pair(second, &second_state), std::pair(third, &third_state)})
        EXPECT_EQ(loadCatalogSnapshot(*objects.store, objects.table, SnapshotObjects::pointerTo(written)).toSnapshotData(), state->toSnapshotData());
}

TYPED_TEST(CatalogSnapshotObjects, DamagedObjectsFailClosed)
{
    SnapshotObjects objects;
    const auto state = richState();
    const auto written = writeCatalogSnapshot(*objects.store, objects.table, state, 1, "", 3);
    const auto pointer = SnapshotObjects::pointerTo(written);
    const auto load = [&](const CatalogSnapshotPointer & from) { return errorCodeOf([&] { loadCatalogSnapshot(*objects.store, objects.table, from); }); };
    ASSERT_EQ(load(pointer), 0);

    const auto keys = objects.keys();
    for (const auto & key : keys)
    {
        if (objects.isMap(key))
        {
            const auto entries = objects.store->mapRead(key, std::nullopt);
            ASSERT_GE(entries.size(), 2u);
            for (const auto & [name, value] : entries)
            {
                for (size_t i = 0; i < value.size(); i += 1 + value.size() / 40)
                {
                    auto damaged = entries;
                    damaged[name][i] ^= 0x20;
                    objects.overwrite(key, damaged);
                    EXPECT_NE(load(pointer), 0) << key << " entry " << name << " byte " << i;
                }
                /// Without one entry, with an entry twice, and with one under another name.
                auto damaged = entries;
                damaged.erase(name);
                objects.overwrite(key, damaged);
                EXPECT_EQ(load(pointer), ErrorCodes::CORRUPTED_DATA) << key << " without " << name;
                damaged = entries;
                damaged["a/" + toString(makeUUID("another"))] = value;
                objects.overwrite(key, damaged);
                EXPECT_EQ(load(pointer), ErrorCodes::CORRUPTED_DATA) << key << " with a copy of " << name;
                damaged = entries;
                damaged["x"] = value;
                objects.overwrite(key, damaged);
                EXPECT_EQ(load(pointer), ErrorCodes::CORRUPTED_DATA) << key << " with an unknown entry";
            }
            objects.store->remove(key);
            EXPECT_EQ(load(pointer), ErrorCodes::FILE_DOESNT_EXIST) << key;
            objects.overwrite(key, entries);
            continue;
        }
        const String bytes = *objects.store->get(key);
        /// The list that no checksum of the protocol covers is damaged like any other byte.
        for (size_t i = 0; i < bytes.size(); i += 1 + bytes.size() / 40)
        {
            String damaged = bytes;
            damaged[i] ^= 0x20;
            objects.overwrite(key, damaged);
            EXPECT_NE(load(pointer), 0) << key << " byte " << i;
        }
        objects.overwrite(key, bytes.substr(0, bytes.size() / 2));
        EXPECT_EQ(load(pointer), ErrorCodes::CORRUPTED_DATA) << key;
        objects.overwrite(key, "");
        EXPECT_EQ(load(pointer), ErrorCodes::CORRUPTED_DATA) << key;
        objects.store->remove(key);
        EXPECT_EQ(load(pointer), ErrorCodes::FILE_DOESNT_EXIST) << key;
        ASSERT_TRUE(objects.store->putIfAbsent(key, bytes));
    }
    ASSERT_EQ(load(pointer), 0);

    /// The object of one partition in the place of another one.
    const String first = CatalogSnapshotKeys::partition(objects.table, "100-1", "202611");
    const String second = CatalogSnapshotKeys::partition(objects.table, "100-1", "202612");
    if (objects.isMap(first))
    {
        const auto first_entries = objects.store->mapRead(first, std::nullopt);
        objects.overwrite(first, objects.store->mapRead(second, std::nullopt));
        EXPECT_EQ(load(pointer), ErrorCodes::CORRUPTED_DATA);
        objects.overwrite(first, first_entries);
    }
    else
    {
        const String first_bytes = *objects.store->get(first);
        objects.overwrite(first, *objects.store->get(second));
        EXPECT_EQ(load(pointer), ErrorCodes::CORRUPTED_DATA);
        objects.overwrite(first, first_bytes);
    }
    ASSERT_EQ(load(pointer), 0);

    /// A pointer that does not belong to the objects.
    auto wrong = pointer;
    wrong.position = 98;
    EXPECT_EQ(load(wrong), ErrorCodes::CORRUPTED_DATA);
    wrong = pointer;
    wrong.checksum = *pointer.checksum + UInt128(1);
    EXPECT_EQ(load(wrong), ErrorCodes::CORRUPTED_DATA);
    wrong.checksum.reset();
    EXPECT_EQ(load(wrong), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(errorCodeOf([&] { loadCatalogSnapshot(*objects.store, makeUUID("another table"), pointer); }), ErrorCodes::CORRUPTED_DATA);
}

TYPED_TEST(CatalogSnapshotObjects, RetentionDeletesOnlyWhatNoKeptSnapshotUses)
{
    SnapshotObjects objects;
    auto state = richState();
    VectorWithMemoryTracking<WrittenCatalogSnapshot> published;
    const auto publish = [&](size_t retention)
    {
        const UInt64 position = 100 + published.size() * 2;
        /// The partition `202612` never changes: all snapshots use the object of the first one.
        state = withPart(state, "p" + toString(position), "202611", position);
        published.push_back(writeCatalogSnapshot(
            *objects.store, objects.table, state, /*generation=*/ position, published.empty() ? "" : published.back().root, retention));
    };
    const auto load = [&](size_t i) { return errorCodeOf([&] { loadCatalogSnapshot(*objects.store, objects.table, SnapshotObjects::pointerTo(published[i])); }); };
    const auto clean = [&](size_t i, size_t retention) { return removeOldCatalogSnapshots(*objects.store, objects.table, SnapshotObjects::pointerTo(published[i]), retention); };

    for (size_t i = 0; i < 5; ++i)
        publish(3);
    /// Attempts of leaders that did not publish: below the pointer, and above it.
    writeCatalogSnapshot(*objects.store, objects.table, withPart(state, "x", "202611", 107), /*generation=*/ 1, "", 3);
    const auto above = writeCatalogSnapshot(*objects.store, objects.table, withPart(state, "y", "202611", 200), /*generation=*/ 2, "", 3);

    /// A leader that lost its leadership cleans up after its own snapshot: it deletes nothing that a later one uses.
    clean(2, 3);
    for (size_t i = 0; i < 5; ++i)
        EXPECT_EQ(load(i), 0) << i;

    /// The root and one partition of the two oldest snapshots, and the five objects of the attempt below.
    EXPECT_EQ(clean(4, 3), 2u + 2u + 5u);
    for (size_t i = 0; i < 5; ++i)
        EXPECT_EQ(load(i), i < 2 ? ErrorCodes::FILE_DOESNT_EXIST : 0) << i;
    EXPECT_EQ(errorCodeOf([&] { loadCatalogSnapshot(*objects.store, objects.table, SnapshotObjects::pointerTo(above)); }), 0);
    EXPECT_EQ(clean(4, 3), 0u);

    /// `snapshot_retention` lowered, then raised: the snapshots that the lower one deleted are not missed.
    EXPECT_EQ(clean(4, 1), 4u);
    EXPECT_EQ(load(4), 0);
    publish(3);
    EXPECT_EQ(clean(5, 3), 0u);
    EXPECT_EQ(load(4), 0);
    EXPECT_EQ(load(5), 0);

    EXPECT_GT(removeAllCatalogSnapshots(*objects.store, objects.table), 0u);
    EXPECT_TRUE(objects.keys().empty());
}

namespace
{

class PausingObjectStorage : public LocalObjectStorage
{
public:
    PausingObjectStorage(LocalObjectStorageSettings settings, const UUID & paused_uuid_)
        : LocalObjectStorage(std::move(settings)), paused_uuid(toString(paused_uuid_))
    {
    }

    void removeObjectsIfExist(const StoredObjects & objects, StoredObjects * successful_objects = nullptr) override
    {
        for (const auto & object : objects)
        {
            if (!object.remote_path.contains(paused_uuid))
                continue;
            std::unique_lock lock(mutex);
            paused = true;
            pause_cv.notify_all();
            resume_cv.wait(lock, [&] { return resumed; });
        }
        LocalObjectStorage::removeObjectsIfExist(objects, successful_objects);
    }

    bool waitPaused()
    {
        std::unique_lock lock(mutex);
        return pause_cv.wait_for(lock, std::chrono::seconds(10), [&] { return paused; });
    }

    void resume()
    {
        std::lock_guard lock(mutex);
        resumed = true;
        resume_cv.notify_all();
    }

private:
    const String paused_uuid;
    std::mutex mutex;
    std::condition_variable pause_cv;
    std::condition_variable resume_cv;
    bool paused = false;
    bool resumed = false;
};

class BlockingMetaStore final : public ICatalogMetaStore
{
public:
    explicit BlockingMetaStore(std::shared_ptr<ICatalogMetaStore> store_) : store(std::move(store_)) { }

    bool waitPaused(std::chrono::milliseconds timeout = std::chrono::seconds(10))
    {
        std::unique_lock lock(mutex);
        return pause_cv.wait_for(lock, timeout, [&] { return paused; });
    }

    void resume()
    {
        std::lock_guard lock(mutex);
        resumed = true;
        resume_cv.notify_all();
    }

    std::optional<String> get(const String & key) override { return store->get(key); }
    bool putIfAbsent(const String & key, const String & bytes) override { return store->putIfAbsent(key, bytes); }
    String getRange(const String & key, UInt64 offset, UInt64 length) override { return store->getRange(key, offset, length); }
    std::optional<UInt64> size(const String & key) override { return store->size(key); }
    bool remove(const String & key) override { return store->remove(key); }
    bool mapCreate(const String & key, const CatalogMap & map, const String & payload) override { return store->mapCreate(key, map, payload); }
    void mapAppend(const String & key, const CatalogMap & map) override { store->mapAppend(key, map); }
    CatalogMap mapRead(const String & key, const std::optional<VectorWithMemoryTracking<String>> & keys) override
    {
        {
            std::unique_lock lock(mutex);
            paused = true;
            pause_cv.notify_all();
            resume_cv.wait(lock, [&] { return resumed; });
        }
        return store->mapRead(key, keys);
    }
    size_t mapRemove(const String & key) override { return store->mapRemove(key); }
    VectorWithMemoryTracking<String> listKeys(const String & directory) override { return store->listKeys(directory); }
    ListedPage listPage(const String & directory, const String & cursor, size_t limit, bool with_time) override
    {
        return store->listPage(directory, cursor, limit, with_time);
    }
    bool hasNativeMaps() const override { return store->hasNativeMaps(); }
    size_t removeDirectory(const String & directory) override { return store->removeDirectory(directory); }
    void removeKeys(const VectorWithMemoryTracking<String> & keys) override { store->removeKeys(keys); }
    String identity() const override { return store->identity(); }
    void raiseMonotonic(const String & key, UInt64 value) override { store->raiseMonotonic(key, value); }
    std::optional<UInt64> readMonotonic(const String & key) override { return store->readMonotonic(key); }

private:
    std::shared_ptr<ICatalogMetaStore> store;
    std::mutex mutex;
    std::condition_variable pause_cv;
    std::condition_variable resume_cv;
    bool paused = false;
    bool resumed = false;
};

/// Rounds of the GC leader over a table whose parts have real records, references and objects.
struct SnapshotEnv : OpEnv
{
    NodeRegistry other_gc_registry{root, "other-gc-node", "other-gc-process", "host", "query"};
    std::unique_ptr<GarbageCollector> other_gc;
    /// The state that the whole log gives, applied by the test itself.
    CatalogState reference;

    explicit SnapshotEnv(UInt64 snapshot_min_log_entries = 4, size_t retention = 3)
    {
        other_gc_registry.start(getter());
        auto settings = gc->getSettings();
        settings.snapshot_min_log_entries = snapshot_min_log_entries;
        settings.snapshot_retention = retention;
        gc = makeGc(gc_registry, settings);
        other_gc = makeGc(other_gc_registry, settings);

        const auto create = CatalogLogHeader::parse(zk->get(paths.logEntry(0)));
        reference.applyGroup(0, create);
    }

    std::unique_ptr<GarbageCollector> makeGc(const NodeRegistry & registry, const GarbageCollectorSettings & gc_settings) const
    {
        return std::make_unique<GarbageCollector>(root, registry.owner(), getter(),
            [storage = object_storage, meta = meta_store](const String &, const String &) { return BlobsetStorage{storage, meta}; },
            [storage = object_storage, meta = meta_store](const String &) { return BlobsetStorage{storage, meta}; },
            gc_settings, getLogger("CatalogSnapshotTest"), testDeduplicationWindow);
    }

    /// Commits one group, with the records and references of its parts, and `extra` in the same `multi`.
    UInt64 commit(CatalogLogHeader header, const VectorWithMemoryTracking<CatalogPartRecord> & parts = {}, const Coordination::Requests & extra = {})
    {
        header.part_count = parts.size();
        Coordination::Requests ops = extra;
        for (const auto & part : parts)
        {
            CatalogPartStateRecord part_state;
            part_state.blobsets = part.blobsets;
            ops.emplace_back(zkutil::makeCreateRequest(paths.part(part.part_uuid), part_state.serialize(), zkutil::CreateMode::Persistent));
            for (const auto & blobset : part.blobsets)
                ops.emplace_back(zkutil::makeCreateRequest(CatalogPaths::blobsetRefPath(root, blobset, toString(part.part_uuid)), "", zkutil::CreateMode::Persistent));
        }
        ops.emplace_back(zkutil::makeCreateRequest(paths.logEntryPrefix(), header.serialize(), zkutil::CreateMode::PersistentSequential));
        for (const auto & part : parts)
            ops.emplace_back(zkutil::makeCreateRequest(paths.logEntryPrefix(), part.serialize(), zkutil::CreateMode::PersistentSequential));
        zk->multi(ops);
        reference.applyGroup(reference.nextExpectedSequence(), header, parts);
        return *reference.position();
    }

    CatalogPartRecord add(const String & seed, const String & partition_id = "202612")
    {
        auto part = makePart(seed, partition_id);
        part.manifest_blobset = committedBlobset(/*part_ref=*/ false);
        part.blobsets = {part.manifest_blobset};
        commit(makeHeader(CatalogLogGroupType::AddParts, seed), {part});
        return part;
    }

    CatalogPartRecord addWithStorage(const String & seed, const String & storage_name, const String & partition_id = "202612")
    {
        auto session = getter()();
        auto blobset = Blobset::create(*session, root, owner_registry, harness.table_uuid, "insert", storage_name, "");
        const String blob = blobset.newBlobKey();
        meta_store->mapAppend(blobset.journalKey(), {{blob, root}});
        {
            auto out = object_storage->writeObject(StoredObject(blob), WriteMode::Rewrite);
            writeString("x", *out);
            out->finalize();
        }
        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeSetRequest(CatalogPaths::blobsetPath(root, blobset.id()), blobset.recordWithState(BlobsetState::Committed), 0));
        ops.emplace_back(zkutil::makeRemoveRequest(CatalogPaths::nodeAttemptPath(root, owner_registry.nodeId(), blobset.id()), -1));
        zk->multi(ops);
        blobs[blobset.id()] = blob;

        auto part = makePart(seed, partition_id);
        part.manifest_blobset = blobset.id();
        part.blobsets = {part.manifest_blobset};
        commit(makeHeader(CatalogLogGroupType::AddParts, seed), {part});
        return part;
    }

    /// `DROP PART`: the part is removed from the catalog without a fence.
    UInt64 dropPart(const CatalogPartRecord & part)
    {
        auto header = makeHeader(CatalogLogGroupType::ReplaceParts, "drop-" + toString(part.part_uuid));
        header.replace_kind = CatalogReplaceKind::DropPart;
        header.source_parts = {part.part_uuid};
        return commit(header);
    }

    /// The reader node of a node that applied up to `applied` and whose oldest query uses `pinned`.
    void setReader(UInt64 applied, UInt64 pinned) const
    {
        CatalogReaderRecord record;
        record.node = "reader-node";
        record.incarnation = 1;
        record.positions = {.pinned = pinned, .applied = applied, .bucket_map_epoch = 0};
        zk->createOrUpdate(paths.reader("reader-1"), record.serialize(), zkutil::CreateMode::Persistent);
    }

    CatalogSnapshotPointer pointer() const { return CatalogSnapshotPointer::parse(zk->get(paths.snapshot())); }

    /// The sequence numbers of the entries left in the log.
    VectorWithMemoryTracking<UInt64> entries() const
    {
        VectorWithMemoryTracking<UInt64> result;
        for (const auto & name : children(paths.log()))
            result.push_back(CatalogPaths::parseLogEntrySequence(name));
        return result;
    }

    CatalogState published() const { return loadCatalogSnapshot(*meta_store, harness.table_uuid, pointer()); }

    /// What a node that starts now applies: the snapshot, then the rest of the log.
    CatalogState startedNode() const
    {
        CatalogLogTailer tailer(paths, CatalogLogTailer::RawZooKeeperGetter([session = zk] { return session; }), pointer().root.empty() ? CatalogState{} : published());
        EXPECT_EQ(tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);
        return tailer.stateSnapshot();
    }

    void drop() const
    {
        CatalogDroppedRecord dropped;
        dropped.state = CatalogTableDropState::Purging;
        dropped.entry = "query-0000000001";
        zk->create(paths.dropped(), dropped.serialize(), zkutil::CreateMode::Persistent);
    }

    size_t snapshotObjects() const { return meta_store->listKeys(CatalogSnapshotKeys::table(harness.table_uuid)).size(); }
};

using Sequences = VectorWithMemoryTracking<UInt64>;

}

TYPED_TEST(CatalogSnapshotGc, PublishesAndTruncatesOnceTheLogGrew)
{
    SnapshotEnv env(/*snapshot_min_log_entries=*/ 4);
    env.add("p1");
    auto stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.snapshots_published, 0u);
    EXPECT_EQ(env.pointer(), CatalogSnapshotPointer{});
    EXPECT_EQ(env.entries(), (Sequences{0, 1, 2}));

    env.add("p2", "202611");
    stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.snapshots_published, 1u);
    EXPECT_EQ(stats.logs_truncated, 1u);
    EXPECT_EQ(stats.log_entries_deleted, 4u);
    EXPECT_EQ(env.pointer().position, 4u);
    EXPECT_EQ(env.pointer().truncated_below, 4u);
    EXPECT_EQ(env.entries(), (Sequences{4}));
    EXPECT_EQ(env.published().toSnapshotData(), env.reference.toSnapshotData());

    /// Nothing new: nothing written.
    const auto before = env.pointer();
    stats = env.gcRound();
    EXPECT_EQ(stats.snapshots_published + stats.logs_truncated + stats.log_entries_deleted + stats.errors, 0u);
    EXPECT_EQ(env.pointer(), before);

    /// The next snapshot, by another leader, which starts from the first one.
    env.gc->resign();
    env.add("p3");
    env.add("p4");
    stats = env.other_gc->runRound();
    EXPECT_TRUE(stats.leader);
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.snapshots_published, 1u);
    EXPECT_EQ(env.pointer().position, 8u);
    EXPECT_EQ(env.entries(), (Sequences{8}));

    /// The former leader is the leader again. Its applier is behind the truncated log: it continues from the snapshot.
    env.other_gc->resign();
    env.add("p5");
    env.add("p6");
    stats = env.gcRound();
    EXPECT_TRUE(stats.leader);
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.snapshots_published, 1u);
    EXPECT_EQ(env.pointer().position, 12u);
    EXPECT_EQ(env.published().toSnapshotData(), env.reference.toSnapshotData());

    env.add("p7");
    EXPECT_TRUE(env.startedNode().sharedStateEquals(env.reference));
}

/// Background rounds leave out a table for which they would do nothing. Whatever gives GC work ends that at once.
TYPED_TEST(CatalogSnapshotGc, BackgroundRoundsSkipUnchangedTables)
{
    SnapshotEnv env(/*snapshot_min_log_entries=*/ 100);
    const auto round = [&] { return env.gc->runRound(/*skip_unchanged_tables=*/ true); };
    const auto part = env.add("p1");
    EXPECT_EQ(round().tables_unchanged, 0u);

    const size_t requests = env.harness.writer_control->requestCount();
    auto stats = round();
    const size_t skipped_round = env.harness.writer_control->requestCount() - requests;
    EXPECT_EQ(stats.tables, 1u);
    EXPECT_EQ(stats.tables_unchanged, 1u);
    EXPECT_EQ(stats.errors, 0u);
    /// `SYSTEM SCMT GC` leaves nothing out.
    const size_t before_complete = env.harness.writer_control->requestCount();
    EXPECT_EQ(env.gcRound().tables_unchanged, 0u);
    EXPECT_LT(skipped_round + 8, env.harness.writer_control->requestCount() - before_complete);
    EXPECT_EQ(round().tables_unchanged, 1u);

    /// A removed part that a query still uses, and then does not.
    const UInt64 removal = env.dropPart(part);
    env.setReader(/*applied=*/ removal, /*pinned=*/ removal - 1);
    for (size_t i = 0; i < 3; ++i)
    {
        stats = round();
        EXPECT_EQ(stats.tables_unchanged, 0u);
        EXPECT_EQ(stats.parts_collected, 0u);
    }
    env.setReader(/*applied=*/ removal, /*pinned=*/ removal);
    EXPECT_EQ(round().parts_collected, 1u);
    EXPECT_FALSE(env.blobExists(part.manifest_blobset));
    EXPECT_EQ(round().tables_unchanged, 1u);

    /// An operation, until its record is gone.
    auto op = env.pin(/*applied=*/ removal);
    EXPECT_EQ(round().tables_unchanged, 0u);
    op->abandon("test");
    for (size_t i = 0; i < 3 && !env.children(env.paths.ops()).empty(); ++i)
        EXPECT_EQ(round().tables_unchanged, 0u);
    EXPECT_TRUE(env.children(env.paths.ops()).empty());
    round();
    EXPECT_EQ(round().tables_unchanged, 1u);

    /// Now and then a complete pass, all the same.
    size_t skipped = 0;
    while (skipped < 1000 && round().tables_unchanged == 1)
        ++skipped;
    EXPECT_LT(skipped, 1000u);
    EXPECT_EQ(round().tables_unchanged, 1u);

    /// Another process led GC in between: everything is checked anew.
    env.gc->resign();
    EXPECT_TRUE(env.other_gc->runRound().leader);
    env.other_gc->resign();
    EXPECT_EQ(round().tables_unchanged, 0u);
    EXPECT_EQ(round().tables_unchanged, 1u);

    env.drop();
    stats = round();
    EXPECT_EQ(stats.tables_unchanged, 0u);
    EXPECT_EQ(stats.tables_purged, 1u);
}

/// A table that is left out is still checked against a Keeper restored from an older state, in every round.
TYPED_TEST(CatalogSnapshotGc, SkippedTablesAreCheckedForARegression)
{
    SnapshotEnv env(/*snapshot_min_log_entries=*/ 100);
    env.add("p1");
    env.add("p2");
    const auto round = [&] { return env.gc->runRound(/*skip_unchanged_tables=*/ true); };
    round();
    EXPECT_EQ(round().tables_unchanged, 1u);
    const auto entries = env.entries();
    env.zk->remove(env.paths.logEntry(entries.back()));
    EXPECT_TRUE(round().latched);
}

TYPED_TEST(CatalogSnapshotGc, ReadersOperationsAndTheLifetimeOfPartsHoldTheLog)
{
    SnapshotEnv env(/*snapshot_min_log_entries=*/ 1);
    const auto first = env.add("p1");
    for (const auto * seed : {"p2", "p3", "p4"})
        env.add(seed);
    /// The log ends at 8.
    env.setReader(/*applied=*/ 4, /*pinned=*/ 2);
    auto op = env.pin(/*applied=*/ 6);

    auto stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(env.pointer().position, 8u);
    /// The applied position of the reader counts, not that of its oldest query.
    EXPECT_EQ(env.pointer().truncated_below, 4u);
    EXPECT_EQ(env.entries(), (Sequences{4, 5, 6, 7, 8}));

    env.setReader(/*applied=*/ 8, /*pinned=*/ 2);
    stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.snapshots_published, 0u);
    EXPECT_EQ(env.pointer().truncated_below, 6u);
    EXPECT_EQ(env.entries(), (Sequences{6, 7, 8}));

    op->abandon("test");
    stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(env.pointer().truncated_below, 8u);
    EXPECT_EQ(env.entries(), (Sequences{8}));

    /// A part removed at 9 that waits for `old_parts_lifetime` holds the entry that removed it, and nothing else does.
    auto gc_settings = env.gc->getSettings();
    gc_settings.old_parts_lifetime_ms = 3'600'000;
    env.gc->resign();
    env.gc = env.makeGc(env.gc_registry, gc_settings);
    EXPECT_EQ(env.dropPart(first), 9u);
    env.add("p5");
    env.setReader(/*applied=*/ 11, /*pinned=*/ 11);
    stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.parts_collected, 0u);
    EXPECT_EQ(env.pointer().position, 11u);
    EXPECT_EQ(env.pointer().truncated_below, 9u);
    EXPECT_EQ(env.entries(), (Sequences{9, 10, 11}));
}

/// Protocol section 5.4: the parts that wait for GC are in the snapshot, because the log that removed them is truncated.
TYPED_TEST(CatalogSnapshotGc, NextLeaderCollectsThePartsWhoseRemovalWasTruncated)
{
    SnapshotEnv env(/*snapshot_min_log_entries=*/ 1);
    const auto part = env.add("p1");
    env.add("p2");
    const UInt64 removal = env.dropPart(part);
    env.add("p3");
    /// A long query still uses the part.
    env.setReader(/*applied=*/ 7, /*pinned=*/ 4);

    auto stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.parts_collected, 0u);
    EXPECT_GT(env.pointer().truncated_below, removal);
    EXPECT_FALSE(env.exists(env.paths.logEntry(removal)));
    EXPECT_TRUE(env.exists(env.paths.part(part.part_uuid)));
    EXPECT_TRUE(env.blobExists(part.manifest_blobset));

    env.gc->resign();
    env.setReader(/*applied=*/ 7, /*pinned=*/ 7);
    stats = env.other_gc->runRound();
    EXPECT_TRUE(stats.leader);
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.parts_collected, 1u);
    EXPECT_FALSE(env.exists(env.paths.part(part.part_uuid)));
    EXPECT_FALSE(env.exists(CatalogPaths::blobsetPath(env.root, part.manifest_blobset)));
    EXPECT_FALSE(env.blobExists(part.manifest_blobset));
}

/// Independent blobsets make progress while one collection worker is paused. The second phase runs once per blobset,
/// after the part records and references of the first phase were removed (protocol sections 8.6, 8.7 and 8.10).
TYPED_TEST(CatalogSnapshotGc, CollectsIndependentBlobsetsConcurrently)
{
    SnapshotEnv env;
    const auto first = env.add("parallel-first");
    const auto second = env.add("parallel-second");
    env.dropPart(first);
    const UInt64 tip = env.dropPart(second);
    env.setReader(/*applied=*/ tip, /*pinned=*/ tip);

    const auto paused = std::min(first.manifest_blobset, second.manifest_blobset);
    const auto other = std::max(first.manifest_blobset, second.manifest_blobset);
    auto pausing = std::make_shared<PausingObjectStorage>(
        LocalObjectStorageSettings("test_disk", env.dir.path.string(), false), paused);
    auto settings = env.gc->getSettings();
    settings.collection_threads = 2;
    settings.remove_batch = 1;
    env.gc->resign();
    env.gc = std::make_unique<GarbageCollector>(env.root, env.gc_registry.owner(), env.getter(),
        [pausing, meta = env.meta_store](const String &, const String &) { return BlobsetStorage{pausing, meta}; },
        [storage = env.object_storage, meta = env.meta_store](const String &) { return BlobsetStorage{storage, meta}; },
        settings, getLogger("CatalogSnapshotTest"), testDeduplicationWindow);

    auto round = std::async(std::launch::async, [&] { return env.gcRound(); });
    ASSERT_TRUE(pausing->waitPaused());
    ASSERT_EQ(env.blobsetState(paused).first, static_cast<char>(BlobsetState::Deleting));

    bool other_deleted = false;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (std::chrono::steady_clock::now() < deadline)
    {
        if (env.blobsetState(other).first == static_cast<char>(BlobsetState::Deleting) && !env.blobExists(other))
        {
            other_deleted = true;
            break;
        }
        std::this_thread::yield();
    }
    pausing->resume();

    ASSERT_TRUE(other_deleted) << "The independent blobset did not delete its objects while the other worker was paused";
    const auto stats = round.get();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.parts_collected, 2u);
    EXPECT_EQ(stats.blobsets_deleted, 2u);
    EXPECT_FALSE(env.exists(CatalogPaths::blobsetPath(env.root, paused)));
}

/// A large table leaves rounds for the other tables. Both ordinary collection and a purge resume after the parts that
/// completed earlier, including parts whose records and references are already gone (protocol sections 8.10 and 11.4).
TYPED_TEST(CatalogSnapshotGc, LimitsPartsPerTableRound)
{
    SnapshotEnv env;
    auto settings = env.gc->getSettings();
    settings.max_parts_per_table = 1;
    env.gc->resign();
    env.gc = env.makeGc(env.gc_registry, settings);

    const auto first = env.add("bounded-first");
    const auto second = env.add("bounded-second");
    env.dropPart(first);
    const UInt64 tip = env.dropPart(second);
    env.setReader(/*applied=*/ tip, /*pinned=*/ tip);

    auto stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.parts_collected, 1u);
    EXPECT_TRUE(stats.backlog);
    stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.parts_collected, 1u);
    EXPECT_FALSE(stats.backlog);
    EXPECT_EQ(env.gcRound().parts_collected, 0u);

    env.add("purge-first");
    env.add("purge-second");
    env.drop();
    size_t purge_rounds = 0;
    UInt64 tables_purged = 0;
    while (env.exists(env.paths.root) && purge_rounds < 4)
    {
        stats = env.gcRound();
        EXPECT_EQ(stats.errors, 0u);
        EXPECT_EQ(stats.parts_collected, 1u);
        tables_purged += stats.tables_purged;
        ++purge_rounds;
    }
    /// The final state also revalidates the second ordinary removal, which the last published snapshot still listed.
    EXPECT_EQ(purge_rounds, 3u);
    EXPECT_EQ(tables_purged, 1u);
    EXPECT_FALSE(env.exists(env.paths.root));
    EXPECT_EQ(env.gcRound().parts_collected, 0u);
}

/// A capped pass whose candidates all fail waits for the normal interval instead of spinning on the same storage failure.
TYPED_TEST(CatalogSnapshotGc, BacklogWithoutProgressWaitsForInterval)
{
    SnapshotEnv env;
    auto settings = env.gc->getSettings();
    settings.max_parts_per_table = 1;
    env.gc->resign();
    env.gc = env.makeGc(env.gc_registry, settings);

    VectorWithMemoryTracking<CatalogPartRecord> parts;
    for (const auto * seed : {"failing-first", "failing-second", "failing-third"})
        parts.push_back(env.add(seed));
    UInt64 tip = 0;
    for (const auto & part : parts)
    {
        tip = env.dropPart(part);
        env.meta_store->mapAppend("journals/" + toString(part.manifest_blobset), {{"another-blobset/object", env.root}});
    }
    env.setReader(/*applied=*/ tip, /*pinned=*/ tip);

    for (size_t i = 0; i < 2; ++i)
    {
        const auto stats = env.gcRound();
        EXPECT_EQ(stats.errors, 1u);
        EXPECT_EQ(stats.parts_collected, 0u);
        EXPECT_TRUE(stats.backlog);
        EXPECT_FALSE(stats.shouldRunNextRoundImmediately());
    }

    auto progress = env.gcRound();
    EXPECT_FALSE(progress.shouldRunNextRoundImmediately());
    progress.backlog = true;
    progress.parts_collected = 1;
    EXPECT_TRUE(progress.shouldRunNextRoundImmediately());
}

/// K9: every worker synchronizes the session from which it reads, including when several items share a fenced write.
TYPED_TEST(CatalogSnapshotGc, SynchronizesEveryWorkerSession)
{
    SnapshotEnv env;
    const auto first = env.add("sync-first");
    const auto second = env.add("sync-second");
    env.dropPart(first);
    const UInt64 tip = env.dropPart(second);
    env.setReader(/*applied=*/ tip, /*pinned=*/ tip);

    VectorWithMemoryTracking<std::shared_ptr<SpySessionControl>> sessions;
    std::mutex sessions_mutex;
    auto getter = [&]
    {
        auto [parent, control] = env.harness.newSession();
        std::lock_guard lock(sessions_mutex);
        sessions.push_back(control);
        return std::make_shared<ZooKeeperWithFaultInjection>(parent);
    };
    auto settings = env.gc->getSettings();
    settings.collection_threads = 2;
    settings.remove_batch = 2;
    env.gc->resign();
    env.gc = std::make_unique<GarbageCollector>(env.root, env.gc_registry.owner(), getter,
        [storage = env.object_storage, meta = env.meta_store](const String &, const String &) { return BlobsetStorage{storage, meta}; },
        [storage = env.object_storage, meta = env.meta_store](const String &) { return BlobsetStorage{storage, meta}; },
        settings, getLogger("CatalogSnapshotTest"), testDeduplicationWindow);

    const auto stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.parts_collected, 2u);
    ASSERT_FALSE(sessions.empty());
    for (const auto & session : sessions)
        EXPECT_GT(session->syncCount(), 0u) << "A Keeper session read or wrote without its own sync";
}

/// Worker sessions belong to the round, not to global-pool threads that outlive it.
TYPED_TEST(CatalogSnapshotGc, BoundsWorkerSessionsAcrossRounds)
{
    struct SessionCounts
    {
        std::atomic<size_t> live = 0;
        std::atomic<size_t> created = 0;
        std::atomic<size_t> peak = 0;
    };
    auto counts = std::make_shared<SessionCounts>();
    SnapshotEnv env;
    VectorWithMemoryTracking<CatalogPartRecord> parts;
    for (const auto * seed : {"session-first", "session-second", "session-third", "session-fourth"})
        parts.push_back(env.add(seed));
    UInt64 tip = 0;
    for (const auto & part : parts)
        tip = env.dropPart(part);
    env.setReader(/*applied=*/ tip, /*pinned=*/ tip);

    auto getter = [&, counts]
    {
        auto parent = env.harness.newSession().first;
        ++counts->created;
        const size_t live = ++counts->live;
        size_t peak = counts->peak.load();
        while (peak < live && !counts->peak.compare_exchange_weak(peak, live))
        {
        }
        return std::shared_ptr<ZooKeeperWithFaultInjection>(new ZooKeeperWithFaultInjection(parent), [counts](auto * session)
        {
            --counts->live;
            delete session;
        });
    };
    auto settings = env.gc->getSettings();
    settings.collection_threads = 2;
    settings.remove_batch = 1;
    env.gc->resign();
    env.gc = std::make_unique<GarbageCollector>(env.root, env.gc_registry.owner(), getter,
        [storage = env.object_storage, meta = env.meta_store](const String &, const String &) { return BlobsetStorage{storage, meta}; },
        [storage = env.object_storage, meta = env.meta_store](const String &) { return BlobsetStorage{storage, meta}; },
        settings, getLogger("CatalogSnapshotTest"), testDeduplicationWindow);

    constexpr size_t rounds = 6;
    for (size_t i = 0; i < rounds; ++i)
    {
        const auto stats = env.gcRound();
        EXPECT_EQ(stats.errors, 0u);
        EXPECT_LE(counts->live.load(), 1u) << "Worker sessions outlived round " << i;
        EXPECT_LE(counts->peak.load(), settings.collection_threads + 2);
    }
    EXPECT_LE(counts->created.load(), rounds + settings.collection_threads + 1);
    env.gc->resign();
    env.gc.reset();
    EXPECT_EQ(counts->live.load(), 0u);
}

/// An invalid record affects only its part; the other part of the same fenced batch is still collected.
TYPED_TEST(CatalogSnapshotGc, IsolatesInvalidPartRecord)
{
    SnapshotEnv env;
    const auto first = env.add("invalid-first");
    const auto second = env.add("invalid-second");
    env.dropPart(first);
    const UInt64 tip = env.dropPart(second);
    env.setReader(/*applied=*/ tip, /*pinned=*/ tip);
    const auto bad = std::min(first.part_uuid, second.part_uuid);
    const auto good = bad == first.part_uuid ? second : first;
    env.zk->set(env.paths.part(bad), "", 0);

    auto settings = env.gc->getSettings();
    settings.collection_threads = 2;
    settings.remove_batch = 2;
    env.gc->resign();
    env.gc = env.makeGc(env.gc_registry, settings);
    const auto stats = env.gcRound();
    EXPECT_EQ(stats.errors, 1u);
    EXPECT_EQ(stats.parts_collected, 1u);
    EXPECT_EQ(stats.blobsets_deleted, 1u);
    EXPECT_FALSE(env.exists(CatalogPaths::blobsetPath(env.root, good.manifest_blobset)));
    EXPECT_FALSE(env.blobExists(good.manifest_blobset));
    EXPECT_TRUE(env.exists(env.paths.part(bad)));
}

/// A permanently damaged journal does not block other blobsets or keep later candidates behind the round limit.
TYPED_TEST(CatalogSnapshotGc, IsolatesPermanentBlobsetFailureAndRotatesCandidates)
{
    SnapshotEnv env;
    VectorWithMemoryTracking<CatalogPartRecord> parts;
    for (const auto * seed : {"failure-first", "failure-second", "failure-third"})
        parts.push_back(env.add(seed));
    UInt64 tip = 0;
    for (const auto & part : parts)
        tip = env.dropPart(part);
    env.setReader(/*applied=*/ tip, /*pinned=*/ tip);

    const UUID bad = env.reference.pendingRemovals().begin()->second.blobsets.front();
    env.meta_store->mapAppend("journals/" + toString(bad), {{"another-blobset/object", env.root}});
    auto settings = env.gc->getSettings();
    settings.collection_threads = 2;
    settings.remove_batch = 2;
    settings.max_parts_per_table = 2;
    env.gc->resign();
    env.gc = env.makeGc(env.gc_registry, settings);

    auto stats = env.gcRound();
    EXPECT_EQ(stats.errors, 1u);
    EXPECT_EQ(stats.parts_collected, 1u);
    EXPECT_EQ(stats.blobsets_deleted, 1u);
    EXPECT_TRUE(stats.backlog);
    stats = env.gcRound();
    EXPECT_EQ(stats.errors, 1u);
    EXPECT_EQ(stats.parts_collected, 1u);
    EXPECT_EQ(stats.blobsets_deleted, 1u);
    stats = env.gcRound();
    EXPECT_EQ(stats.errors, 1u);
    EXPECT_EQ(stats.parts_collected, 0u);

    for (const auto & part : parts)
    {
        if (part.manifest_blobset == bad)
            continue;
        EXPECT_FALSE(env.exists(CatalogPaths::blobsetPath(env.root, part.manifest_blobset)));
        EXPECT_FALSE(env.blobExists(part.manifest_blobset));
    }
    EXPECT_TRUE(env.exists(CatalogPaths::blobsetPath(env.root, bad)));
    EXPECT_TRUE(env.blobExists(bad));
}

/// A worker that latches stops queued jobs and a worker that was paused before its object deletion.
TYPED_TEST(CatalogSnapshotGc, StopsOtherWorkersWhenOneLatches)
{
    SnapshotEnv env;
    const auto other = env.addWithStorage("latch-other", "test_disk");
    const auto latching = env.addWithStorage("latch-generation", "latch");
    env.dropPart(other);
    const UInt64 tip = env.dropPart(latching);
    env.setReader(/*applied=*/ tip, /*pinned=*/ tip);

    TempDirGuard latch_dir{"scmt_gc_latch"};
    auto latch_object_storage = std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("latch", latch_dir.path.string(), false));
    auto latch_store = createTestMetaStore(latch_object_storage);
    GcMetaState(latch_store, env.root).getOrCreateClusterId(env.zk->get(CatalogPaths::clusterIdPath(env.root)));
    GcMetaState(latch_store, env.root).raiseGeneration(100);
    auto blocking_store = std::make_shared<BlockingMetaStore>(env.meta_store);

    auto resolver = [&](const String & storage, const String &) -> BlobsetStorage
    {
        if (storage == "latch")
            return {latch_object_storage, latch_store};
        return {env.object_storage, blocking_store};
    };
    auto settings = env.gc->getSettings();
    settings.collection_threads = 2;
    settings.remove_batch = 1;
    env.gc->resign();
    env.gc = std::make_unique<GarbageCollector>(env.root, env.gc_registry.owner(), env.getter(), resolver,
        [storage = env.object_storage, meta = env.meta_store](const String &) { return BlobsetStorage{storage, meta}; },
        settings, getLogger("CatalogSnapshotTest"), testDeduplicationWindow);

    auto round = std::async(std::launch::async, [&] { return env.gcRound(); });
    bool latch_seen = false;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (std::chrono::steady_clock::now() < deadline)
    {
        /// The other worker may be stopped before its job starts or while it waits in this read.
        blocking_store->waitPaused(std::chrono::milliseconds(100));
        if (env.exists(CatalogPaths::gcLatchPath(env.root)))
        {
            latch_seen = true;
            break;
        }
    }
    blocking_store->resume();
    ASSERT_TRUE(latch_seen);
    const auto stats = round.get();
    EXPECT_TRUE(stats.latched);
    EXPECT_TRUE(env.exists(CatalogPaths::blobsetPath(env.root, other.manifest_blobset)));
    EXPECT_TRUE(env.blobExists(other.manifest_blobset));
    EXPECT_TRUE(env.blobExists(latching.manifest_blobset));
}

/// An operation pins, or a reader registers, after GC listed them and before `M-TRUNCATE` (protocol section 10.2).
TYPED_TEST(CatalogSnapshotGc, PinAfterTheListingMakesTheTruncationFail)
{
    SnapshotEnv env(/*snapshot_min_log_entries=*/ 1);
    for (const auto * seed : {"p1", "p2", "p3"})
        env.add(seed);
    /// A long query holds the horizon, so that the operation can pin below the tip.
    env.setReader(/*applied=*/ 6, /*pinned=*/ 2);

    FailPointGuard pause("scmt_gc_before_truncate");
    auto round = std::async(std::launch::async, [&] { return env.gcRound(); });
    FailPointInjection::waitForPause("scmt_gc_before_truncate");
    auto op = env.pin(/*applied=*/ 2);
    FailPointInjection::notifyFailPoint("scmt_gc_before_truncate");

    const auto stats = round.get();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(env.pointer().position, 6u);
    EXPECT_EQ(op->pinnedPosition(), 2u);
    EXPECT_EQ(env.pointer().truncated_below, 2u);
    EXPECT_EQ(env.entries(), (Sequences{2, 3, 4, 5, 6}));
}

/// A failure after `M-TRUNCATE` must not leave the pre-truncation version for the global cleanup of the same table.
TYPED_TEST(CatalogSnapshotGc, GlobalCleanupUsesThePassMovedBeforeALogDeleteFailure)
{
    SnapshotEnv env(/*snapshot_min_log_entries=*/ 1);
    env.add("moved-pass-first");
    env.add("moved-pass-second");
    const UUID attempt = env.lostIntent(env.owner_registry);
    const String attempt_path = CatalogPaths::nodeAttemptPath(env.root, env.owner_registry.nodeId(), attempt);
    const String blobset_path = CatalogPaths::blobsetPath(env.root, attempt);
    Coordination::Requests abandon;
    abandon.emplace_back(zkutil::makeSetRequest(blobset_path, BlobsetRecord::withState(env.zk->get(blobset_path), BlobsetState::Abandoned, "test"), 0));
    abandon.emplace_back(zkutil::makeRemoveRequest(CatalogPaths::blobsetRefsPath(env.root, attempt), -1));
    env.zk->multi(abandon);

    auto settings = env.gc->getSettings();
    settings.max_retries = 0;
    env.gc->resign();
    env.gc = env.makeGc(env.gc_registry, settings);

    bool failed_log_delete = false;
    env.harness.writer_control->on_multi = [&, control = env.harness.writer_control](std::span<const Coordination::RequestPtr> requests) -> std::optional<Coordination::Error>
    {
        const auto removes_log_entry = [&](const auto & request)
        {
            const auto * remove = dynamic_cast<const Coordination::RemoveRequest *>(request.get());
            return remove && request->getPath().starts_with(env.paths.log() + "/");
        };
        if (!std::ranges::any_of(requests, removes_log_entry))
            return std::nullopt;
        failed_log_delete = true;
        control->on_multi = {};
        return Coordination::Error::ZCONNECTIONLOSS;
    };

    const auto stats = env.gcRound();
    EXPECT_TRUE(failed_log_delete);
    EXPECT_GT(env.pointer().truncated_below, 0u);
    EXPECT_EQ(stats.errors, 1u);
    EXPECT_EQ(stats.blobsets_deleted, 1u);
    EXPECT_EQ(env.blobsetState(attempt).first, '-');
    EXPECT_FALSE(env.exists(attempt_path));
}

/// The outcome of each write is unknown, with and without the write applied, and a copy of it applies later (K12).
TYPED_TEST(CatalogSnapshotGc, UnknownOutcomes)
{
    for (const String write : {"scmt_m_snapshot_publish", "scmt_m_truncate", "scmt_m_log_delete"})
    {
        for (const String point : {"_before", "_after", "_late"})
        {
            SCOPED_TRACE(write + point);
            SnapshotEnv env(/*snapshot_min_log_entries=*/ 1);
            for (const auto * seed : {"p1", "p2", "p3"})
                env.add(seed);
            {
                FailPointGuard fault(write + point);
                env.gcRound();
            }
            EXPECT_LE(env.pointer().truncated_below, 6u);
            /// No entry that is not announced as truncated is gone, whatever happened.
            for (UInt64 sequence = env.pointer().truncated_below; sequence <= 6; ++sequence)
                EXPECT_TRUE(env.exists(env.paths.logEntry(sequence))) << sequence;

            const auto stats = env.gcRound();
            EXPECT_EQ(stats.errors, 0u);
            EXPECT_EQ(env.pointer().position, 6u);
            EXPECT_EQ(env.pointer().truncated_below, 6u);
            EXPECT_EQ(env.entries(), (Sequences{6}));
            EXPECT_EQ(env.published().toSnapshotData(), env.reference.toSnapshotData());
        }
    }
}

/// Every `multi` of GC on `T/snapshot` is applied once more after later rounds: none may move the pointer back.
TYPED_TEST(CatalogSnapshotGc, CopiesThatApplyMuchLaterChangeNothing)
{
    SnapshotEnv env(/*snapshot_min_log_entries=*/ 1);
    VectorWithMemoryTracking<Coordination::Requests> sent;
    env.harness.writer_control->on_multi = [&](std::span<const Coordination::RequestPtr> requests) -> std::optional<Coordination::Error>
    {
        /// Without the fence: that of the same leader holds in every round but the first check of the generation.
        Coordination::Requests writes;
        for (const auto & request : requests)
            if (dynamic_cast<const Coordination::SetRequest *>(request.get()) && request->getPath() == env.paths.snapshot())
                writes.push_back(request);
        if (!writes.empty())
            sent.push_back(std::move(writes));
        return std::nullopt;
    };
    for (size_t i = 0; i < 3; ++i)
    {
        env.add("p" + toString(i));
        EXPECT_EQ(env.gcRound().errors, 0u);
    }
    env.harness.writer_control->on_multi = {};
    /// A publication and a truncation per round.
    ASSERT_EQ(sent.size(), 6u);

    const auto pointer = env.pointer();
    EXPECT_EQ(pointer.truncated_below, 6u);
    for (const auto & copy : sent)
    {
        Coordination::Responses responses;
        EXPECT_EQ(env.zk->tryMulti(copy, responses), Coordination::Error::ZBADVERSION);
        EXPECT_EQ(env.pointer(), pointer);
    }
}

/// A leader that loses its candidate right before a write (protocol section 8.2): `GC-FENCE` leads each of the three writes.
TYPED_TEST(CatalogSnapshotGc, FormerLeaderWritesNothing)
{
    for (size_t lost_before = 0; lost_before < 3; ++lost_before)
    {
        SCOPED_TRACE(lost_before);
        SnapshotEnv env(/*snapshot_min_log_entries=*/ 1);
        for (const auto * seed : {"p1", "p2"})
            env.add(seed);

        auto [observer, control] = env.harness.newSession();
        const String candidates = env.root + "/leaders/gc";
        size_t writes = 0;
        env.harness.writer_control->on_multi = [&, session = observer](std::span<const Coordination::RequestPtr> requests) -> std::optional<Coordination::Error>
        {
            /// Not the reads of the log, which are a `multi` too.
            const bool of_snapshot = std::ranges::any_of(requests, [&](const auto & request)
            {
                return (dynamic_cast<const Coordination::SetRequest *>(request.get()) && request->getPath() == env.paths.snapshot())
                    || (dynamic_cast<const Coordination::RemoveRequest *>(request.get()) && request->getPath().starts_with(env.paths.log() + "/"));
            });
            if (of_snapshot && writes++ == lost_before)
                for (const auto & candidate : session->getChildren(candidates))
                    session->remove(candidates + "/" + candidate);
            return std::nullopt;
        };
        EXPECT_EQ(errorCodeOf([&] { env.gcRound(); }), ErrorCodes::ABORTED);
        env.harness.writer_control->on_multi = {};
        ASSERT_EQ(writes, lost_before + 1);

        /// The writes before the loss are there, and nothing after it.
        EXPECT_EQ(env.pointer().position, lost_before > 0 ? 4u : 0u);
        EXPECT_EQ(env.pointer().truncated_below, lost_before > 1 ? 4u : 0u);
        EXPECT_EQ(env.entries(), (Sequences{0, 1, 2, 3, 4}));

        const auto stats = env.other_gc->runRound();
        EXPECT_TRUE(stats.leader);
        EXPECT_EQ(stats.errors, 0u);
        EXPECT_EQ(env.entries(), (Sequences{4}));
        EXPECT_EQ(env.published().toSnapshotData(), env.reference.toSnapshotData());
    }
}

namespace
{

/// Keeper is restored from a backup, with the sessions alive, at one step of a round of the GC leader, which goes on
/// (protocol sections 3.4, 8.5 and 8.11). The backup is made after the last `M-GC-GENERATION`: neither `GC-FENCE` nor the
/// regression checks notice the restore.
struct RestoreEnv : SnapshotEnv
{
    using SnapshotEnv::SnapshotEnv;

    std::optional<Coordination::TestKeeper::Backup> backup;

    void makeBackup() { backup.emplace(harness.backend->makeBackup()); }
    void restoreBackup() const
    {
        harness.backend->restoreBackup(*backup);
        /// A restore takes longer than the resolution of `ctime`: nothing is created in the restored Keeper in the same millisecond
        /// as in the lost history.
        const auto now_ms = [] { return std::chrono::system_clock::now().time_since_epoch() / std::chrono::milliseconds(1); };
        const auto restored_at = now_ms();
        while (now_ms() == restored_at)
            std::this_thread::yield();
    }

    /// Calls `action` once, right before GC sends the next `multi` that sets the data of `path`.
    void beforeSet(const String & path, std::function<void()> action) const
    {
        beforeRequest([path](const Coordination::Request & request)
        {
            return dynamic_cast<const Coordination::SetRequest *>(&request) && request.getPath() == path;
        }, std::move(action));
    }

    /// The same for the next `multi` that removes `path` or a node below it.
    void beforeRemove(const String & path, std::function<void()> action) const
    {
        beforeRequest([path](const Coordination::Request & request)
        {
            return dynamic_cast<const Coordination::RemoveRequest *>(&request)
                && (request.getPath() == path || request.getPath().starts_with(path + "/"));
        }, std::move(action));
    }

    /// The second step of a registration (`M-READER-REGISTER`) and of an operation pin (`M-OP-PIN`): the same value again.
    void setSameValue(const String & path) const { zk->set(path, zk->get(path)); }

    bool hasPart(const CatalogPartRecord & part) const
    {
        return exists(paths.part(part.part_uuid)) && blobsetState(part.manifest_blobset).first == 'C' && blobExists(part.manifest_blobset);
    }

private:
    void beforeRequest(std::function<bool(const Coordination::Request &)> matches, std::function<void()> action) const
    {
        harness.writer_control->on_multi = [control = harness.writer_control, is_expected = std::move(matches), callback = std::move(action)](
            std::span<const Coordination::RequestPtr> requests) -> std::optional<Coordination::Error>
        {
            if (std::ranges::any_of(requests, [&](const auto & request) { return is_expected(*request); }))
            {
                /// This callback is a copy, so it can remove or replace the original.
                control->on_multi = {};
                callback();
            }
            return std::nullopt;
        };
    }
};

}

/// The backup predates the point of no return but was taken in the same GC round. `UNDROP` after the restore gives `T/dropped`
/// the version that the lost purge write had, with a different modification identity. The continuing purge must stop at its next
/// `multi`, leaving the live table and every object intact. Deliberately removing `PURGE-CHECK` makes this test fail on these assertions.
TYPED_TEST(CatalogSnapshotGc, RestoreBeforePurgePointFollowedByUndrop)
{
    RestoreEnv env(/*snapshot_min_log_entries=*/ 1000);
    const auto part = env.add("p1");

    auto settings = env.gc->getSettings();
    settings.drop_delay_ms = 0;
    env.gc->resign();
    env.gc = env.makeGc(env.gc_registry, settings);
    TableLifecycle::markDropped(env.getter(), env.paths, "query-0000000001", /*max_retries=*/ 3, getLogger("CatalogSnapshotTest"));

    bool restored = false;
    env.beforeSet(env.paths.dropped(), [&]
    {
        env.makeBackup();
        env.beforeRemove(env.paths.log(), [&]
        {
            Coordination::Stat lost;
            env.zk->get(env.paths.dropped(), &lost);
            ASSERT_EQ(CatalogDroppedRecord::parse(env.zk->get(env.paths.dropped())).state, CatalogTableDropState::Purging);

            env.restoreBackup();
            TableLifecycle::markUndropped(
                env.getter(), env.paths, "query-0000000002", /*max_retries=*/ 3, getLogger("CatalogSnapshotTest"));

            Coordination::Stat current;
            const auto record = CatalogDroppedRecord::parse(env.zk->get(env.paths.dropped(), &current));
            ASSERT_EQ(record.state, CatalogTableDropState::Live);
            ASSERT_EQ(current.version, lost.version);
            ASSERT_NE(current.mtime, lost.mtime);
            restored = true;
        });
    });

    EXPECT_EQ(errorCodeOf([&] { env.gcRound(); }), ErrorCodes::ABORTED);
    ASSERT_TRUE(restored);
    EXPECT_TRUE(env.exists(env.paths.root));
    EXPECT_TRUE(env.exists(env.paths.log()));
    EXPECT_TRUE(env.hasPart(part));
    EXPECT_TRUE(env.blobExists(part.manifest_blobset));
    EXPECT_EQ(CatalogDroppedRecord::parse(env.zk->get(env.paths.dropped())).state, CatalogTableDropState::Live);
}

/// The round advanced the horizon in the lost history. In the restored Keeper it is lower, and a node registers with an applied
/// state that still has the part. The registration brings the version of `T/gc_horizon` back to the one after the advance.
TYPED_TEST(CatalogSnapshotGc, RestoreBetweenTheHorizonAndTheCollection)
{
    RestoreEnv env(/*snapshot_min_log_entries=*/ 1000);
    const auto part = env.add("p1");
    env.add("p2");
    ASSERT_EQ(env.dropPart(part), 5u);

    bool restored = false;
    env.beforeSet(env.paths.gcHorizon(), [&]
    {
        env.makeBackup();
        env.beforeRemove(env.paths.part(part.part_uuid), [&]
        {
            const auto advanced = env.horizon();
            ASSERT_EQ(advanced.first, 5u);
            env.restoreBackup();
            env.setReader(/*applied=*/ 4, /*pinned=*/ 4);
            env.setSameValue(env.paths.gcHorizon());
            ASSERT_EQ(env.horizon(), std::make_pair(UInt64(0), advanced.second));
            restored = true;
        });
    });
    EXPECT_EQ(errorCodeOf([&] { env.gcRound(); }), ErrorCodes::ABORTED);
    ASSERT_TRUE(restored);
    EXPECT_TRUE(env.hasPart(part));

    /// The next rounds act on what the restored Keeper has.
    auto stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.parts_collected, 0u);
    EXPECT_EQ(env.horizon().first, 4u);
    EXPECT_TRUE(env.hasPart(part));
    env.setReader(/*applied=*/ 5, /*pinned=*/ 5);
    stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.parts_collected, 1u);
    EXPECT_FALSE(env.exists(env.paths.part(part.part_uuid)));
    EXPECT_FALSE(env.blobExists(part.manifest_blobset));
}

/// Two workers collect independent batches. A restore between them invalidates the second batch's captured pass, so it must not
/// remove its part or its objects. Deliberately dropping `PASS-CHECK` makes this test fail on its own assertions.
TYPED_TEST(CatalogSnapshotGc, RestoreBetweenConcurrentBatches)
{
    RestoreEnv env(/*snapshot_min_log_entries=*/ 1000);
    const auto first = env.add("restore-first");
    const auto second = env.add("restore-second");
    const auto later = std::max(first.part_uuid, second.part_uuid);
    const UInt64 first_tip = env.dropPart(first);
    env.dropPart(second);

    auto settings = env.gc->getSettings();
    settings.collection_threads = 2;
    settings.remove_batch = 1;
    env.gc->resign();
    env.gc = env.makeGc(env.gc_registry, settings);

    bool restored = false;
    std::atomic<size_t> batches = 0;
    env.harness.writer_control->on_multi = [&, control = env.harness.writer_control](std::span<const Coordination::RequestPtr> requests) -> std::optional<Coordination::Error>
    {
        if (std::ranges::any_of(requests, [&](const auto & request)
        {
            return dynamic_cast<const Coordination::SetRequest *>(request.get()) && request->getPath() == env.paths.gcHorizon();
        }))
            env.makeBackup();

        const auto removes_part = [&](const auto & request)
        {
            const auto * remove = dynamic_cast<const Coordination::RemoveRequest *>(request.get());
            return remove && request->getPath().starts_with(env.paths.parts() + "/");
        };
        if (!std::ranges::any_of(requests, removes_part))
            return std::nullopt;
        if (++batches == 1)
            return std::nullopt;
        env.restoreBackup();
        env.setReader(/*applied=*/ first_tip, /*pinned=*/ first_tip);
        restored = true;
        control->on_multi = {};
        return std::nullopt;
    };
    EXPECT_EQ(errorCodeOf([&] { env.gcRound(); }), ErrorCodes::ABORTED);
    ASSERT_TRUE(restored);
    EXPECT_TRUE(env.hasPart(later == first.part_uuid ? first : second));
}

/// GC listed the readers in the lost history, and a node registers in the restored Keeper before `M-HORIZON-ADVANCE`.
TYPED_TEST(CatalogSnapshotGc, RestoreBetweenTheListAndTheHorizon)
{
    RestoreEnv env(/*snapshot_min_log_entries=*/ 1000);
    const auto part = env.add("p1");
    env.add("p2");
    ASSERT_EQ(env.dropPart(part), 5u);

    bool restored = false;
    env.beforeSet(CatalogPaths::gcClockPath(env.root), [&]
    {
        env.makeBackup();
        /// GC reads the version after this registration, which the backup does not have.
        env.setSameValue(env.paths.gcHorizon());
        env.beforeSet(env.paths.gcHorizon(), [&]
        {
            const auto read = env.horizon();
            env.restoreBackup();
            env.setReader(/*applied=*/ 4, /*pinned=*/ 4);
            env.setSameValue(env.paths.gcHorizon());
            ASSERT_EQ(env.horizon(), read);
            restored = true;
        });
    });
    EXPECT_EQ(errorCodeOf([&] { env.gcRound(); }), ErrorCodes::ABORTED);
    ASSERT_TRUE(restored);
    EXPECT_EQ(env.horizon().first, 0u);
    EXPECT_TRUE(env.hasPart(part));

    const auto stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(env.horizon().first, 4u);
    EXPECT_TRUE(env.hasPart(part));
}

/// The round raised `truncated_below` in the lost history: in the restored Keeper the entries below it are still announced as
/// present, and a node that registers there reads them. The oldest query of a reader keeps the horizon at 2, so this
/// registration is a valid one.
TYPED_TEST(CatalogSnapshotGc, RestoreBetweenTheTruncationAndTheLogDelete)
{
    RestoreEnv env(/*snapshot_min_log_entries=*/ 1);
    env.add("p1");
    env.add("p2");
    env.setReader(/*applied=*/ 4, /*pinned=*/ 2);

    bool restored = false;
    /// The first `set` of the pointer publishes the snapshot, the second one truncates.
    env.beforeSet(env.paths.snapshot(), [&]
    {
        env.beforeSet(env.paths.snapshot(), [&]
        {
            env.makeBackup();
            env.beforeRemove(env.paths.log(), [&]
            {
                ASSERT_EQ(env.pointer().truncated_below, 4u);
                env.restoreBackup();
                env.setReader(/*applied=*/ 2, /*pinned=*/ 2);
                restored = true;
            });
        });
    });
    EXPECT_EQ(errorCodeOf([&] { env.gcRound(); }), ErrorCodes::ABORTED);
    ASSERT_TRUE(restored);
    EXPECT_EQ(env.pointer().position, 4u);
    EXPECT_EQ(env.pointer().truncated_below, 0u);
    EXPECT_EQ(env.horizon().first, 2u);
    EXPECT_EQ(env.entries(), (Sequences{0, 1, 2, 3, 4}));

    EXPECT_EQ(env.gcRound().errors, 0u);
    EXPECT_EQ(env.pointer().truncated_below, 2u);
    EXPECT_EQ(env.entries(), (Sequences{2, 3, 4}));
}

/// GC listed the readers in the lost history, after the reader applied more of the log, and `M-TRUNCATE` comes after the restore: the
/// reader still needs the entries that GC is about to truncate. The backup is made after the horizon step, so `M-GC-PASS` of the
/// truncation alone tells the two histories apart. A registration brings the version of `T/snapshot` back to the one that GC read.
TYPED_TEST(CatalogSnapshotGc, RestoreBetweenTheListAndTheTruncation)
{
    RestoreEnv env(/*snapshot_min_log_entries=*/ 1);
    env.add("p1");
    env.add("p2");
    env.setReader(/*applied=*/ 2, /*pinned=*/ 2);
    ASSERT_EQ(env.gcRound().errors, 0u);
    ASSERT_EQ(env.entries(), (Sequences{2, 3, 4}));
    env.add("p3");

    const auto pointer_version = [&]
    {
        Coordination::Stat stat;
        env.zk->get(env.paths.snapshot(), &stat);
        return stat.version;
    };
    bool restored = false;
    /// The first `set` of the pointer publishes the snapshot, the second one truncates.
    env.beforeSet(env.paths.snapshot(), [&]
    {
        env.makeBackup();
        env.setReader(/*applied=*/ 6, /*pinned=*/ 6);
        env.beforeSet(env.paths.snapshot(), [&]
        {
            const auto read = pointer_version();
            env.restoreBackup();
            env.setSameValue(env.paths.snapshot());
            ASSERT_EQ(pointer_version(), read);
            restored = true;
        });
    });
    EXPECT_EQ(errorCodeOf([&] { env.gcRound(); }), ErrorCodes::ABORTED);
    ASSERT_TRUE(restored);
    EXPECT_EQ(env.pointer().position, 4u);
    EXPECT_EQ(env.pointer().truncated_below, 2u);
    EXPECT_EQ(env.entries(), (Sequences{2, 3, 4, 5, 6}));

    EXPECT_EQ(env.gcRound().errors, 0u);
    EXPECT_EQ(env.pointer().position, 6u);
    EXPECT_EQ(env.pointer().truncated_below, 2u);
    EXPECT_EQ(env.entries(), (Sequences{2, 3, 4, 5, 6}));
}

/// GC applied `DROP PART` of one part, the restore undid it, and `DROP PART` of another part took its position in the log, before the
/// next round of the same leader. GC must not collect the first part, which is active.
TYPED_TEST(CatalogSnapshotGc, RestoreThatReplacesTheEntriesGcApplied)
{
    RestoreEnv env(/*snapshot_min_log_entries=*/ 1000);
    const auto active = env.add("p1");
    const auto dropped = env.add("p2");
    ASSERT_EQ(env.gcRound().errors, 0u);

    Coordination::Stat lost;
    env.beforeSet(CatalogPaths::gcClockPath(env.root), [&]
    {
        env.makeBackup();
        ASSERT_EQ(env.dropPart(active), 5u);
        env.zk->get(env.paths.logEntry(5), &lost);
    });
    auto stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    /// It was removed after the round began.
    EXPECT_EQ(stats.parts_collected, 0u);
    ASSERT_TRUE(env.backup);

    env.restoreBackup();
    env.dropPart(dropped);
    ASSERT_EQ(env.entries(), (Sequences{0, 1, 2, 3, 4, 5}));
    /// The restored Keeper counts its zxids from the backup: the `czxid` alone does not tell the two entries apart.
    Coordination::Stat replacement;
    env.zk->get(env.paths.logEntry(5), &replacement);
    ASSERT_EQ(replacement.czxid, lost.czxid);
    stats = env.gcRound();
    EXPECT_TRUE(stats.latched);
    EXPECT_EQ(stats.parts_collected, 0u);
    EXPECT_TRUE(env.hasPart(active));
    EXPECT_TRUE(env.hasPart(dropped));

    /// The operator removes the latch: GC starts from the log that Keeper has.
    env.zk->tryRemove(CatalogPaths::gcLatchPath(env.root));
    stats = env.gcRound();
    EXPECT_FALSE(stats.latched);
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.parts_collected, 1u);
    EXPECT_TRUE(env.hasPart(active));
    EXPECT_FALSE(env.exists(env.paths.part(dropped.part_uuid)));
}

/// The restored log is shorter than the one that GC applied in the same round, before `M-GC-PASS`.
TYPED_TEST(CatalogSnapshotGc, RestoreBetweenTheLogAndThePass)
{
    RestoreEnv env(/*snapshot_min_log_entries=*/ 1000);
    const auto part = env.add("p1");
    bool restored = false;
    env.beforeSet(CatalogPaths::gcClockPath(env.root), [&]
    {
        env.makeBackup();
        ASSERT_EQ(env.dropPart(part), 3u);
        env.beforeSet(env.paths.readers(), [&]
        {
            env.restoreBackup();
            restored = true;
        });
    });
    const auto stats = env.gcRound();
    ASSERT_TRUE(restored);
    EXPECT_TRUE(stats.latched);
    EXPECT_NE(env.zk->get(CatalogPaths::gcLatchPath(env.root)).find("reason: log_entry"), String::npos);
    EXPECT_EQ(env.horizon().first, 0u);
    EXPECT_TRUE(env.hasPart(part));
}

/// A new leader starts from the published snapshot, and the log has no entry after it: the leader compares the entry at the position
/// of the snapshot.
TYPED_TEST(CatalogSnapshotGc, RestoreThatReplacesTheEntryOfTheLoadedSnapshot)
{
    RestoreEnv env(/*snapshot_min_log_entries=*/ 1);
    const auto part = env.add("p1");
    env.add("p2");
    ASSERT_EQ(env.gcRound().errors, 0u);
    ASSERT_EQ(env.entries(), (Sequences{4}));
    env.gc->resign();
    auto stats = env.other_gc->runRound();
    EXPECT_TRUE(stats.leader);
    EXPECT_FALSE(stats.latched);
    EXPECT_EQ(stats.errors, 0u);

    /// Another node with the same content.
    const String entry = env.paths.logEntry(4);
    const String data = env.zk->get(entry);
    env.zk->remove(entry);
    env.zk->create(entry, data, zkutil::CreateMode::Persistent);
    stats = env.other_gc->runRound();
    EXPECT_TRUE(stats.latched);
    EXPECT_TRUE(env.hasPart(part));
}

/// The response of `M-GC-PASS` is lost, with and without the write applied: the round goes on with the version that it finds.
TYPED_TEST(CatalogSnapshotGc, UnknownOutcomeOfThePass)
{
    const auto version = [](const SnapshotEnv & env)
    {
        Coordination::Stat stat;
        env.zk->get(env.paths.readers(), &stat);
        return stat.version;
    };
    for (const String failpoint : {"", "scmt_m_gc_pass_before", "scmt_m_gc_pass_after"})
    {
        SCOPED_TRACE(failpoint);
        SnapshotEnv env(/*snapshot_min_log_entries=*/ 1000);
        const auto part = env.add("p1");
        env.dropPart(part);
        std::optional<FailPointGuard> fault;
        if (!failpoint.empty())
            fault.emplace(failpoint);
        const auto stats = env.gcRound();
        EXPECT_EQ(stats.errors, 0u);
        EXPECT_EQ(stats.parts_collected, 1u);
        EXPECT_EQ(env.horizon().first, 3u);
        /// `M-GC-PASS` and `M-HORIZON-ADVANCE`, each once.
        EXPECT_EQ(version(env), 2);
    }
}

/// I-PASS: every write of a round that touches the table has `PASS-CHECK` or `PASS-MOVE`.
TYPED_TEST(CatalogSnapshotGc, EveryWriteOfThePassChecksIt)
{
    SnapshotEnv env(/*snapshot_min_log_entries=*/ 1);
    const auto part = env.add("p1");
    env.add("p2");
    env.dropPart(part);

    size_t writes = 0;
    size_t with_pass = 0;
    env.harness.writer_control->on_multi = [&](std::span<const Coordination::RequestPtr> requests) -> std::optional<Coordination::Error>
    {
        const auto is_write = [](const auto & request)
        {
            return dynamic_cast<const Coordination::SetRequest *>(request.get()) || dynamic_cast<const Coordination::RemoveRequest *>(request.get())
                || dynamic_cast<const Coordination::CreateRequest *>(request.get());
        };
        if (std::ranges::any_of(requests, [&](const auto & request) { return is_write(request) && request->getPath().starts_with(env.paths.root + "/"); }))
        {
            ++writes;
            with_pass += std::ranges::any_of(requests, [&](const auto & request) { return request->getPath() == env.paths.readers(); });
        }
        return std::nullopt;
    };
    const auto stats = env.gcRound();
    env.harness.writer_control->on_multi = {};
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.parts_collected, 1u);
    EXPECT_EQ(stats.snapshots_published, 1u);
    EXPECT_EQ(stats.logs_truncated, 1u);
    /// `M-GC-PASS` twice, `M-HORIZON-ADVANCE`, `M-GC-COLLECT-PART`, `M-SNAPSHOT-PUBLISH`, `M-TRUNCATE`, `M-LOG-DELETE`.
    EXPECT_EQ(writes, 7u);
    EXPECT_EQ(with_pass, writes);
}

/// The requests to Keeper of the collection of one part with one blobset.
TYPED_TEST(CatalogSnapshotGc, RequestsPerCollectedPart)
{
    const auto requests_of_round = [](size_t count)
    {
        SnapshotEnv env(/*snapshot_min_log_entries=*/ 1000);
        auto header = makeHeader(CatalogLogGroupType::ReplaceParts, "drop-all");
        header.replace_kind = CatalogReplaceKind::DropPart;
        for (size_t i = 0; i < count; ++i)
            header.source_parts.push_back(env.add("p" + toString(i)).part_uuid);
        EXPECT_EQ(env.gcRound().errors, 0u);
        env.commit(header);

        const size_t before = env.harness.writer_control->requestCount();
        const auto stats = env.gcRound();
        EXPECT_EQ(stats.errors, 0u);
        EXPECT_EQ(stats.parts_collected, count);
        EXPECT_EQ(stats.blobsets_deleted, count);
        return env.harness.writer_control->requestCount() - before;
    };
    /// Selection also reads the distinct removing entries of a bounded batch in one multi-read. Every phase shares its
    /// syncs, reads and fenced writes, so twelve parts versus four adds no Keeper request.
    EXPECT_EQ(requests_of_round(12) - requests_of_round(4), 0u);
}

/// `PURGE-CHECK` is one more operation in the existing fenced writes, not another Keeper request for every purged part.
TYPED_TEST(CatalogSnapshotGc, RequestsPerPurgedPart)
{
    const auto requests_of_round = [](size_t count)
    {
        SnapshotEnv env(/*snapshot_min_log_entries=*/ 1000);
        for (size_t i = 0; i < count; ++i)
            env.add("p" + toString(i));

        auto settings = env.gc->getSettings();
        settings.drop_delay_ms = 0;
        env.gc->resign();
        env.gc = env.makeGc(env.gc_registry, settings);
        TableLifecycle::markDropped(env.getter(), env.paths, "query-0000000001", /*max_retries=*/ 3, getLogger("CatalogSnapshotTest"));

        const size_t before = env.harness.writer_control->requestCount();
        const auto stats = env.gcRound();
        EXPECT_EQ(stats.errors, 0u);
        EXPECT_EQ(stats.parts_collected, count);
        EXPECT_EQ(stats.blobsets_deleted, count);
        EXPECT_EQ(stats.tables_purged, 1u);
        return env.harness.writer_control->requestCount() - before;
    };
    /// All three bounded collection phases and the log-entry removal stay in one batch at both sizes.
    EXPECT_EQ(requests_of_round(12) - requests_of_round(4), 0u);
}

TYPED_TEST(CatalogSnapshotGc, FailureBetweenWriteAndPublicationLeavesGarbageOnly)
{
    SnapshotEnv env(/*snapshot_min_log_entries=*/ 1, /*retention=*/ 1);
    env.add("p1");
    EXPECT_EQ(env.gcRound().snapshots_published, 1u);
    const auto before = env.pointer();

    env.add("p2");
    {
        FailPointGuard fault("scmt_snapshot_between_write_and_publish");
        EXPECT_EQ(env.gcRound().errors, 1u);
    }
    EXPECT_EQ(env.pointer(), before);
    EXPECT_EQ(env.entries(), (Sequences{2, 3, 4}));
    EXPECT_EQ(env.snapshotObjects(), 4u);
    EXPECT_TRUE(env.startedNode().sharedStateEquals(env.reference));

    /// The next round publishes its own objects, and deletes those of the attempt and of the first snapshot.
    const auto stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.snapshots_published, 1u);
    EXPECT_EQ(stats.snapshot_objects_deleted, 4u);
    EXPECT_EQ(env.snapshotObjects(), 2u);
    EXPECT_EQ(env.pointer().position, 4u);
    EXPECT_EQ(env.published().toSnapshotData(), env.reference.toSnapshotData());
}

/// A snapshot that cannot be read is not replaced, and the log it covers is not truncated further: a damaged object is found
/// by the first leader that needs it.
TYPED_TEST(CatalogSnapshotGc, DamagedSnapshotStopsTheTableOfTheNextLeader)
{
    SnapshotEnv env(/*snapshot_min_log_entries=*/ 1);
    env.add("p1");
    EXPECT_EQ(env.gcRound().snapshots_published, 1u);
    const auto before = env.pointer();
    env.meta_store->remove(CatalogSnapshotKeys::partition(env.harness.table_uuid, CatalogSnapshotKeys::directoryNameOf(env.harness.table_uuid, before.root), "202612"));
    env.add("p2");

    env.gc->resign();
    const auto stats = env.other_gc->runRound();
    EXPECT_TRUE(stats.leader);
    EXPECT_EQ(stats.errors, 1u);
    EXPECT_EQ(env.pointer(), before);
    EXPECT_EQ(env.entries(), (Sequences{2, 3, 4}));
}

/// Protocol section 11.6: the header of the drop, whose `czxid` is the bound of `M-DEDUP-CLEAR`, is truncated.
TYPED_TEST(CatalogSnapshotGc, DeduplicationHashesOfATruncatedDropAreCleared)
{
    for (const bool table_wide : {false, true})
    {
        SCOPED_TRACE(table_wide ? "table-wide" : "partition");
        SnapshotEnv env(/*snapshot_min_log_entries=*/ 1);
        const auto part = env.add("p1", "202612");
        const auto hash = [&](const String & name) { return env.paths.dedupEntry("202612", name); };
        env.zk->createAncestors(hash("before"));
        env.zk->create(hash("before"), "", zkutil::CreateMode::Persistent);

        auto header = makeHeader(CatalogLogGroupType::DropRange, "drop");
        Coordination::Requests fences;
        if (table_wide)
        {
            header.table_wide_drop = true;
            header.new_table_fence_version = 1;
            fences.emplace_back(zkutil::makeSetRequest(env.paths.tableFence(), "", 0));
        }
        else
        {
            header.fence_versions = {{"202612", 1}};
            fences.emplace_back(zkutil::makeCreateRequest(env.paths.fence("202612"), "", zkutil::CreateMode::Persistent));
            fences.emplace_back(zkutil::makeSetRequest(env.paths.fence("202612"), "", 0));
        }
        const UInt64 removal = env.commit(header, {}, fences);
        env.zk->create(hash("after"), "", zkutil::CreateMode::Persistent);
        env.add("p2", "202612");

        /// The query holds the horizon until the next leader, so only that one clears the hashes, and the log is truncated.
        env.setReader(/*applied=*/ 5, /*pinned=*/ 2);
        EXPECT_EQ(env.gcRound().errors, 0u);
        EXPECT_FALSE(env.exists(env.paths.logEntry(removal)));
        EXPECT_TRUE(env.exists(hash("before")));

        env.gc->resign();
        env.setReader(/*applied=*/ 5, /*pinned=*/ 5);
        const auto stats = env.other_gc->runRound();
        EXPECT_EQ(stats.errors, 0u);
        EXPECT_EQ(stats.parts_collected, 1u);
        EXPECT_EQ(stats.dedup_hashes_cleared, 1u);
        EXPECT_FALSE(env.exists(hash("before")));
        EXPECT_TRUE(env.exists(hash("after")));
        EXPECT_FALSE(env.exists(env.paths.part(part.part_uuid)));
    }
}

/// `M-DEDUP-CLEANUP` (protocol section 11.6, `P1.10`): the hashes outside of either window are removed, also when the response of a
/// `multi` is lost or a copy of it is late, and the node of an empty partition goes away.
TYPED_TEST(CatalogSnapshotGc, DeduplicationHashesOutsideOfTheWindowAreRemoved)
{
    for (const String fault : {"", "scmt_m_dedup_cleanup_before", "scmt_m_dedup_cleanup_after", "scmt_m_dedup_cleanup_late"})
    {
        SCOPED_TRACE(fault);
        SnapshotEnv env;
        DeduplicationWindow window{.hashes = 3, .seconds = 3600};
        size_t resolved = 0;
        env.gc->resign();
        env.gc = std::make_unique<GarbageCollector>(env.root, env.gc_registry.owner(), env.getter(),
            [storage = env.object_storage, meta = env.meta_store](const String &, const String &) { return BlobsetStorage{storage, meta}; },
            [storage = env.object_storage, meta = env.meta_store](const String &) { return BlobsetStorage{storage, meta}; },
            env.gc->getSettings(), getLogger("CatalogSnapshotTest"),
            [&](const String & metadata)
            {
                EXPECT_EQ(metadata, env.zk->get(env.paths.metadata()));
                ++resolved;
                return window;
            });
        const auto add_hashes = [&](const String & partition_id, size_t begin, size_t end)
        {
            env.zk->createAncestors(env.paths.dedupEntry(partition_id, ""));
            for (size_t i = begin; i < end; ++i)
                env.zk->create(env.paths.dedupEntry(partition_id, fmt::format("h{}", i)), "", zkutil::CreateMode::Persistent);
        };
        const auto hashes = [&](const String & partition_id)
        {
            auto names = env.zk->getChildren(env.paths.dedupPartition(partition_id));
            std::sort(names.begin(), names.end());
            return names;
        };
        /// A partition has hashes but no part: its parts can be dropped or moved.
        env.add("p1", "a");
        add_hashes("a", 0, 5);
        add_hashes("b", 0, 3);

        if (!fault.empty())
            FailPointInjection::enableFailPoint(fault);
        auto stats = env.gcRound();
        FailPointInjection::disableAllFailPoints();
        EXPECT_EQ(stats.errors, 0u);
        /// After a lost response the round does not know that its `multi` removed them.
        EXPECT_EQ(stats.dedup_hashes_expired, fault == "scmt_m_dedup_cleanup_after" ? 0u : 2u);
        EXPECT_EQ(hashes("a"), (Strings{"h2", "h3", "h4"}));
        EXPECT_EQ(hashes("b"), (Strings{"h0", "h1", "h2"}));

        /// The limit is per partition, and the newest ones stay.
        add_hashes("b", 3, 4);
        stats = env.gcRound();
        EXPECT_EQ(stats.dedup_hashes_expired, 1u);
        EXPECT_EQ(hashes("b"), (Strings{"h1", "h2", "h3"}));
        EXPECT_EQ(resolved, 1u);

        /// `ALTER TABLE ... MODIFY SETTING` changes `T/metadata`. Every hash is older than zero seconds.
        window.seconds = 0;
        env.zk->set(env.paths.metadata(), env.zk->get(env.paths.metadata()) + " ");
        stats = env.gcRound();
        EXPECT_EQ(resolved, 2u);
        EXPECT_EQ(stats.errors, 0u);
        EXPECT_EQ(stats.dedup_hashes_expired, 6u);
        EXPECT_FALSE(env.exists(env.paths.dedupPartition("a")));
        EXPECT_FALSE(env.exists(env.paths.dedupPartition("b")));
        EXPECT_TRUE(env.exists(env.paths.dedup()));
        env.gc->resign();
    }
}

/// `M-TABLE-PURGE` of a table whose log is truncated, with the round failing at each step: no blobset, object or node is left.
TYPED_TEST(CatalogSnapshotGc, PurgeOfATruncatedTableLeavesNothing)
{
    for (const String fault : {"", "scmt_table_purge_after_log_removed", "scmt_table_purge_before_snapshots_removed",
             "scmt_snapshot_between_write_and_publish", "scmt_m_log_delete_before", "scmt_m_log_delete_after", "scmt_m_snapshot_publish_after"})
    {
        SCOPED_TRACE(fault);
        SnapshotEnv env(/*snapshot_min_log_entries=*/ 1);
        VectorWithMemoryTracking<CatalogPartRecord> parts;
        for (const auto * seed : {"p1", "p2", "p3"})
            parts.push_back(env.add(seed));
        /// Waits for a query, its removal truncated: only the snapshot names it.
        env.dropPart(parts[0]);
        env.setReader(/*applied=*/ 7, /*pinned=*/ 6);
        EXPECT_EQ(env.gcRound().errors, 0u);
        EXPECT_EQ(env.pointer().truncated_below, 7u);
        /// After the snapshot: one more part, and one that is removed.
        parts.push_back(env.add("p4"));
        env.dropPart(parts[1]);
        /// GC's own applier is not needed: another leader purges.
        env.gc->resign();
        env.drop();

        if (!fault.empty())
        {
            FailPointGuard guard(fault);
            env.other_gc->runRound();
        }
        /// A part whose record is gone would be lost if only the records told GC what to delete.
        const auto stats = env.other_gc->runRound();
        EXPECT_EQ(stats.errors, 0u);
        EXPECT_FALSE(env.exists(env.paths.root));
        EXPECT_EQ(env.snapshotObjects(), 0u);
        for (const auto & part : parts)
        {
            EXPECT_FALSE(env.exists(CatalogPaths::blobsetPath(env.root, part.manifest_blobset)));
            EXPECT_FALSE(env.blobExists(part.manifest_blobset));
        }
    }
}

/// A table dropped before its first snapshot: the purge publishes one, so that a crash after the log is gone loses nothing.
TYPED_TEST(CatalogSnapshotGc, PurgeOfATableWithoutASnapshot)
{
    SnapshotEnv env(/*snapshot_min_log_entries=*/ 1000);
    const auto part = env.add("p1");
    env.dropPart(part);
    /// The record of the part is gone while its blobset still exists: a leader died between the two steps.
    env.zk->remove(env.paths.part(part.part_uuid));
    env.zk->remove(CatalogPaths::blobsetRefPath(env.root, part.manifest_blobset, toString(part.part_uuid)));
    env.drop();
    {
        FailPointGuard fault("scmt_table_purge_after_log_removed");
        EXPECT_EQ(env.gcRound().errors, 1u);
    }
    EXPECT_FALSE(env.exists(env.paths.log()));
    EXPECT_EQ(env.pointer().position, 3u);
    EXPECT_TRUE(env.blobExists(part.manifest_blobset));

    env.gc->resign();
    EXPECT_EQ(env.other_gc->runRound().errors, 0u);
    EXPECT_FALSE(env.exists(env.paths.root));
    EXPECT_FALSE(env.blobExists(part.manifest_blobset));
    EXPECT_EQ(env.snapshotObjects(), 0u);
}

/// The node loads a snapshot that is after its own commit, whose response was lost: the log cannot tell whether the commit applied
/// (protocol section 3.6, step 5). The committer must say so, neither "not applied" nor a second copy of the commit.
TYPED_TEST(CatalogSnapshotGc, CommitOvertakenByASnapshotHasAnUnknownOutcome)
{
    SnapshotEnv env(/*snapshot_min_log_entries=*/ 1);
    env.add("p1");
    CatalogLogTailer tailer(env.paths, CatalogLogTailer::RawZooKeeperGetter([session = env.zk] { return session; }));
    ASSERT_EQ(tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);

    /// Runs when the committer comes back after the lost response.
    const auto overtake = [&]
    {
        env.reference = env.startedNode();
        env.gcRound();
        ASSERT_EQ(env.pointer().position, *env.reference.position());
        ASSERT_EQ(env.pointer().truncated_below, *env.reference.position());
        ASSERT_EQ(tailer.syncAndApplyToTip(), CatalogTailerStatus::Truncated);
        tailer.resetFromState(env.published());
    };

    /// A mutation: its guard `T/mutation_fence` changed, so only the log could decide.
    {
        MutationCommitRequest request;
        request.table_root = env.paths.root;
        request.issuer_node = env.owner_registry.nodeId();
        request.issuer_incarnation = env.owner_registry.incarnation();
        request.commit_id = UUIDHelpers::generateV4();
        request.commands = "UPDATE k = k + 1 WHERE 1";
        size_t calls = 0;
        const auto getter = [&]
        {
            if (++calls == 2)
            {
                /// One more group, so that the log after the snapshot does not have the mutation.
                env.reference = env.startedNode();
                env.add("p2");
                overtake();
            }
            return env.getter()();
        };
        FailPointGuard fault("scmt_m_mutation_after");
        EXPECT_EQ(errorCodeOf([&] { MutationCommit(request, getter, tailer, [](const CatalogState &) { return CatalogMutationScope{}; }, 5).run(); }),
            ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION);
        EXPECT_EQ(calls, 2u);
        EXPECT_EQ(env.startedNode().pendingMutations().size(), 1u);
        EXPECT_EQ(env.startedNode().mutationFenceVersion(), 1u);
    }

    /// An insert whose part was dropped and collected meanwhile: its guard, the blobset, is gone.
    {
        const auto blobset = Blobset::create(*env.getter()(), env.root, env.owner_registry, env.harness.table_uuid, "insert", "local", "");
        InsertCommitPart part;
        part.record = makePart("inserted", "202612");
        part.record.manifest_blobset = blobset.id();
        part.record.blobsets = {blobset.id()};
        InsertCommitRequest request
        {
            .root = env.root,
            .paths = env.paths,
            .blobset = blobset,
            .owner_node = env.owner_registry.nodeId(),
            .owner_incarnation = env.owner_registry.incarnation(),
            .basis_position = *tailer.appliedPosition(),
            .layout_version = 0,
            .commit_id = UUIDHelpers::generateV4(),
            .parts = {part},
        };
        size_t calls = 0;
        const auto getter = [&]
        {
            if (++calls == 2)
            {
                env.reference = env.startedNode();
                EXPECT_NE(env.reference.findActivePart(part.record.part_uuid), nullptr);
                env.dropPart(part.record);
                for (size_t round = 0; round < 5 && env.exists(CatalogPaths::blobsetPath(env.root, blobset.id())); ++round)
                    env.gcRound();
                EXPECT_FALSE(env.exists(CatalogPaths::blobsetPath(env.root, blobset.id())));
                overtake();
            }
            return env.getter()();
        };
        FailPointGuard fault("scmt_m_insert_after");
        EXPECT_EQ(errorCodeOf([&] { InsertCommit(std::move(request), getter, tailer, 5).run(); }), ErrorCodes::UNKNOWN_STATUS_OF_INSERT);
        EXPECT_EQ(calls, 2u);
    }

    /// Only a commit that was registered before the reset, and whose group does not follow it, is in doubt.
    const UUID before = makeUUID("before");
    const UUID after = makeUUID("after");
    const UUID later = makeUUID("later");
    tailer.registerCommitId(before);
    tailer.registerCommitId(later);
    env.reference = env.startedNode();
    env.add("p3");
    overtake();
    tailer.registerCommitId(after);
    EXPECT_EQ(tailer.lookupRegisteredCommit(after), std::nullopt);
    EXPECT_EQ(errorCodeOf([&] { tailer.lookupRegisteredCommit(before); }), ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION);
    auto header = makeHeader(CatalogLogGroupType::AddParts, "later");
    header.commit_id = later;
    auto later_part = makePart("p4", "202612");
    later_part.manifest_blobset = env.committedBlobset(/*part_ref=*/ false);
    later_part.blobsets = {later_part.manifest_blobset};
    const UInt64 position = env.commit(header, {later_part});
    ASSERT_EQ(tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);
    EXPECT_EQ(tailer.lookupRegisteredCommit(later), position);
    EXPECT_EQ(errorCodeOf([&] { tailer.lookupRegisteredCommit(before); }), ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION);
    /// A reset that does not skip entries leaves no doubt.
    tailer.unregisterCommitId(before);
    tailer.registerCommitId(before);
    tailer.resetFromState(tailer.stateSnapshot());
    EXPECT_EQ(tailer.lookupRegisteredCommit(before), std::nullopt);
}

/// `checkCatalog` (design section 5.13) on a log that a snapshot replaces in part or in whole.
namespace
{

/// Runs `before_get` before every read of an object.
class HookedMetaStore final : public ICatalogMetaStore
{
public:
    HookedMetaStore(std::shared_ptr<ICatalogMetaStore> store_, std::function<void()> before_get_)
        : store(std::move(store_)), before_get(std::move(before_get_))
    {
    }

    std::optional<String> get(const String & key) override
    {
        before_get();
        return store->get(key);
    }

    bool putIfAbsent(const String & key, const String & bytes) override { return store->putIfAbsent(key, bytes); }
    String getRange(const String & key, UInt64 offset, UInt64 length) override { return store->getRange(key, offset, length); }
    std::optional<UInt64> size(const String & key) override { return store->size(key); }
    bool remove(const String & key) override { return store->remove(key); }
    bool mapCreate(const String & key, const CatalogMap & map, const String & payload) override { return store->mapCreate(key, map, payload); }
    void mapAppend(const String & key, const CatalogMap & map) override { store->mapAppend(key, map); }
    CatalogMap mapRead(const String & key, const std::optional<VectorWithMemoryTracking<String>> & keys) override { return store->mapRead(key, keys); }
    size_t mapRemove(const String & key) override { return store->mapRemove(key); }
    VectorWithMemoryTracking<String> listKeys(const String & directory) override { return store->listKeys(directory); }
    ListedPage listPage(const String & directory, const String & cursor, size_t limit, bool with_time) override
    {
        return store->listPage(directory, cursor, limit, with_time);
    }
    bool hasNativeMaps() const override { return store->hasNativeMaps(); }
    size_t removeDirectory(const String & directory) override { return store->removeDirectory(directory); }
    void removeKeys(const VectorWithMemoryTracking<String> & keys) override { store->removeKeys(keys); }
    String identity() const override { return store->identity(); }
    void raiseMonotonic(const String & key, UInt64 value) override { store->raiseMonotonic(key, value); }
    std::optional<UInt64> readMonotonic(const String & key) override { return store->readMonotonic(key); }

private:
    std::shared_ptr<ICatalogMetaStore> store;
    std::function<void()> before_get;
};

struct CheckEnv : SnapshotEnv
{
    explicit CheckEnv(UInt64 snapshot_min_log_entries = 1) : SnapshotEnv(snapshot_min_log_entries)
    {
        /// The harness writes the bare text; `M-TABLE-CREATE` writes the format version and a length-prefixed string.
        const String text = zk->get(paths.metadata());
        WriteBufferFromOwnString record;
        writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), record);
        writeStringBinary(text, record);
        zk->remove(paths.metadata());
        zk->create(paths.metadata(), record.str(), zkutil::CreateMode::Persistent);
    }

    /// The rows as `<invariant> <path below the table> <found>`.
    Strings check(ICatalogMetaStore & store) const
    {
        const auto session = harness.newSession().first;
        Strings rows;
        for (const auto & violation : checkCatalog(*session, store, root, harness.table_uuid))
        {
            const bool of_table = violation.path.starts_with(paths.root + "/");
            rows.push_back(violation.invariant + " " + (of_table ? violation.path.substr(paths.root.size() + 1) : violation.path) + " " + violation.found);
        }
        return rows;
    }
    Strings check() const { return check(*meta_store); }

    void setPointer(const CatalogSnapshotPointer & pointer) const { zk->set(paths.snapshot(), pointer.serialize()); }

    /// `DROP PARTITION`: the records of the parts stay until GC collects them.
    UInt64 dropPartition(const String & partition_id)
    {
        auto header = makeHeader(CatalogLogGroupType::DropRange, "drop-" + partition_id);
        header.fence_versions = {{partition_id, 1}};
        Coordination::Requests fence;
        fence.emplace_back(zkutil::makeCreateRequest(paths.fence(partition_id), "", zkutil::CreateMode::Persistent));
        fence.emplace_back(zkutil::makeSetRequest(paths.fence(partition_id), "", 0));
        return commit(header, {}, fence);
    }

    String partRef(const CatalogPartRecord & part) const
    {
        return CatalogPaths::blobsetRefPath(root, part.manifest_blobset, toString(part.part_uuid));
    }
};

}

/// The comparisons with the applied state that need its history (the removed parts, the fences, the records that a range drop
/// leaves) hold for a state that starts at a snapshot, and find the same violations.
TYPED_TEST(CatalogSnapshotCheck, StateStartsAtTheSnapshot)
{
    CheckEnv env;
    const auto replaced = env.add("p1");
    const auto covered = env.add("p2", "202611");
    const auto active = env.add("p3");
    EXPECT_EQ(env.check(), Strings{});
    const UInt64 drop = env.dropPart(replaced);
    /// `M-PART-DROP` removes the record of the part.
    env.zk->remove(env.paths.part(replaced.part_uuid));
    const UInt64 range_drop = env.dropPartition("202611");
    EXPECT_EQ(env.check(), Strings{});

    /// The query pins a position before the drops, so GC collects nothing; the log is truncated behind the snapshot at its tip.
    env.setReader(/*applied=*/ range_drop, /*pinned=*/ 2);
    ASSERT_EQ(env.gcRound().errors, 0u);
    ASSERT_EQ(env.pointer().truncated_below, range_drop);
    ASSERT_EQ(env.entries(), (Sequences{range_drop}));
    ASSERT_EQ(env.horizon().first, 2u);
    EXPECT_EQ(env.check(), Strings{});
    env.add("p4", "202611");
    EXPECT_EQ(env.check(), Strings{});

    /// Each break concerns only what the truncated part of the log says.
    const auto broken = [&](const String & path, const Strings & expected)
    {
        const String data = env.zk->get(path);
        env.zk->remove(path);
        EXPECT_EQ(env.check(), expected) << path;
        env.zk->create(path, data, zkutil::CreateMode::Persistent);
        EXPECT_EQ(env.check(), Strings{}) << path;
    };
    const auto collected = [&](const CatalogPartRecord & part, UInt64 position)
    {
        return fmt::format("I-H2 {} the reference is collected, the part was removed at position {} above the GC horizon 2", env.partRef(part), position);
    };
    broken(env.partRef(replaced), {collected(replaced, drop)});
    broken(env.partRef(covered), {collected(covered, range_drop),
        fmt::format("R2 {} missing, the record {} lists the blobset", env.partRef(covered), env.paths.part(covered.part_uuid))});
    broken(env.paths.part(covered.part_uuid), {fmt::format(
        "I-H2 parts/{} the record of a part covered by a range drop is collected, the part was removed at position {} above the GC horizon 2",
        covered.part_uuid, range_drop)});
    env.zk->set(env.paths.fence("202611"), "");
    EXPECT_EQ(env.check(), Strings{"I-FENCE fences/202611 data version 2, the applied version is 1"});
    env.zk->remove(env.paths.part(active.part_uuid));
    EXPECT_EQ(env.check().size(), 2u);
}

/// GC collects what the snapshot still lists as removed.
TYPED_TEST(CatalogSnapshotCheck, PartsCollectedAfterTheSnapshot)
{
    CheckEnv env(/*snapshot_min_log_entries=*/ 4);
    const auto part = env.add("p1", "202611");
    const UInt64 range_drop = env.dropPartition("202611");
    env.add("p2");
    env.setReader(/*applied=*/ 5, /*pinned=*/ 2);
    ASSERT_EQ(env.gcRound().errors, 0u);
    ASSERT_EQ(env.pointer().truncated_below, 5u);
    ASSERT_EQ(env.published().pendingRemovals().at(part.part_uuid).removal_position, range_drop);

    env.setReader(/*applied=*/ 5, /*pinned=*/ 5);
    const auto stats = env.gcRound();
    ASSERT_EQ(stats.errors, 0u);
    ASSERT_EQ(stats.parts_collected, 1u);
    ASSERT_EQ(env.pointer().position, 5u);
    ASSERT_FALSE(env.exists(env.paths.part(part.part_uuid)));
    EXPECT_EQ(env.check(), Strings{});
}

/// `M-TRUNCATE` announces the truncation, `M-LOG-DELETE` deletes the entries in batches, and a later leader may do it.
TYPED_TEST(CatalogSnapshotCheck, AnnouncedTruncationInProgress)
{
    CheckEnv env;
    for (const auto * seed : {"p1", "p2", "p3"})
        env.add(seed);
    env.setReader(/*applied=*/ 0, /*pinned=*/ 0);
    ASSERT_EQ(env.gcRound().errors, 0u);
    auto pointer = env.pointer();
    ASSERT_EQ(pointer.position, 6u);
    ASSERT_EQ(pointer.truncated_below, 0u);
    ASSERT_EQ(env.entries().size(), 7u);
    /// A snapshot and the whole log.
    EXPECT_EQ(env.check(), Strings{});

    env.setReader(/*applied=*/ 6, /*pinned=*/ 6);
    pointer.truncated_below = 4;
    env.setPointer(pointer);
    EXPECT_EQ(env.check(), Strings{});
    for (const UInt64 sequence : {2, 0, 1, 3})
    {
        env.zk->remove(env.paths.logEntry(sequence));
        EXPECT_EQ(env.check(), Strings{}) << sequence;
    }

    /// The entries from `truncated_below` to the snapshot are the log of the nodes that did not apply them yet.
    const auto remove_entry = [&](UInt64 sequence) { env.zk->remove(env.paths.logEntry(sequence)); };
    remove_entry(6);
    EXPECT_EQ(env.check(), Strings{"I-LOG log/entry-0000000006 missing: the group at 5 has 1 part nodes, a group is created by one `multi`"});
    remove_entry(5);
    EXPECT_EQ(env.check(), Strings{"I-LOG log/entry-0000000005 missing: the log ends before the snapshot position 6 and is truncated below 4"});
    remove_entry(4);
    EXPECT_EQ(env.check(), Strings{"I-LOG log/entry-0000000004 missing: the log ends before the snapshot position 6 and is truncated below 4"});
}

/// A pointer changed through Keeper is a row, not an exception, with the whole log and with a truncated one.
TYPED_TEST(CatalogSnapshotCheck, BrokenPointer)
{
    for (const bool truncated : {false, true})
    {
        SCOPED_TRACE(truncated ? "truncated" : "whole log");
        CheckEnv env;
        env.add("p1");
        env.add("p2");
        if (!truncated)
            env.setReader(/*applied=*/ 0, /*pinned=*/ 0);
        ASSERT_EQ(env.gcRound().errors, 0u);
        env.add("p3");
        const auto healthy = env.pointer();
        ASSERT_EQ(healthy.position, 4u);
        ASSERT_EQ(healthy.truncated_below, truncated ? 4u : 0u);
        const String below = toString(healthy.truncated_below);

        const auto check_with = [&](auto && change)
        {
            auto pointer = healthy;
            change(pointer);
            env.setPointer(pointer);
            auto rows = env.check();
            env.setPointer(healthy);
            EXPECT_EQ(env.check(), Strings{});
            return rows;
        };
        const String root = healthy.root;

        EXPECT_EQ(check_with([](auto & pointer) { pointer.position = 5; }), Strings{truncated
            ? "I-T1 snapshot position 5, the snapshot `" + root + "` is at position 4"
            : "I-T1 snapshot no group of the log ends at the position 5"});
        EXPECT_EQ(check_with([](auto & pointer) { *pointer.checksum += UInt128(1); }), Strings{truncated
            ? "I-T1 snapshot the state in the snapshot `" + root + "` does not have the checksum of the pointer"
            : "I-T1 snapshot the checksum is not that of the state of the log at the position 4"});
        EXPECT_EQ(check_with([](auto & pointer) { pointer.root.clear(); }),
            Strings{"I-T1 snapshot position 4 and truncated_below " + below + " without the root of a snapshot"});
        EXPECT_EQ(check_with([](auto & pointer) { pointer.checksum.reset(); }),
            Strings{"I-T1 snapshot position 4 and truncated_below " + below + " without the checksum of a snapshot"});
        /// The entries up to 6 exist, so only the pointer is wrong.
        const auto above = check_with([](auto & pointer) { pointer.truncated_below = 6; });
        EXPECT_EQ(std::count(above.begin(), above.end(), "I-T1 snapshot truncated_below 6 is above the snapshot position 4"), 1);
        EXPECT_EQ(above.size(), truncated ? 1u : 2u) << fmt::format("{}", fmt::join(above, "\n"));
    }
}

/// GC publishes a snapshot and deletes the one that the check is loading. The check starts again, and throws only if the
/// published snapshot itself cannot be read.
TYPED_TEST(CatalogSnapshotCheck, SnapshotReplacedWhileItIsLoaded)
{
    CheckEnv env;
    env.add("p1");
    ASSERT_EQ(env.gcRound().errors, 0u);
    const auto first = env.pointer();
    ASSERT_EQ(first.truncated_below, 2u);

    size_t reads = 0;
    HookedMetaStore replaced(env.meta_store, [&]
    {
        if (reads++ != 0)
            return;
        /// The default `snapshot_retention` is 3.
        for (const auto * seed : {"p2", "p3", "p4"})
        {
            env.add(seed);
            ASSERT_EQ(env.gcRound().errors, 0u);
        }
        ASSERT_FALSE(env.meta_store->get(first.root));
    });
    EXPECT_EQ(env.check(replaced), Strings{});
    EXPECT_GT(reads, 1u);

    /// The published snapshot is gone.
    const auto published = env.pointer();
    const String bytes = *env.meta_store->get(published.root);
    ASSERT_TRUE(env.meta_store->remove(published.root));
    EXPECT_EQ(errorCodeOf([&] { env.check(); }), ErrorCodes::FILE_DOESNT_EXIST);
    ASSERT_TRUE(env.meta_store->putIfAbsent(published.root, bytes.substr(0, bytes.size() / 2)));
    EXPECT_EQ(errorCodeOf([&] { env.check(); }), ErrorCodes::CORRUPTED_DATA);

    /// The purge of the table deletes it.
    HookedMetaStore purged(env.meta_store, [&, dropped = false]() mutable
    {
        if (!std::exchange(dropped, true))
            env.drop();
    });
    EXPECT_EQ(errorCodeOf([&] { env.check(purged); }), ErrorCodes::UNKNOWN_TABLE);
}
