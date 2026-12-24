#include <Storages/MergeTree/SharedCatalog/CatalogSnapshot.h>
#include <Storages/MergeTree/SharedCatalog/InsertCommit.h>
#include <Storages/MergeTree/SharedCatalog/MutationCommit.h>
#include <Storages/MergeTree/tests/scmt_test_operations.h>

#include <gtest/gtest.h>

#include <future>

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
        .version = 90, .commands = "UPDATE v = 1 WHERE 1", .partition_filter = "202612", .is_conversion = false, .layout_version = 1, .create_time_sec = 11});
    for (const bool killed : {false, true})
    {
        const UInt64 version = 70 + killed;
        data.finished_mutations.emplace(version, CatalogFinishedMutation{
            .mutation = {.version = version, .commands = "DELETE WHERE k = 1", .partition_filter = "", .is_conversion = !killed, .layout_version = 0, .create_time_sec = 12},
            .finish_time_sec = 13,
            .is_killed = killed});
    }
    return CatalogState::fromSnapshot(std::move(data));
}

struct SnapshotObjects
{
    TempDirGuard dir{"scmt_snapshots"};
    ObjectStoragePtr object_storage = std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("test_disk", dir.path.string(), false));
    std::shared_ptr<ICatalogMetaStore> store = createPlainCatalogMetaStore(object_storage, "scmt/");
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

TEST(CatalogSnapshotObjects, CarryTheWholeState)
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

TEST(CatalogSnapshotObjects, UnchangedPartitionsAreNotWrittenAgain)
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

TEST(CatalogSnapshotObjects, DamagedObjectsFailClosed)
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
    const String first_bytes = *objects.store->get(first);
    objects.overwrite(first, *objects.store->get(second));
    EXPECT_EQ(load(pointer), ErrorCodes::CORRUPTED_DATA);
    objects.overwrite(first, first_bytes);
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

TEST(CatalogSnapshotObjects, RetentionDeletesOnlyWhatNoKeptSnapshotUses)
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
            gc_settings, getLogger("CatalogSnapshotTest"));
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

TEST(CatalogSnapshotGc, PublishesAndTruncatesOnceTheLogGrew)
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

TEST(CatalogSnapshotGc, ReadersOperationsAndTheLifetimeOfPartsHoldTheLog)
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
TEST(CatalogSnapshotGc, NextLeaderCollectsThePartsWhoseRemovalWasTruncated)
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

/// An operation pins, or a reader registers, after GC listed them and before `M-TRUNCATE` (protocol section 10.2).
TEST(CatalogSnapshotGc, PinAfterTheListingMakesTheTruncationFail)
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

/// The outcome of each write is unknown, with and without the write applied, and a copy of it applies later (K12).
TEST(CatalogSnapshotGc, UnknownOutcomes)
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
TEST(CatalogSnapshotGc, CopiesThatApplyMuchLaterChangeNothing)
{
    SnapshotEnv env(/*snapshot_min_log_entries=*/ 1);
    VectorWithMemoryTracking<Coordination::Requests> sent;
    env.harness.writer_control->on_multi = [&](std::span<const Coordination::RequestPtr> requests) -> std::optional<Coordination::Error>
    {
        /// Without the fence: that of the same leader holds in every round but the first check of the generation.
        Coordination::Requests writes;
        for (const auto & request : requests)
            if (request->getPath() == env.paths.snapshot())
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
TEST(CatalogSnapshotGc, FormerLeaderWritesNothing)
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

TEST(CatalogSnapshotGc, FailureBetweenWriteAndPublicationLeavesGarbageOnly)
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
TEST(CatalogSnapshotGc, DamagedSnapshotStopsTheTableOfTheNextLeader)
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
TEST(CatalogSnapshotGc, DeduplicationHashesOfATruncatedDropAreCleared)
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

/// `M-TABLE-PURGE` of a table whose log is truncated, with the round failing at each step: no blobset, object or node is left.
TEST(CatalogSnapshotGc, PurgeOfATruncatedTableLeavesNothing)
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
TEST(CatalogSnapshotGc, PurgeOfATableWithoutASnapshot)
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
TEST(CatalogSnapshotGc, CommitOvertakenByASnapshotHasAnUnknownOutcome)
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
        EXPECT_EQ(errorCodeOf([&] { MutationCommit(request, getter, tailer, [](const CatalogState &) {}, 5).run(); }),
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
