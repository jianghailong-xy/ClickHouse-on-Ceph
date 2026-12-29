/// Commit records (follow-up of work item `P1.16`; protocol sections 8.6, 8.8, 8.9, 8.11): what neither the stateless test
/// `06377_scmt_commit_record` nor the integration test `test_shared_catalog_keeper_restore` can reach, because there the process
/// of the writer, or of GC, does not survive the restore of Keeper.

#include <Storages/MergeTree/SharedCatalog/CommitRecord.h>
#include <Storages/MergeTree/SharedCatalog/GcMetaState.h>
#include <Storages/MergeTree/tests/scmt_test_operations.h>

#include <Common/Stopwatch.h>

#include <chrono>
#include <future>
#include <thread>

using namespace DB;
using namespace DB::SharedCatalog;
using namespace scmt_test;

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int UNKNOWN_STATUS_OF_INSERT;
}

namespace
{

struct RecordEnv : OpEnv
{
    CommitRecorder recorder() const { return CommitRecorder(*meta_store, root, getter(), /*max_retries=*/ 3, ErrorCodes::UNKNOWN_STATUS_OF_INSERT); }

    bool hasRecord(const UUID & blobset) const { return CommitRecorder::exists(*meta_store, blobset); }

    /// What a restore of Keeper to a point before the commit of `blobset` leaves: it is `state` (`writing` with its attempt entry), or
    /// there is no node for `nullopt`.
    void undoCommit(const UUID & blobset, std::optional<BlobsetState> state) const
    {
        const String path = CatalogPaths::blobsetPath(root, blobset);
        const String data = zk->get(path);
        zk->removeRecursive(path);
        if (!state)
            return;
        zk->create(path, BlobsetRecord::withState(data, BlobsetState::Writing), zkutil::CreateMode::Persistent);
        zk->create(CatalogPaths::blobsetRefsPath(root, blobset), "", zkutil::CreateMode::Persistent);
        zk->create(CatalogPaths::nodeAttemptPath(root, owner_registry.nodeId(), blobset), "", zkutil::CreateMode::Persistent);
        if (*state == BlobsetState::Abandoned)
        {
            zk->remove(CatalogPaths::blobsetRefsPath(root, blobset));
            zk->set(path, BlobsetRecord::withState(data, BlobsetState::Abandoned, "owner dead"), 0);
        }
    }

    String latch() const
    {
        String data;
        zk->tryGet(CatalogPaths::gcLatchPath(root), data);
        return data;
    }
};

int codeOf(const std::function<void()> & f)
{
    try
    {
        f();
        return 0;
    }
    catch (const Exception & e)
    {
        return e.code();
    }
}

/// Until the commit of a recorder that exists already counts as slow.
void waitUntilSlow()
{
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
}

}

template <typename Store>
class CatalogCommitRecord : public MetaStoreTest<Store>
{
};
TYPED_TEST_SUITE(CatalogCommitRecord, MetaStoreTypes, MetaStoreTypeNames);

/// The writer survives the restore: its commit applied in the history that is gone, and GC may have looked for the record before it
/// was written. The commit must not be acknowledged, but the record stays, and with it the data.
TYPED_TEST(CatalogCommitRecord, NotAcknowledgedAfterARestoreOfKeeper)
{
    RecordEnv env;
    const UUID committed = env.committedBlobset(/*part_ref=*/ true);
    const UUID writing = env.committedBlobset(/*part_ref=*/ false);
    const UUID abandoned = env.committedBlobset(/*part_ref=*/ false);
    const UUID gone = env.committedBlobset(/*part_ref=*/ false);
    const UUID deleting = env.committedBlobset(/*part_ref=*/ false);
    auto recorder = env.recorder();

    env.undoCommit(writing, BlobsetState::Writing);
    env.undoCommit(abandoned, BlobsetState::Abandoned);
    env.undoCommit(gone, {});
    /// Merged, and GC is about to collect it: this is no restore.
    const String deleting_path = CatalogPaths::blobsetPath(env.root, deleting);
    env.zk->set(deleting_path, BlobsetRecord::withState(env.zk->get(deleting_path), BlobsetState::Deleting), 1);

    waitUntilSlow();
    EXPECT_EQ(codeOf([&] { recorder.record({committed, deleting}); }), 0);
    for (const auto & blobset : {writing, abandoned, gone})
    {
        EXPECT_EQ(codeOf([&] { recorder.record({committed, blobset}); }), ErrorCodes::UNKNOWN_STATUS_OF_INSERT);
        EXPECT_TRUE(env.hasRecord(blobset));
    }
}

/// An `abandoned` blobset with a record latches GC in every round, also after the latch was removed, and its objects stay. Without a
/// record it is a failed attempt, and is deleted.
TYPED_TEST(CatalogCommitRecord, AbandonedBlobsetWithARecordLatchesGc)
{
    RecordEnv env;
    const UUID acknowledged = env.committedBlobset(/*part_ref=*/ false);
    const UUID unacknowledged = env.committedBlobset(/*part_ref=*/ false);
    env.recorder().record({acknowledged});
    env.undoCommit(acknowledged, BlobsetState::Writing);
    /// The node was restarted: the process that owns the blobset is dead.
    NodeRegistry restarted(env.root, env.owner_registry.nodeId(), "restarted-process", "host", "query");
    restarted.start(env.getter());

    for (size_t i = 0; i < 2; ++i)
    {
        EXPECT_TRUE(env.gcRound().latched);
        EXPECT_NE(env.latch().find("reason: lost_commit\n"), String::npos) << env.latch();
        EXPECT_EQ(env.blobsetState(acknowledged).first, 'A');
        EXPECT_TRUE(env.blobExists(acknowledged));
        EXPECT_FALSE(env.meta_store->mapRead("journals/" + toString(acknowledged), std::nullopt).empty());
        env.zk->remove(CatalogPaths::gcLatchPath(env.root));
    }

    /// The operator gives the data up: without the record GC goes on.
    CommitRecorder::remove(*env.meta_store, acknowledged);
    EXPECT_FALSE(env.gcRound().latched);
    EXPECT_EQ(env.latch(), "");
    EXPECT_FALSE(env.exists(CatalogPaths::blobsetPath(env.root, acknowledged)));
    EXPECT_FALSE(env.blobExists(acknowledged));

    env.undoCommit(unacknowledged, BlobsetState::Writing);
    EXPECT_FALSE(env.gcRound().latched);
    EXPECT_FALSE(env.blobExists(unacknowledged));
}

/// A part that was removed after the round began stays until the next round: otherwise a restore of Keeper to a point inside the round
/// could undo a merge whose sources are deleted, and the generation would not show it (protocol section 8.6).
TYPED_TEST(CatalogCommitRecord, RoundCollectsOnlyPartsRemovedBeforeIt)
{
    RecordEnv env;
    const auto add = [&](const String & seed)
    {
        auto part = makePart(seed, "202612");
        part.manifest_blobset = env.committedBlobset(/*part_ref=*/ false);
        part.blobsets = {part.manifest_blobset};
        CatalogPartStateRecord part_state;
        part_state.blobsets = part.blobsets;
        env.zk->create(env.paths.part(part.part_uuid), part_state.serialize(), zkutil::CreateMode::Persistent);
        env.zk->create(CatalogPaths::blobsetRefPath(env.root, part.manifest_blobset, toString(part.part_uuid)), "", zkutil::CreateMode::Persistent);
        env.harness.commitGroup(makeHeader(CatalogLogGroupType::AddParts, seed), {part});
        return part;
    };
    const auto drop = [&](const CatalogPartRecord & part)
    {
        auto header = makeHeader(CatalogLogGroupType::ReplaceParts, "drop-" + toString(part.part_uuid));
        header.replace_kind = CatalogReplaceKind::DropPart;
        header.source_parts = {part.part_uuid};
        env.harness.commitGroup(header);
    };
    const auto before = add("before");
    const auto during = add("during");
    drop(before);

    FailPointGuard pause("scmt_gc_zombie_leader");
    auto round = std::async(std::launch::async, [&] { return env.gcRound(); });
    FailPointInjection::waitForPause("scmt_gc_zombie_leader");
    drop(during);
    FailPointInjection::notifyFailPoint("scmt_gc_zombie_leader");

    auto stats = round.get();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.parts_collected, 1u);
    EXPECT_FALSE(env.blobExists(before.manifest_blobset));
    EXPECT_TRUE(env.exists(env.paths.part(during.part_uuid)));
    EXPECT_TRUE(env.blobExists(during.manifest_blobset));

    stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.parts_collected, 1u);
    EXPECT_FALSE(env.blobExists(during.manifest_blobset));
}

/// GC deletes the record with the objects of a `deleting` blobset. A record that was written after that is an orphan.
TYPED_TEST(CatalogCommitRecord, RecordsAreDeletedWithTheirBlobsets)
{
    RecordEnv env;
    const UUID zombie = env.committedBlobset(/*part_ref=*/ false);
    const UUID used = env.committedBlobset(/*part_ref=*/ true);
    env.recorder().record({used});
    GcMetaState(env.meta_store, env.root).writeTombstone(GcMetaState::Kind::Blobset, zombie);
    env.zk->removeRecursive(CatalogPaths::blobsetPath(env.root, zombie));
    env.recorder().record({zombie});

    /// A blobset that nothing references any more: the record goes with its objects, before any orphan scan.
    const UUID merged = env.committedBlobset(/*part_ref=*/ false);
    env.recorder().record({merged});
    const String merged_path = CatalogPaths::blobsetPath(env.root, merged);
    BlobsetListRecord released;
    released.blobsets = {merged};
    env.zk->create(CatalogPaths::gcReleasedPath(env.root, "commit-record"), released.serialize(), zkutil::CreateMode::Persistent);
    EXPECT_FALSE(env.gcRound().latched);
    EXPECT_FALSE(env.exists(merged_path));
    EXPECT_FALSE(env.blobExists(merged));
    EXPECT_FALSE(env.hasRecord(merged));
    EXPECT_TRUE(env.hasRecord(zombie));

    auto settings = env.gc->getSettings();
    settings.orphans.scan_interval_ms = 1;
    settings.orphans.grace_ms = 0;
    const BlobsetStorage storage{env.object_storage, env.meta_store};
    GarbageCollector gc(env.root, env.gc_registry.owner(), env.getter(),
        [storage](const String &, const String &) { return storage; }, [storage](const String &) { return storage; }, settings, getLogger("CommitRecordTest"), testDeduplicationWindow);
    for (size_t i = 0; i < 100 && env.hasRecord(zombie); ++i)
        EXPECT_FALSE(gc.runRound().latched);
    EXPECT_FALSE(env.hasRecord(zombie));
    EXPECT_FALSE(env.blobExists(zombie));
    EXPECT_TRUE(env.hasRecord(used));
    EXPECT_TRUE(env.blobExists(used));
}
