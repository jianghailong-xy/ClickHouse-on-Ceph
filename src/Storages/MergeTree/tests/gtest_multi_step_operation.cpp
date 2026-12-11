#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/GarbageCollector.h>
#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>
#include <Storages/MergeTree/SharedCatalog/MultiStepOperation.h>
#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>
#include <Storages/MergeTree/tests/scmt_test_keeper.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <base/scope_guard.h>

#include <gtest/gtest.h>

#include <filesystem>
#include <future>

/// Tests of work item `P1.20`: the multi-step operation framework (design section 5.7; protocol sections 9.1–9.3, 9.5,
/// 9.6, 8.7 `M-GC-RELEASED`, 11.4 step 3) and the fault-injection plan section 3.4. The framework has no SQL user before
/// `P5.4` (`ATTACH` / `REPLACE PARTITION FROM`), so the owner's side is tested here against `Coordination::TestKeeper`,
/// with the GC leader of `P1.15` running real rounds; the GC side is also covered from SQL by the stateless test
/// `06001_scmt_gc_multi_step_operations`.

namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SCMT_OPERATION_ABANDONED;
    extern const int SCMT_TABLE_NOT_SERVED;
    extern const int TABLE_IS_DROPPED;
    extern const int UNKNOWN_FORMAT_VERSION;
}

using namespace scmt_test;

namespace
{

struct FailPointGuard
{
    explicit FailPointGuard(String name_) : name(std::move(name_)) { FailPointInjection::enableFailPoint(name); }
    ~FailPointGuard() { FailPointInjection::disableFailPoint(name); }
    String name;
};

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

/// A catalog root with one table, a live owner node, a GC leader on its own node, and a local object storage with the
/// meta store, so that GC rounds delete real objects.
struct OpEnv
{
    SharedKeeperHarness harness;
    const String root = harness.catalog_root;
    const CatalogTablePaths & paths = harness.table_paths;
    zkutil::ZooKeeperPtr zk = harness.writer_zk;
    NodeRegistry owner_registry{root, "owner-node", "owner-process", "host", "query"};
    NodeRegistry gc_registry{root, "gc-node", "gc-process", "host", "query"};
    TempDirGuard dir{"scmt_ops"};
    ObjectStoragePtr object_storage;
    std::shared_ptr<ICatalogMetaStore> meta_store;
    std::unique_ptr<GarbageCollector> gc;

    OpEnv()
    {
        CatalogNode::bootstrap(getter(), root);
        harness.bootstrapTable();
        owner_registry.start(getter());
        gc_registry.start(getter());
        object_storage = std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("test_disk", dir.path.string(), false));
        meta_store = createPlainCatalogMetaStore(object_storage, "scmt/");

        GarbageCollectorSettings settings;
        settings.interval_ms = 0;
        settings.old_parts_lifetime_ms = 0;
        auto storage = object_storage;
        auto meta = meta_store;
        gc = std::make_unique<GarbageCollector>(root, gc_registry.owner(), getter(),
            [storage, meta](const String &, const String &) { return BlobsetStorage{storage, meta}; },
            settings, getLogger("MultiStepOperationTest"));
    }

    ~OpEnv()
    {
        FailPointInjection::disableAllFailPoints();
    }

    MultiStepOperation::ZooKeeperGetter getter() const
    {
        auto session = zk;
        return [session] { return std::make_shared<ZooKeeperWithFaultInjection>(session); };
    }

    MultiStepOperationSettings settings(size_t per_batch = 2) const
    {
        MultiStepOperationSettings result;
        result.max_blobsets_per_batch = per_batch;
        result.pin_retry_jitter_ms = 1;
        return result;
    }

    std::unique_ptr<MultiStepOperation> pin(UInt64 applied = 0, NodeOwner owner = {}, size_t per_batch = 2)
    {
        MultiStepOperation::PinRequest request;
        request.kind = OperationKind::Attach;
        request.owner = owner.node.empty() ? owner_registry.owner() : owner;
        request.applied_position = applied;
        request.target_table = makeUUID("target-table");
        request.target_partitions = {"all"};
        return MultiStepOperation::pin(root, harness.table_uuid, request, getter(), settings(per_batch), getLogger("MultiStepOperationTest"));
    }

    /// A `committed` blobset with one blob object in its journal; with `part_ref`, also referenced by a part.
    UUID committedBlobset(bool part_ref)
    {
        auto session = getter()();
        auto blobset = Blobset::create(*session, root, owner_registry, harness.table_uuid, "insert", "test_disk", "");
        const String blob = blobset.newBlobKey();
        meta_store->mapAppend(blobset.journalKey(), {{blob, ""}});
        {
            auto out = object_storage->writeObject(StoredObject(blob), WriteMode::Rewrite);
            writeString("x", *out);
            out->finalize();
        }
        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeSetRequest(CatalogPaths::blobsetPath(root, blobset.id()), blobset.recordWithState(BlobsetState::Committed), 0));
        ops.emplace_back(zkutil::makeRemoveRequest(CatalogPaths::nodeAttemptPath(root, owner_registry.nodeId(), blobset.id()), -1));
        if (part_ref)
            ops.emplace_back(zkutil::makeCreateRequest(
                CatalogPaths::blobsetRefPath(root, blobset.id(), toString(makeUUID("part-" + toString(blobset.id())))), "", zkutil::CreateMode::Persistent));
        zk->multi(ops);
        blobs[blobset.id()] = blob;
        return blobset.id();
    }

    bool blobExists(const UUID & blobset) const { return object_storage->exists(StoredObject(blobs.at(blobset))); }
    bool exists(const String & path) const { return zk->exists(path); }
    bool opRef(const UUID & blobset, const String & op_id) const
    {
        return zk->exists(CatalogPaths::blobsetRefPath(root, blobset, operationRefId(op_id)));
    }
    Strings children(const String & path) const
    {
        Strings result;
        zk->tryGetChildren(path, result);
        std::sort(result.begin(), result.end());
        return result;
    }
    std::pair<UInt64, int32_t> horizon() const
    {
        Coordination::Stat stat;
        const auto data = zk->get(paths.gcHorizon(), &stat);
        return {CatalogGcHorizonRecord::parse(data).position, stat.version};
    }
    /// Appends `groups` one-part `ADD_PARTS` groups to the log and returns the log tip.
    UInt64 appendGroups(size_t groups)
    {
        UInt64 tip = 0;
        for (size_t i = 0; i < groups; ++i)
        {
            const String seed = "group-" + std::to_string(log_groups++);
            tip = harness.commitGroup(makeHeader(CatalogLogGroupType::AddParts, seed), VectorWithMemoryTracking<CatalogPartRecord>{makePart(seed, "all")}).second;
        }
        return tip;
    }
    size_t log_groups = 0;

    void setHorizon(UInt64 position) const
    {
        zk->set(paths.gcHorizon(), CatalogGcHorizonRecord{position}.serialize());
    }
    OperationRecord record(const String & op_id) const { return OperationRecord::parse(zk->get(paths.op(op_id))); }

    GarbageCollectorRoundStats gcRound() const { return gc->runRound(); }

    /// The owner node disappears: its operations are owned by a dead node.
    void killOwner() const { zk->removeRecursive(owner_registry.nodePath()); }

    MapWithMemoryTracking<UUID, String> blobs;
};

void commitOperation(OpEnv & env, MultiStepOperation & op)
{
    Coordination::Requests ops{op.commitGuard()};
    auto responses = env.zk->multi(ops);
    op.commitApplied(dynamic_cast<const Coordination::SetResponse &>(*responses.at(0)).stat.version);
}

}

TEST(MultiStepOperationRecords, RoundTripAndFailClosed)
{
    OperationRecord record;
    record.kind = OperationKind::Replace;
    record.state = OperationState::Running;
    record.owner = {"n1", 7, "process-1"};
    record.pinned = 42;
    record.target_table = makeUUID("t");
    record.target_partitions = {"2024", "2025"};
    record.backup_id = "";
    record.batch = 3;
    EXPECT_EQ(OperationRecord::parse(record.serialize()), record);
    EXPECT_EQ(parseOperationPin("o", record.serialize()), std::optional<UInt64>(42));

    record.state = OperationState::Committed;
    EXPECT_EQ(parseOperationPin("o", record.serialize()), std::optional<UInt64>(42));

    record.state = OperationState::Abandoned;
    record.reason = "owner dead";
    EXPECT_EQ(OperationRecord::parse(record.serialize()), record);
    EXPECT_EQ(parseOperationPin("o", record.serialize()), std::nullopt);

    /// `restore` and `copy` records do not pin and store no position.
    OperationRecord restore;
    restore.kind = OperationKind::Restore;
    restore.owner = {"n1", 1, "p"};
    restore.backup_id = "backup-1";
    EXPECT_EQ(OperationRecord::parse(restore.serialize()), restore);
    EXPECT_EQ(parseOperationPin("o", restore.serialize()), std::nullopt);

    String data = OperationRecord{}.serialize();
    String wrong_version = data;
    wrong_version[0] = 2;
    EXPECT_EQ(errorCodeOf([&] { OperationRecord::parse(wrong_version); }), ErrorCodes::UNKNOWN_FORMAT_VERSION);
    EXPECT_EQ(errorCodeOf([&] { parseOperationPin("o", wrong_version); }), ErrorCodes::UNKNOWN_FORMAT_VERSION);
    EXPECT_EQ(errorCodeOf([&] { OperationRecord::parse(data + "x"); }), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(errorCodeOf([&] { OperationRecord::parse(data.substr(0, data.size() - 1)); }), ErrorCodes::CORRUPTED_DATA);
    String wrong_kind = data;
    wrong_kind[1] = 'Z';
    EXPECT_EQ(errorCodeOf([&] { OperationRecord::parse(wrong_kind); }), ErrorCodes::CORRUPTED_DATA);
    String wrong_state = data;
    wrong_state[2] = 'Z';
    EXPECT_EQ(errorCodeOf([&] { OperationRecord::parse(wrong_state); }), ErrorCodes::CORRUPTED_DATA);

    BlobsetListRecord list;
    list.blobsets = {makeUUID("b1"), makeUUID("b2")};
    EXPECT_EQ(BlobsetListRecord::parse(list.serialize()).blobsets, list.blobsets);
    /// A count larger than the bytes that follow is rejected before allocating.
    String huge;
    huge.push_back(1);
    huge += "\xff\xff\xff\xff\x0f";
    EXPECT_EQ(errorCodeOf([&] { BlobsetListRecord::parse(huge); }), ErrorCodes::CORRUPTED_DATA);

    EXPECT_EQ(operationRefId("abc"), "op-abc");
    EXPECT_EQ(operationReleaseId("abc", 3), "abc-3");
}

/// The life of an operation: pin through the horizon protocol, batched references with each blobset once, the final
/// commit's guard, release through `R/gc/released/*`, finish; then GC processes the release records.
TEST(MultiStepOperation, PinReferenceCommitReleaseFinish)
{
    OpEnv env;
    /// GC never sets a horizon above the log it applied: the log reaches position 6 first.
    ASSERT_EQ(env.appendGroups(3), 6u);
    env.setHorizon(5);
    const auto [h_before, h_version_before] = env.horizon();
    Coordination::Stat snapshot_before;
    env.zk->get(env.paths.snapshot(), &snapshot_before);

    /// `P = max(A, H)`.
    auto op = env.pin(/*applied=*/ 3);
    EXPECT_EQ(op->pinnedPosition(), 5u);
    EXPECT_EQ(op->version(), 0);
    EXPECT_EQ(env.record(op->id()).state, OperationState::Running);
    EXPECT_TRUE(env.exists(env.paths.opBatches(op->id())));
    /// Same-value `set`s of `gc_horizon` and `snapshot`.
    EXPECT_EQ(env.horizon(), std::make_pair(h_before, h_version_before + 1));
    Coordination::Stat snapshot_after;
    env.zk->get(env.paths.snapshot(), &snapshot_after);
    EXPECT_EQ(snapshot_after.version, snapshot_before.version + 1);

    /// The serving gate of the operation.
    EXPECT_EQ(errorCodeOf([&] { op->checkSourcePosition(4); }), ErrorCodes::LOGICAL_ERROR);
    op->checkSourcePosition(5);

    auto op_high = env.pin(/*applied=*/ 7);
    EXPECT_EQ(op_high->pinnedPosition(), 7u);
    op_high->abandon("test");

    VectorWithMemoryTracking<UUID> blobsets;
    for (size_t i = 0; i < 5; ++i)
        blobsets.push_back(env.committedBlobset(/*part_ref=*/ true));

    /// Duplicates are referenced once; batches of at most 2.
    VectorWithMemoryTracking<UUID> with_duplicates = blobsets;
    with_duplicates.push_back(blobsets[0]);
    with_duplicates.push_back(blobsets[3]);
    EXPECT_EQ(op->reference(with_duplicates), 5u);
    EXPECT_EQ(env.children(env.paths.opBatches(op->id())), (Strings{"0", "1", "2"}));
    for (const auto & blobset : blobsets)
        EXPECT_TRUE(env.opRef(blobset, op->id()));
    EXPECT_EQ(BlobsetListRecord::parse(env.zk->get(env.paths.opBatch(op->id(), 2))).blobsets, VectorWithMemoryTracking<UUID>{blobsets[4]});

    /// A later call references only the new blobsets, in the next batch.
    const UUID extra = env.committedBlobset(/*part_ref=*/ false);
    EXPECT_EQ(op->reference({blobsets[1], extra}), 1u);
    EXPECT_EQ(env.children(env.paths.opBatches(op->id())), (Strings{"0", "1", "2", "3"}));
    /// The reference does not change the operation version.
    EXPECT_EQ(op->version(), 0);

    /// The final commit's guard (`P5.4` puts it first into `M-OP-COMMIT-*`).
    commitOperation(env, *op);
    EXPECT_EQ(op->state(), OperationState::Committed);
    EXPECT_EQ(op->version(), 1);
    EXPECT_EQ(env.record(op->id()).state, OperationState::Committed);
    /// A committed operation still pins.
    EXPECT_EQ(parseOperationPin(op->id(), env.zk->get(env.paths.op(op->id()))), std::optional<UInt64>(5));

    ASSERT_TRUE(op->releaseAndFinish());
    EXPECT_TRUE(op->finished());
    EXPECT_FALSE(env.exists(env.paths.op(op->id())));
    for (const auto & blobset : blobsets)
        EXPECT_FALSE(env.opRef(blobset, op->id()));
    EXPECT_FALSE(env.opRef(extra, op->id()));
    Strings releases = env.children(CatalogPaths::gcReleasedDirPath(env.root));
    EXPECT_EQ(releases, (Strings{operationReleaseId(op->id(), 0), operationReleaseId(op->id(), 1), operationReleaseId(op->id(), 2),
        operationReleaseId(op->id(), 3)}));

    /// `M-GC-RELEASED`: the blobsets still referenced by parts stay; the one only the operation referenced is deleted with
    /// its objects; the release records go.
    const auto stats = env.gcRound();
    EXPECT_TRUE(stats.leader);
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_GE(stats.released_records_processed, 4u);
    EXPECT_TRUE(env.children(CatalogPaths::gcReleasedDirPath(env.root)).empty());
    for (const auto & blobset : blobsets)
    {
        EXPECT_EQ(Blobset::parseState(env.zk->get(CatalogPaths::blobsetPath(env.root, blobset))), BlobsetState::Committed);
        EXPECT_TRUE(env.blobExists(blobset));
    }
    EXPECT_FALSE(env.exists(CatalogPaths::blobsetPath(env.root, extra)));
    EXPECT_FALSE(env.blobExists(extra));
}

/// The pin holds `gc_horizon` back (`M-HORIZON-ADVANCE` evaluates it through `parseOperationPin`), and a pin is
/// serialized with a horizon advance that listed the operations before it (I-H1).
TEST(MultiStepOperation, PinHoldsTheHorizonAndSerializesWithAdvance)
{
    OpEnv env;
    auto session = env.getter()();
    const auto gc_applied = [](UInt64) -> UInt64 { return 10; };

    auto op = env.pin(/*applied=*/ 0);
    EXPECT_EQ(op->pinnedPosition(), 0u);
    /// Without the parser GC fails closed.
    EXPECT_EQ(errorCodeOf([&] { advanceGcHorizon(*session, env.paths, gc_applied); }), ErrorCodes::NOT_IMPLEMENTED);
    auto result = advanceGcHorizon(*session, env.paths, gc_applied, {}, parseOperationPin);
    EXPECT_EQ(result.status, HorizonAdvanceResult::Status::Unchanged);
    EXPECT_EQ(env.horizon().first, 0u);

    /// An abandoned operation no longer pins.
    ASSERT_TRUE(op->abandon("test"));
    result = advanceGcHorizon(*session, env.paths, gc_applied, {}, parseOperationPin);
    EXPECT_EQ(result.status, HorizonAdvanceResult::Status::Advanced);
    EXPECT_EQ(env.horizon().first, 10u);

    /// GC reads `H = 10` and lists the operations; then an operation pins at `P = max(12, 10)`. GC's `set` must fail on
    /// the version of `gc_horizon` that the pin moved, and the next computation includes the pin.
    FailPointGuard guard("scmt_gc_after_listing_readers");
    auto gc_round = std::async(std::launch::async, [&]
    {
        return advanceGcHorizon(*session, env.paths, [](UInt64) -> UInt64 { return 20; }, {}, parseOperationPin);
    });
    FailPointInjection::waitForPause("scmt_gc_after_listing_readers");
    auto late = env.pin(/*applied=*/ 12);
    EXPECT_EQ(late->pinnedPosition(), 12u);
    FailPointInjection::notifyFailPoint("scmt_gc_after_listing_readers");
    EXPECT_EQ(gc_round.get().status, HorizonAdvanceResult::Status::Conflict);
    EXPECT_EQ(env.horizon().first, 10u);

    result = advanceGcHorizon(*session, env.paths, [](UInt64) -> UInt64 { return 20; }, {}, parseOperationPin);
    EXPECT_EQ(result.status, HorizonAdvanceResult::Status::Advanced);
    EXPECT_EQ(env.horizon().first, 12u);
    late->abandon("test");
}

/// `M-OP-PIN` fails closed on a purged table and refuses an applied state below `truncated_below`.
TEST(MultiStepOperation, PinRefusals)
{
    OpEnv env;
    CatalogSnapshotPointer pointer = CatalogSnapshotPointer::parse(env.zk->get(env.paths.snapshot()));
    pointer.truncated_below = 5;
    env.zk->set(env.paths.snapshot(), pointer.serialize());
    EXPECT_EQ(errorCodeOf([&] { env.pin(/*applied=*/ 3); }), ErrorCodes::SCMT_TABLE_NOT_SERVED);
    auto op = env.pin(/*applied=*/ 4);
    op->abandon("test");

    /// The purge removed `T/log` first (protocol section 11.4, step 2): no operation can pin the table any more.
    env.zk->removeRecursive(env.paths.log());
    EXPECT_EQ(errorCodeOf([&] { env.pin(/*applied=*/ 4); }), ErrorCodes::TABLE_IS_DROPPED);
}

/// Unknown outcomes of every write of the owner (protocol section 3.7), injected through the `_before` (not applied) and
/// `_after` (applied, response lost) failpoints of `CatalogKeeper`. `M-OP-REF` is re-issued with `CREATE_IF_NOT_EXISTS`.
TEST(MultiStepOperation, UnknownOutcomesAreResolved)
{
    OpEnv env;
    VectorWithMemoryTracking<UUID> blobsets;
    for (size_t i = 0; i < 4; ++i)
        blobsets.push_back(env.committedBlobset(/*part_ref=*/ true));

    for (const char * failpoint : {"scmt_m_op_pin_before", "scmt_m_op_pin_after"})
    {
        FailPointGuard guard(failpoint);
        auto op = env.pin(/*applied=*/ 0);
        EXPECT_EQ(op->version(), 0) << failpoint;
        EXPECT_EQ(env.record(op->id()).state, OperationState::Running) << failpoint;
        EXPECT_EQ(env.children(env.paths.ops()).size(), 1u) << failpoint;
        op->abandon("test");
        env.gcRound();
        EXPECT_TRUE(env.children(env.paths.ops()).empty()) << failpoint;
    }

    auto op = env.pin(/*applied=*/ 0);
    {
        FailPointGuard guard("scmt_m_op_ref_after");
        EXPECT_EQ(op->reference({blobsets[0], blobsets[1]}), 2u);
    }
    {
        FailPointGuard guard("scmt_m_op_ref_before");
        EXPECT_EQ(op->reference({blobsets[2], blobsets[3]}), 2u);
    }
    EXPECT_EQ(env.children(env.paths.opBatches(op->id())), (Strings{"0", "1"}));
    for (const auto & blobset : blobsets)
        EXPECT_TRUE(env.opRef(blobset, op->id()));

    {
        FailPointGuard guard("scmt_m_op_done_after");
        op->markDone();
    }
    EXPECT_EQ(op->state(), OperationState::Committed);
    EXPECT_EQ(op->version(), 1);
    {
        FailPointGuard release_guard("scmt_m_op_release_after");
        FailPointGuard finish_guard("scmt_m_op_finish_after");
        EXPECT_TRUE(op->releaseAndFinish());
    }
    EXPECT_FALSE(env.exists(env.paths.op(op->id())));
    for (const auto & blobset : blobsets)
        EXPECT_FALSE(env.opRef(blobset, op->id()));
    EXPECT_EQ(env.children(CatalogPaths::gcReleasedDirPath(env.root)).size(), 2u);

    /// `M-OP-ABANDON-OWN` with a lost response.
    auto second = env.pin(/*applied=*/ 0);
    {
        FailPointGuard guard("scmt_m_op_abandon_own_after");
        EXPECT_TRUE(second->abandon("cancelled"));
    }
    EXPECT_EQ(env.record(second->id()).state, OperationState::Abandoned);
    EXPECT_EQ(env.record(second->id()).reason, "cancelled");

    /// The final commit's guard with a lost response: resolution adopts it.
    auto third = env.pin(/*applied=*/ 0);
    EXPECT_FALSE(third->resolveCommitGuard());
    Coordination::Requests guard_ops{third->commitGuard()};
    env.zk->multi(guard_ops);
    EXPECT_TRUE(third->resolveCommitGuard());
    EXPECT_EQ(third->state(), OperationState::Committed);
    EXPECT_TRUE(third->releaseAndFinish());
}

/// A zombie owner (I-OP): once GC abandoned the operation, every later `multi` of the owner fails on the operation
/// version, including its final commit; GC removes the operation's references, hands the blobsets over through
/// `R/gc/released/*`, and deletes only what nothing else references. A live owner's operation is left alone.
TEST(MultiStepOperation, GcAbandonsOperationsOfDeadOwnersAndZombiesFail)
{
    OpEnv env;
    const UUID shared = env.committedBlobset(/*part_ref=*/ true);
    const UUID only_op = env.committedBlobset(/*part_ref=*/ false);

    auto live = env.pin(/*applied=*/ 0);
    live->reference({shared});

    const NodeOwner dead_owner{"dead-node", 1, "dead-process"};
    auto zombie = env.pin(/*applied=*/ 0, dead_owner);
    zombie->reference({shared, only_op});
    ASSERT_TRUE(env.opRef(only_op, zombie->id()));

    auto stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.operations_abandoned, 1u);
    EXPECT_EQ(stats.operations_removed, 1u);
    EXPECT_EQ(stats.operation_refs_released, 2u);
    EXPECT_FALSE(env.exists(env.paths.op(zombie->id())));
    EXPECT_FALSE(env.opRef(shared, zombie->id()));
    EXPECT_FALSE(env.opRef(only_op, zombie->id()));
    /// `M-GC-RELEASED` in the same round: the blobset only the operation referenced is gone, the shared one stays.
    EXPECT_FALSE(env.exists(CatalogPaths::blobsetPath(env.root, only_op)));
    EXPECT_FALSE(env.blobExists(only_op));
    EXPECT_TRUE(env.blobExists(shared));
    EXPECT_TRUE(env.children(CatalogPaths::gcReleasedDirPath(env.root)).empty());

    /// The live owner's operation still pins and keeps its reference.
    EXPECT_EQ(env.record(live->id()).state, OperationState::Running);
    EXPECT_TRUE(env.opRef(shared, live->id()));

    /// The zombie continues: every write fails with `SCMT_OPERATION_ABANDONED`, and nothing is created.
    const UUID later = env.committedBlobset(/*part_ref=*/ true);
    EXPECT_EQ(errorCodeOf([&] { zombie->reference({later}); }), ErrorCodes::SCMT_OPERATION_ABANDONED);
    EXPECT_FALSE(env.opRef(later, zombie->id()));
    EXPECT_FALSE(env.exists(env.paths.op(zombie->id())));

    /// A zombie whose record GC set `abandoned` but did not remove yet: the final commit's guard fails on the version.
    auto paused = env.pin(/*applied=*/ 0, dead_owner);
    auto record = env.record(paused->id());
    record.state = OperationState::Abandoned;
    record.reason = "owner dead";
    env.zk->set(env.paths.op(paused->id()), record.serialize(), 0);
    Coordination::Requests commit{paused->commitGuard()};
    Coordination::Responses responses;
    EXPECT_EQ(env.zk->tryMulti(commit, responses), Coordination::Error::ZBADVERSION);
    EXPECT_EQ(errorCodeOf([&] { paused->resolveCommitGuard(); }), ErrorCodes::SCMT_OPERATION_ABANDONED);

    /// The same for `M-OP-REF` of a zombie whose record is `abandoned` but not removed yet: it fails on the operation
    /// version and creates neither a batch record nor a reference.
    auto referencing = env.pin(/*applied=*/ 0, dead_owner);
    record = env.record(referencing->id());
    record.state = OperationState::Abandoned;
    record.reason = "owner dead";
    env.zk->set(env.paths.op(referencing->id()), record.serialize(), 0);
    EXPECT_EQ(errorCodeOf([&] { referencing->reference({later}); }), ErrorCodes::SCMT_OPERATION_ABANDONED);
    EXPECT_FALSE(env.opRef(later, referencing->id()));
    EXPECT_TRUE(env.children(env.paths.opBatches(referencing->id())).empty());

    live->abandon("test");
    env.gcRound();
    EXPECT_TRUE(env.children(env.paths.ops()).empty());
}

/// Fault-injection plan section 3.4: a kill at every pause point of an operation leaves an operation that GC abandons
/// and cleans; the paused owner then continues as a zombie and fails (or finds that GC took over), and nothing that a
/// part still references is deleted.
TEST(MultiStepOperation, KillAtEveryPausePointIsCleanedUpByGc)
{
    for (const String failpoint : {"scmt_op_after_pin", "scmt_op_after_ref_batch_k", "scmt_op_between_release_steps"})
    {
        OpEnv env;
        VectorWithMemoryTracking<UUID> blobsets;
        for (size_t i = 0; i < 4; ++i)
            blobsets.push_back(env.committedBlobset(/*part_ref=*/ i % 2 == 0));

        FailPointGuard guard(failpoint);
        String op_id;
        std::promise<String> id_promise;
        auto owner = std::async(std::launch::async, [&]() -> int
        {
            /// The owner is the node `owner-node`, which the test removes while the owner is paused.
            auto op = env.pin(/*applied=*/ 0);
            id_promise.set_value(op->id());
            return errorCodeOf([&]
            {
                op->reference(blobsets);
                op->markDone();
                if (!op->releaseAndFinish())
                    throw Exception(ErrorCodes::SCMT_OPERATION_ABANDONED, "GC took over");
            });
        });

        FailPointInjection::waitForPause(failpoint);
        env.killOwner();
        const auto stats = env.gcRound();
        EXPECT_EQ(stats.errors, 0u) << failpoint;
        EXPECT_TRUE(env.children(env.paths.ops()).empty()) << failpoint;
        FailPointInjection::notifyFailPoint(failpoint);
        EXPECT_EQ(owner.get(), ErrorCodes::SCMT_OPERATION_ABANDONED) << failpoint;
        op_id = id_promise.get_future().get();

        /// A later round handles what the zombie may have released after the first round.
        env.gcRound();
        EXPECT_TRUE(env.children(env.paths.ops()).empty()) << failpoint;
        EXPECT_TRUE(env.children(CatalogPaths::gcReleasedDirPath(env.root)).empty()) << failpoint;
        for (size_t i = 0; i < blobsets.size(); ++i)
        {
            EXPECT_FALSE(env.opRef(blobsets[i], op_id)) << failpoint;
            /// Blobsets referenced by a part survive; the others were committed with no reference and are deleted once
            /// their release reaches GC, or stay `committed` if the operation never referenced them.
            if (i % 2 == 0)
                EXPECT_TRUE(env.blobExists(blobsets[i])) << failpoint;
        }
    }
}

/// `M-OP-ABANDON-OWN`, by the owner or by the destructor of an operation that was not finished; GC cleans it up whether
/// or not the owner is alive.
TEST(MultiStepOperation, OwnAbandonmentAndDestructor)
{
    OpEnv env;
    const UUID blobset = env.committedBlobset(/*part_ref=*/ true);
    String op_id;
    {
        auto op = env.pin(/*applied=*/ 0);
        op->reference({blobset});
        op_id = op->id();
    }
    const auto record = env.record(op_id);
    EXPECT_EQ(record.state, OperationState::Abandoned);
    EXPECT_EQ(record.reason, "the owner ended the operation without finishing it");
    /// An abandoned record no longer pins.
    EXPECT_EQ(parseOperationPin(op_id, env.zk->get(env.paths.op(op_id))), std::nullopt);

    const auto stats = env.gcRound();
    EXPECT_EQ(stats.operations_abandoned, 0u);
    EXPECT_EQ(stats.operations_removed, 1u);
    EXPECT_FALSE(env.exists(env.paths.op(op_id)));
    EXPECT_FALSE(env.opRef(blobset, op_id));
    EXPECT_TRUE(env.blobExists(blobset));
}

/// R3 for operations, fail closed: a `ZNONODE` on a reference while the operation version held is a protocol violation
/// (the pin should have kept the blobset referenced), never a silent skip.
TEST(MultiStepOperation, MissingReferenceContainerIsAViolation)
{
    OpEnv env;
    const UUID blobset = env.committedBlobset(/*part_ref=*/ false);
    auto op = env.pin(/*applied=*/ 0);
    /// What a broken GC would do: delete a blobset that the pin protects.
    env.zk->remove(CatalogPaths::blobsetRefsPath(env.root, blobset));
    EXPECT_EQ(errorCodeOf([&] { op->reference({blobset}); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_TRUE(env.children(env.paths.opBatches(op->id())).empty());
}

/// `M-TABLE-PURGE` step 3 (protocol section 11.4): the purge abandons every operation, even of a live owner, releases its
/// references, and then removes the table; the owner's next write fails.
TEST(MultiStepOperation, PurgeAbandonsOperations)
{
    OpEnv env;
    const UUID blobset = env.committedBlobset(/*part_ref=*/ false);
    auto op = env.pin(/*applied=*/ 0);
    op->reference({blobset});

    CatalogDroppedRecord dropped;
    dropped.state = CatalogTableDropState::Purging;
    dropped.entry = "query-0000000001";
    env.zk->create(env.paths.dropped(), dropped.serialize(), zkutil::CreateMode::Persistent);

    const auto stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.tables_purged, 1u);
    EXPECT_EQ(stats.operations_abandoned, 1u);
    EXPECT_FALSE(env.exists(env.paths.root));
    EXPECT_FALSE(env.opRef(blobset, op->id()));
    EXPECT_FALSE(env.exists(CatalogPaths::blobsetPath(env.root, blobset)));
    EXPECT_FALSE(env.blobExists(blobset));

    EXPECT_EQ(errorCodeOf([&] { op->reference({env.committedBlobset(/*part_ref=*/ true)}); }), ErrorCodes::SCMT_OPERATION_ABANDONED);
    EXPECT_EQ(errorCodeOf([&] { env.pin(/*applied=*/ 0); }), ErrorCodes::TABLE_IS_DROPPED);
}
