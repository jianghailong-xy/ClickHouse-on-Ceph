#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogBackup.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/GarbageCollector.h>
#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>
#include <Storages/MergeTree/SharedCatalog/MultiStepOperation.h>
#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>
#include <Storages/MergeTree/SharedCatalog/OwnerSelfCleanup.h>
#include <Storages/MergeTree/SharedCatalog/OwnRecordTracker.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>
#include <Storages/MergeTree/tests/scmt_test_keeper.h>
#include <Storages/MergeTree/tests/scmt_test_operations.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <base/scope_guard.h>

#include <gtest/gtest.h>

#include <future>

/// Tests of work item `P1.20`: the multi-step operation framework (design section 5.7; protocol sections 9.1–9.3, 9.5,
/// 9.6, 8.7 `M-GC-RELEASED`, 11.4 step 3) and the fault-injection plan section 3.4. The framework has no SQL user before
/// `P5.4` (`ATTACH` / `REPLACE PARTITION FROM`), so the owner's side is tested here against `Coordination::TestKeeper`,
/// with the GC leader of `P1.15` running real rounds; the GC side is also covered from SQL by the stateless test
/// `06001_scmt_gc_multi_step_operations`.

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int BACKUP_NOT_FOUND;
    extern const int BAD_ARGUMENTS;
    extern const int CONCURRENT_ACCESS_NOT_SUPPORTED;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SCMT_OPERATION_ABANDONED;
    extern const int SCMT_TABLE_NOT_SERVED;
    extern const int TABLE_IS_DROPPED;
    extern const int UNKNOWN_FORMAT_VERSION;
}

using namespace scmt_test;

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

    record.state = OperationState::Running;
    record.reason.clear();
    record.kind = OperationKind::Move;
    record.target_partitions.clear();
    EXPECT_EQ(OperationRecord::parse(record.serialize()), record);
    EXPECT_EQ(parseOperationPin("o", record.serialize()), std::optional<UInt64>(42));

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
#ifndef DEBUG_OR_SANITIZER_BUILD
    /// `LOGICAL_ERROR` aborts in debug and sanitizer builds; check the exception only in Release.
    EXPECT_EQ(errorCodeOf([&] { op->checkSourcePosition(4); }), ErrorCodes::LOGICAL_ERROR);
#endif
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

TEST(MultiStepOperation, KeeperRestoreRejectsLaterReferencesAndFinalCommit)
{
    OpEnv env;
    auto op = env.pin(/*applied=*/ 0);
    const auto backup = env.harness.backend->makeBackup();

    const UInt64 source_position = env.appendGroups(1);
    const UUID first = env.committedBlobset(/*part_ref=*/ true);
    const UUID later = env.committedBlobset(/*part_ref=*/ true);
    Coordination::Stat source_stat;
    env.zk->get(env.paths.logEntry(source_position), &source_stat);
    const CatalogLogEntryIdentity source{
        .position = source_position, .czxid = source_stat.czxid, .ctime = source_stat.ctime};
    ASSERT_EQ(op->reference({first}, source), 1u);
    ASSERT_TRUE(env.opRef(first, op->id()));

    /// The backup has the operation record at the same version, but neither the selected log entry nor its references.
    env.harness.backend->restoreBackup(backup);
    ASSERT_EQ(env.record(op->id()).state, OperationState::Running);
    ASSERT_EQ(op->version(), 0);
    EXPECT_EQ(errorCodeOf([&] { op->reference({later}); }), ErrorCodes::ABORTED);
    EXPECT_TRUE(env.children(env.paths.opBatches(op->id())).empty());
    EXPECT_FALSE(env.opRef(later, op->id()));

    /// The final commit has the same source guard after its operation guard. Its failure rolls the guard back too.
    Coordination::Requests commit{op->commitGuard()};
    auto source_guard = op->sourceLogGuard();
    ASSERT_TRUE(source_guard);
    commit.emplace_back(std::move(*source_guard));
    Coordination::Responses responses;
    EXPECT_EQ(env.zk->tryMulti(commit, responses), Coordination::Error::ZNONODE);
    ASSERT_EQ(responses.size(), 2u);
    EXPECT_EQ(responses[1]->error, Coordination::Error::ZNONODE);
    EXPECT_EQ(env.record(op->id()).state, OperationState::Running);
    EXPECT_EQ(op->state(), OperationState::Running);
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
#ifndef DEBUG_OR_SANITIZER_BUILD
    /// `LOGICAL_ERROR` aborts in debug and sanitizer builds; check the exception only in Release.
    EXPECT_EQ(errorCodeOf([&] { op->reference({blobset}); }), ErrorCodes::LOGICAL_ERROR);
#endif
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

/// The node shuts down in the middle of a round: the round ends before its next write, and the next leader finishes it.
TEST(CatalogGarbageCollector, StopEndsTheRoundAndTheNextLeaderResumes)
{
    OpEnv env;
    const UUID first = env.committedBlobset(/*part_ref=*/ false);
    const UUID second = env.committedBlobset(/*part_ref=*/ false);
    auto op = env.pin(/*applied=*/ 0);
    op->reference({first, second});

    CatalogDroppedRecord dropped;
    dropped.state = CatalogTableDropState::Purging;
    dropped.entry = "query-0000000001";
    env.zk->create(env.paths.dropped(), dropped.serialize(), zkutil::CreateMode::Persistent);

    /// The stop is requested when the round is about to delete the objects of the first blobset.
    std::unique_ptr<GarbageCollector> stopped;
    stopped = std::make_unique<GarbageCollector>(env.root, env.gc_registry.owner(), env.getter(),
        [&](const String &, const String &)
        {
            stopped->requestStop();
            return BlobsetStorage{env.object_storage, env.meta_store};
        },
        [&](const String &) { return BlobsetStorage{env.object_storage, env.meta_store}; },
        env.gc->getSettings(), getLogger("GarbageCollectorTest"), testDeduplicationWindow);
    EXPECT_EQ(errorCodeOf([&] { stopped->runRound(); }), ErrorCodes::ABORTED);
    EXPECT_TRUE(env.blobExists(first));
    EXPECT_TRUE(env.blobExists(second));
    EXPECT_TRUE(env.exists(CatalogPaths::blobsetPath(env.root, first)));
    EXPECT_TRUE(env.exists(CatalogPaths::blobsetPath(env.root, second)));
    stopped->resign();

    const auto stats = env.gcRound();
    EXPECT_TRUE(stats.leader);
    EXPECT_EQ(stats.errors, 0u);
    /// The stopped round purged the table already; the release record still names both blobsets.
    EXPECT_EQ(stats.released_records_processed, 1u);
    EXPECT_EQ(stats.blobsets_deleted, 2u);
    for (const auto & blobset : {first, second})
    {
        EXPECT_FALSE(env.blobExists(blobset));
        EXPECT_FALSE(env.exists(CatalogPaths::blobsetPath(env.root, blobset)));
    }
    EXPECT_FALSE(env.exists(env.paths.root));
}

/// The record tracker of the owner's self-cleanup (protocol section 8.3): a record is tracked while a copy of its
/// handle exists, and each blobset or operation is tracked at most once.
TEST(OwnerSelfCleanup, Tracker)
{
    auto tracker = OwnRecordTracker::create();
    const UUID blobset = makeUUID("tracked-blobset");
    {
        auto handle = tracker->trackAttempt(blobset);
        auto copy = handle;
        EXPECT_TRUE(tracker->isAttemptTracked(blobset));
#ifndef DEBUG_OR_SANITIZER_BUILD
        /// `LOGICAL_ERROR` aborts in debug and sanitizer builds; check the exception only in Release.
        EXPECT_EQ(errorCodeOf([&] { tracker->trackAttempt(blobset); }), ErrorCodes::LOGICAL_ERROR);
#endif
        handle.reset();
        EXPECT_TRUE(tracker->isAttemptTracked(blobset));
    }
    EXPECT_FALSE(tracker->isAttemptTracked(blobset));

    {
        auto handle = tracker->trackOperation("/t1", "op-1");
        EXPECT_TRUE(tracker->isOperationTracked("/t1", "op-1"));
        EXPECT_FALSE(tracker->isOperationTracked("/t2", "op-1"));
    }
    EXPECT_FALSE(tracker->isOperationTracked("/t1", "op-1"));
    /// The table is remembered after its operation ended: a lost write of it may still apply.
    EXPECT_EQ(tracker->operationTables(), VectorWithMemoryTracking<String>{"/t1"});

    size_t calls = 0;
    tracker->setUnknownOutcomeCallback([&] { ++calls; });
    tracker->notifyUnknownOutcome();
    tracker->setUnknownOutcomeCallback({});
    tracker->notifyUnknownOutcome();
    EXPECT_EQ(calls, 1u);
}

/// A pass abandons exactly the untracked `writing` attempts and the untracked operations of its own process: those
/// whose creating write was lost (`M-INTENT`, `M-OP-PIN` applied with the response lost, which also asks for a pass) and
/// those whose handle was dropped. Tracked ones, including an attempt whose handle is not returned yet, are kept. The
/// abandoned records are then GC's, as for an abandonment by their owner.
TEST(OwnerSelfCleanup, AbandonsUntrackedRecordsOfItsProcess)
{
    OpEnv env;
    auto & registry = env.owner_registry;
    size_t notified = 0;
    registry.ownRecords()->setUnknownOutcomeCallback([&] { ++notified; });
    SCOPE_EXIT(registry.ownRecords()->setUnknownOutcomeCallback({}));
    auto cleanup = env.selfCleanup(registry);

    auto session = env.getter()();
    auto tracked = Blobset::create(*session, env.root, registry, env.harness.table_uuid, "insert", "test_disk", "");
    const UUID dropped = Blobset::create(*session, env.root, registry, env.harness.table_uuid, "insert", "test_disk", "").id();
    EXPECT_EQ(notified, 0u);
    const UUID lost = env.lostIntent(registry);
    EXPECT_EQ(notified, 1u);

    auto tracked_op = env.pin(/*applied=*/ 0);
    const String lost_op = env.lostPin(registry);
    EXPECT_EQ(notified, 2u);
    EXPECT_EQ(env.record(lost_op).state, OperationState::Running);

    /// The pass runs while another attempt is being created: `M-INTENT` applied, the handle is not returned yet.
    FailPointInjection::enableFailPoint("scmt_intent_after_multi");
    auto creating = std::async(std::launch::async, [&]
    {
        auto own_session = env.getter()();
        return Blobset::create(*own_session, env.root, registry, env.harness.table_uuid, "insert", "test_disk", "");
    });
    FailPointInjection::waitForPause("scmt_intent_after_multi");
    const auto stats = cleanup.run();
    FailPointInjection::notifyFailPoint("scmt_intent_after_multi");
    auto created = creating.get();

    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.attempts_listed, 4u);
    EXPECT_EQ(stats.attempts_tracked, 2u);
    EXPECT_EQ(stats.attempts_abandoned, 2u);
    EXPECT_EQ(stats.operations_listed, 2u);
    EXPECT_EQ(stats.operations_tracked, 1u);
    EXPECT_EQ(stats.operations_abandoned, 1u);

    EXPECT_EQ(env.blobsetState(tracked.id()), std::make_pair('W', String()));
    EXPECT_EQ(env.blobsetState(created.id()), std::make_pair('W', String()));
    EXPECT_EQ(env.blobsetState(dropped), std::make_pair('A', String("self-cleanup: untracked by its owner")));
    EXPECT_EQ(env.blobsetState(lost), std::make_pair('A', String("self-cleanup: untracked by its owner")));
    /// R1: an abandoned blobset has no reference container.
    EXPECT_FALSE(env.exists(CatalogPaths::blobsetRefsPath(env.root, lost)));
    EXPECT_EQ(env.record(tracked_op->id()).state, OperationState::Running);
    EXPECT_EQ(env.record(lost_op).state, OperationState::Abandoned);
    EXPECT_EQ(env.record(lost_op).reason, "self-cleanup: untracked by its owner");

    /// The tracked operation's writes still succeed.
    tracked_op->reference({env.committedBlobset(/*part_ref=*/ true)});

    /// A second pass finds nothing new; GC deletes the abandoned records although their owner is alive.
    const auto again = cleanup.run();
    EXPECT_EQ(again.attempts_abandoned + again.operations_abandoned + again.errors, 0u);
    const auto gc_stats = env.gcRound();
    EXPECT_EQ(gc_stats.attempts_abandoned, 0u);
    EXPECT_EQ(env.blobsetState(lost).first, '-');
    EXPECT_EQ(env.blobsetState(dropped).first, '-');
    EXPECT_FALSE(env.exists(env.paths.op(lost_op)));
    EXPECT_EQ(env.blobsetState(tracked.id()).first, 'W');
    EXPECT_EQ(env.record(tracked_op->id()).state, OperationState::Running);
}

/// A pass never touches the records of another incarnation or another process of the same node: after a restart, the
/// new process leaves the old one's untracked records to GC, and the old (zombie) identity's pass leaves the new one's.
TEST(OwnerSelfCleanup, NeverTouchesAnotherIncarnationOrProcess)
{
    OpEnv env;
    auto & old_registry = env.owner_registry;
    const UUID old_attempt = Blobset::create(*env.getter()(), env.root, old_registry, env.harness.table_uuid, "insert", "test_disk", "").id();
    const String old_op = env.lostPin(old_registry);

    /// The node restarts: same node ID, a new process ID and incarnation.
    NodeRegistry new_registry{env.root, old_registry.nodeId(), "owner-process-2", "host", "query"};
    new_registry.start(env.getter());
    ASSERT_EQ(new_registry.incarnation(), old_registry.incarnation() + 1);
    const UUID new_attempt = Blobset::create(*env.getter()(), env.root, new_registry, env.harness.table_uuid, "insert", "test_disk", "").id();
    const String new_op = env.lostPin(new_registry);

    const auto new_stats = env.selfCleanup(new_registry).run();
    EXPECT_EQ(new_stats.errors, 0u);
    EXPECT_EQ(new_stats.attempts_listed, 2u);
    EXPECT_EQ(new_stats.attempts_abandoned, 1u);
    EXPECT_EQ(new_stats.operations_listed, 2u);
    EXPECT_EQ(new_stats.operations_abandoned, 1u);
    EXPECT_EQ(env.blobsetState(old_attempt).first, 'W');
    EXPECT_EQ(env.record(old_op).state, OperationState::Running);
    EXPECT_EQ(env.blobsetState(new_attempt).first, 'A');
    EXPECT_EQ(env.record(new_op).state, OperationState::Abandoned);

    /// The same with the roles reversed: a third process's untracked records survive the old identity's pass.
    NodeRegistry third_registry{env.root, old_registry.nodeId(), "owner-process-3", "host", "query"};
    third_registry.start(env.getter());
    const UUID third_attempt = Blobset::create(*env.getter()(), env.root, third_registry, env.harness.table_uuid, "insert", "test_disk", "").id();
    const String third_op = env.lostPin(third_registry);
    const auto old_stats = env.selfCleanup(old_registry).run();
    EXPECT_EQ(old_stats.errors, 0u);
    EXPECT_EQ(env.blobsetState(third_attempt).first, 'W');
    EXPECT_EQ(env.record(third_op).state, OperationState::Running);

    /// GC abandons the records of the dead identities (protocol sections 8.8, 9.6): the first two processes are dead now.
    const auto gc_stats = env.gcRound();
    EXPECT_EQ(gc_stats.errors, 0u);
    EXPECT_EQ(env.blobsetState(old_attempt).first, '-');
    EXPECT_FALSE(env.exists(env.paths.op(old_op)));
    EXPECT_EQ(env.blobsetState(third_attempt).first, 'W');
}

TEST(CatalogBackup, RecordsRoundTripAndFailClosed)
{
    CatalogBackupRecord record;
    record.state = CatalogBackupState::Active;
    record.owner = {"node", 7, "process"};
    record.op_id = "op";
    record.table = makeUUID("table");
    record.backup_uuid = makeUUID("query");
    record.backup_id = "my backup";
    record.create_time_sec = 1234567;
    const String data = record.serialize();
    EXPECT_EQ(CatalogBackupRecord::parse(data).serialize(), data);
    EXPECT_EQ(CatalogBackupRecord::parse(data).backup_id, "my backup");
    EXPECT_EQ(errorCodeOf([&] { CatalogBackupRecord::parse(data + "x"); }), ErrorCodes::CORRUPTED_DATA);
    String unknown_state = data;
    unknown_state[1] = '?';
    EXPECT_EQ(errorCodeOf([&] { CatalogBackupRecord::parse(unknown_state); }), ErrorCodes::CORRUPTED_DATA);
    String newer = data;
    newer[0] = static_cast<char>(CATALOG_FORMAT_VERSION + 1);
    EXPECT_EQ(errorCodeOf([&] { CatalogBackupRecord::parse(newer); }), ErrorCodes::UNKNOWN_FORMAT_VERSION);

    InPlaceBackupManifest manifest;
    manifest.id = "id";
    manifest.table = record.table;
    manifest.position = 42;
    manifest.disk_name = "disk";
    manifest.objects_namespace = "bucket";
    manifest.parts = {makePart("a", "all"), makePart("b", "all")};
    const String manifest_data = manifest.serialize();
    const auto parsed = InPlaceBackupManifest::parse(manifest_data);
    EXPECT_EQ(parsed.parts, manifest.parts);
    EXPECT_EQ(parsed.serialize(), manifest_data);
    for (size_t size = 0; size < manifest_data.size(); ++size)
        EXPECT_NE(errorCodeOf([&] { InPlaceBackupManifest::parse(manifest_data.substr(0, size)); }), 0) << size;
}

/// The whole life of an in-place backup (protocol section 9.7), with the response of every write lost once: the references of the
/// operation become those of the backup, GC keeps the blobsets while the backup is active, and deletes them after the deletion.
TEST(CatalogBackup, KeepsItsBlobsetsUntilItIsDeleted)
{
    OpEnv env;
    const UUID with_part = env.committedBlobset(/*part_ref=*/ true);
    VectorWithMemoryTracking<UUID> blobsets{with_part, env.committedBlobset(false), env.committedBlobset(false)};
    const auto backup = env.backupRecord("query-1", "backup one");
    const String id = CatalogBackupRecord::idOf(backup.backup_uuid, backup.table);

    std::unique_ptr<MultiStepOperation> op;
    {
        FailPointGuard guard("scmt_m_op_pin_after");
        op = env.pinBackup(backup);
    }
    const String op_id = op->id();
    EXPECT_EQ(env.backupState(id), CatalogBackupState::Writing);
    EXPECT_EQ(env.record(op_id).backup_id, id);
    EXPECT_EQ(op->reference(blobsets), 3u);
    EXPECT_EQ(errorCodeOf([&] { env.dropBackup("backup one"); }), ErrorCodes::CONCURRENT_ACCESS_NOT_SUPPORTED);

    {
        FailPointGuard before("scmt_m_op_backup_convert_before");
        FailPointGuard after("scmt_m_op_backup_convert_after");
        op->convertToBackup();
    }
    EXPECT_TRUE(env.children(env.paths.opBatches(op_id)).empty());
    EXPECT_EQ(env.children(CatalogPaths::backupBatchesPath(env.root, id)), (Strings{"0", "1"}));
    for (const auto & blobset : blobsets)
    {
        EXPECT_TRUE(env.backupRef(blobset, id));
        EXPECT_FALSE(env.opRef(blobset, op_id));
    }
    EXPECT_EQ(env.backupState(id), CatalogBackupState::Writing);

    {
        FailPointGuard activate("scmt_m_backup_activate_after");
        FailPointGuard finish("scmt_m_op_finish_after");
        op->activateBackup(backup);
    }
    EXPECT_EQ(env.backupState(id), CatalogBackupState::Active);
    EXPECT_FALSE(env.exists(env.paths.op(op_id)));
    op.reset();

    /// The owner is not needed any more.
    env.killOwner();
    auto stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.backups_deleted, 0u);
    for (const auto & blobset : blobsets)
        EXPECT_TRUE(env.blobExists(blobset));

    {
        FailPointGuard mark("scmt_m_backup_delete_after");
        FailPointGuard release("scmt_m_backup_release_after");
        FailPointGuard finish("scmt_m_backup_finish_after");
        EXPECT_EQ(env.dropBackup("backup one"), 1u);
    }
    EXPECT_FALSE(env.exists(CatalogPaths::backupPath(env.root, id)));
    for (const auto & blobset : blobsets)
        EXPECT_FALSE(env.backupRef(blobset, id));
    stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_TRUE(env.blobExists(blobsets[0]));
    EXPECT_FALSE(env.blobExists(blobsets[1]));
    EXPECT_FALSE(env.blobExists(blobsets[2]));
    EXPECT_TRUE(env.children(CatalogPaths::gcReleasedDirPath(env.root)).empty());
    EXPECT_EQ(errorCodeOf([&] { env.dropBackup("backup one"); }), ErrorCodes::BACKUP_NOT_FOUND);
}

/// The owner dies at each step before `M-BACKUP-ACTIVATE`: GC abandons the operation and deletes the backup with whatever
/// references either of them has, and the owner, a zombie now, can neither convert nor activate.
TEST(CatalogBackup, IncompleteBackupOfADeadOwnerIsDeleted)
{
    for (const size_t steps : {0, 1, 2})
    {
        OpEnv env;
        const VectorWithMemoryTracking<UUID> blobsets{env.committedBlobset(true), env.committedBlobset(false), env.committedBlobset(false)};
        const auto backup = env.backupRecord("query-1", "backup one");
        const String id = CatalogBackupRecord::idOf(backup.backup_uuid, backup.table);
        auto op = env.pinBackup(backup);
        if (steps >= 1)
            op->reference(blobsets);
        if (steps >= 2)
            op->convertToBackup();

        env.killOwner();
        auto stats = env.gcRound();
        EXPECT_EQ(stats.errors, 0u) << steps;
        EXPECT_EQ(stats.backups_deleted, 1u) << steps;
        EXPECT_EQ(stats.operations_removed, 1u) << steps;
        EXPECT_FALSE(env.exists(CatalogPaths::backupPath(env.root, id))) << steps;
        for (const auto & blobset : blobsets)
        {
            EXPECT_FALSE(env.backupRef(blobset, id)) << steps;
            EXPECT_FALSE(env.opRef(blobset, op->id())) << steps;
        }
        EXPECT_TRUE(env.blobExists(blobsets[0])) << steps;
        if (steps >= 1)
        {
            EXPECT_FALSE(env.blobExists(blobsets[1])) << steps;
            EXPECT_FALSE(env.blobExists(blobsets[2])) << steps;
        }

        if (steps == 1)
            EXPECT_EQ(errorCodeOf([&] { op->convertToBackup(); }), ErrorCodes::SCMT_OPERATION_ABANDONED);
        if (steps == 2)
            EXPECT_EQ(errorCodeOf([&] { op->activateBackup(backup); }), ErrorCodes::SCMT_OPERATION_ABANDONED);
        EXPECT_FALSE(env.exists(CatalogPaths::backupPath(env.root, id))) << steps;
    }
}

/// `M-OP-FINISH` after `M-BACKUP-ACTIVATE` failed: the operation is abandoned, and GC removes it but not the active backup.
TEST(CatalogBackup, ActiveBackupOutlivesAnAbandonedOperation)
{
    OpEnv env;
    const UUID blobset = env.committedBlobset(false);
    const auto backup = env.backupRecord("query-1", "backup one");
    const String id = CatalogBackupRecord::idOf(backup.backup_uuid, backup.table);
    auto op = env.pinBackup(backup, /*max_retries=*/ 0);
    const String op_id = op->id();
    op->reference({blobset});
    op->convertToBackup();
    {
        FailPointGuard finish("scmt_m_op_finish_before");
        op->activateBackup(backup);
    }
    op.reset();
    EXPECT_EQ(env.record(op_id).state, OperationState::Abandoned);

    const auto stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.operations_removed, 1u);
    EXPECT_EQ(stats.backups_deleted, 0u);
    EXPECT_EQ(env.backupState(id), CatalogBackupState::Active);
    EXPECT_TRUE(env.backupRef(blobset, id));
    EXPECT_TRUE(env.blobExists(blobset));
}

TEST(CatalogBackup, DeletionIsFinishedByGcAndNamesOneBackup)
{
    OpEnv env;
    const auto make_active = [&](const CatalogBackupRecord & backup, const UUID & blobset)
    {
        auto op = env.pinBackup(backup);
        op->reference({blobset});
        op->convertToBackup();
        op->activateBackup(backup);
        return CatalogBackupRecord::idOf(backup.backup_uuid, backup.table);
    };
    const UUID first_blobset = env.committedBlobset(false);
    const UUID second_blobset = env.committedBlobset(false);
    const auto first = env.backupRecord("query-1", "same name");
    const auto second = env.backupRecord("query-2", "same name");
    const String first_id = make_active(first, first_blobset);
    const String second_id = make_active(second, second_blobset);

    /// The ID of a `BACKUP` may be used again: only the UUID names one.
    EXPECT_EQ(errorCodeOf([&] { env.dropBackup("same name"); }), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(env.backupState(first_id), CatalogBackupState::Active);

    /// The process that deletes the first backup dies after `M-BACKUP-DELETE`.
    auto deleting = CatalogBackupRecord::parse(env.zk->get(CatalogPaths::backupPath(env.root, first_id)));
    deleting.state = CatalogBackupState::Deleting;
    env.zk->set(CatalogPaths::backupPath(env.root, first_id), deleting.serialize());
    const auto stats = env.gcRound();
    EXPECT_EQ(stats.errors, 0u);
    EXPECT_EQ(stats.backups_deleted, 1u);
    EXPECT_FALSE(env.exists(CatalogPaths::backupPath(env.root, first_id)));
    EXPECT_FALSE(env.blobExists(first_blobset));
    EXPECT_TRUE(env.blobExists(second_blobset));

    EXPECT_EQ(env.dropBackup(toString(second.backup_uuid)), 1u);
    env.gcRound();
    EXPECT_FALSE(env.blobExists(second_blobset));
    EXPECT_TRUE(env.children(env.root + "/backups").empty());
}
