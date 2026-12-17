#include <Storages/MergeTree/Compaction/MergePredicates/SharedCatalogMergePredicate.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/SharedCatalogPartsCollector.h>
#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogChecker.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/InsertCommit.h>
#include <Storages/MergeTree/SharedCatalog/LeaderElection.h>
#include <Storages/MergeTree/SharedCatalog/MergeAssignment.h>
#include <Storages/MergeTree/SharedCatalog/MergeCommit.h>
#include <Storages/MergeTree/SharedCatalog/MergeScheduler.h>
#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>
#include <Storages/MergeTree/SharedCatalog/OwnerSelfCleanup.h>
#include <Storages/MergeTree/tests/scmt_test_keeper.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <base/scope_guard.h>

#include <gtest/gtest.h>

#include <array>

using namespace DB;
using namespace DB::SharedCatalog;

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int CORRUPTED_DATA;
}

namespace DB::FailPoints
{
    extern const char scmt_m_claim_after[];
    extern const char scmt_m_claim_before[];
}

namespace
{

int errorCodeOf(const std::function<void()> & f)
{
    try
    {
        f();
    }
    catch (const Exception & e)
    {
        return e.code();
    }
    return 0;
}

/// A catalog with one table, a registered node, an applier, and the scheduler leader election of the table.
struct SchedulerEnv
{
    scmt_test::SharedKeeperHarness harness;
    const String & root = harness.catalog_root;
    const CatalogTablePaths & paths = harness.table_paths;
    std::optional<NodeRegistry> registry;
    std::unique_ptr<CatalogLogTailer> tailer;
    std::unique_ptr<CatalogLeaderElection> election;
    MergeScheduler scheduler{harness.catalog_root, harness.table_paths, getLogger("MergeSchedulerTest")};
    LoggerPtr log = getLogger("MergeSchedulerTest");

    SchedulerEnv()
    {
        auto raw_getter = getter();
        CatalogNode::bootstrap(raw_getter, root);
        registry.emplace(root, "sched-node-1", "proc-1", "host", "query");
        registry->start(raw_getter);

        const String table_metadata = "CREATE TABLE t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k";
        harness.bootstrapTable(table_metadata);
        WriteBufferFromOwnString metadata_record;
        writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), metadata_record);
        writeStringBinary(table_metadata, metadata_record);
        harness.writer_zk->remove(paths.metadata(), 0);
        harness.writer_zk->create(paths.metadata(), metadata_record.str(), zkutil::CreateMode::Persistent);
        harness.writer_zk->createIfNotExists(paths.root + "/merges", "");
        harness.writer_zk->createIfNotExists(paths.mergeQueue(), "");
        harness.writer_zk->createIfNotExists(paths.root + "/leaders", "");
        harness.writer_zk->createIfNotExists(paths.root + "/leaders/scheduler", "");

        tailer = std::make_unique<CatalogLogTailer>(paths, [this]() { return harness.newSession().first; });
        if (tailer->syncAndApplyToTip() != CatalogTailerStatus::Running)
            throw Exception(ErrorCodes::ABORTED, "Tailer did not start cleanly");

        election = std::make_unique<CatalogLeaderElection>(paths.root + "/leaders/scheduler", registry->owner(), log);
        leader_zk = std::make_shared<ZooKeeperWithFaultInjection>(harness.newSession().first);
        if (!election->refresh(*leader_zk))
            throw Exception(ErrorCodes::ABORTED, "The only candidate is not the leader");
    }

    ZooKeeperWithFaultInjectionPtr leader_zk;

    std::function<ZooKeeperWithFaultInjectionPtr()> getter() const
    {
        return [this]() { return std::make_shared<ZooKeeperWithFaultInjection>(harness.newSession().first); };
    }

    ZooKeeperWithFaultInjectionPtr zk() const { return getter()(); }

    UUID insertPart(const String & seed, const String & partition_id, UInt64 bytes = 100)
    {
        auto session = zk();
        auto bs = Blobset::create(*session, root, *registry, harness.table_uuid, "insert", "local", "");
        const auto basis = tailer->stateSnapshot().commitBasis();
        InsertCommitPart part;
        part.record.part_uuid = scmt_test::makeUUID(seed);
        part.record.partition_id = partition_id;
        part.record.kind = CatalogPartKind::Regular;
        part.record.storage_type = CatalogPartStorageType::PlainObject;
        part.record.manifest_blobset = bs.id();
        part.record.blobsets.push_back(bs.id());
        part.record.rows = 10;
        part.record.bytes = bytes;
        part.record.creation_time_sec = 1000;
        InsertCommitRequest req{
            .root = root,
            .paths = paths,
            .blobset = bs,
            .owner_node = registry->nodeId(),
            .owner_incarnation = registry->incarnation(),
            .basis_position = basis.position,
            .layout_version = basis.layout_version,
            .commit_id = UUIDHelpers::generateV4(),
            .parts = {std::move(part)},
        };
        InsertCommit commit(std::move(req), getter(), *tailer, /*max_retries=*/ 5);
        commit.run();
        EXPECT_EQ(tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        return scmt_test::makeUUID(seed);
    }

    /// A selector over the applied state: all active parts of the first partition (in partition order) that are not
    /// excluded, if there are at least two.
    static MergeScheduler::Selector allPartsOfOnePartition()
    {
        return [](const CatalogState & state, const SetWithMemoryTracking<UUID> & excluded) -> std::optional<MergeAssignment>
        {
            MapWithMemoryTracking<String, VectorWithMemoryTracking<const CatalogPartRecord *>> by_partition;
            for (const auto & [uuid, record] : state.activeParts())
            {
                if (!excluded.contains(uuid))
                    by_partition[record.partition_id].push_back(&record);
            }
            for (auto & [partition, records] : by_partition)
            {
                if (records.size() < 2)
                    continue;
                std::sort(records.begin(), records.end(), [](const auto * a, const auto * b) { return a->min_block < b->min_block; });
                MergeAssignment assignment;
                assignment.partition_id = partition;
                assignment.base_partition_id = partition;
                assignment.result_part_name = partition + "_merged";
                for (const auto * record : records)
                {
                    assignment.source_parts.push_back(record->part_uuid);
                    assignment.estimated_bytes += record->bytes;
                }
                assignment.priority = assignment.estimated_bytes;
                return assignment;
            }
            return std::nullopt;
        };
    }

    MergeSchedulerRoundResult round(size_t max_queue = 10)
    {
        EXPECT_EQ(tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        return scheduler.runRound(*leader_zk, tailer->stateSnapshot(), election->fence(), allPartsOfOnePartition(), max_queue, 4);
    }

    QueuedMergeAssignments queue() const
    {
        auto session = zk();
        return listMergeQueue(*session, paths);
    }

    void assertCleanCatalog() const
    {
        auto session = harness.newSession().first;
        const auto violations = checkCatalog(*session, root, harness.table_uuid);
        EXPECT_TRUE(violations.empty()) << (violations.empty() ? "" : violations.front().invariant + " " + violations.front().path + " " + violations.front().found);
    }

    String blobsetState(const UUID & blobset) const
    {
        auto session = harness.newSession().first;
        String data;
        if (!session->tryGet(CatalogPaths::blobsetPath(root, blobset), data))
            return "-";
        return String(1, static_cast<char>(Blobset::parseState(data)));
    }

    /// `M-MERGE` of a claimed assignment, as the local executor issues it: with the assignment's basis, `SCHED-FENCE`
    /// and the removal of the assignment.
    MergeCommitResult commitClaim(const MergeClaim & claim, std::optional<String> candidate)
    {
        const auto & a = claim.assignment;
        CatalogPartRecord res;
        res.part_uuid = UUIDHelpers::generateV4();
        res.partition_id = a.partition_id;
        res.kind = CatalogPartKind::Regular;
        res.has_explicit_range = true;
        const auto state = tailer->stateSnapshot();
        res.min_block = std::numeric_limits<UInt64>::max();
        for (const auto & source : a.source_parts)
        {
            const auto * record = state.findActivePart(source);
            if (!record)
                continue;
            res.min_block = std::min(res.min_block, record->min_block);
            res.max_block = std::max(res.max_block, record->max_block);
        }
        if (res.min_block == std::numeric_limits<UInt64>::max())
            res.min_block = 0;
        res.level = 1;
        res.data_version = res.min_block;
        res.rows = 20;
        res.bytes = 200;
        res.storage_type = CatalogPartStorageType::PlainObject;
        res.creation_time_sec = 2000;
        res.manifest_blobset = claim.blobset.id();
        res.manifest_checksum = 0x55AA;
        res.blobsets.push_back(claim.blobset.id());
        MergeCommitRequest request{
            .root = root,
            .paths = paths,
            .blobset = claim.blobset,
            .owner_node = registry->nodeId(),
            .owner_incarnation = registry->incarnation(),
            .basis = a.commitBasis(),
            .commit_id = UUIDHelpers::generateV4(),
            .source_parts = a.source_parts,
            .base_partition_id = a.base_partition_id,
            .result_part = std::move(res),
            .replace_kind = CatalogReplaceKind::Merge,
            .scheduler_candidate_path = std::move(candidate),
            .assignment_name = claim.name,
        };
        MergeCommit commit(std::move(request), getter(), *tailer, /*max_retries=*/ 5);
        auto result = commit.run();
        EXPECT_EQ(tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        return result;
    }

    std::optional<MergeClaim> claim(const NodeRegistry & claimer, const QueuedMergeAssignment & queued)
    {
        return claimMergeAssignment(getter(), root, paths, claimer, harness.table_uuid, "local", "", queued, /*max_retries=*/ 5, log);
    }
};

}

/// The record of `T/merges/queue/assignment-<seq>` (protocol section 11.5): a text record that round-trips, and a reader
/// that fails closed on another format version, a malformed record, or trailing data.
TEST(SharedCatalogMergeScheduler, AssignmentRecord)
{
    MergeAssignment a;
    a.type = MergeAssignmentType::Ttl;
    a.merge_type = MergeType::TTLDelete;
    a.partition_id = "202401";
    a.base_partition_id = "202401";
    a.bucket = 3;
    a.result_part_name = "202401_1_5_1";
    a.source_parts = {scmt_test::makeUUID("s1"), scmt_test::makeUUID("s2")};
    a.basis_position = 42;
    a.metadata_version = 2;
    a.range_fence_version = 7;
    a.table_fence_version = 1;
    a.layout_version = 3;
    a.priority = 1234;
    a.estimated_bytes = 1234;
    a.estimated_rows = 99;
    a.final = true;
    a.deduplicate = true;
    a.deduplicate_by_columns = {"k", "weird\tcolumn\nname"};
    a.cleanup = true;
    a.owner = NodeOwner{"node-1", 5, "proc"};
    a.owner_attempt = 2;
    a.blobset = scmt_test::makeUUID("bs");
    a.attempts = 1;
    a.last_exception = "Code: 1.\nmultiline\tmessage";
    a.not_before_ms = 1700000000000;

    const String data = a.serialize();
    EXPECT_TRUE(data.starts_with("format version: 1\ntype: TTL\n"));
    EXPECT_NE(data.find("\nrange fence: 7\n"), String::npos);
    EXPECT_NE(data.find("\nlayout version: 3\n"), String::npos);
    const auto parsed = MergeAssignment::parse(data);
    EXPECT_EQ(parsed.serialize(), data);
    EXPECT_EQ(parsed.deduplicate_by_columns, a.deduplicate_by_columns);
    EXPECT_EQ(parsed.last_exception, a.last_exception);
    ASSERT_TRUE(parsed.owner.has_value());
    EXPECT_TRUE(parsed.isOwnedBy(NodeOwner{"node-1", 5, "proc"}));
    EXPECT_FALSE(parsed.isOwnedBy(NodeOwner{"node-1", 6, "proc"}));
    EXPECT_FALSE(parsed.isOwnedBy(NodeOwner{"node-1", 5, "other"}));

    /// The commit basis reconstructed from the record: only what the commit checks, from the scheduler's state.
    const auto basis = parsed.commitBasis();
    EXPECT_EQ(basis.position, 42u);
    EXPECT_EQ(basis.layout_version, 3u);
    EXPECT_EQ(basis.table_fence_version, 1u);
    EXPECT_EQ(basis.rangeFenceVersion("202401"), std::optional<UInt64>(7));

    MergeAssignment unclaimed = a;
    unclaimed.owner.reset();
    unclaimed.blobset.reset();
    unclaimed.range_fence_version.reset();
    const String unclaimed_data = unclaimed.serialize();
    EXPECT_NE(unclaimed_data.find("\nrange fence: none\n"), String::npos);
    EXPECT_NE(unclaimed_data.find("\nowner node: none\n"), String::npos);
    const auto parsed_unclaimed = MergeAssignment::parse(unclaimed_data);
    EXPECT_FALSE(parsed_unclaimed.owner.has_value());
    EXPECT_FALSE(parsed_unclaimed.commitBasis().rangeFenceVersion("202401").has_value());

    String other_version = data;
    other_version.replace(0, String("format version: 1").size(), "format version: 2");
    EXPECT_EQ(errorCodeOf([&] { MergeAssignment::parse(other_version); }), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(errorCodeOf([&] { MergeAssignment::parse(data + "x"); }), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(errorCodeOf([&] { MergeAssignment::parse(data.substr(0, data.size() / 2)); }), ErrorCodes::CORRUPTED_DATA);
    String owner_without_blobset = data;
    const auto pos = owner_without_blobset.find("blobset: ");
    owner_without_blobset.replace(pos, owner_without_blobset.find('\n', pos) - pos, "blobset: none");
    EXPECT_EQ(errorCodeOf([&] { MergeAssignment::parse(owner_without_blobset); }), ErrorCodes::CORRUPTED_DATA);

    EXPECT_EQ(parseAssignmentSequence("assignment-0000000012"), std::optional<UInt64>(12));
    EXPECT_FALSE(parseAssignmentSequence("assignment-").has_value());
    EXPECT_FALSE(parseAssignmentSequence("candidate-0000000001").has_value());
}

/// `M-ASSIGN` by the leader (design section 8.2): the selectors over the applied state, and the basis of the assignment
/// (position, range fence, `table_fence`, layout version) from the applied state at that position.
TEST(SharedCatalogMergeScheduler, AssignsWithBasisFromAppliedState)
{
    SchedulerEnv env;
    const auto a1 = env.insertPart("a1", "1");
    const auto a2 = env.insertPart("a2", "1");
    env.insertPart("b1", "2");

    const auto result = env.round();
    EXPECT_FALSE(result.lagging);
    ASSERT_EQ(result.assigned, 1u);
    EXPECT_EQ(result.cancelled, 0u);

    const auto state = env.tailer->stateSnapshot();
    const auto queue = env.queue();
    ASSERT_EQ(queue.size(), 1u);
    const auto & assignment = queue[0].assignment;
    EXPECT_EQ(queue[0].name, result.new_assignments.at(0));
    EXPECT_EQ(queue[0].version, 0);
    EXPECT_EQ(assignment.partition_id, "1");
    EXPECT_EQ(assignment.source_parts, (VectorWithMemoryTracking<UUID>{a1, a2}));
    EXPECT_EQ(assignment.basis_position, *state.position());
    EXPECT_EQ(assignment.range_fence_version, state.rangeFenceVersion("1"));
    EXPECT_FALSE(assignment.range_fence_version.has_value());
    EXPECT_EQ(assignment.table_fence_version, state.tableFenceVersion());
    EXPECT_EQ(assignment.layout_version, state.layoutVersion());
    EXPECT_EQ(assignment.metadata_version, state.metadataVersion());
    EXPECT_FALSE(assignment.isClaimed());

    /// The sources of the queue are excluded: nothing new until another partition has two parts.
    EXPECT_EQ(env.round().assigned, 0u);
    env.insertPart("b2", "2");
    const auto second = env.round();
    EXPECT_EQ(second.assigned, 1u);
    EXPECT_EQ(second.queued, 2u);
    EXPECT_EQ(env.queue().at(1).assignment.basis_position, *env.tailer->stateSnapshot().position());

    /// The size of the queue is bounded.
    env.insertPart("c1", "3");
    env.insertPart("c2", "3");
    EXPECT_EQ(env.round(/*max_queue=*/ 2).assigned, 0u);
    EXPECT_EQ(env.round(/*max_queue=*/ 3).assigned, 1u);
    env.assertCleanCatalog();
}

/// The staleness of an assignment at the applied state: a commit would fail definitively on a source that is gone, a
/// moved range fence, `table_fence`, or layout version (protocol section 7.2).
TEST(SharedCatalogMergeScheduler, StaleReason)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");
    env.insertPart("a2", "1");
    env.round();
    const auto queued = env.queue().at(0);
    const auto state = env.tailer->stateSnapshot();
    EXPECT_FALSE(MergeScheduler::staleReason(queued.assignment, state).has_value());

    auto moved = queued.assignment;
    moved.range_fence_version = 1;
    EXPECT_TRUE(MergeScheduler::staleReason(moved, state).has_value());
    moved = queued.assignment;
    moved.table_fence_version += 1;
    EXPECT_TRUE(MergeScheduler::staleReason(moved, state).has_value());
    moved = queued.assignment;
    moved.layout_version += 1;
    EXPECT_TRUE(MergeScheduler::staleReason(moved, state).has_value());
    moved = queued.assignment;
    moved.source_parts.push_back(scmt_test::makeUUID("never-inserted"));
    EXPECT_TRUE(MergeScheduler::staleReason(moved, state).has_value());
}

/// `M-CANCEL` of assignments whose sources are gone and of duplicates, and a lagging scheduler that does nothing.
TEST(SharedCatalogMergeScheduler, CancelsStaleAndDuplicateAssignments)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");
    /// A state before the basis of the assignment below.
    const auto old_state = env.tailer->stateSnapshot();
    env.insertPart("a2", "1");
    env.round();
    auto queue = env.queue();
    ASSERT_EQ(queue.size(), 1u);

    /// A duplicate, as an unknown outcome of `M-ASSIGN` that applied leaves (protocol section 3.7).
    {
        auto session = env.zk();
        auto duplicate = queue[0].assignment;
        assignMerges(*session, env.paths, env.election->fence(), {duplicate});
    }
    ASSERT_EQ(env.queue().size(), 2u);

    /// A scheduler whose applied state is behind the basis of an assignment does nothing (design section 8.4).
    const auto lagging = env.scheduler.runRound(*env.leader_zk, old_state, env.election->fence(), SchedulerEnv::allPartsOfOnePartition(), 10, 4);
    EXPECT_TRUE(lagging.lagging);
    EXPECT_EQ(env.queue().size(), 2u);

    const auto dedup = env.round();
    EXPECT_EQ(dedup.cancelled, 1u);
    queue = env.queue();
    ASSERT_EQ(queue.size(), 1u);

    /// The sources are consumed by another commit (a merge of the interim path here): the assignment is stale.
    {
        auto claim = env.claim(*env.registry, queue[0]);
        ASSERT_TRUE(claim.has_value());
        env.commitClaim(*claim, env.election->candidatePath());
    }
    EXPECT_TRUE(env.queue().empty());

    env.insertPart("b1", "2");
    env.insertPart("b2", "2");
    env.round();
    queue = env.queue();
    ASSERT_EQ(queue.size(), 1u);
    /// Consume one source through the commit of another assignment.
    const UUID b1 = scmt_test::makeUUID("b1");
    {
        auto session = env.zk();
        MergeAssignment other = queue[0].assignment;
        other.source_parts.resize(1);
        other.setBasis(env.tailer->stateSnapshot());
        const Strings names = assignMerges(*session, env.paths, env.election->fence(), {other});
        const auto claim = env.claim(*env.registry, *readMergeAssignment(*session, env.paths, names.at(0)));
        ASSERT_TRUE(claim.has_value());
        ASSERT_EQ(claim->assignment.source_parts, VectorWithMemoryTracking<UUID>{b1});
        env.commitClaim(*claim, std::nullopt);
    }
    const auto stale = env.round();
    EXPECT_EQ(stale.cancelled, 1u);
    /// The round then assigns the parts of partition 2 that are left (`b2` and the result of `b1`).
    for (const auto & queued : env.queue())
    {
        EXPECT_NE(queued.name, queue[0].name);
        EXPECT_TRUE(std::find(queued.assignment.source_parts.begin(), queued.assignment.source_parts.end(), b1) == queued.assignment.source_parts.end());
    }
    env.assertCleanCatalog();
}

/// Every write of the scheduler carries `SCHED-FENCE`: a scheduler that lost its candidate (a zombie) writes nothing.
TEST(SharedCatalogMergeScheduler, ZombieSchedulerWritesNothing)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");
    env.insertPart("a2", "1");
    env.round();
    const auto queued = env.queue().at(0);
    const auto fence = env.election->fence();

    /// The candidate disappears (session loss, design section 5.16); a new leader may exist.
    env.harness.writer_zk->remove(*env.election->candidatePath());
    auto session = env.zk();
    EXPECT_EQ(errorCodeOf([&] { assignMerges(*session, env.paths, fence, {queued.assignment}); }), ErrorCodes::ABORTED);
    EXPECT_EQ(errorCodeOf([&] { cancelMergeAssignment(*session, env.paths, fence, queued); }), ErrorCodes::ABORTED);
    env.insertPart("b1", "2");
    env.insertPart("b2", "2");
    EXPECT_EQ(errorCodeOf([&] { env.round(); }), ErrorCodes::ABORTED);
    EXPECT_EQ(env.queue().size(), 1u);
}

/// `M-CLAIM` and `M-RELEASE` (protocol section 11.5), and the commit of a claimed assignment, which removes it.
TEST(SharedCatalogMergeScheduler, ClaimReleaseAndCommit)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");
    env.insertPart("a2", "1");
    env.round();
    const auto queued = env.queue().at(0);

    auto claim = env.claim(*env.registry, queued);
    ASSERT_TRUE(claim.has_value());
    EXPECT_TRUE(env.registry->ownRecords()->isClaimTracked(env.paths.root, queued.name));
    EXPECT_TRUE(env.registry->ownRecords()->isAttemptTracked(claim->blobset.id()));
    EXPECT_EQ(env.blobsetState(claim->blobset.id()), "W");
    {
        auto session = env.zk();
        const auto current = readMergeAssignment(*session, env.paths, queued.name);
        ASSERT_TRUE(current.has_value());
        EXPECT_EQ(current->version, claim->version);
        EXPECT_TRUE(current->assignment.isOwnedBy(env.registry->owner()));
        EXPECT_EQ(current->assignment.blobset, claim->blobset.id());
        EXPECT_EQ(current->assignment.owner_attempt, 1u);
        EXPECT_TRUE(session->exists(CatalogPaths::nodeAttemptPath(env.root, env.registry->nodeId(), claim->blobset.id())));
    }
    /// A claim of another worker from the old version is refused, and that worker tracks nothing.
    {
        NodeRegistry other(env.root, "other-node", "other-proc", "host", "merge");
        other.start(env.getter());
        EXPECT_FALSE(env.claim(other, queued).has_value());
        EXPECT_FALSE(other.ownRecords()->isClaimTracked(env.paths.root, queued.name));
    }

    /// `M-RELEASE`: owner none, attempts + 1, the exception; the blobset abandoned.
    {
        auto session = env.zk();
        EXPECT_EQ(releaseMergeClaim(*session, env.root, env.paths, queued.name, env.registry->owner(), claim->blobset.id(), "boom", 0),
            MergeReleaseResult::Released);
        EXPECT_EQ(releaseMergeClaim(*session, env.root, env.paths, queued.name, env.registry->owner(), claim->blobset.id(), "boom", 0),
            MergeReleaseResult::Nothing);
        const auto current = readMergeAssignment(*session, env.paths, queued.name);
        ASSERT_TRUE(current.has_value());
        EXPECT_FALSE(current->assignment.isClaimed());
        EXPECT_EQ(current->assignment.attempts, 1u);
        EXPECT_EQ(current->assignment.last_exception, "boom");
    }
    EXPECT_EQ(env.blobsetState(claim->blobset.id()), "A");
    claim.reset();

    /// Claimed again (attempt 2) and committed with `SCHED-FENCE` and the removal of the assignment.
    auto again = env.claim(*env.registry, env.queue().at(0));
    ASSERT_TRUE(again.has_value());
    EXPECT_EQ(again->assignment.owner_attempt, 2u);
    env.commitClaim(*again, env.election->candidatePath());
    EXPECT_TRUE(env.queue().empty());
    EXPECT_EQ(env.blobsetState(again->blobset.id()), "C");
    EXPECT_EQ(env.tailer->stateSnapshot().activeParts().size(), 1u);
    /// Nothing is left to release after the commit.
    {
        auto session = env.zk();
        EXPECT_EQ(releaseMergeClaim(*session, env.root, env.paths, queued.name, env.registry->owner(), again->blobset.id(), "late", 0),
            MergeReleaseResult::Nothing);
    }
    EXPECT_EQ(env.blobsetState(again->blobset.id()), "C");
    env.assertCleanCatalog();
}

/// An unknown outcome of `M-CLAIM` is resolved by reading the assignment (protocol section 3.7).
TEST(SharedCatalogMergeScheduler, ClaimUnknownOutcome)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");
    env.insertPart("a2", "1");
    env.insertPart("b1", "2");
    env.insertPart("b2", "2");
    env.round();
    const auto queue = env.queue();
    ASSERT_EQ(queue.size(), 2u);

    /// Applied with the response lost: our owner and blobset in it means applied.
    FailPointInjection::enableFailPoint(FailPoints::scmt_m_claim_after);
    auto applied = env.claim(*env.registry, queue[0]);
    FailPointInjection::disableFailPoint(FailPoints::scmt_m_claim_after);
    ASSERT_TRUE(applied.has_value());
    EXPECT_EQ(applied->version, 1);

    /// Not sent: the version is unchanged, and the identical `multi` is issued again.
    FailPointInjection::enableFailPoint(FailPoints::scmt_m_claim_before);
    auto reissued = env.claim(*env.registry, queue[1]);
    FailPointInjection::disableFailPoint(FailPoints::scmt_m_claim_before);
    ASSERT_TRUE(reissued.has_value());
    EXPECT_EQ(reissued->version, 1);

    auto session = env.zk();
    for (const auto & queued : env.queue())
        EXPECT_TRUE(queued.assignment.isOwnedBy(env.registry->owner()));
}

/// `M-REASSIGN` of a claim whose owner is dead by its node record (another incarnation after a restart); a claim of a
/// live owner stays.
TEST(SharedCatalogMergeScheduler, ReassignsClaimsOfDeadOwners)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");
    env.insertPart("a2", "1");
    env.insertPart("b1", "2");
    env.insertPart("b2", "2");
    env.round();
    const auto queue = env.queue();
    ASSERT_EQ(queue.size(), 2u);

    NodeRegistry worker(env.root, "worker-node", "worker-proc-1", "host", "merge");
    worker.start(env.getter());
    auto dead_claim = env.claim(worker, queue[0]);
    ASSERT_TRUE(dead_claim.has_value());
    auto live_claim = env.claim(*env.registry, queue[1]);
    ASSERT_TRUE(live_claim.has_value());

    /// Nothing to reassign while both owners are alive.
    EXPECT_EQ(env.round().reassigned, 0u);

    /// The worker restarts: a new process and incarnation; its old claim's owner is dead.
    NodeRegistry restarted(env.root, "worker-node", "worker-proc-2", "host", "merge");
    restarted.start(env.getter());
    const auto result = env.round();
    EXPECT_EQ(result.reassigned, 1u);
    EXPECT_EQ(result.cancelled, 0u);

    auto session = env.zk();
    const auto reassigned = readMergeAssignment(*session, env.paths, queue[0].name);
    ASSERT_TRUE(reassigned.has_value());
    EXPECT_FALSE(reassigned->assignment.isClaimed());
    EXPECT_EQ(reassigned->assignment.attempts, 1u);
    const auto kept = readMergeAssignment(*session, env.paths, queue[1].name);
    ASSERT_TRUE(kept.has_value());
    EXPECT_TRUE(kept->assignment.isOwnedBy(env.registry->owner()));

    /// The old owner can still commit (protocol sections 7.2, 8.3): its blobset is still `writing` until GC abandons it.
    /// The new claim and the old one consume the same sources, so at most one commits.
    auto new_claim = env.claim(restarted, *reassigned);
    ASSERT_TRUE(new_claim.has_value());
    EXPECT_EQ(env.blobsetState(dead_claim->blobset.id()), "W");
}

/// The pending mutation versions in the merge predicate (design section 8.2): parts on different sides of a pending
/// mutation version are not merged, and a mutation scoped to another partition does not matter.
TEST(SharedCatalogMergeScheduler, PredicateForPendingMutationVersions)
{
    CatalogState state;
    CatalogLogHeader create = scmt_test::makeHeader(CatalogLogGroupType::CreateTable, "create");
    create.metadata = "CREATE TABLE t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k";
    create.catalog_format = CATALOG_FORMAT_VERSION;
    state.applyGroup(0, create, {});

    const auto add = [&](UInt64 header_seq, const String & seed, const String & partition)
    {
        CatalogLogHeader header = scmt_test::makeHeader(CatalogLogGroupType::AddParts, "add-" + seed);
        header.committing_blobset = scmt_test::makeUUID("bs-" + seed);
        VectorWithMemoryTracking<CatalogPartRecord> parts{scmt_test::makePart(seed, partition, 0, 10)};
        header.part_count = 1;
        state.applyGroup(header_seq, header, parts);
        return *state.findActivePart(scmt_test::makeUUID(seed));
    };
    const auto mutate = [&](UInt64 header_seq, const String & seed, const String & partition_filter)
    {
        CatalogLogHeader header = scmt_test::makeHeader(CatalogLogGroupType::Mutation, seed);
        header.mutation_commands = "DELETE WHERE k = 0";
        header.partition_filter = partition_filter;
        header.checked_metadata_version = state.metadataVersion();
        header.new_mutation_fence_version = state.mutationFenceVersion() + 1;
        state.applyGroup(header_seq, header, {});
    };

    /// Block numbers and versions are twice the sequence numbers.
    const auto p1 = add(1, "p1", "1");         /// data version 4
    const auto q1 = add(3, "q1", "2");         /// data version 8
    mutate(5, "m-q", "2");                     /// version 10, partition 2 only
    const auto p2 = add(6, "p2", "1");         /// data version 14
    const auto q2 = add(8, "q2", "2");         /// data version 18
    mutate(10, "m-all", "");                   /// version 20, all partitions
    const auto p3 = add(11, "p3", "1");        /// data version 24
    const auto q3 = add(13, "q3", "2");        /// data version 28
    ASSERT_EQ(state.pendingMutations().size(), 2u);
    ASSERT_EQ(p1.data_version, 4u);
    ASSERT_EQ(q2.data_version, 18u);

    auto predicate = std::make_shared<SharedCatalogMergePredicate>(state, SetWithMemoryTracking<UUID>{}, nullptr);
    const auto version = [&](const CatalogPartRecord & r) { return predicate->getCurrentMutationVersion(r.data_version, r.partition_id); };

    /// Partition 1: only the table-wide mutation applies; `p1` and `p2` straddle the version of the mutation of
    /// partition 2, which does not matter.
    EXPECT_EQ(version(p1), 0u);
    EXPECT_EQ(version(p2), 0u);
    EXPECT_EQ(version(p3), 20u);
    /// Partition 2: both mutations apply.
    EXPECT_EQ(version(q1), 0u);
    EXPECT_EQ(version(q2), 10u);
    EXPECT_EQ(version(q3), 20u);

    /// Through `canMergeParts` on the properties the collector builds.
    SharedCatalogPartsCollector collector(state, predicate);
    auto metadata_holder = std::make_shared<StorageInMemoryMetadata>();
    ColumnsDescription columns;
    columns.add(ColumnDescription("k", make_intrusive<DataTypeUInt64>()));
    metadata_holder->setColumns(columns);
    StorageMetadataPtr metadata = metadata_holder;
    LogSeriesLimiter series_log(getLogger("MergeSchedulerTest"), 1, 60);
    const auto collected = collector.grabAllPossibleRanges(metadata, nullptr, /*current_time=*/ 1000, std::nullopt, series_log);
    MapWithMemoryTracking<String, PartProperties> by_name;
    for (const auto & range : collected.ranges)
        for (const auto & prop : range)
            by_name.emplace(prop.name, prop);
    const auto prop = [&](const CatalogPartRecord & r) { return by_name.at(catalogPartInfoFromRecord(r).getPartNameV1()); };
    EXPECT_TRUE(predicate->canMergeParts(prop(p1), prop(p2)).has_value());
    EXPECT_FALSE(predicate->canMergeParts(prop(p2), prop(p3)).has_value());
    EXPECT_FALSE(predicate->canMergeParts(prop(q1), prop(q2)).has_value());
    EXPECT_FALSE(predicate->canMergeParts(prop(q2), prop(q3)).has_value());

    /// Merges of patch parts (protocol section 7.2, notes): patches of partition 2 at data versions 9 and 11 span no
    /// data version of a regular part (8, 18, 28), but they span version 10 of the mutation of partition 2 pending at
    /// the basis, which a `MUTATE` result committed later takes as its data version. The mutation versions do not catch
    /// this: the filter of that mutation names the base partition, not the patch partition.
    const String patch_partition = "patch-0123456789abcdef0123456789abcdef-2";
    const auto add_patch = [&](UInt64 header_seq, const String & seed, UInt64 position, UInt64 fence_version)
    {
        CatalogLogHeader header = scmt_test::makeHeader(CatalogLogGroupType::Patch, "patch-" + seed);
        header.part_count = 1;
        header.patch_position = position;
        header.fence_versions = {{"2", fence_version}};
        auto part = scmt_test::makePart(seed, patch_partition);
        part.kind = CatalogPartKind::Patch;
        state.applyGroup(header_seq, header, std::array{part});
        return *state.findActivePart(part.part_uuid);
    };
    const auto x1 = add_patch(15, "x1", 4, 1);  /// data version 9
    const auto x2 = add_patch(17, "x2", 5, 2);  /// data version 11
    const auto x3 = add_patch(19, "x3", 6, 3);  /// data version 13
    ASSERT_EQ(x1.data_version, 9u);
    ASSERT_EQ(x2.data_version, 11u);

    const auto patch_predicate = std::make_shared<SharedCatalogMergePredicate>(state, SetWithMemoryTracking<UUID>{}, nullptr);
    const auto patch_prop = [](const CatalogPartRecord & r)
    {
        const auto info = catalogPartInfoFromRecord(r);
        return PartProperties{.name = info.getPartNameV1(), .info = info};
    };
    ASSERT_TRUE(patch_prop(x1).info.isPatch());
    EXPECT_FALSE(patch_predicate->canMergeParts(patch_prop(x1), patch_prop(x2)).has_value());
    EXPECT_TRUE(patch_predicate->canMergeParts(patch_prop(x2), patch_prop(x3)).has_value());
}

/// The owner's self-cleanup of claims (protocol section 8.3, work item `P2.2`): `M-RELEASE` of an untracked claim of this
/// process; a tracked claim, and a claim of another process of the same node, stay.
TEST(OwnerSelfCleanup, ReleasesUntrackedClaims)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");
    env.insertPart("a2", "1");
    env.insertPart("b1", "2");
    env.insertPart("b2", "2");
    env.insertPart("c1", "3");
    env.insertPart("c2", "3");
    env.round();
    const auto queue = env.queue();
    ASSERT_EQ(queue.size(), 3u);

    auto tracked = env.claim(*env.registry, queue[0]);
    ASSERT_TRUE(tracked.has_value());
    auto untracked = env.claim(*env.registry, queue[1]);
    ASSERT_TRUE(untracked.has_value());
    const UUID untracked_blobset = untracked->blobset.id();
    /// The worker gives up on the claim without releasing it (a lost release, or a claim applied late).
    untracked.reset();
    EXPECT_FALSE(env.registry->ownRecords()->isClaimTracked(env.paths.root, queue[1].name));

    /// Another process of another node: never touched by this owner's self-cleanup.
    NodeRegistry other(env.root, "other-node", "other-proc", "host", "merge");
    other.start(env.getter());
    auto foreign = env.claim(other, queue[2]);
    ASSERT_TRUE(foreign.has_value());
    foreign.reset();

    OwnerSelfCleanup cleanup(env.root, env.registry->owner(), env.registry->ownRecords(), env.getter(), env.log);
    const auto stats = cleanup.run();
    EXPECT_EQ(stats.claims_listed, 3u);
    EXPECT_EQ(stats.claims_tracked, 1u);
    EXPECT_EQ(stats.claims_released, 1u);
    EXPECT_EQ(stats.errors, 0u);
    /// The attempt pass abandoned the untracked claim's blobset first, or the release did: either way it is abandoned.
    EXPECT_EQ(env.blobsetState(untracked_blobset), "A");

    auto session = env.zk();
    EXPECT_TRUE(readMergeAssignment(*session, env.paths, queue[0].name)->assignment.isOwnedBy(env.registry->owner()));
    const auto released = readMergeAssignment(*session, env.paths, queue[1].name);
    EXPECT_FALSE(released->assignment.isClaimed());
    EXPECT_EQ(released->assignment.attempts, 1u);
    EXPECT_TRUE(readMergeAssignment(*session, env.paths, queue[2].name)->assignment.isOwnedBy(other.owner()));
    EXPECT_EQ(env.blobsetState(tracked->blobset.id()), "W");

    /// A second pass finds nothing to do.
    EXPECT_EQ(cleanup.run().claims_released, 0u);
}
