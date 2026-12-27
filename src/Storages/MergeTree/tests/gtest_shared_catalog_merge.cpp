#include <Storages/MergeTree/Compaction/MergePredicates/SharedCatalogMergePredicate.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/SharedCatalogPartsCollector.h>
#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogChecker.h>
#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/DropCommit.h>
#include <Storages/MergeTree/SharedCatalog/InsertCommit.h>
#include <Storages/MergeTree/SharedCatalog/LeaderElection.h>
#include <Storages/MergeTree/SharedCatalog/MergeCommit.h>
#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>
#include <Storages/MergeTree/tests/scmt_test_keeper.h>
#include <Storages/MergeTree/tests/scmt_test_operations.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/parseQuery.h>
#include <base/scope_guard.h>

#include <gtest/gtest.h>

#include <atomic>
#include <future>

using namespace DB;
using namespace DB::SharedCatalog;

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

StorageMetadataPtr makeMetadata(bool with_rows_ttl = false)
{
    auto metadata = std::make_shared<StorageInMemoryMetadata>();
    ColumnsDescription columns;
    columns.add(ColumnDescription("k", make_intrusive<DataTypeUInt64>()));
    columns.add(ColumnDescription("ts", make_intrusive<DataTypeDateTime>()));
    metadata->setColumns(columns);
    if (with_rows_ttl)
    {
        ParserTTLExpressionList parser;
        auto ast = parseQuery(parser, "ts + INTERVAL 1 DAY", 0, 100, 100);
        TTLTableDescription table_ttl;
        table_ttl.rows_ttl.expression_ast = ast;
        table_ttl.rows_ttl.destination_type = DataDestinationType::DELETE;
        metadata->setTableTTLs(table_ttl);
    }
    return metadata;
}

struct MergeCommitEnv
{
    scmt_test::SharedKeeperHarness harness;
    const String & root = harness.catalog_root;
    const CatalogTablePaths & paths = harness.table_paths;
    std::optional<NodeRegistry> registry;
    std::unique_ptr<CatalogLogTailer> tailer;
    LoggerPtr log = getLogger("SharedCatalogMergeTest");

    MergeCommitEnv()
    {
        auto raw_getter = getter();
        CatalogNode::bootstrap(raw_getter, root);
        registry.emplace(root, "merge-node-1", "proc-1", "host", "query");
        registry->start(raw_getter);

        const String table_metadata = "CREATE TABLE t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k";
        harness.bootstrapTable(table_metadata);
        /// `checkCatalog` expects `T/metadata` serialized as `(format_version, binary_string)` at Keeper version 0.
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
    }

    MergeCommit::ZooKeeperGetter getter() const
    {
        return [this]() { return std::make_shared<ZooKeeperWithFaultInjection>(harness.newSession().first); };
    }

    std::pair<UInt64, UUID> insertPart(const String & seed, const String & partition_id, UInt64 rows = 10, UInt64 bytes = 100)
    {
        auto zk = getter()();
        auto bs = Blobset::create(*zk, root, *registry, harness.table_uuid, "insert", "local", "");
        auto state = tailer->stateSnapshot();
        auto basis = state.commitBasis();

        InsertCommitPart part;
        part.record.part_uuid = scmt_test::makeUUID(seed);
        part.record.partition_id = partition_id;
        part.record.kind = CatalogPartKind::Regular;
        part.record.storage_type = CatalogPartStorageType::PlainObject;
        part.record.manifest_blobset = bs.id();
        part.record.blobsets.push_back(bs.id());
        part.record.rows = rows;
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
        auto res = commit.run();
        EXPECT_TRUE(res.position.has_value());
        EXPECT_EQ(tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        return {res.parts.at(0).block_number, scmt_test::makeUUID(seed)};
    }

    MergeCommitRequest makeMergeRequest(
        const Blobset & bs,
        const CatalogState & state,
        const VectorWithMemoryTracking<UUID> & sources,
        const String & partition_id,
        UInt64 min_block,
        UInt64 max_block,
        UInt32 level,
        const UUID & result_uuid,
        std::optional<String> scheduler_candidate_path = std::nullopt,
        std::optional<String> assignment_name = std::nullopt,
        CatalogReplaceKind kind = CatalogReplaceKind::Merge) const
    {
        CatalogPartRecord res;
        res.part_uuid = result_uuid;
        res.partition_id = partition_id;
        res.bucket = 0;
        res.kind = CatalogPartKind::Regular;
        res.has_explicit_range = true;
        res.min_block = min_block;
        res.max_block = max_block;
        res.level = level;
        res.data_version = min_block;
        res.metadata_version = state.metadataVersion();
        res.layout_version = state.layoutVersion();
        res.rows = 20;
        res.bytes = 180;
        res.storage_type = CatalogPartStorageType::PlainObject;
        res.creation_time_sec = 2000;
        res.manifest_blobset = bs.id();
        res.manifest_checksum = 0x55AA;
        res.blobsets.push_back(bs.id());

        return MergeCommitRequest{
            .root = root,
            .paths = paths,
            .blobset = bs,
            .owner_node = registry->nodeId(),
            .owner_incarnation = registry->incarnation(),
            .basis = state.commitBasis(),
            .commit_id = UUIDHelpers::generateV4(),
            .source_parts = sources,
            .base_partition_id = partition_id,
            .result_part = std::move(res),
            .replace_kind = kind,
            .scheduler_candidate_path = std::move(scheduler_candidate_path),
            .assignment_name = std::move(assignment_name),
        };
    }

    void assertBlobsetAbandoned(const Blobset & bs) const
    {
        auto zk = harness.newSession().first;
        const String bs_path = CatalogPaths::blobsetPath(root, bs.id());
        Coordination::Stat stat;
        const auto data = zk->get(bs_path, &stat);
        EXPECT_EQ(Blobset::parseState(data), BlobsetState::Abandoned);
        EXPECT_EQ(stat.version, 1);
        EXPECT_FALSE(zk->exists(CatalogPaths::blobsetRefsPath(root, bs.id())));
        /// `M-ABANDON-OWN` leaves the attempt entry so GC step 3 (`M-GC-REMOVE-BLOBSET`) collects the abandoned blobset's objects and clears it.
        EXPECT_TRUE(zk->exists(CatalogPaths::nodeAttemptPath(root, registry->nodeId(), bs.id())));
    }

    void assertCleanCatalog() const
    {
        /// Nothing publishes a snapshot here, so the store stays empty.
        const scmt_test::TempDirGuard dir("scmt_check");
        const auto meta_store = createPlainCatalogMetaStore(
            std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("test_disk", dir.path.string(), false)), "scmt/");
        auto zk = harness.newSession().first;
        const auto violations = checkCatalog(*zk, *meta_store, root, harness.table_uuid);
        EXPECT_TRUE(violations.empty()) << (violations.empty() ? "" : violations.front().invariant + " " + violations.front().path + " " + violations.front().found);
    }

    UInt64 logEntriesCount() const
    {
        auto zk = harness.newSession().first;
        return zk->getChildren(paths.log()).size();
    }
};

}

TEST(SharedCatalogMerge, PredicateAndCollectorOverCatalogState)
{
    CatalogState state;
    CatalogLogHeader create = scmt_test::makeHeader(CatalogLogGroupType::CreateTable, "create");
    create.metadata = "CREATE TABLE t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k";
    create.catalog_format = CATALOG_FORMAT_VERSION;
    state.applyGroup(0, create, {});

    CatalogLogHeader add = scmt_test::makeHeader(CatalogLogGroupType::AddParts, "add1");
    add.committing_blobset = scmt_test::makeUUID("bs-add");

    auto p1 = scmt_test::makePart("p1", "1", 0, 100);
    p1.creation_time_sec = 100;
    p1.projections = {"pr1"};

    auto p2 = scmt_test::makePart("p2", "1", 0, 200);
    p2.creation_time_sec = 150;
    p2.projections = {"pr1"};
    p2.has_ttl = true;
    p2.ttl_min_sec = 500;
    p2.ttl_max_sec = 900;

    auto p3_merging = scmt_test::makePart("p3", "1", 0, 300);
    p3_merging.creation_time_sec = 160;
    p3_merging.projections = {"pr1"};

    auto p4 = scmt_test::makePart("p4", "1", 0, 400);
    p4.creation_time_sec = 170;
    p4.projections = {"pr1"};

    auto p5_diff_proj = scmt_test::makePart("p5", "1", 0, 500);
    p5_diff_proj.creation_time_sec = 180;
    p5_diff_proj.projections = {"pr1", "pr2"};

    auto p6_diff_bucket = scmt_test::makePart("p6", "1", 0, 600);
    p6_diff_bucket.bucket = 1;
    p6_diff_bucket.creation_time_sec = 190;
    p6_diff_bucket.projections = {"pr1"};

    auto p7_blocked = scmt_test::makePart("p7", "2", 0, 700);
    p7_blocked.creation_time_sec = 200;

    /// Active part in partition "3" so `mut_p3` below has an unmutated part and remains in `pendingMutations`.
    auto p_part3 = scmt_test::makePart("p_part3", "3", 0, 50);
    p_part3.creation_time_sec = 205;

    /// Seq 1 = header, seq 2..9 = parts (`p_part3` at seq 9 -> block/data_version 18).
    VectorWithMemoryTracking<CatalogPartRecord> group1_parts{p1, p2, p3_merging, p4, p5_diff_proj, p6_diff_bucket, p7_blocked, p_part3};
    add.part_count = group1_parts.size();
    state.applyGroup(1, add, group1_parts);

    /// Add a pending mutation at header_seq = 10 (version = 20) scoped to partition "3"
    /// and a table-wide pending mutation at header_seq = 13 (version = 26), plus parts after each.
    CatalogLogHeader mut_p3 = scmt_test::makeHeader(CatalogLogGroupType::Mutation, "mut-p3");
    mut_p3.mutation_commands = "DELETE WHERE k = 0";
    mut_p3.mutation_scope = {.kind = CatalogMutationScopeKind::Partitions, .partition_ids = {"3"}};
    mut_p3.checked_metadata_version = state.metadataVersion();
    mut_p3.new_mutation_fence_version = 1;
    state.applyGroup(10, mut_p3, {});

    CatalogLogHeader add2 = scmt_test::makeHeader(CatalogLogGroupType::AddParts, "add2");
    add2.committing_blobset = scmt_test::makeUUID("bs-add2");
    auto p8_after_mut_p3 = scmt_test::makePart("p8", "1", 0, 80);
    p8_after_mut_p3.creation_time_sec = 210;
    p8_after_mut_p3.projections = {"pr1"};
    VectorWithMemoryTracking<CatalogPartRecord> group3_parts{p8_after_mut_p3};
    add2.part_count = group3_parts.size();
    state.applyGroup(11, add2, group3_parts); /// seq 12 -> block/data_version 24 (> 20, < 26)

    CatalogLogHeader mut_all = scmt_test::makeHeader(CatalogLogGroupType::Mutation, "mut-all");
    mut_all.mutation_commands = "DELETE WHERE k = 1";
    mut_all.checked_metadata_version = state.metadataVersion();
    mut_all.new_mutation_fence_version = 2;
    state.applyGroup(13, mut_all, {}); /// version 26

    CatalogLogHeader add3 = scmt_test::makeHeader(CatalogLogGroupType::AddParts, "add3");
    add3.committing_blobset = scmt_test::makeUUID("bs-add3");
    auto p9_after_all = scmt_test::makePart("p9", "1", 0, 90);
    p9_after_all.creation_time_sec = 220;
    p9_after_all.projections = {"pr1"};
    VectorWithMemoryTracking<CatalogPartRecord> group5_parts{p9_after_all};
    add3.part_count = group5_parts.size();
    state.applyGroup(14, add3, group5_parts); /// seq 15 -> block/data_version 30 (> 26)

    ASSERT_EQ(state.pendingMutations().size(), 2u);

    PartitionActionBlocker blocker;
    auto block_p2 = blocker.cancelForPartition("2");

    MergeQueueUsage usage;
    usage.sources.insert(p3_merging.part_uuid);
    auto pred = std::make_shared<SharedCatalogMergePredicate>(state, usage, &blocker);
    SharedCatalogPartsCollector collector(state, pred);

    auto metadata = makeMetadata(/*with_rows_ttl=*/true);
    LogSeriesLimiter series_log(getLogger("SharedCatalogMergeTest"), 1, 60);
    const auto collected = collector.grabAllPossibleRanges(metadata, nullptr, /*current_time=*/1000, std::nullopt, series_log);

    /// Partition 2 is blocked and excluded. Partition 1 has 8 parts (stats computed BEFORE split!).
    EXPECT_FALSE(collected.partitions_stats.contains("2"));
    ASSERT_TRUE(collected.partitions_stats.contains("1"));
    EXPECT_EQ(collected.partitions_stats.at("1").part_count, 8u);
    EXPECT_EQ(collected.partitions_stats.at("1").min_age, 1000 - 220);
    ASSERT_TRUE(collected.partitions_stats.contains("3"));
    EXPECT_EQ(collected.partitions_stats.at("3").part_count, 1u);

    /// Splitting on `p3_merging` and `(partition_id, bucket)` boundaries produces 4 ranges:
    ///   - partition "1", bucket 0, before `p3_merging`: [p1, p2]
    ///   - partition "1", bucket 0, after `p3_merging`: [p4, p5_diff_proj, p8_after_mut_p3, p9_after_all]
    ///   - partition "1", bucket 1: [p6_diff_bucket]
    ///   - partition "3", bucket 0: [p_part3]
    ASSERT_EQ(collected.ranges.size(), 4u);
    ASSERT_EQ(collected.ranges[0].size(), 2u);
    ASSERT_EQ(collected.ranges[1].size(), 4u);
    ASSERT_EQ(collected.ranges[2].size(), 1u);
    ASSERT_EQ(collected.ranges[3].size(), 1u);

    const auto & prop_p1 = collected.ranges[0][0];
    const auto & prop_p2 = collected.ranges[0][1];
    EXPECT_EQ(prop_p1.name, "1_4_4_0");
    EXPECT_TRUE(prop_p1.projection_names.contains("pr1"));
    ASSERT_TRUE(prop_p1.general_ttl_info.has_value());
    EXPECT_FALSE(prop_p1.general_ttl_info->has_any_non_finished_ttls);

    EXPECT_EQ(prop_p2.name, "1_6_6_0");
    ASSERT_TRUE(prop_p2.general_ttl_info.has_value());
    EXPECT_TRUE(prop_p2.general_ttl_info->has_any_non_finished_ttls);
    EXPECT_EQ(prop_p2.general_ttl_info->row_delete_min_ttl, 500);
    EXPECT_EQ(prop_p2.general_ttl_info->part_max_ttl, 900);

    /// Same partition, same bucket, same projections, same pending mutations: mergeable.
    EXPECT_TRUE(pred->canMergeParts(prop_p1, prop_p2).has_value());
    EXPECT_TRUE(pred->getPatchesToApplyOnMerge(collected.ranges[0]).empty());

    /// Different projection set: rejected.
    const auto & prop_p4 = collected.ranges[1][0];
    const auto & prop_p5 = collected.ranges[1][1];
    EXPECT_FALSE(pred->canMergeParts(prop_p4, prop_p5).has_value());

    /// Partition-3 pending mutation (version 20) does NOT block merging `p4` (version 10) with `p8` (version 24) in partition "1".
    const auto & prop_p8 = collected.ranges[1][2];
    EXPECT_TRUE(pred->canMergeParts(prop_p4, prop_p8).has_value());

    /// Table-wide pending mutation (version 26) DOES block merging `p8` (version 24) with `p9` (version 30).
    const auto & prop_p9 = collected.ranges[1][3];
    EXPECT_FALSE(pred->canMergeParts(prop_p8, prop_p9).has_value());

    /// Different bucket in same partition: rejected.
    const auto & prop_p6 = collected.ranges[2][0];
    EXPECT_FALSE(pred->canMergeParts(prop_p4, prop_p6).has_value());

    /// `findRecord` maps PartProperties back to exact CatalogPartRecord UUIDs.
    const auto * found_p1 = collector.findRecord(prop_p1.info);
    ASSERT_NE(found_p1, nullptr);
    EXPECT_EQ(found_p1->part_uuid, p1.part_uuid);

    /// `grabAllPartsInsidePartition` fails for blocked partition and for partition containing `currently_merging_parts` or multi-bucket parts.
    EXPECT_FALSE(collector.grabAllPartsInsidePartition(metadata, nullptr, 1000, "2").has_value());
    EXPECT_FALSE(collector.grabAllPartsInsidePartition(metadata, nullptr, 1000, "1").has_value());

    /// Clean partition "3" succeeds and empty partition "99" returns an empty range.
    auto part3_res = collector.grabAllPartsInsidePartition(metadata, nullptr, 1000, "3");
    ASSERT_TRUE(part3_res.has_value());
    EXPECT_EQ(part3_res->size(), 1u);

    auto empty_res = collector.grabAllPartsInsidePartition(metadata, nullptr, 1000, "99");
    ASSERT_TRUE(empty_res.has_value());
    EXPECT_TRUE(empty_res->empty());
}

TEST(SharedCatalogMerge, MergeCommitHappyPathsAndAssignmentCleanup)
{
    MergeCommitEnv env;
    const auto [b1, u1] = env.insertPart("s1", "p");
    const auto [b2, u2] = env.insertPart("s2", "p");

    /// Create a P1 scheduler candidate for `SCHED-FENCE`.
    CatalogLeaderElection election(
        env.paths.root + "/leaders/scheduler",
        NodeOwner{env.registry->nodeId(), env.registry->incarnation(), "scheduler"},
        env.log);
    {
        auto zk = env.getter()();
        ASSERT_TRUE(election.refresh(*zk));
    }
    const auto candidate = election.candidatePath();
    ASSERT_TRUE(candidate.has_value());

    /// 1. Happy path with `SCHED-FENCE` (P1 interim path).
    UUID merged1 = scmt_test::makeUUID("m1");
    {
        auto zk = env.getter()();
        auto bs = Blobset::create(*zk, env.root, *env.registry, env.harness.table_uuid, "merge", "local", "");
        auto state = env.tailer->stateSnapshot();
        auto req = env.makeMergeRequest(bs, state, {u1, u2}, "p", b1, b2, 1, merged1, candidate, std::nullopt);
        MergeCommit commit(std::move(req), env.getter(), *env.tailer, /*max_retries=*/ 5);
        const auto res = commit.run();
        EXPECT_GT(res.position, 0u);
        EXPECT_FALSE(zk->exists(CatalogPaths::nodeAttemptPath(env.root, env.registry->nodeId(), bs.id())));
        EXPECT_EQ(env.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);

        const auto new_state = env.tailer->stateSnapshot();
        EXPECT_EQ(new_state.activeParts().size(), 1u);
        const auto * rec = new_state.findActivePart(merged1);
        ASSERT_NE(rec, nullptr);
        EXPECT_EQ(rec->min_block, b1);
        EXPECT_EQ(rec->max_block, b2);
        EXPECT_EQ(rec->level, 1u);
        EXPECT_EQ(rec->data_version, b1);
        EXPECT_FALSE(new_state.findActivePart(u1));
        EXPECT_FALSE(new_state.findActivePart(u2));
        env.assertCleanCatalog();
    }

    /// 2. Happy path without `SCHED-FENCE`, consuming a `T/merges/queue/assignment-*` node (P2 shape).
    const auto [b3, u3] = env.insertPart("s3", "p");
    const String assignment_path = env.harness.writer_zk->create(
        env.paths.assignmentPrefix(), "assignment-payload", zkutil::CreateMode::PersistentSequential);
    const String assignment_name = assignment_path.substr(env.paths.mergeQueue().size() + 1);

    UUID merged2 = scmt_test::makeUUID("m2");
    {
        auto zk = env.getter()();
        auto bs = Blobset::create(*zk, env.root, *env.registry, env.harness.table_uuid, "merge", "local", "");
        auto state = env.tailer->stateSnapshot();
        auto req = env.makeMergeRequest(
            bs, state, {merged1, u3}, "p", b1, b3, 2, merged2, std::nullopt, assignment_name, CatalogReplaceKind::Ttl);
        MergeCommit commit(std::move(req), env.getter(), *env.tailer, /*max_retries=*/ 5);
        const auto res = commit.run();
        EXPECT_GT(res.position, 0u);
        EXPECT_FALSE(zk->exists(CatalogPaths::nodeAttemptPath(env.root, env.registry->nodeId(), bs.id())));
        EXPECT_FALSE(env.harness.writer_zk->exists(assignment_path));
        EXPECT_EQ(env.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        EXPECT_EQ(env.tailer->stateSnapshot().activeParts().size(), 1u);
        EXPECT_NE(env.tailer->stateSnapshot().findActivePart(merged2), nullptr);
        env.assertCleanCatalog();
    }
}

TEST(SharedCatalogMerge, MergeCommitConflictsAndFaultClasses)
{
    MergeCommitEnv env;
    const auto [b1, u1] = env.insertPart("c1", "p");
    const auto [b2, u2] = env.insertPart("c2", "p");
    const auto [b3, u3] = env.insertPart("c3", "q");
    const auto [b4, u4] = env.insertPart("c4", "q");

    CatalogLeaderElection election(
        env.paths.root + "/leaders/scheduler",
        NodeOwner{env.registry->nodeId(), env.registry->incarnation(), "scheduler"},
        env.log);
    {
        auto zk = env.getter()();
        ASSERT_TRUE(election.refresh(*zk));
    }
    String candidate = *election.candidatePath();

    SCOPE_EXIT({
        FailPointInjection::disableAllFailPoints();
    });

    /// 1. `scmt_m_merge_before`: request not applied before disconnect -> retried and committed once.
    const UUID merged_before = scmt_test::makeUUID("m-before");
    {
        auto zk = env.getter()();
        auto bs = Blobset::create(*zk, env.root, *env.registry, env.harness.table_uuid, "merge", "local", "");
        auto state = env.tailer->stateSnapshot();
        const UInt64 entries_before = env.logEntriesCount();
        FailPointInjection::enableFailPoint("scmt_m_merge_before");
        MergeCommit commit(
            env.makeMergeRequest(bs, state, {u1, u2}, "p", b1, b2, 1, merged_before, candidate),
            env.getter(), *env.tailer, /*max_retries=*/ 5);
        const auto res = commit.run();
        EXPECT_EQ(res.unknown_outcomes, 1u);
        EXPECT_EQ(env.logEntriesCount(), entries_before + 2);
        EXPECT_EQ(env.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        EXPECT_NE(env.tailer->stateSnapshot().findActivePart(merged_before), nullptr);
        env.assertCleanCatalog();
    }

    /// 2. `scmt_m_merge_after`: applied before response loss -> guard is `Applied`, resolves via applier.
    const UUID merged_after = scmt_test::makeUUID("m-after");
    {
        auto zk = env.getter()();
        auto bs = Blobset::create(*zk, env.root, *env.registry, env.harness.table_uuid, "merge", "local", "");
        auto state = env.tailer->stateSnapshot();
        const UInt64 entries_before = env.logEntriesCount();
        FailPointInjection::enableFailPoint("scmt_m_merge_after");
        MergeCommit commit(
            env.makeMergeRequest(bs, state, {u3, u4}, "q", b3, b4, 1, merged_after, candidate),
            env.getter(), *env.tailer, /*max_retries=*/ 5);
        const auto res = commit.run();
        EXPECT_EQ(res.unknown_outcomes, 1u);
        EXPECT_TRUE(res.resolved_by_log);
        EXPECT_EQ(env.logEntriesCount(), entries_before + 2);
        EXPECT_EQ(env.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        EXPECT_NE(env.tailer->stateSnapshot().findActivePart(merged_after), nullptr);
        env.assertCleanCatalog();
    }

    /// 2b. `scmt_m_merge_after` + concurrent removal of scheduler candidate AFTER apply ->
    ///     must still resolve via `GuardState::Applied` + applier!
    const auto [b2b, u2b] = env.insertPart("c2b", "q");
    const UUID merged_after_lost_cand = scmt_test::makeUUID("m-after-lost-cand");
    {
        auto zk = env.getter()();
        auto bs = Blobset::create(*zk, env.root, *env.registry, env.harness.table_uuid, "merge", "local", "");
        auto state = env.tailer->stateSnapshot();
        const UInt64 entries_before = env.logEntriesCount();
        std::atomic<size_t> gk_calls{0};
        MergeCommit::ZooKeeperGetter stripped_after_apply_getter = [&]
        {
            const size_t call = ++gk_calls;
            if (call == 3)
                env.harness.writer_zk->remove(candidate);
            return std::make_shared<ZooKeeperWithFaultInjection>(env.harness.newSession().first);
        };
        FailPointInjection::enableFailPoint("scmt_m_merge_after");
        MergeCommit commit(
            env.makeMergeRequest(bs, state, {merged_after, u2b}, "q", b3, b2b, 2, merged_after_lost_cand, candidate),
            stripped_after_apply_getter, *env.tailer, /*max_retries=*/ 5);
        const auto res = commit.run();
        EXPECT_EQ(res.unknown_outcomes, 1u);
        EXPECT_TRUE(res.resolved_by_log);
        EXPECT_EQ(env.logEntriesCount(), entries_before + 2);
        EXPECT_EQ(env.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        EXPECT_NE(env.tailer->stateSnapshot().findActivePart(merged_after_lost_cand), nullptr);
        env.assertCleanCatalog();

        auto zk2 = env.getter()();
        ASSERT_TRUE(election.refresh(*zk2));
        candidate = *election.candidatePath();
    }

    /// 2c. `scmt_m_merge_late`: first request is lost, re-issue commits once, late copy is rejected cleanly.
    const auto [b2c, u2c] = env.insertPart("c2c", "p");
    const UUID merged_late = scmt_test::makeUUID("m-late");
    {
        auto zk = env.getter()();
        auto bs = Blobset::create(*zk, env.root, *env.registry, env.harness.table_uuid, "merge", "local", "");
        auto state = env.tailer->stateSnapshot();
        const UInt64 entries_before = env.logEntriesCount();
        FailPointInjection::enableFailPoint("scmt_m_merge_late");
        MergeCommit commit(
            env.makeMergeRequest(bs, state, {merged_before, u2c}, "p", b1, b2c, 2, merged_late, candidate),
            env.getter(), *env.tailer, /*max_retries=*/ 5);
        const auto res = commit.run();
        EXPECT_EQ(res.unknown_outcomes, 1u);
        EXPECT_FALSE(res.resolved_by_log);
        EXPECT_EQ(env.logEntriesCount(), entries_before + 2);
        EXPECT_EQ(env.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        EXPECT_NE(env.tailer->stateSnapshot().findActivePart(merged_late), nullptr);
        env.assertCleanCatalog();
    }

    /// Insert new parts in "p" for conflict and lost-leadership tests.
    const auto [b5, u5] = env.insertPart("c5", "p");
    const auto [b6, u6] = env.insertPart("c6", "p");

    /// 3. Missing/lost `SCHED-FENCE` candidate -> definitive `ABORTED`, abandons blobset cleanly.
    {
        auto zk = env.getter()();
        auto bs = Blobset::create(*zk, env.root, *env.registry, env.harness.table_uuid, "merge", "local", "");
        auto state = env.tailer->stateSnapshot();
        const String stale_candidate = env.paths.root + "/leaders/scheduler/candidate-9999999999";
        MergeCommit commit(
            env.makeMergeRequest(bs, state, {merged_late, u5}, "p", b1, b5, 3, scmt_test::makeUUID("m-stale-sched"), stale_candidate),
            env.getter(), *env.tailer, /*max_retries=*/ 5);
        EXPECT_EQ(scmt_test::errorCodeOf([&] { commit.run(); }), ErrorCodes::ABORTED);
        env.assertBlobsetAbandoned(bs);
        env.assertCleanCatalog();
    }

    /// 4a. `scmt_m_merge_leader_lost` with concurrent candidate removal before first `multi`:
    ///     `SCHED-FENCE` fails definitively with `ABORTED`, and blobset is abandoned cleanly.
    {
        auto zk = env.getter()();
        auto bs = Blobset::create(*zk, env.root, *env.registry, env.harness.table_uuid, "merge", "local", "");
        auto state = env.tailer->stateSnapshot();

        FailPointInjection::enableFailPoint("scmt_m_merge_leader_lost");
        auto fut = std::async(std::launch::async, [&]
        {
            MergeCommit commit(
                env.makeMergeRequest(bs, state, {merged_late, u5}, "p", b1, b5, 3, scmt_test::makeUUID("m-lost-sched"), candidate),
                env.getter(), *env.tailer, /*max_retries=*/ 5);
            return scmt_test::errorCodeOf([&] { commit.run(); });
        });
        FailPointInjection::waitForPause("scmt_m_merge_leader_lost");
        env.harness.writer_zk->remove(candidate);
        FailPointInjection::notifyFailPoint("scmt_m_merge_leader_lost");

        EXPECT_EQ(fut.get(), ErrorCodes::ABORTED);
        env.assertBlobsetAbandoned(bs);
        env.assertCleanCatalog();

        auto zk2 = env.getter()();
        ASSERT_TRUE(election.refresh(*zk2));
        candidate = *election.candidatePath();
    }

    /// 4b. `lost_copy_possible == true` + `SCHED-FENCE` loss:
    ///     first `multi` fails with `ZCONNECTIONLOSS` (`scmt_m_merge_before`), candidate is removed before the re-issued
    ///     `multi`, re-issued `multi` fails on `OpKind::SchedulerFence` with `lost_copy_possible == true` -> sets
    ///     `lost_scheduler_leadership`, checks guard == `Unchanged`, and terminates cleanly (`ABORTED`) without
    ///     exhausting retries.
    {
        auto zk = env.getter()();
        auto bs = Blobset::create(*zk, env.root, *env.registry, env.harness.table_uuid, "merge", "local", "");
        auto state = env.tailer->stateSnapshot();
        const UInt64 entries_before = env.logEntriesCount();

        std::atomic<size_t> gk_calls{0};
        MergeCommit::ZooKeeperGetter drop_candidate_before_reissue = [&]
        {
            const size_t call = ++gk_calls;
            if (call == 3)
                env.harness.writer_zk->remove(candidate);
            return std::make_shared<ZooKeeperWithFaultInjection>(env.harness.newSession().first);
        };

        FailPointInjection::enableFailPoint("scmt_m_merge_before");
        UInt64 observed_attempts = 0;
        const int err = scmt_test::errorCodeOf([&]
        {
            MergeCommit commit(
                env.makeMergeRequest(bs, state, {merged_late, u5}, "p", b1, b5, 3, scmt_test::makeUUID("m-lost-copy-sched"), candidate),
                drop_candidate_before_reissue, *env.tailer, /*max_retries=*/ 10);
            try
            {
                commit.run();
            }
            catch (...)
            {
                /// Terminated in 5 `get_zookeeper()` calls (buildOps + 2 multi tries + guard recheck + abandonOwn), well below `max_retries = 10`.
                observed_attempts = gk_calls.load();
                throw;
            }
        });
        EXPECT_EQ(err, ErrorCodes::ABORTED);
        EXPECT_EQ(observed_attempts, 5u);
        EXPECT_EQ(env.logEntriesCount(), entries_before);
        env.assertBlobsetAbandoned(bs);
        env.assertCleanCatalog();

        auto zk2 = env.getter()();
        ASSERT_TRUE(election.refresh(*zk2));
        candidate = *election.candidatePath();
    }

    /// 5. Concurrent `DROP PART` removes one source part -> missing `T/parts/{s_i}` -> `ABORTED` + blobset abandoned.
    {
        auto zk = env.getter()();
        auto bs = Blobset::create(*zk, env.root, *env.registry, env.harness.table_uuid, "merge", "local", "");
        const CatalogState stale_state = env.tailer->stateSnapshot();

        DropCommitRequest drop_req;
        drop_req.root = env.root;
        drop_req.table_root = env.paths.root;
        drop_req.kind = DropCommitRequest::Kind::Parts;
        drop_req.issuer_node = env.registry->nodeId();
        drop_req.issuer_incarnation = env.registry->incarnation();
        drop_req.commit_id = UUIDHelpers::generateV4();
        drop_req.parts.push_back(u6);
        DropCommit(std::move(drop_req), env.getter(), *env.tailer, /*max_retries=*/ 5).run();
        EXPECT_EQ(env.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);

        MergeCommit commit(
            env.makeMergeRequest(bs, stale_state, {u5, u6}, "p", b5, b6, 1, scmt_test::makeUUID("m-src-gone"), candidate),
            env.getter(), *env.tailer, /*max_retries=*/ 5);
        EXPECT_EQ(scmt_test::errorCodeOf([&] { commit.run(); }), ErrorCodes::ABORTED);
        env.assertBlobsetAbandoned(bs);
        env.assertCleanCatalog();
    }

    /// 6. Concurrent `DROP_RANGE` on partition "q" bumps `T/fences/q` (`FENCE-CHECK` failure) -> `ABORTED` + abandoned.
    {
        auto zk = env.getter()();
        auto bs = Blobset::create(*zk, env.root, *env.registry, env.harness.table_uuid, "merge", "local", "");
        const CatalogState stale_state = env.tailer->stateSnapshot();

        DropCommitRequest drop_req;
        drop_req.root = env.root;
        drop_req.table_root = env.paths.root;
        drop_req.kind = DropCommitRequest::Kind::Range;
        drop_req.partitions = {"q"};
        drop_req.issuer_node = env.registry->nodeId();
        drop_req.issuer_incarnation = env.registry->incarnation();
        drop_req.commit_id = UUIDHelpers::generateV4();
        DropCommit(std::move(drop_req), env.getter(), *env.tailer, /*max_retries=*/ 5).run();
        EXPECT_EQ(env.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);

        MergeCommit commit(
            env.makeMergeRequest(bs, stale_state, {merged_after_lost_cand}, "q", b3, b2b, 3, scmt_test::makeUUID("m-fenced"), candidate),
            env.getter(), *env.tailer, /*max_retries=*/ 5);
        EXPECT_EQ(scmt_test::errorCodeOf([&] { commit.run(); }), ErrorCodes::ABORTED);
        env.assertBlobsetAbandoned(bs);
        env.assertCleanCatalog();
    }

    /// 7. Stale `layout_version` (`LAYOUT-CHECK` failure) -> `ABORTED` + abandoned.
    {
        auto zk = env.getter()();
        auto bs = Blobset::create(*zk, env.root, *env.registry, env.harness.table_uuid, "merge", "local", "");
        CatalogState stale_state = env.tailer->stateSnapshot();

        /// Simulate a layout bump in Keeper so `check T/layout_version` fails while sources are untouched, then restore version 0.
        env.harness.writer_zk->set(env.paths.layoutVersion(), "1");
        SCOPE_EXIT({
            env.harness.writer_zk->remove(env.paths.layoutVersion());
            env.harness.writer_zk->create(env.paths.layoutVersion(), "", zkutil::CreateMode::Persistent);
        });

        MergeCommit commit(
            env.makeMergeRequest(bs, stale_state, {merged_late, u5}, "p", b1, b5, 3, scmt_test::makeUUID("m-layout"), candidate),
            env.getter(), *env.tailer, /*max_retries=*/ 5);
        EXPECT_EQ(scmt_test::errorCodeOf([&] { commit.run(); }), ErrorCodes::ABORTED);
        env.assertBlobsetAbandoned(bs);
    }
    env.assertCleanCatalog();

    /// 8. GC abandoned blobset before `M-MERGE` -> fails definitively with `ABORTED`.
    {
        auto zk = env.getter()();
        auto bs = Blobset::create(*zk, env.root, *env.registry, env.harness.table_uuid, "merge", "local", "");
        Coordination::Requests abandon_ops;
        abandon_ops.emplace_back(zkutil::makeSetRequest(CatalogPaths::blobsetPath(env.root, bs.id()), bs.recordWithState(BlobsetState::Abandoned, "gc"), 0));
        abandon_ops.emplace_back(zkutil::makeRemoveRequest(CatalogPaths::blobsetRefsPath(env.root, bs.id()), -1));
        env.harness.writer_zk->multi(abandon_ops);

        const auto state = env.tailer->stateSnapshot();
        MergeCommit commit(
            env.makeMergeRequest(bs, state, {merged_late, u5}, "p", b1, b5, 3, scmt_test::makeUUID("m-gc-abandon"), candidate),
            env.getter(), *env.tailer, /*max_retries=*/ 5);
        EXPECT_EQ(scmt_test::errorCodeOf([&] { commit.run(); }), ErrorCodes::ABORTED);
        env.assertCleanCatalog();
    }

    /// 9. Missing `CHECK_NOT_EXISTS` feature refuses `M-MERGE` on an unfenced partition and abandons blobset.
    {
        auto zk = env.getter()();
        auto bs = Blobset::create(*zk, env.root, *env.registry, env.harness.table_uuid, "merge", "local", "");
        const auto state = env.tailer->stateSnapshot();
        env.harness.features->disable(KeeperFeatureFlag::CHECK_NOT_EXISTS);
        SCOPE_EXIT({ env.harness.features->enableAll(); });

        MergeCommit commit(
            env.makeMergeRequest(bs, state, {merged_late, u5}, "p", b1, b5, 3, scmt_test::makeUUID("m-nofeat"), candidate),
            env.getter(), *env.tailer, /*max_retries=*/ 5);
        EXPECT_EQ(scmt_test::errorCodeOf([&] { commit.run(); }), ErrorCodes::SUPPORT_IS_DISABLED);
        env.harness.features->enableAll();
        env.assertBlobsetAbandoned(bs);
        env.assertCleanCatalog();
    }
}
