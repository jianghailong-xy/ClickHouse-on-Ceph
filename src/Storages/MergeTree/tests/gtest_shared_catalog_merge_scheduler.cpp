#include <Storages/MergeTree/Compaction/MergePredicates/SharedCatalogMergePredicate.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/SharedCatalogPartsCollector.h>
#include <Storages/MergeTree/MergeTreeDataPartTTLInfo.h>
#include <Storages/MergeTree/SharedCatalog/AlterCommit.h>
#include <Storages/MergeTree/SharedCatalog/AttachCommit.h>
#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogBackup.h>
#include <Storages/MergeTree/SharedCatalog/CatalogChecker.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/DropCommit.h>
#include <Storages/MergeTree/SharedCatalog/InsertCommit.h>
#include <Storages/MergeTree/SharedCatalog/LeaderElection.h>
#include <Storages/MergeTree/SharedCatalog/MergeAssignment.h>
#include <Storages/MergeTree/SharedCatalog/MergeCommit.h>
#include <Storages/MergeTree/SharedCatalog/MergeScheduler.h>
#include <Storages/MergeTree/SharedCatalog/MergeWorker.h>
#include <Storages/MergeTree/SharedCatalog/MultiStepOperation.h>
#include <Storages/MergeTree/SharedCatalog/MutationCommit.h>
#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>
#include <Storages/MergeTree/SharedCatalog/OperationCommit.h>
#include <Storages/MergeTree/SharedCatalog/OwnerSelfCleanup.h>
#include <Storages/MergeTree/SharedCatalog/PatchCommit.h>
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
#include <DataTypes/DataTypesNumber.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <base/scope_guard.h>

#include <gtest/gtest.h>

#include <fmt/ranges.h>

#include <array>
#include <atomic>
#include <condition_variable>
#include <future>
#include <cstring>
#include <mutex>
#include <limits>
#include <thread>

using namespace DB;
using namespace DB::SharedCatalog;

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int BACKUP_NOT_FOUND;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int SCMT_OPERATION_ABANDONED;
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
    String serving_node = "sched-node-1";
    std::optional<NodeRegistry> registry;
    std::unique_ptr<CatalogLogTailer> tailer;
    std::unique_ptr<CatalogLeaderElection> election;
    MergeScheduler scheduler{harness.catalog_root, harness.table_paths, getLogger("MergeSchedulerTest")};
    LoggerPtr log = getLogger("MergeSchedulerTest");

    SchedulerEnv() { initialize(); }

    /// A second table in the catalog of `other`, served by another node.
    explicit SchedulerEnv(const SchedulerEnv & other) : harness(other.harness, "table-2"), serving_node("sched-node-2") { initialize(); }

    void initialize()
    {
        auto raw_getter = getter();
        CatalogNode::bootstrap(raw_getter, root);
        registry.emplace(root, serving_node, "proc-1", "host", "query");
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
        return [](const CatalogState & state, const MergeQueueUsage & usage) -> std::optional<MergeAssignment>
        {
            MapWithMemoryTracking<String, VectorWithMemoryTracking<const CatalogPartRecord *>> by_partition;
            for (const auto & [uuid, record] : state.activeParts())
            {
                if (!usage.sources.contains(uuid) && !usage.applied_patches.contains(uuid) && !usage.skipped.contains(uuid))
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

    /// The default owner timeout never makes an owner dead by its heartbeat, only by its node record.
    MergeSchedulerRoundResult round(size_t max_queue = 10, Int64 owner_timeout_ms = std::numeric_limits<Int64>::max())
    {
        EXPECT_EQ(tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        return scheduler.runRound(
            *leader_zk, tailer->stateSnapshot(), election->fence(), allPartsOfOnePartition(), max_queue, 4, owner_timeout_ms);
    }

    /// `M-GC-CLOCK` as the GC leader writes it: a `set` of `R/gc/clock`, whose `mtime` is the Keeper time.
    Int64 tickClock() const
    {
        Coordination::Stat stat;
        harness.writer_zk->set(CatalogPaths::gcClockPath(root), "format version: 1\nleader: test\n", -1, &stat);
        return stat.mtime;
    }

    Int64 nodeMtime(const String & node_id) const
    {
        Coordination::Stat stat;
        harness.writer_zk->get(CatalogPaths::nodePath(root, node_id), &stat);
        return stat.mtime;
    }

    QueuedMergeAssignments queue() const
    {
        auto session = zk();
        return listMergeQueue(*session, paths);
    }

    int32_t queueVersion() const
    {
        int32_t version = -1;
        listMergeQueue(*zk(), paths, &version);
        return version;
    }

    void assertCleanCatalog() const
    {
        /// Nothing publishes a snapshot here, so the store stays empty.
        const scmt_test::TempDirGuard dir("scmt_check");
        const auto meta_store = createPlainCatalogMetaStore(
            std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("test_disk", dir.path.string(), false)), "scmt/");
        auto session = harness.newSession().first;
        const auto violations = checkCatalog(*session, *meta_store, root, harness.table_uuid);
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
    MergeCommitResult commitClaim(const MergeClaim & claim, std::optional<String> candidate, const NodeRegistry * owner = nullptr)
    {
        const NodeRegistry & committer = owner ? *owner : *registry;
        const auto & a = claim.assignment;
        CatalogPartRecord res;
        res.part_uuid = UUIDHelpers::generateV4();
        res.partition_id = a.partition_id;
        const auto state = tailer->stateSnapshot();
        const auto * first_source = state.findActivePart(a.source_parts.at(0));
        res.kind = first_source ? first_source->kind : CatalogPartKind::Regular;
        res.has_explicit_range = true;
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
        res.data_version = res.kind == CatalogPartKind::Patch ? res.max_block : std::max(res.min_block, a.result_data_version);
        res.blobsets.push_back(claim.blobset->id());
        const bool is_mutation = a.type == MergeAssignmentType::Mutate;
        if (is_mutation)
        {
            /// The result has the level of its source and refers to the blobs of the source it reuses.
            const auto & source = *state.findActivePart(a.source_parts.at(0));
            res.level = source.level;
            res.data_version = a.mutation_version;
            res.blobsets.insert(res.blobsets.end(), source.blobsets.begin(), source.blobsets.end());
        }
        res.rows = 20;
        res.bytes = 200;
        res.storage_type = CatalogPartStorageType::PlainObject;
        res.creation_time_sec = 2000;
        res.manifest_blobset = claim.blobset->id();
        res.manifest_checksum = 0x55AA;
        MergeCommitRequest request{
            .root = root,
            .paths = paths,
            .blobset = *claim.blobset,
            .owner_node = committer.nodeId(),
            .owner_incarnation = committer.incarnation(),
            .basis = a.commitBasis(),
            .commit_id = UUIDHelpers::generateV4(),
            .source_parts = a.source_parts,
            .applied_patches = a.applied_patches,
            .base_partition_id = a.base_partition_id,
            .result_part = std::move(res),
            .replace_kind = is_mutation ? CatalogReplaceKind::Mutate : CatalogReplaceKind::Merge,
            .scheduler_candidate_path = std::move(candidate),
            .assignment_name = claim.name,
        };
        MergeCommit commit(std::move(request), getter(), *tailer, /*max_retries=*/ 5);
        auto result = commit.run();
        EXPECT_EQ(tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        return result;
    }

    MutationCommitRequest mutationRequest(const String & commands) const
    {
        return {
            .table_root = paths.root,
            .issuer_node = registry->nodeId(),
            .issuer_incarnation = registry->incarnation(),
            .commit_id = UUIDHelpers::generateV4(),
            .commands = commands,
        };
    }

    /// The scope of a mutation of one partition, or of the whole table if `partition_id` is empty.
    static CatalogMutationScope mutationScope(const String & partition_id)
    {
        if (partition_id.empty())
            return {};
        return {.kind = CatalogMutationScopeKind::Partitions, .partition_ids = {partition_id}};
    }

    /// `M-MUTATION`. The default commands are not parsed by the catalog.
    MutationCommitResult mutate(const String & commands = "UPDATE k = k + 1 WHERE 1", const String & partition_id = "")
    {
        const auto result = MutationCommit(
            mutationRequest(commands), getter(), *tailer, [&](const CatalogState &) { return mutationScope(partition_id); }, 5).run();
        EXPECT_EQ(tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        return result;
    }

    /// `M-ALTER` with a plan that appends `suffix` to the metadata of the basis.
    AlterCommit alterCommit(CatalogLogTailer & with_tailer, const String & suffix, bool layout_changing, const String & conversion = "",
        size_t * plans = nullptr) const
    {
        AlterCommitRequest request
        {
            .table_root = paths.root,
            .issuer_node = registry->nodeId(),
            .issuer_incarnation = registry->incarnation(),
            .commit_id = UUIDHelpers::generateV4(),
        };
        const auto plan = [=](const CatalogState & state) -> std::optional<AlterPlan>
        {
            if (plans)
                ++*plans;
            return AlterPlan{.metadata = state.metadata() + suffix, .layout_changing = layout_changing, .conversion_commands = conversion};
        };
        return AlterCommit(std::move(request), getter(), with_tailer, plan, /*max_retries=*/ 5);
    }

    AlterCommitResult alter(const String & suffix, bool layout_changing, const String & conversion = "")
    {
        const auto result = alterCommit(*tailer, suffix, layout_changing, conversion).run();
        EXPECT_EQ(tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        return result;
    }

    /// The versions of `T/metadata`, `T/layout_version` and `T/mutation_fence`, which the applied state must have too.
    std::array<UInt64, 3> alterVersions() const
    {
        std::array<UInt64, 3> result{};
        for (size_t i = 0; const auto & path : {paths.metadata(), paths.layoutVersion(), paths.mutationFence()})
        {
            Coordination::Stat stat;
            harness.writer_zk->get(path, &stat);
            result[i++] = static_cast<UInt64>(stat.version);
        }
        const auto state = tailer->stateSnapshot();
        EXPECT_EQ(result, (std::array<UInt64, 3>{state.metadataVersion(), state.layoutVersion(), state.mutationFenceVersion()}));
        return result;
    }

    void kill(UInt64 mutation_version)
    {
        commitKillMutation(mutationRequest(""), mutation_version, *tailer->appliedPosition(), getter(), 5, log);
        EXPECT_EQ(tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
    }

    static String patchPartition(const String & partition_id)
    {
        return "patch-0123456789abcdef0123456789abcdef-" + partition_id;
    }

    /// `M-PATCH` of one patch part per partition, computed at `basis`.
    PatchCommitResult patch(const String & seed, const Strings & partitions, const CatalogCommitBasis & basis, UUID * blobset_id = nullptr)
    {
        auto session = zk();
        auto bs = Blobset::create(*session, root, *registry, harness.table_uuid, "patch", "local", "");
        if (blobset_id)
            *blobset_id = bs.id();
        PatchCommitRequest request{
            .root = root,
            .paths = paths,
            .blobset = bs,
            .owner_node = registry->nodeId(),
            .owner_incarnation = registry->incarnation(),
            .basis = basis,
            .commit_id = UUIDHelpers::generateV4(),
            .parts = {},
        };
        for (const auto & partition : partitions)
        {
            CatalogPartRecord record;
            record.part_uuid = scmt_test::makeUUID(seed + "-" + partition);
            record.partition_id = patchPartition(partition);
            record.kind = CatalogPartKind::Patch;
            record.has_explicit_range = true;
            record.min_block = record.max_block = record.data_version = patchVersionAt(basis.position);
            record.storage_type = CatalogPartStorageType::PlainObject;
            record.manifest_blobset = bs.id();
            record.blobsets.push_back(bs.id());
            record.rows = 1;
            record.bytes = 10;
            record.creation_time_sec = 1000;
            request.parts.push_back(std::move(record));
        }
        auto result = PatchCommit(std::move(request), getter(), *tailer, /*max_retries=*/ 5).run();
        EXPECT_EQ(tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        return result;
    }

    /// The same at the applied position; returns the UUID of the patch part of `partition`.
    UUID patchNow(const String & seed, const String & partition)
    {
        EXPECT_TRUE(patch(seed, {partition}, tailer->stateSnapshot().commitBasis()).position.has_value());
        return scmt_test::makeUUID(seed + "-" + partition);
    }

    /// `M-OP-START` of a restore.
    std::unique_ptr<MultiStepOperation> startRestore() const
    {
        MultiStepOperation::StartRequest request;
        request.owner = registry->owner();
        request.own_records = registry->ownRecords();
        return MultiStepOperation::start(root, harness.table_uuid, request, getter(), {}, log);
    }

    /// GC abandons the operation at `op_path` when its owner has written the state `when` and reads the record: the operation gets a
    /// getter that does it.
    std::function<ZooKeeperWithFaultInjectionPtr()> abandoningGetter(std::shared_ptr<String> op_path, OperationState when) const
    {
        return [this, op_path, when]()
        {
            String data;
            if (!op_path->empty() && harness.writer_zk->tryGet(*op_path, data))
            {
                auto record = OperationRecord::parse(data);
                if (record.state == when)
                {
                    record.state = OperationState::Abandoned;
                    record.reason = "owner dead";
                    harness.writer_zk->set(*op_path, record.serialize());
                }
            }
            return zk();
        };
    }

    /// `M-OP-PIN` of `ATTACH PARTITION FROM` in this table, and `M-OP-REF` of `blobsets`.
    std::unique_ptr<MultiStepOperation> pinAttach(
        const VectorWithMemoryTracking<UUID> & blobsets, MultiStepOperation::ZooKeeperGetter get_zookeeper = {}) const
    {
        MultiStepOperation::PinRequest request;
        request.owner = registry->owner();
        request.own_records = registry->ownRecords();
        request.applied_position = tailer->appliedPosition().value();
        auto operation = MultiStepOperation::pin(
            root, harness.table_uuid, request, get_zookeeper ? std::move(get_zookeeper) : getter(), {}, log);
        operation->reference(blobsets);
        return operation;
    }

    std::unique_ptr<MultiStepOperation> startCopy(MultiStepOperation::ZooKeeperGetter get_zookeeper = {}) const
    {
        MultiStepOperation::StartRequest request;
        request.kind = OperationKind::Copy;
        request.owner = registry->owner();
        request.own_records = registry->ownRecords();
        return MultiStepOperation::start(
            root, harness.table_uuid, request, get_zookeeper ? std::move(get_zookeeper) : getter(), {}, log);
    }

    /// `M-OP-COMMIT-ATTACH` into this table of one part that refers to `source_blobsets`.
    OperationCommitResult commitAttach(
        MultiStepOperation & operation, const String & seed, const VectorWithMemoryTracking<UUID> & source_blobsets, UUID * blobset_id = nullptr)
    {
        auto bs = Blobset::create(*zk(), root, *registry, harness.table_uuid, "attach", "local", "");
        if (blobset_id)
            *blobset_id = bs.id();
        CatalogPartRecord record;
        record.part_uuid = scmt_test::makeUUID(seed);
        record.partition_id = "1";
        record.storage_type = CatalogPartStorageType::PlainObject;
        record.manifest_blobset = bs.id();
        record.blobsets.push_back(bs.id());
        record.blobsets.insert(record.blobsets.end(), source_blobsets.begin(), source_blobsets.end());
        record.rows = 1;
        record.bytes = 10;
        record.creation_time_sec = 1000;
        OperationCommitRequest request{
            .root = root,
            .paths = paths,
            .owner_node = registry->nodeId(),
            .owner_incarnation = registry->incarnation(),
            .basis = tailer->stateSnapshot().commitBasis(),
            .commit_id = UUIDHelpers::generateV4(),
            .source_table = harness.table_uuid,
            .operation_id = operation.id(),
            .replace = false,
            .move = {},
            .partitions = {},
            .blobset = bs,
            .parts = {std::move(record)},
        };
        return OperationCommit(std::move(request), operation, getter(), *tailer, /*max_retries=*/ 5).run();
    }

    /// Batch `batch` of a restore with one part per partition, at level 3. `extra_blobsets` belong to the in-place backup.
    AttachCommitResult attach(
        MultiStepOperation & operation, UInt64 batch, const String & seed, const Strings & partitions, const CatalogCommitBasis & basis,
        std::optional<AttachCommitRequest::InPlaceBackup> backup = {}, const VectorWithMemoryTracking<UUID> & extra_blobsets = {}, UUID * blobset_id = nullptr)
    {
        auto session = zk();
        auto bs = Blobset::create(*session, root, *registry, harness.table_uuid, "restore", "local", "");
        if (blobset_id)
            *blobset_id = bs.id();
        AttachCommitRequest request{
            .root = root,
            .paths = paths,
            .blobset = bs,
            .owner_node = registry->nodeId(),
            .owner_incarnation = registry->incarnation(),
            .basis = basis,
            .commit_id = UUIDHelpers::generateV4(),
            .parts = {},
            .in_place_backup = backup,
            .copied_table = {},
            .replace = false,
            .partitions = {},
        };
        for (const auto & partition : partitions)
        {
            CatalogPartRecord record;
            record.part_uuid = scmt_test::makeUUID(seed + "-" + partition);
            record.partition_id = partition;
            record.level = 3;
            record.storage_type = CatalogPartStorageType::PlainObject;
            record.manifest_blobset = bs.id();
            record.blobsets.push_back(bs.id());
            record.blobsets.insert(record.blobsets.end(), extra_blobsets.begin(), extra_blobsets.end());
            record.rows = 1;
            record.bytes = 10;
            record.creation_time_sec = 1000;
            request.parts.push_back(std::move(record));
        }
        auto result = AttachCommit(std::move(request), operation, batch, getter(), *tailer, /*max_retries=*/ 5).run();
        EXPECT_EQ(tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        return result;
    }

    /// `M-DROP-RANGE` of `partitions`, or of the whole table if there are none.
    void dropRange(const VectorWithMemoryTracking<String> & partitions)
    {
        DropCommitRequest range;
        range.kind = DropCommitRequest::Kind::Range;
        range.root = root;
        range.table_root = paths.root;
        range.issuer_node = registry->nodeId();
        range.issuer_incarnation = registry->incarnation();
        range.commit_id = UUIDHelpers::generateV4();
        range.table_wide = partitions.empty();
        range.partitions = partitions;
        DropCommit(std::move(range), getter(), *tailer, 5).run();
        EXPECT_EQ(tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
    }

    /// `M-PART-DROP` of one part, without an assignment.
    void dropPart(const UUID & part)
    {
        DropCommitRequest request;
        request.kind = DropCommitRequest::Kind::Parts;
        request.root = root;
        request.table_root = paths.root;
        request.issuer_node = registry->nodeId();
        request.issuer_incarnation = registry->incarnation();
        request.commit_id = UUIDHelpers::generateV4();
        request.parts = {part};
        DropCommit(std::move(request), getter(), *tailer, 5).run();
        EXPECT_EQ(tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
    }

    size_t logEntries() const { return harness.writer_zk->getChildren(paths.log()).size(); }

    /// The first active part below the version of the last pending mutation, mutated to that version.
    static MergeScheduler::Selector partsToMutate()
    {
        return [](const CatalogState & state, const MergeQueueUsage & usage) -> std::optional<MergeAssignment>
        {
            if (state.pendingMutations().empty())
                return std::nullopt;
            const auto & mutation = state.pendingMutations().rbegin()->second;
            const CatalogPartRecord * source = nullptr;
            for (const auto & [uuid, record] : state.activeParts())
            {
                if (!usage.sources.contains(uuid) && record.data_version < mutation.version && (!source || record.min_block < source->min_block))
                    source = &record;
            }
            if (!source)
                return std::nullopt;
            MergeAssignment assignment;
            assignment.type = MergeAssignmentType::Mutate;
            assignment.mutation_version = mutation.version;
            assignment.partition_id = source->partition_id;
            assignment.base_partition_id = source->partition_id;
            assignment.result_part_name = "mutated";
            assignment.source_parts.push_back(source->part_uuid);
            return assignment;
        };
    }

    MergeSchedulerRoundResult mutationRound(size_t max_mutations, size_t max_queue = 10, UInt64 max_merge_attempts = 0)
    {
        EXPECT_EQ(tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        return scheduler.runRound(
            *leader_zk, tailer->stateSnapshot(), election->fence(), allPartsOfOnePartition(), max_queue, 4,
            std::numeric_limits<Int64>::max(), max_merge_attempts, partsToMutate(), max_mutations);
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
    a.result_part_name = "202401_1_5_1";
    a.source_parts = {scmt_test::makeUUID("s1"), scmt_test::makeUUID("s2")};
    a.applied_patches = {scmt_test::makeUUID("x1"), scmt_test::makeUUID("x2")};
    a.result_data_version = 41;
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
    EXPECT_TRUE(data.starts_with("format version: 3\ntype: TTL\n"));
    EXPECT_NE(data.find("\nrange fence: 7\n"), String::npos);
    EXPECT_NE(data.find("\nlayout version: 3\n"), String::npos);
    const auto parsed = MergeAssignment::parse(data);
    EXPECT_EQ(parsed.serialize(), data);
    EXPECT_EQ(parsed.source_parts, a.source_parts);
    EXPECT_EQ(parsed.applied_patches, a.applied_patches);
    EXPECT_EQ(parsed.result_data_version, 41u);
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
    other_version.replace(0, String("format version: 3").size(), "format version: 2");
    EXPECT_EQ(errorCodeOf([&] { MergeAssignment::parse(other_version); }), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(errorCodeOf([&] { MergeAssignment::parse(data + "x"); }), ErrorCodes::CORRUPTED_DATA);
    /// Reserved since a bucket is not a partition (`P4.2`).
    String with_bucket = data;
    with_bucket.replace(with_bucket.find("\nbucket: 0\n"), String("\nbucket: 0\n").size(), "\nbucket: 1\n");
    EXPECT_EQ(errorCodeOf([&] { MergeAssignment::parse(with_bucket); }), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(errorCodeOf([&] { MergeAssignment::parse(data.substr(0, data.size() / 2)); }), ErrorCodes::CORRUPTED_DATA);
    String owner_without_blobset = data;
    const auto pos = owner_without_blobset.find("blobset: ");
    owner_without_blobset.replace(pos, owner_without_blobset.find('\n', pos) - pos, "blobset: none");
    EXPECT_EQ(errorCodeOf([&] { MergeAssignment::parse(owner_without_blobset); }), ErrorCodes::CORRUPTED_DATA);

    EXPECT_EQ(parseAssignmentSequence("assignment-0000000012"), std::optional<UInt64>(12));
    EXPECT_FALSE(parseAssignmentSequence("assignment-").has_value());
    EXPECT_FALSE(parseAssignmentSequence("candidate-0000000001").has_value());
}

/// Exponential backoff of a failed assignment (work item `P2.4`, design section 8.4).
TEST(SharedCatalogMergeScheduler, FailureBackoff)
{
    EXPECT_EQ(mergeFailureBackoffMs(1, 1000, 60000), 1000u);
    EXPECT_EQ(mergeFailureBackoffMs(2, 1000, 60000), 2000u);
    EXPECT_EQ(mergeFailureBackoffMs(3, 1000, 60000), 4000u);
    EXPECT_EQ(mergeFailureBackoffMs(10, 1000, 60000), 60000u);
    EXPECT_EQ(mergeFailureBackoffMs(1, 0, 60000), 0u);
    EXPECT_EQ(mergeFailureNotBeforeMs(2, 5000, 1000, 60000), 7000u);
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

/// After `max_merge_attempts` failed attempts the scheduler cancels the assignment and excludes the partition until
/// its active parts change (work item `P2.4`, design section 8.4, protocol section 11.5 `M-CANCEL`).
TEST(SharedCatalogMergeScheduler, CancelsAfterMaxMergeAttempts)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");
    env.insertPart("a2", "1");
    env.round();
    ASSERT_EQ(env.queue().size(), 1u);

    auto fail_once = [&]
    {
        auto queued = env.queue().at(0);
        auto claim = env.claim(*env.registry, queued);
        ASSERT_TRUE(claim.has_value());
        auto session = env.zk();
        EXPECT_EQ(releaseMergeClaim(*session, env.root, env.paths, queued.name, env.registry->owner(), claim->blobset->id(), "boom", 0),
            MergeReleaseResult::Released);
        claim.reset();
    };
    fail_once();
    fail_once();
    EXPECT_EQ(env.queue().at(0).assignment.attempts, 2u);
    EXPECT_EQ(env.queue().at(0).assignment.last_exception, "boom");

    EXPECT_EQ(env.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
    const auto cancelled = env.scheduler.runRound(
        *env.leader_zk, env.tailer->stateSnapshot(), env.election->fence(), SchedulerEnv::allPartsOfOnePartition(), 10, 4,
        std::numeric_limits<Int64>::max(), /*max_merge_attempts=*/ 2);
    EXPECT_EQ(cancelled.cancelled, 1u);
    EXPECT_TRUE(env.queue().empty());

    /// The same parts are not assigned again while the partition is excluded.
    const auto skipped = env.scheduler.runRound(
        *env.leader_zk, env.tailer->stateSnapshot(), env.election->fence(), SchedulerEnv::allPartsOfOnePartition(), 10, 4,
        std::numeric_limits<Int64>::max(), /*max_merge_attempts=*/ 2);
    EXPECT_EQ(skipped.assigned, 0u);
    EXPECT_TRUE(env.queue().empty());

    /// A new part of the partition lifts the exclusion.
    env.insertPart("a3", "1");
    const auto again = env.scheduler.runRound(
        *env.leader_zk, env.tailer->stateSnapshot(), env.election->fence(), SchedulerEnv::allPartsOfOnePartition(), 10, 4,
        std::numeric_limits<Int64>::max(), /*max_merge_attempts=*/ 2);
    EXPECT_EQ(again.assigned, 1u);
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
        ASSERT_TRUE(assignMerges(*session, env.paths, env.election->fence(), env.queueVersion(), {duplicate}).has_value());
    }
    ASSERT_EQ(env.queue().size(), 2u);

    /// A scheduler whose applied state is behind the basis of an assignment does nothing (design section 8.4).
    const auto lagging = env.scheduler.runRound(
        *env.leader_zk, old_state, env.election->fence(), SchedulerEnv::allPartsOfOnePartition(), 10, 4, std::numeric_limits<Int64>::max());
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
        const auto names = assignMerges(*session, env.paths, env.election->fence(), env.queueVersion(), {other});
        ASSERT_TRUE(names.has_value());
        const auto claim = env.claim(*env.registry, *readMergeAssignment(*session, env.paths, names->at(0)));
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
    EXPECT_EQ(errorCodeOf([&] { assignMerges(*session, env.paths, fence, env.queueVersion(), {queued.assignment}); }), ErrorCodes::ABORTED);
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
    EXPECT_TRUE(env.registry->ownRecords()->isAttemptTracked(claim->blobset->id()));
    EXPECT_EQ(env.blobsetState(claim->blobset->id()), "W");
    {
        auto session = env.zk();
        const auto current = readMergeAssignment(*session, env.paths, queued.name);
        ASSERT_TRUE(current.has_value());
        EXPECT_EQ(current->version, claim->version);
        EXPECT_TRUE(current->assignment.isOwnedBy(env.registry->owner()));
        EXPECT_EQ(current->assignment.blobset, claim->blobset->id());
        EXPECT_EQ(current->assignment.owner_attempt, 1u);
        EXPECT_TRUE(session->exists(CatalogPaths::nodeAttemptPath(env.root, env.registry->nodeId(), claim->blobset->id())));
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
        EXPECT_EQ(releaseMergeClaim(*session, env.root, env.paths, queued.name, env.registry->owner(), claim->blobset->id(), "boom", 0),
            MergeReleaseResult::Released);
        EXPECT_EQ(releaseMergeClaim(*session, env.root, env.paths, queued.name, env.registry->owner(), claim->blobset->id(), "boom", 0),
            MergeReleaseResult::Nothing);
        const auto current = readMergeAssignment(*session, env.paths, queued.name);
        ASSERT_TRUE(current.has_value());
        EXPECT_FALSE(current->assignment.isClaimed());
        EXPECT_EQ(current->assignment.attempts, 1u);
        EXPECT_EQ(current->assignment.last_exception, "boom");
    }
    EXPECT_EQ(env.blobsetState(claim->blobset->id()), "A");
    claim.reset();

    /// Claimed again (attempt 2) and committed with `SCHED-FENCE` and the removal of the assignment.
    auto again = env.claim(*env.registry, env.queue().at(0));
    ASSERT_TRUE(again.has_value());
    EXPECT_EQ(again->assignment.owner_attempt, 2u);
    env.commitClaim(*again, env.election->candidatePath());
    EXPECT_TRUE(env.queue().empty());
    EXPECT_EQ(env.blobsetState(again->blobset->id()), "C");
    EXPECT_EQ(env.tailer->stateSnapshot().activeParts().size(), 1u);
    /// Nothing is left to release after the commit.
    {
        auto session = env.zk();
        EXPECT_EQ(releaseMergeClaim(*session, env.root, env.paths, queued.name, env.registry->owner(), again->blobset->id(), "late", 0),
            MergeReleaseResult::Nothing);
    }
    EXPECT_EQ(env.blobsetState(again->blobset->id()), "C");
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
    EXPECT_EQ(env.blobsetState(dead_claim->blobset->id()), "W");
}

/// Unknown outcomes of the scheduler's writes (protocol sections 3.7 and 11.5, work item `P2.9`): the round fails, and the
/// next one reads the queue, issues again what did not apply, and does not repeat what did.
TEST(SharedCatalogMergeScheduler, UnknownOutcomesOfQueueWrites)
{
    SCOPE_EXIT({ FailPointInjection::disableAllFailPoints(); });
    for (const bool applied : {false, true})
    {
        const String suffix = applied ? "_after" : "_before";
        SchedulerEnv env;
        const auto lose_round = [&](const String & write)
        {
            FailPointInjection::enableFailPoint("scmt_m_" + write + suffix);
            EXPECT_THROW(env.round(), Coordination::Exception) << write << suffix;
        };

        env.insertPart("a1", "1");
        env.insertPart("a2", "1");
        lose_round("assign");
        ASSERT_EQ(env.queue().size(), applied ? 1u : 0u);
        EXPECT_EQ(env.round().assigned, applied ? 0u : 1u);
        ASSERT_EQ(env.queue().size(), 1u);

        NodeRegistry worker(env.root, "worker-node", "worker-proc-1", "host", "merge");
        worker.start(env.getter());
        const auto dead_claim = env.claim(worker, env.queue()[0]);
        ASSERT_TRUE(dead_claim.has_value());
        NodeRegistry restarted(env.root, "worker-node", "worker-proc-2", "host", "merge");
        restarted.start(env.getter());
        lose_round("reassign");
        EXPECT_EQ(env.queue().at(0).assignment.isClaimed(), !applied);
        EXPECT_EQ(env.round().reassigned, applied ? 0u : 1u);
        /// Once: an attempt that is counted twice would use up `max_merge_attempts`.
        EXPECT_EQ(env.queue().at(0).assignment.attempts, 1u);

        env.dropRange({"1"});
        lose_round("cancel");
        EXPECT_EQ(env.queue().size(), applied ? 0u : 1u);
        EXPECT_EQ(env.round().cancelled, applied ? 0u : 1u);
        EXPECT_TRUE(env.queue().empty());

        /// The old owner finds its assignment gone and its sources dropped: it cannot commit.
        EXPECT_ANY_THROW(env.commitClaim(*dead_claim, std::nullopt, &worker));
        EXPECT_TRUE(env.tailer->stateSnapshot().activeParts().empty());
        env.assertCleanCatalog();
    }
}

/// `M-REASSIGN` on heartbeat timeout (work item `P2.3`, design section 8.3, protocol section 8.4): a claim whose owner
/// stopped heartbeating is reassigned once its heartbeat is older than the owner timeout against the Keeper time of the
/// last GC round; a claim whose owner heartbeats stays. Keeper time only: a clock that did not move reassigns nothing.
TEST(SharedCatalogMergeScheduler, ReassignsOnHeartbeatTimeout)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");
    env.insertPart("a2", "1");
    env.insertPart("b1", "2");
    env.insertPart("b2", "2");
    env.round();
    const auto queue = env.queue();
    ASSERT_EQ(queue.size(), 2u);

    NodeRegistry silent(env.root, "silent-node", "silent-proc", "host", "merge");
    silent.start(env.getter());
    auto silent_claim = env.claim(silent, queue[0]);
    ASSERT_TRUE(silent_claim.has_value());
    auto live_claim = env.claim(*env.registry, queue[1]);
    ASSERT_TRUE(live_claim.has_value());

    constexpr Int64 timeout_ms = 300;
    const Int64 silent_mtime = env.nodeMtime("silent-node");

    /// The clock right after the heartbeat: both owners alive.
    const Int64 fresh_clock = env.tickClock();
    ASSERT_LE(fresh_clock - silent_mtime, timeout_ms);
    EXPECT_EQ(env.round(10, timeout_ms).reassigned, 0u);

    /// Keeper time passes beyond the timeout of the silent owner's last heartbeat. The local clock decides nothing: the
    /// loop waits until the Keeper time of `R/gc/clock` shows it.
    while (env.tickClock() - silent_mtime <= timeout_ms)
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    /// The live owner heartbeats, then the GC leader writes the clock: its heartbeat is fresh against that clock.
    env.registry->heartbeat(env.getter());
    const Int64 clock = env.tickClock();
    ASSERT_GT(clock - silent_mtime, timeout_ms);
    ASSERT_LE(clock - env.nodeMtime(env.registry->nodeId()), timeout_ms);

    /// A scheduler with a longer timeout still sees the silent owner alive.
    EXPECT_EQ(env.round(10, std::numeric_limits<Int64>::max()).reassigned, 0u);

    const auto result = env.round(10, timeout_ms);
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

    /// The silent owner's lease is lost; the live one keeps its lease.
    EXPECT_TRUE(MergeWorker::leaseLostReason(*session, env.paths, queue[0].name, silent.owner(), silent_claim->blobset->id()).has_value());
    EXPECT_FALSE(MergeWorker::leaseLostReason(*session, env.paths, queue[1].name, env.registry->owner(), live_claim->blobset->id()).has_value());

    /// The silent owner heartbeats again: it is alive, but its claim is gone, and nothing is reassigned twice.
    silent.heartbeat(env.getter());
    env.tickClock();
    EXPECT_EQ(env.round(10, timeout_ms).reassigned, 0u);
}

/// What a node does for the merges of a table (work item `P2.3`, design section 8.1): with `'local'` the scheduler leader
/// among the query nodes executes in its leader role; with `'service'` the merge nodes schedule and execute without a
/// leader fence, and query nodes do nothing.
TEST(SharedCatalogMergeWorker, Roles)
{
    EXPECT_EQ(parseMergesExecutor("local"), MergesExecutor::Local);
    EXPECT_EQ(parseMergesExecutor("service"), MergesExecutor::Service);
    EXPECT_NE(errorCodeOf([] { parseMergesExecutor("remote"); }), 0);

    const auto local_query = MergeExecutionRole::of(MergesExecutor::Local, /*merge_worker_node=*/ false, /*scheduler_eligible=*/ true);
    EXPECT_TRUE(local_query.schedules);
    EXPECT_TRUE(local_query.executes);
    EXPECT_TRUE(local_query.executes_as_leader);
    EXPECT_FALSE(MergeExecutionRole::of(MergesExecutor::Local, false, false).any());
    EXPECT_FALSE(MergeExecutionRole::of(MergesExecutor::Local, true, true).any());

    EXPECT_FALSE(MergeExecutionRole::of(MergesExecutor::Service, false, true).any());
    const auto service_worker = MergeExecutionRole::of(MergesExecutor::Service, true, true);
    EXPECT_TRUE(service_worker.schedules);
    EXPECT_TRUE(service_worker.executes);
    EXPECT_FALSE(service_worker.executes_as_leader);
    /// A merge node that is not eligible as the scheduler is still a worker.
    const auto plain_worker = MergeExecutionRole::of(MergesExecutor::Service, true, false);
    EXPECT_FALSE(plain_worker.schedules);
    EXPECT_TRUE(plain_worker.executes);
}

/// The assignments a worker may claim, in the order it tries them (design section 8.5).
TEST(SharedCatalogMergeWorker, Claimable)
{
    const auto make = [](String name, UInt64 priority, String partition)
    {
        QueuedMergeAssignment queued;
        queued.name = std::move(name);
        queued.assignment.priority = priority;
        queued.assignment.partition_id = std::move(partition);
        return queued;
    };
    QueuedMergeAssignments queue;
    queue.push_back(make("assignment-0000000001", 300, "1"));
    queue.push_back(make("assignment-0000000002", 100, "1"));
    queue.push_back(make("assignment-0000000003", 300, "2"));
    queue.push_back(make("assignment-0000000004", 50, "2"));
    queue.back().assignment.owner = NodeOwner{"n", 1, "p"};
    queue.push_back(make("assignment-0000000005", 10, "1"));
    queue.back().assignment.not_before_ms = 2000;
    queue.push_back(make("assignment-0000000006", 10, "1"));
    queue.back().assignment.type = MergeAssignmentType::Mutate;

    const auto names = [](const auto & list)
    {
        Strings result;
        for (const auto * queued : list)
            result.push_back(queued->name.substr(queued->name.size() - 1));
        return fmt::format("{}", fmt::join(result, ","));
    };
    EXPECT_EQ(names(MergeWorker::claimable(queue, 1000, "")), "6,2,1,3");
    EXPECT_EQ(names(MergeWorker::claimable(queue, 2000, "")), "5,6,2,1,3");
    EXPECT_EQ(names(MergeWorker::claimable(queue, 2000, "2")), "3");
}

/// A worker of the merge service commits without a leader fence (protocol sections 7.2, 11.2), and the lease decides
/// nothing about safety: after a reassignment both the old and the new owner may try to commit, and at most one does.
TEST(SharedCatalogMergeWorker, CommitWithoutLeaderFenceAndLeaseLoss)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");
    env.insertPart("a2", "1");
    env.round();
    const auto queued = env.queue().at(0);

    NodeRegistry old_worker(env.root, "worker-a", "proc-a", "host", "merge");
    old_worker.start(env.getter());
    auto old_claim = env.claim(old_worker, queued);
    ASSERT_TRUE(old_claim.has_value());
    {
        auto session = env.zk();
        EXPECT_FALSE(MergeWorker::leaseLostReason(*session, env.paths, queued.name, old_worker.owner(), old_claim->blobset->id()));
    }

    /// The old worker restarts: its claim is reassigned and another worker claims it.
    NodeRegistry restarted(env.root, "worker-a", "proc-a2", "host", "merge");
    restarted.start(env.getter());
    EXPECT_EQ(env.round().reassigned, 1u);
    {
        auto session = env.zk();
        const auto reason = MergeWorker::leaseLostReason(*session, env.paths, queued.name, old_worker.owner(), old_claim->blobset->id());
        ASSERT_TRUE(reason.has_value());
        EXPECT_NE(reason->find("reassigned"), String::npos) << *reason;
    }
    NodeRegistry new_worker(env.root, "worker-b", "proc-b", "host", "merge");
    new_worker.start(env.getter());
    auto new_claim = env.claim(new_worker, *readMergeAssignment(*env.zk(), env.paths, queued.name));
    ASSERT_TRUE(new_claim.has_value());
    {
        auto session = env.zk();
        const auto reason = MergeWorker::leaseLostReason(*session, env.paths, queued.name, old_worker.owner(), old_claim->blobset->id());
        ASSERT_TRUE(reason.has_value());
        EXPECT_NE(reason->find("claimed by `worker-b`"), String::npos) << *reason;
        EXPECT_FALSE(MergeWorker::leaseLostReason(*session, env.paths, queued.name, new_worker.owner(), new_claim->blobset->id()));
    }

    /// The old owner commits first, without `SCHED-FENCE`: operation 5 accepts any version of the assignment.
    env.commitClaim(*old_claim, std::nullopt, &old_worker);
    EXPECT_TRUE(env.queue().empty());
    EXPECT_EQ(env.blobsetState(old_claim->blobset->id()), "C");
    {
        auto session = env.zk();
        const auto reason = MergeWorker::leaseLostReason(*session, env.paths, queued.name, new_worker.owner(), new_claim->blobset->id());
        ASSERT_TRUE(reason.has_value());
        EXPECT_NE(reason->find("gone"), String::npos) << *reason;
    }

    /// The new owner's commit fails on the consumed sources, and its blobset is abandoned.
    EXPECT_NE(errorCodeOf([&] { env.commitClaim(*new_claim, std::nullopt, &new_worker); }), 0);
    EXPECT_EQ(env.blobsetState(new_claim->blobset->id()), "A");
    EXPECT_EQ(env.tailer->stateSnapshot().activeParts().size(), 1u);
    env.assertCleanCatalog();
}

/// Concurrent `M-ASSIGN` from the scheduler leader and `OPTIMIZE` from a query node with `merges_executor = 'service'`
/// (work item `P2.5`, design sections 5.16, 8.1, protocol section 11.5):
/// 1. When both assign overlapping sources before the next scheduler round, `MergeScheduler::runRound` cancels the later
///    unclaimed duplicate (`M-CANCEL`).
/// 2. Even if two workers claim both overlapping assignments before the next round, `M-MERGE` removes every source part
///    at version 0, so at most one commit succeeds and the loser abandons its blobset.
TEST(SharedCatalogMergeWorker, ConcurrentOptimizeAndSchedulerAssign)
{
    /// Case 1: Unclaimed overlapping assignment is cancelled by `MergeScheduler::runRound`.
    {
        SchedulerEnv env;
        const UUID p1 = env.insertPart("a1", "1");
        const UUID p2 = env.insertPart("a2", "1");
        const CatalogState state = env.tailer->stateSnapshot();

        /// Leader schedules first.
        EXPECT_EQ(env.round().assigned, 1u);

        /// Concurrently, a query node's `OPTIMIZE` assigns an overlapping merge with `SCHED-FENCE` on the worker leader.
        MergeAssignment opt;
        opt.type = MergeAssignmentType::Merge;
        opt.merge_type = MergeType::Regular;
        opt.partition_id = "1";
        opt.base_partition_id = "1";
        opt.result_part_name = "1_1_2_1";
        opt.source_parts = {p1, p2};
        opt.setBasis(state);
        const auto leader_path = env.election->candidatePath();
        ASSERT_TRUE(leader_path.has_value());
        ASSERT_TRUE(assignMerges(*env.zk(), env.paths, zkutil::makeCheckRequest(*leader_path, -1), env.queueVersion(), {opt}).has_value());
        EXPECT_EQ(env.queue().size(), 2u);

        /// The next scheduler round cancels the later unclaimed duplicate (`M-CANCEL`).
        const auto cleanup_round = env.round();
        EXPECT_EQ(cleanup_round.cancelled, 1u);
        EXPECT_EQ(env.queue().size(), 1u);
    }

    /// Case 2: Both overlapping assignments are claimed before `runRound`; only one `M-MERGE` commits.
    {
        SchedulerEnv env;
        const UUID p1 = env.insertPart("a1", "1");
        const UUID p2 = env.insertPart("a2", "1");
        const CatalogState state = env.tailer->stateSnapshot();

        EXPECT_EQ(env.round().assigned, 1u);
        MergeAssignment opt;
        opt.type = MergeAssignmentType::Merge;
        opt.merge_type = MergeType::Regular;
        opt.partition_id = "1";
        opt.base_partition_id = "1";
        opt.result_part_name = "1_1_2_1";
        opt.source_parts = {p1, p2};
        opt.setBasis(state);
        ASSERT_TRUE(assignMerges(*env.zk(), env.paths, zkutil::makeCheckRequest(*env.election->candidatePath(), -1), env.queueVersion(), {opt}).has_value());

        const auto queue = env.queue();
        ASSERT_EQ(queue.size(), 2u);

        NodeRegistry worker1(env.root, "worker-1", "proc-1", "host", "merge");
        NodeRegistry worker2(env.root, "worker-2", "proc-2", "host", "merge");
        worker1.start(env.getter());
        worker2.start(env.getter());

        auto claim1 = env.claim(worker1, queue[0]);
        auto claim2 = env.claim(worker2, queue[1]);
        ASSERT_TRUE(claim1.has_value());
        ASSERT_TRUE(claim2.has_value());

        /// First commit removes `T/parts/<p1> v0` and `T/parts/<p2> v0`; second commit fails and abandons its blobset.
        env.commitClaim(*claim1, std::nullopt, &worker1);
        EXPECT_NE(errorCodeOf([&] { env.commitClaim(*claim2, std::nullopt, &worker2); }), 0);
        EXPECT_EQ(env.blobsetState(claim1->blobset->id()), "C");
        EXPECT_EQ(env.blobsetState(claim2->blobset->id()), "A");
        EXPECT_EQ(env.tailer->stateSnapshot().activeParts().size(), 1u);
        env.assertCleanCatalog();
    }
}

/// A worker that does not lead the scheduler is woken by a change of the queue (an `M-ASSIGN` of the leader), once per
/// arming however often it is armed, and never after `stop`.
TEST(SharedCatalogMergeWorker, QueueWatch)
{
    SchedulerEnv env;
    std::mutex mutex;
    std::condition_variable woken_cv;
    size_t wakes = 0;
    MergeQueueWatch watch([&]
    {
        std::lock_guard lock(mutex);
        ++wakes;
        woken_cv.notify_all();
    });
    const auto wait_for_wakes = [&](size_t expected)
    {
        std::unique_lock lock(mutex);
        return woken_cv.wait_for(lock, std::chrono::seconds(30), [&] { return wakes >= expected; });
    };

    auto session = env.zk();
    watch.arm(*session, env.paths);
    watch.arm(*session, env.paths);
    env.insertPart("a1", "1");
    env.insertPart("a2", "1");
    /// Inserts do not touch the queue; the assignment of the scheduler does.
    {
        std::lock_guard lock(mutex);
        EXPECT_EQ(wakes, 0u);
    }
    env.round();
    ASSERT_TRUE(wait_for_wakes(1));

    /// Armed again; a claim changes the data of an assignment, not the children: its removal by the commit wakes.
    watch.arm(*session, env.paths);
    auto claim = env.claim(*env.registry, env.queue().at(0));
    ASSERT_TRUE(claim.has_value());
    env.commitClaim(*claim, env.election->candidatePath());
    ASSERT_TRUE(wait_for_wakes(2));
    {
        std::lock_guard lock(mutex);
        EXPECT_EQ(wakes, 2u);
    }

    /// Stopped: a later change wakes nobody.
    watch.arm(*session, env.paths);
    watch.stop();
    env.insertPart("b1", "2");
    env.insertPart("b2", "2");
    env.round();
    ASSERT_EQ(env.queue().size(), 1u);
    /// The watch fired (its callback ran without the wake function): a new arm after the change would find the child.
    std::lock_guard lock(mutex);
    EXPECT_EQ(wakes, 2u);
}

/// The empty queue is remembered until its watch fires, the session changes, or the check against a lost watch finds a change.
TEST(SharedCatalogMergeWorker, QueueWatchRemembersAnEmptyQueue)
{
    SchedulerEnv env;
    auto [raw_session, control] = env.harness.newSession();
    ZooKeeperWithFaultInjection session(raw_session);
    const auto list = [&](MergeQueueWatch & watch)
    {
        watch.arm(session, env.paths);
        int32_t version = -1;
        EXPECT_TRUE(listMergeQueue(session, env.paths, &version).empty());
        watch.listedEmpty({.version = version, .applied_to_tip = false});
        return version;
    };
    const auto change_queue = [&]
    {
        const String name = env.harness.writer_zk->create(env.paths.mergeQueue() + "/assign-", "", zkutil::CreateMode::PersistentSequential);
        env.harness.writer_zk->set(env.paths.mergeQueue(), "");
        env.harness.writer_zk->remove(name);
    };

    MergeQueueWatch watch({}, /*watch_fallback_ms=*/ 0);
    EXPECT_FALSE(watch.knownEmpty(session, env.paths).has_value());
    const int32_t version = list(watch);
    const size_t requests = control->requestCount();
    for (size_t i = 0; i < 3; ++i)
    {
        const auto known = watch.knownEmpty(session, env.paths);
        ASSERT_TRUE(known.has_value());
        EXPECT_EQ(known->version, version);
    }
    EXPECT_EQ(control->requestCount(), requests);

    /// An assignment that came and went: the version of the queue moved.
    change_queue();
    EXPECT_FALSE(watch.knownEmpty(session, env.paths).has_value());
    EXPECT_GT(list(watch), version);
    EXPECT_TRUE(watch.knownEmpty(session, env.paths).has_value());

    /// A failure of the round.
    watch.invalidate();
    EXPECT_FALSE(watch.knownEmpty(session, env.paths).has_value());

    /// Another session has no watch.
    list(watch);
    EXPECT_FALSE(watch.knownEmpty(*env.zk(), env.paths).has_value());

    /// A lost watch: found by the check, which reads one node.
    MergeQueueWatch checked({}, /*watch_fallback_ms=*/ 1);
    control->setDropWatches(true);
    list(checked);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    const size_t before_check = control->requestCount();
    EXPECT_TRUE(checked.knownEmpty(session, env.paths).has_value());
    EXPECT_EQ(control->requestCount(), before_check + 1);
    change_queue();
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    EXPECT_FALSE(checked.knownEmpty(session, env.paths).has_value());

    /// The session is gone.
    control->setDropWatches(false);
    list(watch);
    control->expireSession();
    EXPECT_FALSE(watch.knownEmpty(session, env.paths).has_value());
}

/// `refreshIfChanged` sends nothing while the watches on the own candidate and on the predecessor are silent.
TEST(SharedCatalogMergeScheduler, ElectionWithoutChanges)
{
    SchedulerEnv env;
    env.election->resign(*env.leader_zk);
    const String dir = env.paths.root + "/leaders/scheduler";
    NodeRegistry other_registry(env.root, "sched-node-2", "proc-2", "host", "query");
    other_registry.start(env.getter());

    auto [first_raw, first_control] = env.harness.newSession();
    auto [second_raw, second_control] = env.harness.newSession();
    ZooKeeperWithFaultInjection first_zk(first_raw);
    ZooKeeperWithFaultInjection second_zk(second_raw);
    CatalogLeaderElection first(dir, env.registry->owner(), env.log, /*watch_fallback_ms=*/ 0);
    CatalogLeaderElection second(dir, other_registry.owner(), env.log, /*watch_fallback_ms=*/ 0);
    size_t second_wakes = 0;
    second.setWakeCallback([&] { ++second_wakes; });

    EXPECT_TRUE(first.refreshIfChanged(first_zk));
    EXPECT_FALSE(second.refreshIfChanged(second_zk));
    const size_t first_requests = first_control->requestCount();
    const size_t second_requests = second_control->requestCount();
    for (size_t i = 0; i < 3; ++i)
    {
        EXPECT_TRUE(first.refreshIfChanged(first_zk));
        EXPECT_FALSE(second.refreshIfChanged(second_zk));
    }
    EXPECT_EQ(first_control->requestCount(), first_requests);
    EXPECT_EQ(second_control->requestCount(), second_requests);

    /// After a failed fence.
    first.invalidate();
    EXPECT_TRUE(first.refreshIfChanged(first_zk));
    EXPECT_GT(first_control->requestCount(), first_requests);

    /// The candidate of the leader is removed: the leader notices it, and the next candidate leads.
    env.harness.writer_zk->remove(*first.candidatePath());
    EXPECT_FALSE(first.refreshIfChanged(first_zk));
    EXPECT_GE(second_wakes, 1u);
    EXPECT_TRUE(second.refreshIfChanged(second_zk));

    /// The session of the leader expires: with a new session it needs a new candidate, which is behind the other one.
    const String old_candidate = *second.candidatePath();
    second_control->expireSession();
    env.harness.writer_zk->remove(old_candidate);
    EXPECT_TRUE(first.refreshIfChanged(first_zk));
    ZooKeeperWithFaultInjection new_zk(env.harness.newSession().first);
    EXPECT_FALSE(second.refreshIfChanged(new_zk));
    EXPECT_NE(*second.candidatePath(), old_candidate);

    first.resign(first_zk);
    EXPECT_TRUE(second.refreshIfChanged(new_zk));
    second.resign(new_zk);

    /// Lost watches, on the own candidate and on the predecessor: the check finds that the nodes are gone.
    CatalogLeaderElection checked_first(dir, env.registry->owner(), env.log, /*watch_fallback_ms=*/ 1);
    CatalogLeaderElection checked_second(dir, other_registry.owner(), env.log, /*watch_fallback_ms=*/ 1);
    first_control->setDropWatches(true);
    auto [lossy_raw, lossy_control] = env.harness.newSession();
    ZooKeeperWithFaultInjection lossy_zk(lossy_raw);
    lossy_control->setDropWatches(true);
    EXPECT_TRUE(checked_first.refreshIfChanged(first_zk));
    EXPECT_FALSE(checked_second.refreshIfChanged(lossy_zk));
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    const size_t before_check = lossy_control->requestCount();
    EXPECT_FALSE(checked_second.refreshIfChanged(lossy_zk));
    EXPECT_EQ(lossy_control->requestCount(), before_check + 1);
    env.harness.writer_zk->remove(*checked_first.candidatePath());
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    EXPECT_FALSE(checked_first.refreshIfChanged(first_zk));
    EXPECT_TRUE(checked_second.refreshIfChanged(lossy_zk));

    /// A session that lost its watches expires, so nothing announces it: the candidate of the old session counts no more.
    const String lost_candidate = *checked_second.candidatePath();
    lossy_control->expireSession();
    ZooKeeperWithFaultInjection next_zk(env.harness.newSession().first);
    checked_second.refreshIfChanged(next_zk);
    ASSERT_TRUE(checked_second.candidatePath().has_value());
    EXPECT_NE(*checked_second.candidatePath(), lost_candidate);
}

/// Rounds of a table without assignments do not read the queue, and an `M-ASSIGN` over an outdated empty queue fails.
TEST(SharedCatalogMergeScheduler, RoundsOverAKnownEmptyQueue)
{
    SchedulerEnv env;
    auto [raw_session, control] = env.harness.newSession();
    ZooKeeperWithFaultInjection session(raw_session);
    size_t refreshes = 0;
    const auto run = [&](const std::optional<EmptyMergeQueue> & known)
    {
        EXPECT_EQ(env.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        return env.scheduler.runRound(
            session, env.tailer->stateSnapshot(), env.election->fence(), SchedulerEnv::allPartsOfOnePartition(), 10, 4,
            std::numeric_limits<Int64>::max(), 0, {}, 0, [&] { ++refreshes; return env.tailer->stateSnapshot(); }, known);
    };

    const auto empty = run({}).empty_queue;
    ASSERT_TRUE(empty.has_value());
    size_t requests = control->requestCount();
    EXPECT_EQ(run(empty).empty_queue->version, empty->version);
    EXPECT_EQ(control->requestCount(), requests);

    /// New parts are planned without a listing; then the queue is not empty any more.
    env.insertPart("a1", "1");
    env.insertPart("a2", "1");
    const auto assigned = run(empty);
    EXPECT_EQ(assigned.assigned, 1u);
    EXPECT_FALSE(assigned.empty_queue.has_value());

    /// The queue changed since: `M-ASSIGN` fails on its version, and nothing says that the queue is empty.
    env.insertPart("b1", "2");
    env.insertPart("b2", "2");
    const auto outdated = run(empty);
    EXPECT_EQ(outdated.assigned, 0u);
    EXPECT_FALSE(outdated.empty_queue.has_value());
    EXPECT_EQ(env.queue().size(), 1u);
    EXPECT_FALSE(run({}).empty_queue.has_value());
    for (const auto & queued : env.queue())
    {
        const auto claim = env.claim(*env.registry, queued);
        ASSERT_TRUE(claim.has_value());
        env.commitClaim(*claim, env.election->candidatePath());
    }

    /// With patch parts the state must have reached the tip after the listing.
    const auto without_tip = run({}).empty_queue;
    ASSERT_TRUE(without_tip.has_value());
    EXPECT_FALSE(without_tip->applied_to_tip);
    EXPECT_EQ(refreshes, 0u);
    env.patchNow("x", "1");
    const auto with_tip = run(without_tip).empty_queue;
    EXPECT_EQ(refreshes, 1u);
    ASSERT_TRUE(with_tip.has_value());
    EXPECT_TRUE(with_tip->applied_to_tip);
    requests = control->requestCount();
    EXPECT_TRUE(run(with_tip).empty_queue.has_value());
    EXPECT_EQ(refreshes, 1u);
    EXPECT_EQ(control->requestCount(), requests);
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
    const auto mutate = [&](UInt64 header_seq, const String & seed, const String & partition_id)
    {
        CatalogLogHeader header = scmt_test::makeHeader(CatalogLogGroupType::Mutation, seed);
        header.mutation_commands = "DELETE WHERE k = 0";
        header.mutation_scope = SchedulerEnv::mutationScope(partition_id);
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

    auto predicate = std::make_shared<SharedCatalogMergePredicate>(state, MergeQueueUsage{}, nullptr);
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

    const auto patch_predicate = std::make_shared<SharedCatalogMergePredicate>(state, MergeQueueUsage{}, nullptr);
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
    const UUID untracked_blobset = untracked->blobset->id();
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
    EXPECT_EQ(env.blobsetState(tracked->blobset->id()), "W");

    /// A second pass finds nothing to do.
    EXPECT_EQ(cleanup.run().claims_released, 0u);
}


namespace
{

/// A selector that proposes a whole-part TTL drop of every unexcluded active part of the first partition.
MergeScheduler::Selector wholePartTTLDropOfOnePartition()
{
    return [](const CatalogState & state, const MergeQueueUsage & usage) -> std::optional<MergeAssignment>
    {
        auto assignment = SchedulerEnv::allPartsOfOnePartition()(state, usage);
        if (assignment)
        {
            assignment->type = MergeAssignmentType::DropExpiredParts;
            assignment->merge_type = MergeType::TTLDrop;
        }
        return assignment;
    };
}

MergeSchedulerRoundResult ttlRound(SchedulerEnv & env)
{
    EXPECT_EQ(env.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
    return env.scheduler.runRound(
        *env.leader_zk, env.tailer->stateSnapshot(), env.election->fence(), wholePartTTLDropOfOnePartition(), 10, 4,
        std::numeric_limits<Int64>::max());
}

/// `M-PART-DROP` of a claimed whole-part TTL drop, as `MergeSharedCatalogTask::commitPartsDrop` issues it.
DropCommitResult commitTTLDrop(
    SchedulerEnv & env, const MergeClaim & claim, std::optional<String> candidate, CatalogReplaceKind replace_kind = CatalogReplaceKind::Ttl)
{
    DropCommitRequest request;
    request.kind = DropCommitRequest::Kind::Parts;
    request.root = env.root;
    request.table_root = env.paths.root;
    request.issuer_node = env.registry->nodeId();
    request.issuer_incarnation = env.registry->incarnation();
    request.commit_id = UUIDHelpers::generateV4();
    request.parts = claim.assignment.source_parts;
    request.assignment_name = claim.name;
    request.assignment_basis = claim.assignment.commitBasis();
    request.assignment_partitions = {claim.assignment.base_partition_id};
    request.scheduler_candidate_path = std::move(candidate);
    request.replace_kind = replace_kind;
    auto result = DropCommit(std::move(request), env.getter(), *env.tailer, /*max_retries=*/ 5).run();
    EXPECT_EQ(env.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
    return result;
}

size_t attemptCount(const SchedulerEnv & env)
{
    auto session = env.harness.newSession().first;
    return session->getChildren(CatalogPaths::nodeAttemptsPath(env.root, env.registry->nodeId())).size();
}

CatalogLogHeader lastHeader(const SchedulerEnv & env)
{
    auto session = env.harness.newSession().first;
    auto entries = session->getChildren(env.paths.log());
    std::sort(entries.begin(), entries.end());
    for (auto it = entries.rbegin(); it != entries.rend(); ++it)
    {
        const String data = session->get(env.paths.log() + "/" + *it);
        if (catalogLogEntryKind(data) == CatalogLogEntryKind::Header)
            return CatalogLogHeader::parse(data);
    }
    throw Exception(ErrorCodes::ABORTED, "No header in the log");
}

}

/// Work item `P5.2`: the TTL fields of a part node (protocol Appendix A): the flags byte with the table TTL bounds, the
/// full TTL infos and the default codec round-trips; a node with only the bounds is encoded as before; unknown flags
/// and empty flagged strings are rejected.
TEST(SharedCatalogMergeTtl, PartRecordTTLFields)
{
    CatalogPartRecord record;
    record.part_uuid = scmt_test::makeUUID("ttl-part");
    record.partition_id = "p";
    record.rows = 3;
    record.bytes = 30;
    record.has_ttl = true;
    record.ttl_min_sec = 100;
    record.ttl_max_sec = 200;
    record.manifest_blobset = scmt_test::makeUUID("ttl-bs");
    record.blobsets.push_back(record.manifest_blobset);

    const String bounds_only = record.serialize();
    EXPECT_EQ(CatalogPartRecord::parse(bounds_only), record);

    record.ttl_infos = R"({"table":{"min":100,"max":200},"recompression":[{"name":"x","min":100,"max":200}]})";
    record.default_codec = "CODEC(LZ4)";
    const String full = record.serialize();
    EXPECT_EQ(CatalogPartRecord::parse(full), record);
    EXPECT_EQ(full.size(), bounds_only.size() + 1 + record.ttl_infos.size() + 1 + record.default_codec.size());

    /// The flags byte is followed by 37 bytes here: the projection count, the storage type, the creation time, the
    /// manifest blobset (16), the manifest checksum, and the blobset list (a count and one UUID).
    CatalogPartRecord plain = record;
    plain.has_ttl = false;
    plain.ttl_infos.clear();
    plain.default_codec.clear();
    const String plain_data = plain.serialize();
    const size_t flags_offset = plain_data.size() - 37 - 1;
    ASSERT_EQ(plain_data[flags_offset], 0);
    for (UInt8 bad : {UInt8(8), UInt8(0x80)})
    {
        String corrupted = plain_data;
        corrupted[flags_offset] = static_cast<char>(bad);
        EXPECT_EQ(errorCodeOf([&] { CatalogPartRecord::parse(corrupted); }), ErrorCodes::CORRUPTED_DATA);
    }
}

/// Work item `P5.2`: the TTL infos of a record are the text of `ttl.txt` as `MergeTreeDataPartTTLInfos::write` produces
/// it, format header included, and `parseCatalogTTLInfos` reads exactly that text back.
TEST(SharedCatalogMergeTtl, PartRecordTTLInfosRoundTrip)
{
    MergeTreeDataPartTTLInfos written;
    written.table_ttl.update(946771200);
    written.table_ttl.update(946771209);
    written.recompression_ttl["x"].update(946771205);

    CatalogPartRecord record;
    WriteBufferFromString out(record.ttl_infos);
    written.write(out);
    out.finalize();
    ASSERT_TRUE(record.ttl_infos.starts_with("ttl format version: 1\n"));

    const MergeTreeDataPartTTLInfos read = SharedCatalogPartsCollector::parseCatalogTTLInfos(record);
    EXPECT_EQ(read.table_ttl.min, 946771200);
    EXPECT_EQ(read.table_ttl.max, 946771209);
    ASSERT_TRUE(read.recompression_ttl.contains("x"));
    EXPECT_EQ(read.recompression_ttl.at("x").min, 946771205);

    CatalogPartRecord unknown_version = record;
    unknown_version.ttl_infos.replace(0, std::strlen("ttl format version: 1"), "ttl format version: 2");
    EXPECT_EQ(
        errorCodeOf([&] { SharedCatalogPartsCollector::parseCatalogTTLInfos(unknown_version); }), ErrorCodes::CORRUPTED_DATA);
}

/// Work item `P5.2`: an assignment that writes no data (`DROP_EXPIRED_PARTS`) is claimed without a blobset;
/// any other claim has one, and a blobset never comes without an owner or with a whole-part drop.
TEST(SharedCatalogMergeTtl, AssignmentWithoutBlobset)
{
    MergeAssignment a;
    a.type = MergeAssignmentType::DropExpiredParts;
    a.merge_type = MergeType::TTLDrop;
    a.partition_id = "p";
    a.base_partition_id = "p";
    a.result_part_name = "p_1_2_1";
    a.source_parts = {scmt_test::makeUUID("s1"), scmt_test::makeUUID("s2")};
    a.owner = NodeOwner{.node = "n1", .incarnation = 1, .process = "proc"};
    a.owner_attempt = 1;
    EXPECT_TRUE(a.writesNoData());
    EXPECT_EQ(MergeAssignment::parse(a.serialize()).serialize(), a.serialize());

    MergeAssignment with_blobset = a;
    with_blobset.blobset = scmt_test::makeUUID("bs");
    EXPECT_EQ(errorCodeOf([&] { MergeAssignment::parse(with_blobset.serialize()); }), ErrorCodes::CORRUPTED_DATA);

    MergeAssignment delete_merge = a;
    /// The merge type does not decide: a TTL merge of the type `TTLDrop` reads the parts that may have other TTLs.
    delete_merge.type = MergeAssignmentType::Ttl;
    EXPECT_FALSE(delete_merge.writesNoData());
    EXPECT_EQ(errorCodeOf([&] { MergeAssignment::parse(delete_merge.serialize()); }), ErrorCodes::CORRUPTED_DATA);

    MergeAssignment merge = a;
    merge.type = MergeAssignmentType::Merge;
    merge.merge_type = MergeType::Regular;
    EXPECT_EQ(errorCodeOf([&] { MergeAssignment::parse(merge.serialize()); }), ErrorCodes::CORRUPTED_DATA);
}

/// Work item `P5.2`, protocol sections 7.3 and 11.5: a whole-part TTL drop is claimed without `M-INTENT` (no blobset, no
/// attempt), and its commit removes the parts and the assignment and appends `REPLACE_PARTS {kind: ttl}` without a
/// result; nothing is left for GC but the dropped parts' references.
TEST(SharedCatalogMergeTtl, WholePartDropCommit)
{
    SchedulerEnv env;
    const UUID u1 = env.insertPart("ttl-a", "p");
    const UUID u2 = env.insertPart("ttl-b", "p");
    const UUID other = env.insertPart("ttl-other", "q");

    const auto round = ttlRound(env);
    ASSERT_EQ(round.assigned, 1u);
    const auto queue = env.queue();
    ASSERT_EQ(queue.size(), 1u);
    EXPECT_TRUE(queue[0].assignment.writesNoData());

    const size_t attempts_before = attemptCount(env);
    auto claim = env.claim(*env.registry, queue[0]);
    ASSERT_TRUE(claim.has_value());
    EXPECT_FALSE(claim->blobset.has_value());
    EXPECT_EQ(attemptCount(env), attempts_before);
    {
        const auto current = env.queue();
        ASSERT_EQ(current.size(), 1u);
        EXPECT_TRUE(current[0].assignment.isOwnedBy(env.registry->owner()));
        EXPECT_FALSE(current[0].assignment.blobset.has_value());
        auto session = env.zk();
        EXPECT_FALSE(MergeWorker::leaseLostReason(*session, env.paths, claim->name, env.registry->owner(), std::nullopt).has_value());
    }

    /// The local executor commits in the leader role (`SCHED-FENCE`).
    commitTTLDrop(env, *claim, env.election->candidatePath());
    const auto state = env.tailer->stateSnapshot();
    EXPECT_FALSE(state.findActivePart(u1));
    EXPECT_FALSE(state.findActivePart(u2));
    EXPECT_TRUE(state.findActivePart(other));
    EXPECT_TRUE(env.queue().empty());
    {
        auto session = env.zk();
        EXPECT_FALSE(session->exists(env.paths.part(u1)));
        EXPECT_FALSE(session->exists(env.paths.part(u2)));
    }
    const auto header = lastHeader(env);
    EXPECT_EQ(header.type, CatalogLogGroupType::ReplaceParts);
    EXPECT_EQ(header.replace_kind, CatalogReplaceKind::Ttl);
    EXPECT_EQ(header.part_count, 0u);
    EXPECT_EQ(header.assignment, claim->name);
    EXPECT_EQ(header.source_parts.size(), 2u);
    EXPECT_EQ(attemptCount(env), attempts_before);
    env.assertCleanCatalog();
}

/// Work item `P2.9`: the first `multi` of `M-PART-DROP` arrives after its re-issue committed, for `DROP PART` and for the
/// drop of an assignment. It must fail on the record of the part, which is its guard.
TEST(SharedCatalogMergeTtl, PartDropLateCopy)
{
    SchedulerEnv env;
    env.insertPart("ttl-a", "p");
    env.insertPart("ttl-b", "p");
    const UUID other = env.insertPart("ttl-other", "q");
    SCOPE_EXIT({ FailPointInjection::disableAllFailPoints(); });

    size_t entries = env.logEntries();
    FailPointInjection::enableFailPoint("scmt_m_part_drop_late");
    env.dropPart(other);
    EXPECT_EQ(env.logEntries(), entries + 1);
    EXPECT_FALSE(env.tailer->stateSnapshot().findActivePart(other));

    ASSERT_EQ(ttlRound(env).assigned, 1u);
    auto claim = env.claim(*env.registry, env.queue().at(0));
    ASSERT_TRUE(claim.has_value());
    entries = env.logEntries();
    FailPointInjection::enableFailPoint("scmt_m_part_drop_late");
    commitTTLDrop(env, *claim, env.election->candidatePath());
    EXPECT_EQ(env.logEntries(), entries + 1);
    EXPECT_TRUE(env.tailer->stateSnapshot().activeParts().empty());
    EXPECT_TRUE(env.queue().empty());
    env.assertCleanCatalog();
}

/// Work item `P5.2`, protocol section 7.3: the commit of a whole-part TTL drop checks the fences of the assignment's
/// basis without bumping them, and every failure is definitive: a range drop after the basis, a cancelled assignment, a
/// lost scheduler leadership, or a part merged meanwhile. Nothing is removed by a failed drop.
TEST(SharedCatalogMergeTtl, WholePartDropFailures)
{
    /// A range drop after the basis: `FENCE-CHECK` fails.
    {
        SchedulerEnv env;
        env.insertPart("f-a", "p");
        env.insertPart("f-b", "p");
        ASSERT_EQ(ttlRound(env).assigned, 1u);
        auto claim = env.claim(*env.registry, env.queue()[0]);
        ASSERT_TRUE(claim.has_value());

        DropCommitRequest range;
        range.kind = DropCommitRequest::Kind::Range;
        range.root = env.root;
        range.table_root = env.paths.root;
        range.issuer_node = env.registry->nodeId();
        range.issuer_incarnation = env.registry->incarnation();
        range.commit_id = UUIDHelpers::generateV4();
        range.partitions = {"p"};
        DropCommit(std::move(range), env.getter(), *env.tailer, 5).run();
        EXPECT_EQ(env.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);

        const auto fence_before = env.tailer->stateSnapshot().rangeFenceVersion("p");
        EXPECT_EQ(errorCodeOf([&] { commitTTLDrop(env, *claim, std::nullopt); }), ErrorCodes::ABORTED);
        /// The parts' records are still there (GC collects them after the range drop); the assignment too.
        auto session = env.zk();
        for (const auto & source : claim->assignment.source_parts)
            EXPECT_TRUE(session->exists(env.paths.part(source)));
        EXPECT_EQ(env.queue().size(), 1u);
        EXPECT_EQ(env.tailer->stateSnapshot().rangeFenceVersion("p"), fence_before);
        env.assertCleanCatalog();
    }

    /// The assignment was cancelled: the removal of the assignment fails.
    {
        SchedulerEnv env;
        const UUID u1 = env.insertPart("c-a", "p");
        const UUID u2 = env.insertPart("c-b", "p");
        ASSERT_EQ(ttlRound(env).assigned, 1u);
        const auto queued = env.queue()[0];
        auto claim = env.claim(*env.registry, queued);
        ASSERT_TRUE(claim.has_value());
        env.harness.writer_zk->remove(env.paths.mergeQueue() + "/" + claim->name);
        EXPECT_EQ(errorCodeOf([&] { commitTTLDrop(env, *claim, std::nullopt); }), ErrorCodes::ABORTED);
        const auto state = env.tailer->stateSnapshot();
        EXPECT_TRUE(state.findActivePart(u1));
        EXPECT_TRUE(state.findActivePart(u2));
        env.assertCleanCatalog();
    }

    /// The local executor lost the scheduler leadership: `SCHED-FENCE` fails.
    {
        SchedulerEnv env;
        const UUID u1 = env.insertPart("l-a", "p");
        env.insertPart("l-b", "p");
        ASSERT_EQ(ttlRound(env).assigned, 1u);
        auto claim = env.claim(*env.registry, env.queue()[0]);
        ASSERT_TRUE(claim.has_value());
        const String candidate = *env.election->candidatePath();
        env.harness.writer_zk->remove(candidate);
        EXPECT_EQ(errorCodeOf([&] { commitTTLDrop(env, *claim, candidate); }), ErrorCodes::ABORTED);
        EXPECT_TRUE(env.tailer->stateSnapshot().findActivePart(u1));
        EXPECT_EQ(env.queue().size(), 1u);
        env.assertCleanCatalog();
    }

    /// A source was consumed by another commit (an old owner's merge of the same parts): the record removal fails and
    /// the drop never removes the merged part instead.
    {
        SchedulerEnv env;
        env.insertPart("m-a", "p");
        env.insertPart("m-b", "p");
        ASSERT_EQ(ttlRound(env).assigned, 1u);
        auto claim = env.claim(*env.registry, env.queue()[0]);
        ASSERT_TRUE(claim.has_value());

        DropCommitRequest part_drop;
        part_drop.kind = DropCommitRequest::Kind::Parts;
        part_drop.root = env.root;
        part_drop.table_root = env.paths.root;
        part_drop.issuer_node = env.registry->nodeId();
        part_drop.issuer_incarnation = env.registry->incarnation();
        part_drop.commit_id = UUIDHelpers::generateV4();
        part_drop.parts = {claim->assignment.source_parts[1]};
        DropCommit(std::move(part_drop), env.getter(), *env.tailer, 5).run();
        EXPECT_EQ(env.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);

        EXPECT_NE(errorCodeOf([&] { commitTTLDrop(env, *claim, std::nullopt); }), 0);
        EXPECT_TRUE(env.tailer->stateSnapshot().findActivePart(claim->assignment.source_parts[0]));
        EXPECT_EQ(env.queue().size(), 1u);
        /// The scheduler cancels the stale assignment and recomputes (design section 5.5).
        EXPECT_EQ(ttlRound(env).cancelled, 1u);
        env.assertCleanCatalog();
    }
}

/// Work item `P5.2`: `M-RELEASE` of a claim without a blobset is operation 1 alone; the claim can be taken again, and
/// the self-cleanup releases such a claim of this process when nobody tracks it.
TEST(SharedCatalogMergeTtl, ReleaseClaimWithoutBlobset)
{
    SchedulerEnv env;
    env.insertPart("r-a", "p");
    env.insertPart("r-b", "p");
    ASSERT_EQ(ttlRound(env).assigned, 1u);
    const auto queued = env.queue()[0];
    auto claim = env.claim(*env.registry, queued);
    ASSERT_TRUE(claim.has_value());
    {
        auto session = env.zk();
        EXPECT_EQ(releaseMergeClaim(*session, env.root, env.paths, claim->name, env.registry->owner(), std::nullopt, "boom", 0),
            MergeReleaseResult::Released);
        EXPECT_EQ(releaseMergeClaim(*session, env.root, env.paths, claim->name, env.registry->owner(), std::nullopt, "boom", 0),
            MergeReleaseResult::Nothing);
    }
    claim.reset();
    auto current = env.queue();
    ASSERT_EQ(current.size(), 1u);
    EXPECT_FALSE(current[0].assignment.isClaimed());
    EXPECT_EQ(current[0].assignment.attempts, 1u);

    /// Claimed again and dropped by the tracker: the self-cleanup releases it.
    auto again = env.claim(*env.registry, current[0]);
    ASSERT_TRUE(again.has_value());
    again.reset();
    {
        OwnerSelfCleanup cleanup(env.root, env.registry->owner(), env.registry->ownRecords(), env.getter(), env.log);
        EXPECT_EQ(cleanup.run().claims_released, 1u);
    }
    current = env.queue();
    ASSERT_EQ(current.size(), 1u);
    EXPECT_FALSE(current[0].assignment.isClaimed());
    EXPECT_EQ(current[0].assignment.attempts, 2u);
    env.assertCleanCatalog();
}

/// `M-MUTATION` (protocol section 7.8, work item `P2.6`): the group, the version of the mutation, its bookkeeping, and the
/// outcome after a lost request and a lost response. A mutation that is committed twice is applied twice.
TEST(SharedCatalogMergeMutations, MutationCommitAndUnknownOutcome)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");

    const auto log_entries = [&] { return env.harness.writer_zk->getChildren(env.paths.log()).size(); };
    const auto fence = [&]
    {
        Coordination::Stat stat;
        env.harness.writer_zk->get(env.paths.mutationFence(), &stat);
        return stat.version;
    };

    size_t entries = log_entries();
    const auto first = env.mutate("UPDATE k = 1 WHERE k = 2", "1");
    EXPECT_EQ(first.attempts, 1u);
    EXPECT_EQ(log_entries(), entries + 1);
    EXPECT_EQ(fence(), 1);
    {
        const auto mutations = env.tailer->mutations();
        ASSERT_EQ(mutations.pending.size(), 1u);
        const auto & mutation = mutations.pending.begin()->second;
        EXPECT_EQ(mutation.version, first.mutationVersion());
        EXPECT_EQ(mutation.commands, "UPDATE k = 1 WHERE k = 2");
        EXPECT_EQ(mutation.partition_ids, (VectorWithMemoryTracking<String>{"1"}));
        EXPECT_GT(mutation.create_time_sec, 0u);
    }

    SCOPE_EXIT({ FailPointInjection::disableAllFailPoints(); });
    entries = log_entries();
    FailPointInjection::enableFailPoint("scmt_m_mutation_before");
    const auto lost_request = env.mutate();
    EXPECT_EQ(lost_request.unknown_outcomes, 1u);
    EXPECT_FALSE(lost_request.resolved_by_log);
    EXPECT_EQ(log_entries(), entries + 1);

    entries = log_entries();
    FailPointInjection::enableFailPoint("scmt_m_mutation_after");
    const auto lost_response = env.mutate();
    EXPECT_EQ(lost_response.unknown_outcomes, 1u);
    EXPECT_TRUE(lost_response.resolved_by_log);
    EXPECT_EQ(log_entries(), entries + 1);

    /// The first `multi` arrives after its re-issue committed: it must fail on `mutation_fence` (work item `P2.9`).
    entries = log_entries();
    FailPointInjection::enableFailPoint("scmt_m_mutation_late");
    const auto late_copy = env.mutate();
    EXPECT_EQ(late_copy.unknown_outcomes, 1u);
    EXPECT_EQ(late_copy.attempts, 2u);
    EXPECT_EQ(log_entries(), entries + 1);

    EXPECT_EQ(fence(), 4);
    EXPECT_EQ(env.tailer->stateSnapshot().mutationFenceVersion(), 4u);
    EXPECT_EQ(env.tailer->mutations().pending.size(), 4u);
    EXPECT_TRUE(env.tailer->mutations().pending.contains(lost_response.mutationVersion()));

    /// `M-KILL-MUTATION` (section 7.9) is issued again after an unknown outcome; a repeated group does nothing.
    entries = log_entries();
    FailPointInjection::enableFailPoint("scmt_m_kill_mutation_after");
    env.kill(lost_response.mutationVersion());
    EXPECT_EQ(log_entries(), entries + 2);
    EXPECT_EQ(env.tailer->mutations().pending.size(), 3u);
    EXPECT_EQ(env.tailer->stateSnapshot().mutationStatus(lost_response.mutationVersion()), CatalogMutationStatus::Killed);
    env.assertCleanCatalog();
}

/// Two mutations on the same basis: the second one fails on `mutation_fence`, validates its commands again on the new basis,
/// and commits after the first one.
TEST(SharedCatalogMergeMutations, ConcurrentMutationsAreOrdered)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");
    SCOPE_EXIT({ FailPointInjection::disableAllFailPoints(); });

    auto tailer = std::make_unique<CatalogLogTailer>(env.paths, [&]() { return env.harness.newSession().first; });
    ASSERT_EQ(tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
    std::atomic<size_t> validations{0};

    FailPointInjection::enableFailPoint("scmt_mutation_after_basis");
    auto paused = std::async(std::launch::async, [&]
    {
        return MutationCommit(
            env.mutationRequest("DELETE WHERE k = 1"), env.getter(), *tailer, [&](const CatalogState &) { ++validations; return CatalogMutationScope{}; }, 5).run();
    });
    FailPointInjection::waitForPause("scmt_mutation_after_basis");
    const auto winner = env.mutate();
    FailPointInjection::notifyFailPoint("scmt_mutation_after_basis");
    const auto loser = paused.get();

    EXPECT_EQ(loser.new_bases, 1u);
    EXPECT_EQ(validations.load(), 2u);
    EXPECT_GT(loser.position, winner.position);
    EXPECT_EQ(env.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
    EXPECT_EQ(env.tailer->mutations().pending.size(), 2u);
    EXPECT_EQ(env.tailer->stateSnapshot().skippedGroupsCount(), 0u);
    env.assertCleanCatalog();
}

using AlterVersions = std::array<UInt64, 3>;

/// `M-ALTER` (protocol section 7.10, work item `P2.7`): a metadata-only `ALTER` moves only the version of the metadata, so no
/// insert, merge or mutation conflicts with it; a layout-changing one also moves the layout version and the mutation fence,
/// and is a mutation if it has conversion commands.
TEST(SharedCatalogAlterCommit, MetadataOnlyLayoutChangingAndConversion)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");
    const String initial = env.tailer->stateSnapshot().metadata();
    ASSERT_EQ(env.alterVersions(), (AlterVersions{0, 0, 0}));

    size_t entries = env.logEntries();
    const auto metadata_only = env.alter(" COMMENT", /*layout_changing=*/ false);
    EXPECT_TRUE(metadata_only.committed);
    EXPECT_FALSE(metadata_only.layout_changing);
    EXPECT_EQ(metadata_only.metadata_version, 1u);
    EXPECT_EQ(metadata_only.attempts, 1u);
    EXPECT_EQ(env.logEntries(), entries + 1);
    EXPECT_EQ(env.alterVersions(), (AlterVersions{1, 0, 0}));
    EXPECT_EQ(env.tailer->stateSnapshot().metadata(), initial + " COMMENT");

    const auto layout_changing = env.alter(" COLUMN", /*layout_changing=*/ true);
    EXPECT_TRUE(layout_changing.layout_changing);
    EXPECT_FALSE(layout_changing.has_conversion);
    EXPECT_EQ(env.alterVersions(), (AlterVersions{2, 1, 1}));
    EXPECT_TRUE(env.tailer->mutations().pending.empty());

    const auto conversion = env.alter(" TYPE", /*layout_changing=*/ true, "MODIFY COLUMN k UInt32");
    EXPECT_TRUE(conversion.has_conversion);
    EXPECT_EQ(env.alterVersions(), (AlterVersions{3, 2, 2}));
    {
        const auto mutations = env.tailer->mutations();
        ASSERT_EQ(mutations.pending.size(), 1u);
        const auto & mutation = mutations.pending.begin()->second;
        EXPECT_EQ(mutation.version, conversion.mutationVersion());
        EXPECT_EQ(mutation.commands, "MODIFY COLUMN k UInt32");
        EXPECT_TRUE(mutation.is_conversion);
    }

    /// Nothing to change: no group is committed.
    entries = env.logEntries();
    const auto unchanged = env.alter("", /*layout_changing=*/ false);
    EXPECT_FALSE(unchanged.committed);
    EXPECT_EQ(unchanged.metadata_version, 3u);
    EXPECT_EQ(env.logEntries(), entries);

    EXPECT_EQ(env.tailer->stateSnapshot().metadata(), initial + " COMMENT COLUMN TYPE");
    EXPECT_EQ(env.tailer->stateSnapshot().skippedGroupsCount(), 0u);
    env.assertCleanCatalog();
}

/// The outcome after a lost request and a lost response (protocol section 3.6). The plan appends to the metadata, so an
/// `ALTER` applied twice would be seen.
TEST(SharedCatalogAlterCommit, UnknownOutcome)
{
    SchedulerEnv env;
    const String initial = env.tailer->stateSnapshot().metadata();
    SCOPE_EXIT({ FailPointInjection::disableAllFailPoints(); });

    for (const bool layout_changing : {false, true})
    {
        const auto before = env.alterVersions();
        size_t entries = env.logEntries();
        FailPointInjection::enableFailPoint("scmt_m_alter_before");
        const auto lost_request = env.alter(" x", layout_changing);
        EXPECT_EQ(lost_request.unknown_outcomes, 1u);
        EXPECT_FALSE(lost_request.resolved_by_log);
        EXPECT_EQ(env.logEntries(), entries + 1);

        entries = env.logEntries();
        FailPointInjection::enableFailPoint("scmt_m_alter_after");
        const auto lost_response = env.alter(" y", layout_changing);
        EXPECT_EQ(lost_response.unknown_outcomes, 1u);
        EXPECT_TRUE(lost_response.resolved_by_log);
        EXPECT_TRUE(lost_response.committed);
        EXPECT_EQ(lost_response.metadata_version, before[0] + 2);
        EXPECT_EQ(lost_response.position, *env.tailer->appliedPosition());
        EXPECT_EQ(env.logEntries(), entries + 1);

        /// The first `multi` arrives after its re-issue committed: it must fail on `T/metadata` (work item `P2.9`).
        entries = env.logEntries();
        FailPointInjection::enableFailPoint("scmt_m_alter_late");
        const auto late_copy = env.alter(" z", layout_changing);
        EXPECT_EQ(late_copy.unknown_outcomes, 1u);
        EXPECT_EQ(late_copy.attempts, 2u);
        EXPECT_EQ(env.logEntries(), entries + 1);

        const UInt64 moved = layout_changing ? 3 : 0;
        EXPECT_EQ(env.alterVersions(), (AlterVersions{before[0] + 3, before[1] + moved, before[2] + moved}));
    }
    EXPECT_EQ(env.tailer->stateSnapshot().metadata(), initial + " x y z x y z");
    env.assertCleanCatalog();
}

/// A commit between the basis and the `multi`: an `ALTER` conflicts with another one and with a mutation, whose fence version
/// its header records, and not with an insert. It is then planned again on the new metadata, and neither change is lost.
TEST(SharedCatalogAlterCommit, ConflictsArePlannedAgain)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");
    const String initial = env.tailer->stateSnapshot().metadata();
    SCOPE_EXIT({ FailPointInjection::disableAllFailPoints(); });
    auto other_tailer = std::make_unique<CatalogLogTailer>(env.paths, [&]() { return env.harness.newSession().first; });
    ASSERT_EQ(other_tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);

    const auto run = [&](const String & suffix, bool layout_changing, const std::function<void()> & concurrent) -> std::pair<AlterCommitResult, size_t>
    {
        size_t plans = 0;
        std::atomic<bool> returned = false;
        FailPointInjection::enableFailPoint("scmt_alter_after_basis");
        auto paused = std::async(std::launch::async, [&]
        {
            /// If the `ALTER` ends without pausing (e.g. an exception before its basis), disabling the failpoint wakes
            /// `waitForPause`, so that the test fails instead of hanging.
            SCOPE_EXIT({
                returned = true;
                FailPointInjection::disableFailPoint("scmt_alter_after_basis");
            });
            return env.alterCommit(*other_tailer, suffix, layout_changing, "", &plans).run();
        });
        FailPointInjection::waitForPause("scmt_alter_after_basis");
        if (returned)
            return {paused.get(), plans};
        {
            /// Resumed also when `concurrent` throws: the destructor of `paused` waits for the paused thread.
            SCOPE_EXIT({ FailPointInjection::notifyFailPoint("scmt_alter_after_basis"); });
            concurrent();
        }
        const auto result = paused.get();
        EXPECT_EQ(env.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        return {result, plans};
    };

    {
        const auto [result, plans] = run(" b", /*layout_changing=*/ false, [&] { env.alter(" a", /*layout_changing=*/ false); });
        EXPECT_EQ(result.new_bases, 1u);
        EXPECT_EQ(plans, 2u);
        EXPECT_EQ(env.alterVersions(), (AlterVersions{2, 0, 0}));
    }
    {
        const auto [result, plans] = run(" c", /*layout_changing=*/ true, [&] { env.mutate(); });
        EXPECT_EQ(result.new_bases, 1u);
        EXPECT_EQ(plans, 2u);
        EXPECT_EQ(env.alterVersions(), (AlterVersions{3, 1, 2}));
    }
    {
        const auto [result, plans] = run(" d", /*layout_changing=*/ false, [&] { env.mutate(); });
        EXPECT_EQ(result.new_bases, 1u);
        EXPECT_EQ(plans, 2u);
        EXPECT_EQ(env.alterVersions(), (AlterVersions{4, 1, 3}));
    }
    for (const bool layout_changing : {false, true})
    {
        const auto [result, plans] = run(layout_changing ? " f" : " e", layout_changing, [&] { env.insertPart(layout_changing ? "a3" : "a2", "1"); });
        EXPECT_EQ(result.new_bases, 0u);
        EXPECT_EQ(plans, 1u);
    }
    EXPECT_EQ(env.alterVersions(), (AlterVersions{6, 2, 4}));
    EXPECT_EQ(env.tailer->stateSnapshot().metadata(), initial + " a b c d e f");
    EXPECT_EQ(env.tailer->stateSnapshot().skippedGroupsCount(), 0u);
    env.assertCleanCatalog();
}

/// `MUTATE` assignments: selected before merges, limited on their own, committed with the version of the mutation and with
/// references to the blobsets of the source, after which the mutation is done.
TEST(SharedCatalogMergeMutations, AssignAndCommit)
{
    SchedulerEnv env;
    const auto a1 = env.insertPart("a1", "1");
    const auto a2 = env.insertPart("a2", "1");
    const auto a3 = env.insertPart("a3", "1");
    const UInt64 version = env.mutate().mutationVersion();

    const auto round = env.mutationRound(/*max_mutations=*/ 1);
    ASSERT_EQ(round.assigned, 2u);
    auto queue = env.queue();
    ASSERT_EQ(queue.size(), 2u);
    EXPECT_EQ(queue[0].assignment.type, MergeAssignmentType::Mutate);
    EXPECT_EQ(queue[0].assignment.mutation_version, version);
    EXPECT_EQ(queue[0].assignment.source_parts, VectorWithMemoryTracking<UUID>{a1});
    EXPECT_EQ(queue[1].assignment.type, MergeAssignmentType::Merge);
    EXPECT_EQ(queue[1].assignment.source_parts, (VectorWithMemoryTracking<UUID>{a2, a3}));

    const auto source = *env.tailer->stateSnapshot().findActivePart(a1);
    {
        const auto claim = env.claim(*env.registry, queue[0]);
        ASSERT_TRUE(claim.has_value());
        env.commitClaim(*claim, env.election->candidatePath());
    }
    EXPECT_EQ(env.tailer->stateSnapshot().mutationStatus(version), CatalogMutationStatus::Pending);
    EXPECT_EQ(env.blobsetState(source.blobsets.at(0)), "C");
    env.assertCleanCatalog();

    {
        const auto claim = env.claim(*env.registry, env.queue().at(0));
        ASSERT_TRUE(claim.has_value());
        env.commitClaim(*claim, env.election->candidatePath());
    }
    /// The merged part keeps the old data version here, so it is mutated next.
    ASSERT_EQ(env.mutationRound(1).assigned, 1u);
    EXPECT_EQ(env.tailer->waitForMutation(version, 1), CatalogMutationStatus::Pending);
    {
        const auto claim = env.claim(*env.registry, env.queue().at(0));
        ASSERT_TRUE(claim.has_value());
        env.commitClaim(*claim, env.election->candidatePath());
    }
    EXPECT_EQ(env.tailer->waitForMutation(version, 10'000), CatalogMutationStatus::Done);
    const auto mutations = env.tailer->mutations();
    EXPECT_TRUE(mutations.pending.empty());
    ASSERT_TRUE(mutations.finished.contains(version));
    EXPECT_FALSE(mutations.finished.at(version).is_killed);
    EXPECT_GT(mutations.finished.at(version).finish_time_sec, 0u);
    env.assertCleanCatalog();
}

/// A killed mutation: its assignment is stale and cancelled. A failing one is never given up, and does not take the place of
/// merges in the queue while it waits for its next attempt.
TEST(SharedCatalogMergeMutations, KillAndRetry)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");
    const UInt64 version = env.mutate().mutationVersion();
    ASSERT_EQ(env.mutationRound(8).assigned, 1u);

    for (size_t i = 0; i < 3; ++i)
    {
        const auto queued = env.queue().at(0);
        const auto claim = env.claim(*env.registry, queued);
        ASSERT_TRUE(claim.has_value());
        auto session = env.zk();
        releaseMergeClaim(*session, env.root, env.paths, queued.name, env.registry->owner(), claim->blobset->id(), "boom", 0);
    }
    ASSERT_TRUE(env.queue().at(0).assignment.isMutationWaitingForRetry());
    EXPECT_EQ(env.mutationRound(8, /*max_queue=*/ 10, /*max_merge_attempts=*/ 2).cancelled, 0u);
    ASSERT_EQ(env.queue().size(), 1u);
    EXPECT_EQ(env.queue().at(0).assignment.last_exception, "boom");

    env.insertPart("b1", "2");
    env.insertPart("b2", "2");
    const auto with_merge = env.mutationRound(/*max_mutations=*/ 1, /*max_queue=*/ 1, /*max_merge_attempts=*/ 2);
    EXPECT_EQ(with_merge.assigned, 1u);
    EXPECT_EQ(env.queue().at(1).assignment.type, MergeAssignmentType::Merge);

    env.kill(version);
    EXPECT_EQ(env.tailer->waitForMutation(version, 1), CatalogMutationStatus::Killed);
    EXPECT_TRUE(MergeScheduler::staleReason(env.queue().at(0).assignment, env.tailer->stateSnapshot()).has_value());
    EXPECT_EQ(env.mutationRound(8).cancelled, 1u);
    for (const auto & queued : env.queue())
        EXPECT_NE(queued.assignment.type, MergeAssignmentType::Mutate);
    env.assertCleanCatalog();
}

/// `M-PATCH` (protocol section 7.11, work item `P2.8`): the parts get the version `2P + 1`, every touched partition gets a
/// new patch fence, and nothing that does not change the updated rows conflicts.
TEST(SharedCatalogPatchCommit, CommitsAtTheVersionOfItsBasis)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");
    env.insertPart("a2", "1");
    env.insertPart("b1", "2");
    const auto basis = env.tailer->stateSnapshot().commitBasis();

    /// After `P`: an insert and a merge of the updated partition, and a drop and an update of partitions that are not updated.
    env.insertPart("a3", "1");
    ASSERT_EQ(env.round().assigned, 1u);
    {
        const auto claim = env.claim(*env.registry, env.queue().at(0));
        ASSERT_TRUE(claim.has_value());
        env.commitClaim(*claim, env.election->candidatePath());
    }
    env.insertPart("c1", "3");
    env.dropRange({"3"});
    env.patchNow("other", "4");

    UUID blobset;
    const auto result = env.patch("x", {"1", "2"}, basis, &blobset);
    ASSERT_TRUE(result.position.has_value()) << result.conflict;
    EXPECT_EQ(result.attempts, 1u);
    EXPECT_EQ(*result.position, *env.tailer->stateSnapshot().position());
    EXPECT_EQ(env.blobsetState(blobset), "C");

    const auto state = env.tailer->stateSnapshot();
    for (const String partition : {"1", "2"})
    {
        const auto * part = state.findActivePart(scmt_test::makeUUID("x-" + partition));
        ASSERT_TRUE(part);
        EXPECT_EQ(part->kind, CatalogPartKind::Patch);
        EXPECT_EQ(part->min_block, 2 * basis.position + 1);
        EXPECT_EQ(part->max_block, 2 * basis.position + 1);
        EXPECT_EQ(part->data_version, 2 * basis.position + 1);
        EXPECT_EQ(state.commitBasis().patchFenceVersion(partition), std::optional<UInt64>(1));
    }
    EXPECT_EQ(state.skippedGroupsCount(), 0u);

    env.patchNow("y", "1");
    EXPECT_EQ(env.tailer->stateSnapshot().commitBasis().patchFenceVersion("1"), std::optional<UInt64>(2));
    EXPECT_EQ(env.tailer->stateSnapshot().commitBasis().patchFenceVersion("2"), std::optional<UInt64>(1));
    env.assertCleanCatalog();
}

/// What conflicts with a patch computed at `P`: another patch, a range drop and a mutation committed after it. The attempt
/// commits nothing, its blobset is abandoned, and the update succeeds at a new `P`.
TEST(SharedCatalogPatchCommit, ConflictsAreRecomputed)
{
    struct Case
    {
        String name;
        std::function<void(SchedulerEnv &)> change;
        String conflict;
    };
    const std::vector<Case> cases{
        {"patch", [](SchedulerEnv & env) { env.patchNow("winner", "2"); }, "another lightweight update"},
        {"range drop", [](SchedulerEnv & env) { env.dropRange({"1"}); }, "a range drop"},
        {"table-wide drop", [](SchedulerEnv & env) { env.dropRange({}); }, "a range drop"},
        {"mutation", [](SchedulerEnv & env) { env.mutate(); }, "a mutation"},
        {"mutation of another partition", [](SchedulerEnv & env) { env.mutate("DELETE WHERE 1", "7"); }, "a mutation"},
    };
    /// With fences that do not exist at the basis, and with ones that do.
    for (const bool fences_exist : {false, true})
    {
        for (const auto & test_case : cases)
        {
            SCOPED_TRACE(test_case.name + (fences_exist ? ", fences exist" : ", no fences"));
            SchedulerEnv env;
            env.insertPart("a0", "1");
            if (fences_exist)
            {
                env.dropRange({"1"});
                env.dropRange({"2"});
                env.patchNow("older", "1");
                env.patchNow("older", "2");
            }
            env.insertPart("a1", "1");
            env.insertPart("b1", "2");

            const auto basis = env.tailer->stateSnapshot().commitBasis();
            test_case.change(env);
            const size_t entries = env.logEntries();

            UUID blobset;
            const auto conflicted = env.patch("x", {"1", "2"}, basis, &blobset);
            EXPECT_FALSE(conflicted.position.has_value());
            EXPECT_TRUE(conflicted.conflict.starts_with(test_case.conflict)) << conflicted.conflict;
            EXPECT_EQ(env.logEntries(), entries);
            EXPECT_EQ(env.blobsetState(blobset), "A");
            EXPECT_FALSE(env.tailer->stateSnapshot().findActivePart(scmt_test::makeUUID("x-1")));
            EXPECT_FALSE(env.harness.writer_zk->exists(env.paths.part(scmt_test::makeUUID("x-1"))));

            const auto retried = env.patch("y", {"1", "2"}, env.tailer->stateSnapshot().commitBasis());
            EXPECT_TRUE(retried.position.has_value()) << retried.conflict;
            EXPECT_EQ(env.tailer->stateSnapshot().skippedGroupsCount(), 0u);
            env.assertCleanCatalog();
        }
    }
}

/// The outcome of `M-PATCH` after a lost request, a lost response, and a request that Keeper applies late: one group.
TEST(SharedCatalogPatchCommit, UnknownOutcome)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");
    SCOPE_EXIT({ FailPointInjection::disableAllFailPoints(); });

    for (const String failpoint : {"scmt_m_patch_before", "scmt_m_patch_after", "scmt_m_patch_late"})
    {
        SCOPED_TRACE(failpoint);
        const size_t entries = env.logEntries();
        FailPointInjection::enableFailPoint(failpoint);
        UUID blobset;
        const auto result = env.patch(failpoint, {"1"}, env.tailer->stateSnapshot().commitBasis(), &blobset);
        ASSERT_TRUE(result.position.has_value()) << result.conflict;
        EXPECT_EQ(result.unknown_outcomes, 1u);
        EXPECT_EQ(result.attempts, failpoint == "scmt_m_patch_after" ? 1u : 2u);
        EXPECT_EQ(env.logEntries(), entries + 2);
        EXPECT_EQ(*result.position, *env.tailer->stateSnapshot().position());
        EXPECT_EQ(env.blobsetState(blobset), "C");
        EXPECT_TRUE(env.tailer->stateSnapshot().findActivePart(scmt_test::makeUUID(failpoint + "-1")));
    }
    EXPECT_EQ(env.tailer->stateSnapshot().commitBasis().patchFenceVersion("1"), std::optional<UInt64>(3));
    env.assertCleanCatalog();
}

/// A range drop covers the patch parts of the dropped partition, and only those.
TEST(SharedCatalogPatchCommit, RangeDropCoversPatches)
{
    SchedulerEnv env;
    const auto a1 = env.insertPart("a1", "1");
    const auto b1 = env.insertPart("b1", "2");
    const auto x1 = env.patchNow("x", "1");
    const auto x2 = env.patchNow("x", "2");

    env.dropRange({"1"});
    auto state = env.tailer->stateSnapshot();
    EXPECT_FALSE(state.findActivePart(a1));
    EXPECT_FALSE(state.findActivePart(x1));
    EXPECT_TRUE(state.findActivePart(b1));
    EXPECT_TRUE(state.findActivePart(x2));

    env.dropRange({});
    EXPECT_TRUE(env.tailer->stateSnapshot().activeParts().empty());
    env.assertCleanCatalog();
}

/// `M-MERGE` of a merge that applies a patch part (protocol section 7.2): it fails if the patch part is not active any more,
/// the patch part stays when it succeeds, and the scheduler cancels an assignment whose patch part is gone.
TEST(SharedCatalogPatchMerges, AppliedPatchMustBeActive)
{
    SchedulerEnv env;
    const auto a1 = env.insertPart("a1", "1");
    const auto a2 = env.insertPart("a2", "1");
    const auto x = env.patchNow("x", "1");
    const UInt64 patch_version = env.tailer->stateSnapshot().findActivePart(x)->data_version;

    const MergeScheduler::Selector merge_with_patch = [&](const CatalogState & state, const MergeQueueUsage & usage) -> std::optional<MergeAssignment>
    {
        if (usage.sources.contains(a1) || !state.findActivePart(a1) || !state.findActivePart(x))
            return std::nullopt;
        MergeAssignment assignment;
        assignment.partition_id = "1";
        assignment.base_partition_id = "1";
        assignment.result_part_name = "merged";
        assignment.source_parts = {a1, a2};
        assignment.applied_patches = {x};
        assignment.result_data_version = patch_version;
        return assignment;
    };
    const auto round = [&]
    {
        return env.scheduler.runRound(
            *env.leader_zk, env.tailer->stateSnapshot(), env.election->fence(), merge_with_patch, 10, 4, std::numeric_limits<Int64>::max());
    };

    ASSERT_EQ(round().assigned, 1u);
    EXPECT_TRUE(MergeScheduler::usageOf(env.queue()).applied_patches.contains(x));
    {
        const auto claim = env.claim(*env.registry, env.queue().at(0));
        ASSERT_TRUE(claim.has_value());
        env.dropPart(x);
        EXPECT_EQ(errorCodeOf([&] { env.commitClaim(*claim, env.election->candidatePath()); }), ErrorCodes::ABORTED);
        EXPECT_EQ(env.blobsetState(claim->blobset->id()), "A");
    }
    EXPECT_TRUE(env.tailer->stateSnapshot().findActivePart(a1));
    EXPECT_TRUE(MergeScheduler::staleReason(env.queue().at(0).assignment, env.tailer->stateSnapshot()).has_value());
    EXPECT_EQ(round().cancelled, 1u);
    EXPECT_TRUE(env.queue().empty());
    env.assertCleanCatalog();
}

TEST(SharedCatalogPatchMerges, AppliedPatchStays)
{
    SchedulerEnv env;
    const auto a1 = env.insertPart("a1", "1");
    const auto x = env.patchNow("x", "1");
    const auto state = env.tailer->stateSnapshot();

    MergeAssignment assignment;
    assignment.partition_id = "1";
    assignment.base_partition_id = "1";
    assignment.result_part_name = "merged";
    assignment.source_parts = {a1};
    assignment.applied_patches = {x};
    assignment.result_data_version = state.findActivePart(x)->data_version;
    assignment.setBasis(state);
    ASSERT_TRUE(assignMerges(*env.zk(), env.paths, env.election->fence(), env.queueVersion(), {assignment}).has_value());

    const auto claim = env.claim(*env.registry, env.queue().at(0));
    ASSERT_TRUE(claim.has_value());
    env.commitClaim(*claim, env.election->candidatePath());
    const auto merged = env.tailer->stateSnapshot();
    EXPECT_FALSE(merged.findActivePart(a1));
    EXPECT_TRUE(merged.findActivePart(x));
    ASSERT_EQ(merged.activeParts().size(), 2u);
    for (const auto & [uuid, record] : merged.activeParts())
        EXPECT_EQ(record.data_version, assignment.result_data_version);
    env.assertCleanCatalog();
}

/// A planner that listed the queue before another one assigned has to plan again (protocol section 11.5): nothing but the
/// version of `T/merges/queue` tells it that its plan may conflict with the new assignment.
TEST(SharedCatalogPatchMerges, AssignRequiresTheListedQueue)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");
    env.insertPart("a2", "1");
    env.insertPart("b1", "2");
    env.insertPart("b2", "2");
    env.patchNow("x", "1");
    const int32_t listed = env.queueVersion();

    MergeAssignment assignment;
    assignment.partition_id = "2";
    assignment.base_partition_id = "2";
    assignment.result_part_name = "optimize";
    assignment.source_parts = {scmt_test::makeUUID("b1"), scmt_test::makeUUID("b2")};
    assignment.setBasis(env.tailer->stateSnapshot());

    /// `OPTIMIZE` assigns after the round listed the queue: the round assigns nothing.
    const auto interrupted = env.scheduler.runRound(
        *env.leader_zk, env.tailer->stateSnapshot(), env.election->fence(), SchedulerEnv::allPartsOfOnePartition(), 10, 4,
        std::numeric_limits<Int64>::max(), 0, {}, 0,
        [&]
        {
            EXPECT_TRUE(assignMerges(*env.zk(), env.paths, env.election->fence(), listed, {assignment}).has_value());
            return env.tailer->stateSnapshot();
        });
    EXPECT_EQ(interrupted.assigned, 0u);
    ASSERT_EQ(env.queue().size(), 1u);
    EXPECT_EQ(env.queue().at(0).assignment.result_part_name, "optimize");

    EXPECT_FALSE(assignMerges(*env.zk(), env.paths, env.election->fence(), listed, {assignment}).has_value());
    EXPECT_EQ(env.queue().size(), 1u);

    EXPECT_EQ(env.round().assigned, 1u);
    EXPECT_EQ(env.queue().size(), 2u);
    env.assertCleanCatalog();
}

/// With patch parts in the table a round plans on the state at the tip after it listed the queue: a merge that left the
/// queue before the listing has its result in that state.
TEST(SharedCatalogPatchMerges, PlansOnTheStateAtTheTip)
{
    SchedulerEnv env;
    env.insertPart("a1", "1");
    env.insertPart("a2", "1");
    const auto without_patches = env.tailer->stateSnapshot();
    env.patchNow("x", "1");
    const auto with_patches = env.tailer->stateSnapshot();
    EXPECT_FALSE(MergeScheduler::needsStateAtTip(without_patches));
    EXPECT_TRUE(MergeScheduler::needsStateAtTip(with_patches));

    ASSERT_EQ(env.round().assigned, 1u);
    {
        const auto claim = env.claim(*env.registry, env.queue().at(0));
        ASSERT_TRUE(claim.has_value());
        env.commitClaim(*claim, env.election->candidatePath());
    }
    ASSERT_TRUE(env.queue().empty());

    /// The round starts with the state before the merge: its sources are still active there.
    size_t refreshes = 0;
    const auto round = env.scheduler.runRound(
        *env.leader_zk, with_patches, env.election->fence(), SchedulerEnv::allPartsOfOnePartition(), 10, 4,
        std::numeric_limits<Int64>::max(), 0, {}, 0, [&] { ++refreshes; return env.tailer->stateSnapshot(); });
    EXPECT_EQ(refreshes, 1u);
    EXPECT_EQ(round.assigned, 0u);
    env.assertCleanCatalog();
}

/// A `DROP_EMPTY_PARTS` assignment (work item `P5.7`): claimed without a blobset, committed as `M-PART-DROP` of kind `drop_part`.
TEST(SharedCatalogMergeScheduler, DropEmptyPartsAssignment)
{
    SchedulerEnv env;
    const auto a1 = env.insertPart("a1", "1");
    const auto a2 = env.insertPart("a2", "1");

    MergeAssignment assignment;
    assignment.type = MergeAssignmentType::DropEmptyParts;
    assignment.partition_id = "1";
    assignment.base_partition_id = "1";
    assignment.source_parts = {a1};
    EXPECT_EQ(env.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
    assignment.setBasis(env.tailer->stateSnapshot());
    EXPECT_TRUE(assignment.writesNoData());
    EXPECT_FALSE(assignment.dropsExpiredParts());
    ASSERT_TRUE(assignMerges(*env.zk(), env.paths, env.election->fence(), env.queueVersion(), {assignment}).has_value());

    const auto queue = env.queue();
    ASSERT_EQ(queue.size(), 1u);
    EXPECT_EQ(queue[0].assignment.type, MergeAssignmentType::DropEmptyParts);
    const auto claim = env.claim(*env.registry, queue[0]);
    ASSERT_TRUE(claim.has_value());
    EXPECT_FALSE(claim->blobset.has_value());
    commitTTLDrop(env, *claim, env.election->candidatePath(), CatalogReplaceKind::DropPart);

    EXPECT_FALSE(env.tailer->stateSnapshot().findActivePart(a1));
    EXPECT_TRUE(env.tailer->stateSnapshot().findActivePart(a2));
    EXPECT_TRUE(env.queue().empty());
    EXPECT_EQ(lastHeader(env).replace_kind, CatalogReplaceKind::DropPart);
    env.assertCleanCatalog();
}

/// A `DROP_PATCHES` assignment: claimed without a blobset, committed as `M-PART-DROP` of kind `drop_part`.
TEST(SharedCatalogPatchMerges, DropPatchesAssignment)
{
    SchedulerEnv env;
    const auto a1 = env.insertPart("a1", "1");
    const auto x = env.patchNow("x", "1");
    const auto state = env.tailer->stateSnapshot();

    MergeAssignment assignment;
    assignment.type = MergeAssignmentType::DropPatches;
    assignment.partition_id = SchedulerEnv::patchPartition("1");
    assignment.base_partition_id = "1";
    assignment.source_parts = {x};
    assignment.setBasis(state);
    EXPECT_TRUE(assignment.writesNoData());
    EXPECT_FALSE(assignment.dropsExpiredParts());
    EXPECT_TRUE(assignment.isInPartition("1"));
    EXPECT_TRUE(assignment.isInPartition(SchedulerEnv::patchPartition("1")));
    EXPECT_FALSE(assignment.isInPartition("2"));
    ASSERT_TRUE(assignMerges(*env.zk(), env.paths, env.election->fence(), env.queueVersion(), {assignment}).has_value());

    const auto queue = env.queue();
    ASSERT_EQ(queue.size(), 1u);
    EXPECT_EQ(queue[0].assignment.type, MergeAssignmentType::DropPatches);
    const auto claim = env.claim(*env.registry, queue[0]);
    ASSERT_TRUE(claim.has_value());
    EXPECT_FALSE(claim->blobset.has_value());
    commitTTLDrop(env, *claim, env.election->candidatePath(), CatalogReplaceKind::DropPart);

    EXPECT_FALSE(env.tailer->stateSnapshot().findActivePart(x));
    EXPECT_TRUE(env.tailer->stateSnapshot().findActivePart(a1));
    EXPECT_TRUE(env.queue().empty());
    const auto header = lastHeader(env);
    EXPECT_EQ(header.replace_kind, CatalogReplaceKind::DropPart);
    EXPECT_EQ(header.assignment, claim->name);
    env.assertCleanCatalog();
}

/// Which patch parts a merge applies, and which merges the patch parts forbid (design section 9.3, protocol section 7.2).
TEST(SharedCatalogPatchMerges, Predicate)
{
    CatalogState state;
    CatalogLogHeader create = scmt_test::makeHeader(CatalogLogGroupType::CreateTable, "create");
    create.metadata = "CREATE TABLE t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k";
    create.catalog_format = CATALOG_FORMAT_VERSION;
    state.applyGroup(0, create, {});

    const String columns_a = "patch-0123456789abcdef0123456789abcdef-1";
    const String columns_b = "patch-fedcba9876543210fedcba9876543210-1";
    const auto add = [&](UInt64 header_seq, const String & seed)
    {
        CatalogLogHeader header = scmt_test::makeHeader(CatalogLogGroupType::AddParts, "add-" + seed);
        header.committing_blobset = scmt_test::makeUUID("bs-" + seed);
        header.part_count = 1;
        state.applyGroup(header_seq, header, std::array{scmt_test::makePart(seed, "1", 0, 10)});
        return *state.findActivePart(scmt_test::makeUUID(seed));
    };
    UInt64 patch_fence = 0;
    const auto add_patch = [&](UInt64 header_seq, const String & seed, const String & partition)
    {
        CatalogLogHeader header = scmt_test::makeHeader(CatalogLogGroupType::Patch, "patch-" + seed);
        header.part_count = 1;
        header.patch_position = header_seq - 1;
        header.fence_versions = {{"1", ++patch_fence}};
        auto part = scmt_test::makePart(seed, partition);
        part.kind = CatalogPartKind::Patch;
        state.applyGroup(header_seq, header, std::array{part});
        return *state.findActivePart(part.part_uuid);
    };
    const auto replace = [&](UInt64 header_seq, const std::vector<CatalogPartRecord> & sources, const String & seed, UInt64 data_version)
    {
        CatalogLogHeader header = scmt_test::makeHeader(CatalogLogGroupType::ReplaceParts, "replace-" + seed);
        header.replace_kind = CatalogReplaceKind::Merge;
        header.part_count = 1;
        auto part = scmt_test::makePart(seed, sources.front().partition_id);
        part.kind = sources.front().kind;
        part.has_explicit_range = true;
        part.min_block = sources.front().min_block;
        part.max_block = sources.back().max_block;
        part.level = 1;
        part.data_version = data_version;
        for (const auto & source : sources)
            header.source_parts.push_back(source.part_uuid);
        state.applyGroup(header_seq, header, std::array{part});
        return *state.findActivePart(part.part_uuid);
    };
    const auto prop = [](const CatalogPartRecord & r)
    {
        const auto info = catalogPartInfoFromRecord(r);
        return PartProperties{.name = info.getPartNameV1(), .info = info};
    };
    const auto applied_to = [&](const SharedCatalogMergePredicate & predicate, const std::vector<CatalogPartRecord> & sources)
    {
        PartsRange range;
        for (const auto & source : sources)
            range.push_back(prop(source));
        std::vector<Int64> versions;
        for (const auto & patch : predicate.getPatchesToApplyOnMerge(range))
            versions.push_back(patch.info.getDataVersion());
        std::ranges::sort(versions);
        return versions;
    };
    using Versions = std::vector<Int64>;

    const auto p1 = add(1, "p1");                          /// data version 4
    const auto p2 = add(3, "p2");                          /// data version 8
    const auto x1 = add_patch(5, "x1", columns_a);         /// data version 9
    const auto y = add_patch(7, "y", columns_b);           /// data version 13
    const auto x2 = add_patch(9, "x2", columns_a);         /// data version 17
    ASSERT_EQ(p2.data_version, 8u);
    ASSERT_EQ(x1.data_version, 9u);
    ASSERT_EQ(y.data_version, 13u);
    ASSERT_EQ(x2.data_version, 17u);
    ASSERT_EQ(state.skippedGroupsCount(), 0u);

    /// Nothing is being merged: a merge applies every patch part, unless it is told not to apply any.
    EXPECT_EQ(applied_to(SharedCatalogMergePredicate(state, {}), {p1, p2}), (Versions{9, 13, 17}));
    EXPECT_EQ(applied_to(SharedCatalogMergePredicate(state, {}, nullptr, /*apply_patches_on_merge=*/ false), {p1, p2}), Versions{});
    EXPECT_TRUE(SharedCatalogMergePredicate(state, {}).canMergeParts(prop(x1), prop(x2)).has_value());

    /// A patch part that a queued merge applies is not merged; other merges still apply it.
    {
        MergeQueueUsage usage;
        usage.applied_patches.insert(x1.part_uuid);
        const SharedCatalogMergePredicate predicate(state, usage);
        EXPECT_FALSE(predicate.canUsePartInMerges(x1).has_value());
        EXPECT_TRUE(predicate.canUsePartInMerges(x2).has_value());
        EXPECT_EQ(applied_to(predicate, {p1, p2}), (Versions{9, 13, 17}));
    }

    /// A patch part that is being merged is not applied, and neither is a later one: the result would claim its version.
    {
        MergeQueueUsage usage;
        usage.sources.insert(y.part_uuid);
        EXPECT_EQ(applied_to(SharedCatalogMergePredicate(state, usage), {p1, p2}), Versions{9});
    }

    /// A merge of patch parts does not span a data version that the result of a queued assignment is going to have.
    {
        MergeQueueUsage usage;
        usage.result_data_versions["1"].insert(13);
        EXPECT_FALSE(SharedCatalogMergePredicate(state, usage).canMergeParts(prop(x1), prop(x2)).has_value());
    }

    /// `p1` was merged with `x1` and `y` applied. Parts on different sides of a patch version are merged only if the merge can
    /// apply the patch part to the lower one.
    const auto p1_patched = replace(11, {p1}, "p1-patched", 13);
    ASSERT_EQ(state.skippedGroupsCount(), 0u);
    EXPECT_TRUE(SharedCatalogMergePredicate(state, {}).canMergeParts(prop(p1_patched), prop(p2)).has_value());
    EXPECT_EQ(applied_to(SharedCatalogMergePredicate(state, {}), {p1_patched, p2}), (Versions{9, 13, 17}));
    {
        MergeQueueUsage usage;
        usage.sources.insert(y.part_uuid);
        EXPECT_FALSE(SharedCatalogMergePredicate(state, usage).canMergeParts(prop(p1_patched), prop(p2)).has_value());
    }
    EXPECT_FALSE(SharedCatalogMergePredicate(state, {}).canMergeParts(prop(x1), prop(x2)).has_value());

    /// A patch part with the updates 9 and 17 cannot be applied without update 13, which is being merged.
    const auto x = replace(13, {x1, x2}, "x", 17);
    ASSERT_EQ(state.skippedGroupsCount(), 0u);
    ASSERT_EQ(x.min_block, 9u);
    EXPECT_EQ(applied_to(SharedCatalogMergePredicate(state, {}), {p2}), (Versions{13, 17}));
    {
        MergeQueueUsage usage;
        usage.sources.insert(y.part_uuid);
        EXPECT_EQ(applied_to(SharedCatalogMergePredicate(state, usage), {p2}), Versions{});
    }
}

/// The commits of a restore (protocol sections 9.4 and 9.7, work item `P5.5`): the parts get new block numbers in their order and
/// keep their level, and a lost response, a lost request and a copy of the request that arrives late commit each batch once.
TEST(SharedCatalogAttachCommit, CommitsBatchesOnceAndInOrder)
{
    SchedulerEnv env;
    env.insertPart("old", "1");
    const auto basis = env.tailer->stateSnapshot().commitBasis();
    /// Neither an insert nor a drop of another partition conflicts.
    env.insertPart("concurrent", "1");
    env.dropRange({"9"});

    auto operation = env.startRestore();
    UInt64 previous = 0;
    UInt64 batch = 0;
    for (const char * failpoint : {"", "scmt_m_attach_copy_before", "scmt_m_attach_copy_after", "scmt_m_attach_copy_late"})
    {
        ++batch;
        const String seed = "restored-" + std::to_string(batch);
        if (*failpoint)
            FailPointInjection::enableFailPoint(failpoint);
        SCOPE_EXIT({ if (*failpoint) FailPointInjection::disableFailPoint(failpoint); });
        const auto result = env.attach(*operation, batch, seed, {"1", "2"}, basis);
        EXPECT_GT(result.position, previous) << failpoint;
        EXPECT_EQ(result.unknown_outcomes, *failpoint ? 1u : 0u) << failpoint;
        previous = result.position;

        const auto state = env.tailer->stateSnapshot();
        const auto * first = state.findActivePart(scmt_test::makeUUID(seed + "-1"));
        const auto * second = state.findActivePart(scmt_test::makeUUID(seed + "-2"));
        ASSERT_TRUE(first && second) << failpoint;
        EXPECT_EQ(second->min_block, 2 * result.position) << failpoint;
        EXPECT_EQ(first->min_block, 2 * (result.position - 1)) << failpoint;
        EXPECT_EQ(first->level, 3u) << failpoint;
        EXPECT_EQ(first->data_version, first->min_block) << failpoint;
        EXPECT_EQ(operation->currentRecord().batch, batch) << failpoint;
    }
    /// The old part, the concurrent one, and two parts per batch.
    EXPECT_EQ(env.tailer->stateSnapshot().activeParts().size(), 2 + 2 * batch);
    /// Every batch is guarded by its number.
#ifndef DEBUG_OR_SANITIZER_BUILD
    /// `LOGICAL_ERROR` aborts in debug and sanitizer builds; check the exceptions only in Release.
    EXPECT_THROW(operation->batchGuard(batch), Exception);
    EXPECT_THROW(operation->batchGuard(batch + 2), Exception);
#endif

    operation->finishBatches();
    EXPECT_TRUE(operation->finished());
    EXPECT_FALSE(env.zk()->exists(env.paths.op(operation->id())));
    env.assertCleanCatalog();
}

/// Every failed check of the commit is definitive: no part appears, and the blobset is abandoned.
TEST(SharedCatalogAttachCommit, ConflictsAbandonTheBatch)
{
    SchedulerEnv env;
    const UUID old_part = env.insertPart("old", "1");
    const auto basis = env.tailer->stateSnapshot().commitBasis();
    const UUID source = env.tailer->stateSnapshot().findActivePart(old_part)->blobsets.at(0);
    auto operation = env.startRestore();
    UUID blobset;

    /// `FENCE-CHECK(Q)`: the partition was dropped after the basis.
    env.dropRange({"2"});
    EXPECT_EQ(errorCodeOf([&] { env.attach(*operation, 1, "dropped", {"1", "2"}, basis, {}, {}, &blobset); }), ErrorCodes::ABORTED);
    EXPECT_EQ(env.blobsetState(blobset), String(1, static_cast<char>(BlobsetState::Abandoned)));
    EXPECT_EQ(operation->currentRecord().batch, 0u);

    /// The in-place backup: active at the version that was read, then deleted. The part refers to the blobset of the backup too.
    CatalogBackupRecord backup;
    backup.state = CatalogBackupState::Active;
    backup.table = env.harness.table_uuid;
    const String backup_path = CatalogPaths::backupPath(env.root, "id");
    env.harness.writer_zk->create(backup_path, backup.serialize(), zkutil::CreateMode::Persistent);
    env.attach(*operation, 1, "in-place", {"1"}, basis, AttachCommitRequest::InPlaceBackup{.id = "id", .version = 0}, {source});
    EXPECT_TRUE(env.zk()->exists(CatalogPaths::blobsetRefPath(env.root, source, toString(scmt_test::makeUUID("in-place-1")))));
    backup.state = CatalogBackupState::Deleting;
    env.harness.writer_zk->set(backup_path, backup.serialize());
    EXPECT_EQ(errorCodeOf([&]
    {
        env.attach(*operation, 2, "deleted", {"1"}, basis, AttachCommitRequest::InPlaceBackup{.id = "id", .version = 0}, {source}, &blobset);
    }), ErrorCodes::BACKUP_NOT_FOUND);
    EXPECT_EQ(env.blobsetState(blobset), String(1, static_cast<char>(BlobsetState::Abandoned)));

    /// The guard: GC abandoned the operation, so its owner, a zombie, commits nothing more.
    const String op_path = env.paths.op(operation->id());
    auto abandoned = OperationRecord::parse(env.harness.writer_zk->get(op_path));
    abandoned.state = OperationState::Abandoned;
    abandoned.reason = "owner dead";
    env.harness.writer_zk->set(op_path, abandoned.serialize());
    EXPECT_EQ(errorCodeOf([&] { env.attach(*operation, 2, "zombie", {"1"}, basis); }), ErrorCodes::SCMT_OPERATION_ABANDONED);

    env.tailer->syncAndApplyToTip();
    EXPECT_EQ(env.tailer->stateSnapshot().activeParts().size(), 2u);
}

/// The answer of the final commit is lost, and GC abandons the operation before its owner reads the record. The log tells whether the
/// commit applied (protocol section 3.7): then the statement succeeds and GC cleans the operation up.
TEST(SharedCatalogOperationCommit, OutcomeOfAnAbandonedOperationIsReadFromTheLog)
{
    SchedulerEnv env;
    const UUID source = env.insertPart("source", "1");
    const VectorWithMemoryTracking<UUID> source_blobsets = env.tailer->stateSnapshot().findActivePart(source)->blobsets;

    for (const bool applied : {true, false})
    {
        const String suffix = applied ? "after" : "before";
        const auto abandon_when = applied ? OperationState::Committed : OperationState::Running;
        {
            const auto op_path = std::make_shared<String>();
            auto operation = env.pinAttach(source_blobsets, env.abandoningGetter(op_path, abandon_when));
            *op_path = operation->path();
            const String failpoint = "scmt_m_op_commit_attach_" + suffix;
            FailPointInjection::enableFailPoint(failpoint);
            SCOPE_EXIT({ FailPointInjection::disableFailPoint(failpoint); });
            UUID blobset;
            const int code = errorCodeOf([&] { env.commitAttach(*operation, "attached-" + suffix, source_blobsets, &blobset); });
            EXPECT_EQ(code, applied ? 0 : ErrorCodes::SCMT_OPERATION_ABANDONED);
            EXPECT_EQ(operation->state(), OperationState::Abandoned);
            EXPECT_EQ(env.blobsetState(blobset), applied ? "C" : "W");
        }
        {
            const auto op_path = std::make_shared<String>();
            auto operation = env.startCopy(env.abandoningGetter(op_path, abandon_when));
            *op_path = operation->path();
            const String failpoint = "scmt_m_attach_copy_" + suffix;
            FailPointInjection::enableFailPoint(failpoint);
            SCOPE_EXIT({ FailPointInjection::disableFailPoint(failpoint); });
            const int code = errorCodeOf([&]
            {
                env.attach(*operation, /*batch=*/ 0, "copied-" + suffix, {"1"}, env.tailer->stateSnapshot().commitBasis());
            });
            EXPECT_EQ(code, applied ? 0 : ErrorCodes::SCMT_OPERATION_ABANDONED);
        }
        env.tailer->syncAndApplyToTip();
        const auto state = env.tailer->stateSnapshot();
        EXPECT_EQ(state.findActivePart(scmt_test::makeUUID("attached-" + suffix)) != nullptr, applied);
        EXPECT_EQ(state.findActivePart(scmt_test::makeUUID("copied-" + suffix + "-1")) != nullptr, applied);
    }
}

namespace
{

/// `MOVE PARTITION TO TABLE` of partition `1` between two tables of one catalog. Every source part has one new part.
struct MoveEnv
{
    SchedulerEnv source;
    SchedulerEnv target{source};
    std::unique_ptr<MultiStepOperation> operation;
    std::optional<Blobset> blobset;

    /// `M-OP-PIN` and `M-INTENT`.
    void start(MultiStepOperation::ZooKeeperGetter get_zookeeper = {})
    {
        MultiStepOperation::PinRequest request;
        request.kind = OperationKind::Move;
        request.owner = source.registry->owner();
        request.own_records = source.registry->ownRecords();
        request.applied_position = source.tailer->appliedPosition().value();
        request.target_table = target.harness.table_uuid;
        operation = MultiStepOperation::pin(
            source.root, source.harness.table_uuid, request, get_zookeeper ? std::move(get_zookeeper) : source.getter(), {}, source.log);
        blobset.emplace(Blobset::create(*source.zk(), source.root, *source.registry, target.harness.table_uuid, "move", "local", ""));
    }

    static UUID newPartOf(const UUID & part) { return scmt_test::makeUUID("moved-" + toString(part)); }

    /// Chooses the active parts of the partition in the applied state of the source, and references their blobsets.
    OperationCommitRequest choose()
    {
        const auto [state, entry] = source.tailer->stateSnapshotAndLastAppliedEntry();
        OperationCommitRequest request{
            .root = source.root,
            .paths = target.paths,
            .owner_node = source.registry->nodeId(),
            .owner_incarnation = source.registry->incarnation(),
            .basis = target.tailer->stateSnapshot().commitBasis(),
            .commit_id = scmt_test::makeUUID("move"),
            .source_table = source.harness.table_uuid,
            .operation_id = operation->id(),
            .replace = false,
            .move = OperationMoveSource{
                .paths = source.paths,
                .basis = state.commitBasis(),
                .partition_id = "1",
                .parts = {},
                .target_table = target.harness.table_uuid,
            },
            .partitions = {},
            .blobset = *blobset,
            .parts = {},
        };
        VectorWithMemoryTracking<UUID> blobsets;
        for (const auto & [uuid, part] : state.activeParts())
        {
            if (part.partition_id != "1")
                continue;
            request.move->parts.push_back(uuid);
            CatalogPartRecord record;
            record.part_uuid = newPartOf(uuid);
            record.partition_id = "1";
            record.storage_type = CatalogPartStorageType::PlainObject;
            record.manifest_blobset = blobset->id();
            record.blobsets.push_back(blobset->id());
            record.blobsets.insert(record.blobsets.end(), part.blobsets.begin(), part.blobsets.end());
            record.rows = part.rows;
            record.bytes = part.bytes;
            record.creation_time_sec = 1000;
            blobsets.insert(blobsets.end(), part.blobsets.begin(), part.blobsets.end());
            request.parts.push_back(std::move(record));
        }
        operation->reference(blobsets, entry);
        return request;
    }

    OperationCommitResult commit(OperationCommitRequest request, MultiStepOperation::ZooKeeperGetter get_zookeeper = {})
    {
        return OperationCommit(
            std::move(request), *operation, get_zookeeper ? std::move(get_zookeeper) : source.getter(), *target.tailer, /*max_retries=*/ 5).run();
    }

    void apply() const
    {
        EXPECT_EQ(source.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        EXPECT_EQ(target.tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        EXPECT_EQ(source.tailer->stateSnapshot().skippedGroupsCount(), 0u);
        EXPECT_EQ(target.tailer->stateSnapshot().skippedGroupsCount(), 0u);
    }

    /// In which of the tables the rows of a part are.
    String where(const UUID & part) const
    {
        apply();
        String result;
        if (source.tailer->stateSnapshot().findActivePart(part))
            result += "source";
        if (target.tailer->stateSnapshot().findActivePart(newPartOf(part)))
            result += "target";
        return result;
    }

    void finish()
    {
        EXPECT_TRUE(operation->releaseAndFinish());
        source.assertCleanCatalog();
        target.assertCleanCatalog();
    }
};

}

/// `M-OP-COMMIT-MOVE` (protocol section 9.9) takes the parts out of the source and adds them to the target once, whatever happens to the
/// request and the answer.
TEST(SharedCatalogMoveCommit, MovesOnce)
{
    for (const String failpoint : {"", "scmt_m_op_commit_move_before", "scmt_m_op_commit_move_after", "scmt_m_op_commit_move_late"})
    {
        SCOPED_TRACE(failpoint);
        MoveEnv env;
        const UUID first = env.source.insertPart("first", "1");
        const UUID second = env.source.insertPart("second", "1");
        const UUID other = env.source.insertPart("other", "2");
        env.target.insertPart("old", "1");
        env.start();
        auto request = env.choose();
        /// It is not in the state of the choice, and it does not conflict.
        const UUID later = env.source.insertPart("later", "1");
        const size_t source_entries = env.source.logEntries();
        const size_t target_entries = env.target.logEntries();

        if (!failpoint.empty())
            FailPointInjection::enableFailPoint(failpoint);
        SCOPE_EXIT({ FailPointInjection::disableAllFailPoints(); });
        const auto result = env.commit(std::move(request));
        EXPECT_FALSE(result.source_changed);
        EXPECT_EQ(result.unknown_outcomes, failpoint.empty() ? 0u : 1u);
        EXPECT_EQ(env.source.logEntries(), source_entries + 1);
        EXPECT_EQ(env.target.logEntries(), target_entries + 3);

        EXPECT_EQ(env.where(first), "target");
        EXPECT_EQ(env.where(second), "target");
        EXPECT_EQ(env.where(other), "source");
        EXPECT_EQ(env.where(later), "source");
        EXPECT_EQ(result.position, *env.target.tailer->appliedPosition());

        const auto state = env.source.tailer->stateSnapshot();
        const auto & removal = state.pendingRemovals().at(first);
        EXPECT_EQ(removal.removal_position, *state.position());
        EXPECT_FALSE(removal.covered_by_range_drop);
        EXPECT_FALSE(env.source.zk()->exists(env.source.paths.part(first)));
        EXPECT_EQ(state.commitBasis().patchFenceVersion("1"), std::optional<UInt64>(1));
        EXPECT_EQ(env.target.tailer->stateSnapshot().activeParts().size(), 3u);
        EXPECT_EQ(env.source.blobsetState(env.blobset->id()), "C");
        env.finish();
    }
}

/// What another commit did to the chosen parts after the choice: this commit never applies, the operation goes on, and a new choice
/// commits what is left.
TEST(SharedCatalogMoveCommit, ConflictsOfTheSource)
{
    struct Case
    {
        String name;
        std::function<void(SchedulerEnv &, const UUID &)> change;
        /// Where the rows of the two parts are after the second choice.
        String first;
        String second;
    };
    const std::vector<Case> cases{
        {"the part is dropped", [](SchedulerEnv & env, const UUID & part) { env.dropPart(part); }, "", "target"},
        {"the partition is dropped", [](SchedulerEnv & env, const UUID &) { env.dropRange({"1"}); }, "", ""},
        {"the table is truncated", [](SchedulerEnv & env, const UUID &) { env.dropRange({}); }, "", ""},
        {"a lightweight update", [](SchedulerEnv & env, const UUID &) { env.patchNow("x", "1"); }, "target", "target"},
    };
    /// With fences that do not exist when the parts are chosen, and with ones that do.
    for (const bool fences_exist : {false, true})
    {
        for (const auto & test_case : cases)
        {
            SCOPED_TRACE(test_case.name + (fences_exist ? ", fences exist" : ", no fences"));
            MoveEnv env;
            if (fences_exist)
            {
                env.source.insertPart("a0", "1");
                env.source.patchNow("older", "1");
                env.source.dropRange({"1"});
            }
            const UUID first = env.source.insertPart("first", "1");
            const UUID second = env.source.insertPart("second", "1");
            env.start();
            auto request = env.choose();
            test_case.change(env.source, first);
            const size_t source_entries = env.source.logEntries();
            const size_t target_entries = env.target.logEntries();

            const auto conflicted = env.commit(std::move(request));
            EXPECT_TRUE(conflicted.source_changed);
            EXPECT_EQ(env.source.logEntries(), source_entries);
            EXPECT_EQ(env.target.logEntries(), target_entries);
            EXPECT_EQ(env.operation->state(), OperationState::Running);
            EXPECT_EQ(env.source.blobsetState(env.blobset->id()), "W");
            EXPECT_EQ(env.where(second), test_case.second.empty() ? "" : "source");

            /// The patch part has a partition of its own and is not chosen: `MOVE PARTITION` refuses it, not the commit.
            auto again = env.choose();
            if (again.parts.empty())
            {
                EXPECT_EQ(test_case.second, "");
                continue;
            }
            EXPECT_FALSE(env.commit(std::move(again)).source_changed);
            EXPECT_EQ(env.where(first), test_case.first);
            EXPECT_EQ(env.where(second), test_case.second);
            EXPECT_TRUE(env.operation->releaseAndFinish());
        }
    }
}

/// A lightweight update that was computed before the move is recomputed: its rows are not in the table any more.
TEST(SharedCatalogMoveCommit, ConflictsOfAnEarlierUpdate)
{
    MoveEnv env;
    const UUID part = env.source.insertPart("part", "1");
    const auto basis = env.source.tailer->stateSnapshot().commitBasis();
    env.start();
    EXPECT_FALSE(env.commit(env.choose()).source_changed);
    const auto result = env.source.patch("x", {"1"}, basis);
    EXPECT_FALSE(result.position.has_value());
    EXPECT_EQ(env.where(part), "target");
    env.finish();
}

/// A range drop of the target is no obstacle, and a new layout is one: the manifests were written with the old one.
TEST(SharedCatalogMoveCommit, ConflictsOfTheTarget)
{
    MoveEnv env;
    const UUID part = env.source.insertPart("part", "1");
    env.start();
    {
        auto request = env.choose();
        env.target.alter(" -- a column", /*layout_changing=*/ true);
        EXPECT_EQ(errorCodeOf([&] { env.commit(std::move(request)); }), ErrorCodes::ABORTED);
        EXPECT_EQ(env.where(part), "source");
    }
    env.start();
    {
        auto request = env.choose();
        env.target.dropRange({"1"});
        const auto result = env.commit(std::move(request));
        EXPECT_FALSE(result.source_changed);
        EXPECT_EQ(result.new_bases, 1u);
        EXPECT_EQ(env.where(part), "target");
    }
}

/// The answer is lost, and GC abandons the operation before its owner reads the record: the log of the target has the outcome.
TEST(SharedCatalogMoveCommit, OutcomeOfAnAbandonedOperationIsReadFromTheLog)
{
    for (const bool applied : {true, false})
    {
        SCOPED_TRACE(applied);
        MoveEnv env;
        const UUID part = env.source.insertPart("part", "1");
        const auto op_path = std::make_shared<String>();
        const auto getter = env.source.abandoningGetter(op_path, applied ? OperationState::Committed : OperationState::Running);
        env.start(getter);
        auto request = env.choose();
        *op_path = env.operation->path();
        FailPointInjection::enableFailPoint(applied ? "scmt_m_op_commit_move_after" : "scmt_m_op_commit_move_before");
        SCOPE_EXIT({ FailPointInjection::disableAllFailPoints(); });
        const int code = errorCodeOf([&] { env.commit(std::move(request), getter); });
        EXPECT_EQ(code, applied ? 0 : ErrorCodes::SCMT_OPERATION_ABANDONED);
        EXPECT_EQ(env.operation->state(), OperationState::Abandoned);
        EXPECT_EQ(env.where(part), applied ? "target" : "source");
    }
}

/// `M-ATTACH-COPY` between two Keeper clusters (protocol section 9.4): the operation in the source holds its blobsets, the one in the
/// target guards the commit, and neither cluster has anything of the other.
TEST(SharedCatalogOperationCommit, CopyAcrossKeeperClusters)
{
    SchedulerEnv source;
    SchedulerEnv target;
    const UUID part = source.insertPart("source", "1");
    const auto blobsets = source.tailer->stateSnapshot().findActivePart(part)->blobsets;
    target.insertPart("old", "1");

    auto pinned = source.pinAttach(blobsets);
    const String reference = CatalogPaths::blobsetRefPath(source.root, blobsets.at(0), operationRefId(pinned->id()));
    EXPECT_TRUE(source.zk()->exists(reference));
    auto copy = target.startCopy();
    EXPECT_FALSE(target.zk()->exists(target.paths.op(pinned->id())));
    EXPECT_FALSE(source.zk()->exists(source.paths.op(copy->id())));

    const auto basis = target.tailer->stateSnapshot().commitBasis();
    /// Dropped after the basis: the commit is sent again on a new one.
    target.dropRange({"1"});
    target.attach(*copy, /*batch=*/ 0, "copied", {"1"}, basis);
    EXPECT_EQ(copy->state(), OperationState::Committed);
    copy->finishBatches();
    pinned->markDone();
    EXPECT_TRUE(pinned->releaseAndFinish());

    EXPECT_FALSE(source.zk()->exists(reference));
    EXPECT_FALSE(source.zk()->exists(source.paths.op(pinned->id())));
    EXPECT_FALSE(target.zk()->exists(target.paths.op(copy->id())));
    EXPECT_EQ(source.tailer->stateSnapshot().activeParts().size(), 1u);
    EXPECT_EQ(target.tailer->stateSnapshot().activeParts().size(), 1u);
    source.assertCleanCatalog();
    target.assertCleanCatalog();
}

/// LOGICAL_ERROR aborts in debug and sanitizer builds.
#ifndef DEBUG_OR_SANITIZER_BUILD
/// R3: a part refers only to blobsets that the operation references.
TEST(SharedCatalogOperationCommit, RefusesBlobsetsWithoutAReference)
{
    SchedulerEnv env;
    const UUID source = env.insertPart("source", "1");
    const UUID other = env.insertPart("other", "1");
    const auto state = env.tailer->stateSnapshot();
    auto operation = env.pinAttach(state.findActivePart(source)->blobsets);
    EXPECT_EQ(errorCodeOf([&] { env.commitAttach(*operation, "attached", state.findActivePart(other)->blobsets); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(operation->state(), OperationState::Running);
}
#endif
