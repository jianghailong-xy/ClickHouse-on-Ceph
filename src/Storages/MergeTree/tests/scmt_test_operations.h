#pragma once

/// The environment of the gtests of multi-step operations and in-place backups (work items `P1.20`, `P5.5`): one table, a
/// live owner node, and a GC leader that runs real rounds.

#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogBackup.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/GarbageCollector.h>
#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>
#include <Storages/MergeTree/SharedCatalog/MultiStepOperation.h>
#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>
#include <Storages/MergeTree/SharedCatalog/OwnerSelfCleanup.h>
#include <Storages/MergeTree/SharedCatalog/OwnRecordTracker.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>
#include <Storages/MergeTree/tests/scmt_test_keeper.h>
#include <Storages/MergeTree/tests/scmt_test_meta_store.h>

#include <Common/FailPoint.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <filesystem>

namespace scmt_test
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
        meta_store = createTestMetaStore(object_storage);

        GarbageCollectorSettings settings;
        settings.interval_ms = 0;
        settings.old_parts_lifetime_ms = 0;
        auto storage = object_storage;
        auto meta = meta_store;
        gc = std::make_unique<GarbageCollector>(root, gc_registry.owner(), getter(),
            [storage, meta](const String &, const String &) { return BlobsetStorage{storage, meta}; },
            [storage, meta](const String &) { return BlobsetStorage{storage, meta}; },
            settings, getLogger("MultiStepOperationTest"), testDeduplicationWindow);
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
        request.own_records = owner_registry.ownRecords();
        return MultiStepOperation::pin(root, harness.table_uuid, request, getter(), settings(per_batch), getLogger("MultiStepOperationTest"));
    }

    /// `M-OP-PIN` by the process of `registry`, which tracks the operation.
    std::unique_ptr<MultiStepOperation> pinAs(const NodeRegistry & registry, size_t max_retries = 10)
    {
        MultiStepOperation::PinRequest request;
        request.kind = OperationKind::Attach;
        request.owner = registry.owner();
        request.target_table = makeUUID("target-table");
        request.target_partitions = {"all"};
        request.own_records = registry.ownRecords();
        auto op_settings = settings();
        op_settings.max_retries = max_retries;
        return MultiStepOperation::pin(root, harness.table_uuid, request, getter(), op_settings, getLogger("MultiStepOperationTest"));
    }

    /// The record of an in-place backup of the table by the `BACKUP` query `query` with the ID `backup_id`.
    CatalogBackupRecord backupRecord(const String & query, const String & backup_id) const
    {
        CatalogBackupRecord backup;
        backup.table = harness.table_uuid;
        backup.backup_uuid = makeUUID(query);
        backup.backup_id = backup_id;
        backup.create_time_sec = 1000;
        return backup;
    }

    std::unique_ptr<MultiStepOperation> pinBackup(const CatalogBackupRecord & backup, size_t max_retries = 10)
    {
        MultiStepOperation::PinRequest request;
        request.kind = OperationKind::Backup;
        request.owner = owner_registry.owner();
        request.own_records = owner_registry.ownRecords();
        request.backup_id = CatalogBackupRecord::idOf(backup.backup_uuid, backup.table);
        request.in_place_backup = backup;
        auto op_settings = settings();
        op_settings.max_retries = max_retries;
        return MultiStepOperation::pin(root, harness.table_uuid, request, getter(), op_settings, getLogger("MultiStepOperationTest"));
    }

    size_t dropBackup(const String & backup_id_or_uuid) const
    {
        return dropCatalogBackups(root, getter(), backup_id_or_uuid, /*max_retries=*/ 10, getLogger("MultiStepOperationTest"));
    }

    bool backupRef(const UUID & blobset, const String & id) const { return zk->exists(CatalogPaths::blobsetRefPath(root, blobset, backupRefId(id))); }
    CatalogBackupState backupState(const String & id) const { return CatalogBackupRecord::parse(zk->get(CatalogPaths::backupPath(root, id))).state; }

    /// `M-OP-PIN` whose response is lost (`scmt_m_op_pin_after`) and that is not re-read: the record exists, and its
    /// owner gave up on it. Returns its ID.
    String lostPin(const NodeRegistry & registry)
    {
        const Strings before = children(paths.ops());
        {
            FailPointGuard lose_response("scmt_m_op_pin_after");
            EXPECT_THROW(pinAs(registry, /*max_retries=*/ 0), Coordination::Exception);
        }
        const Strings after = children(paths.ops());
        Strings added;
        std::set_difference(after.begin(), after.end(), before.begin(), before.end(), std::back_inserter(added));
        EXPECT_EQ(added.size(), 1u);
        return added.empty() ? String() : added.front();
    }

    /// `M-INTENT` by `registry` whose response is lost (`scmt_m_intent_after`). Returns the blobset UUID.
    UUID lostIntent(const NodeRegistry & registry)
    {
        const String attempts = CatalogPaths::nodeAttemptsPath(root, registry.nodeId());
        const Strings before = children(attempts);
        {
            FailPointGuard lose_response("scmt_m_intent_after");
            auto session = getter()();
            EXPECT_THROW(Blobset::create(*session, root, registry, harness.table_uuid, "insert", "test_disk", ""), Coordination::Exception);
        }
        const Strings after = children(attempts);
        Strings added;
        std::set_difference(after.begin(), after.end(), before.begin(), before.end(), std::back_inserter(added));
        EXPECT_EQ(added.size(), 1u);
        return added.empty() ? UUIDHelpers::Nil : parse<UUID>(added.front());
    }

    /// The state of blobset `blobset` and the reason of an abandonment; `-` once the node is gone.
    std::pair<char, String> blobsetState(const UUID & blobset) const
    {
        String data;
        if (!zk->tryGet(CatalogPaths::blobsetPath(root, blobset), data))
            return {'-', ""};
        const auto parsed = BlobsetRecord::parse(data);
        return {static_cast<char>(parsed.state), parsed.reason};
    }

    OwnerSelfCleanup selfCleanup(const NodeRegistry & registry) const
    {
        return OwnerSelfCleanup(root, registry.owner(), registry.ownRecords(), getter(), getLogger("OwnerSelfCleanupTest"));
    }

    /// A `committed` blobset with one blob object in its journal; with `part_ref`, also referenced by a part.
    UUID committedBlobset(bool part_ref)
    {
        auto session = getter()();
        auto blobset = Blobset::create(*session, root, owner_registry, harness.table_uuid, "insert", "test_disk", "");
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

inline void commitOperation(OpEnv & env, MultiStepOperation & op)
{
    Coordination::Requests ops{op.commitGuard()};
    auto responses = env.zk->multi(ops);
    op.commitApplied(dynamic_cast<const Coordination::SetResponse &>(*responses.at(0)).stat.version);
}

}
