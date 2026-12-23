/// `BACKUP` and `RESTORE` of `SharedCatalogMergeTree` (work item `P5.5`; design section 5.14; protocol sections 9.2 to 9.7).
///
/// A backup takes the parts of one catalog position `P`, which a multi-step operation pins, and references their blobsets, so
/// that merges and drops do not delete the data while it is used:
///  - a copying backup writes the files of the parts to the destination, in the layout of any other `MergeTree` table, and
///    releases the references when they are written;
///  - an in-place backup (`shared_catalog_in_place`) writes only the list of the parts, and turns the references of the
///    operation into references of the backup `R/backups/<id>`, which stay until `SYSTEM DROP SCMT BACKUP`.
///
/// A restore commits new parts to the catalog of the target table in batches, under a `restore` operation: from a copying
/// backup it writes the data again, from an in-place backup it writes new manifests that refer to the objects of the backup.

#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>

#include "config.h"

#include <Backups/BackupEntriesCollector.h>
#include <Backups/BackupEntryFromMemory.h>
#include <Backups/BackupPathUtils.h>
#include <Backups/BackupSettings.h>
#include <Backups/IBackup.h>
#include <Backups/IBackupCompletionHook.h>
#include <Backups/IBackupCoordination.h>
#include <Backups/IRestoreCoordination.h>
#include <Backups/RestoreSettings.h>
#include <Backups/RestorerFromBackup.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/FailPoint.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Core/Settings.h>
#include <Disks/ReadOnlyDiskWrapper.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <IO/copyData.h>
#include <Interpreters/Context.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Interpreters/ProcessList.h>
#include <Storages/MergeTree/Compaction/MergePredicates/SharedCatalogMergePredicate.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/SharedCatalogPartsCollector.h>
#include <Storages/MergeTree/DataPartStorageFromManifest.h>
#include <Storages/MergeTree/MergeTreeDataPartBuilder.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/SharedCatalog/AttachCommit.h>
#include <Storages/MergeTree/SharedCatalog/BlobsetJournal.h>
#include <Storages/MergeTree/SharedCatalog/BucketMap.h>
#include <Storages/MergeTree/SharedCatalog/CatalogBackup.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/InsertCommit.h>
#include <Storages/MergeTree/SharedCatalog/MultiStepOperation.h>

#include <algorithm>
#include <ctime>
#include <filesystem>
#include <limits>
#include <optional>

namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int BACKUP_NOT_FOUND;
    extern const int CANNOT_BACKUP_TABLE;
    extern const int CANNOT_RESTORE_TABLE;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int TABLE_IS_PERMANENTLY_READ_ONLY;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TIMEOUT_EXCEEDED;
}

namespace FailPoints
{
    extern const char scmt_op_before_final_commit[];
    extern const char scmt_op_after_final_commit[];
}

namespace Setting
{
    extern const SettingsUInt64 insert_keeper_max_retries;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 max_parts_per_commit;
    extern const MergeTreeSettingsBool table_readonly;
}

namespace
{

/// How long a backup or a restore waits for this node to apply a position that is in the log.
constexpr UInt64 APPLY_TIMEOUT_MS = 300'000;

/// Ends the operation of a backup (`IBackupCompletionHook`).
class SharedCatalogBackupHook final : public IBackupCompletionHook
{
public:
    SharedCatalogBackupHook(
        StoragePtr storage_,
        std::unique_ptr<SharedCatalog::MultiStepOperation> operation_,
        std::optional<SharedCatalog::CatalogBackupRecord> in_place_backup_,
        LoggerPtr log_)
        : storage(std::move(storage_)), operation(std::move(operation_)), in_place_backup(std::move(in_place_backup_)), log(std::move(log_))
    {
    }

    /// A backup that failed or was cancelled: the operation is abandoned, and GC removes its references and an in-place backup.
    ~SharedCatalogBackupHook() override
    {
        auto component_guard = Coordination::setCurrentComponent("SharedCatalogBackupHook::~SharedCatalogBackupHook");
        operation.reset();
    }

    void onEntriesWritten() override
    {
        auto component_guard = Coordination::setCurrentComponent("SharedCatalogBackupHook::onEntriesWritten");
        FailPointInjection::pauseFailPoint(FailPoints::scmt_op_before_final_commit);
        if (in_place_backup)
        {
            operation->convertToBackup();
            return;
        }

        /// Fails if GC abandoned the operation: then the objects may have been deleted while they were read.
        operation->markDone();
        FailPointInjection::pauseFailPoint(FailPoints::scmt_op_after_final_commit);
        try
        {
            operation->releaseAndFinish();
        }
        catch (...)
        {
            /// The backup does not need the references any more; GC releases them once the operation is abandoned.
            tryLogCurrentException(log, fmt::format("Cannot release the operation {} of a backup that was written", operation->id()));
        }
        operation.reset();
    }

    void onBackupFinalized() override
    {
        if (!in_place_backup)
            return;
        auto component_guard = Coordination::setCurrentComponent("SharedCatalogBackupHook::onBackupFinalized");
        operation->activateBackup(*in_place_backup);
        operation.reset();
    }

private:
    const StoragePtr storage;
    std::unique_ptr<SharedCatalog::MultiStepOperation> operation;
    const std::optional<SharedCatalog::CatalogBackupRecord> in_place_backup;
    const LoggerPtr log;
};

/// The destination of `IBackup::copyFileToDisk` for one file of a part that `RESTORE` writes: the file `file_name` of the part
/// storage `part_storage`, at the synthetic path `path`. The backup reader of an object storage on the same service as the disk of
/// the table copies the file on the side of the storage into an object that the journal of the blobset allocated; every other
/// reader writes it through `writeFile`.
class RestoredFileDisk final : public ReadOnlyDiskWrapper
{
public:
    RestoredFileDisk(const DiskPtr & disk_, DataPartStorageFromManifest & part_storage_, String file_name_, String path_)
        : ReadOnlyDiskWrapper(disk_), disk(disk_), part_storage(part_storage_), file_name(std::move(file_name_)), path(std::move(path_))
    {
    }

    /// The kind of the disk, so that a reader of the same service copies natively (`DataSourceDescription::sameKind`), but never
    /// equal to it: `DiskObjectStorage::copyFile` (the reader of a `Disk` backup) treats an equal disk as a `DiskObjectStorage`
    /// and writes its metadata, and must copy through `writeFile` here instead.
    DataSourceDescription getDataSourceDescription() const override
    {
        auto description = disk->getDataSourceDescription();
        description.zookeeper_name = "SharedCatalogMergeTree restore";
        return description;
    }

#if USE_AWS_S3
    std::shared_ptr<const S3::Client> getS3StorageClient() const override { return disk->getS3StorageClient(); }
    std::shared_ptr<const S3::Client> tryGetS3StorageClient() const override { return disk->tryGetS3StorageClient(); }
#endif

    bool isReadOnly() const override { return false; }

    void writeFileUsingBlobWritingFunction(const String & path_, WriteMode mode, WriteBlobFunction && write_blob_function) override
    {
        checkPath(path_);
        part_storage.writeFileUsingBlobWritingFunction(file_name, mode, std::move(write_blob_function));
    }

    std::unique_ptr<WriteBufferFromFileBase> writeFile(const String & path_, size_t buf_size, WriteMode mode, const WriteSettings & settings) override
    {
        checkPath(path_);
        return part_storage.writeFile(file_name, buf_size, mode, settings);
    }

    void createFile(const String & path_) override
    {
        checkPath(path_);
        part_storage.createFile(file_name);
    }

private:
    void checkPath(const String & path_) const
    {
        if (path_ != path)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A file of a restored part is written to {}, expected {}", path_, path);
    }

    const DiskPtr disk;
    DataPartStorageFromManifest & part_storage;
    const String file_name;
    const String path;
};

SharedCatalog::MultiStepOperationSettings makeOperationSettings(const MergeTreeSettings & storage_settings, size_t max_retries)
{
    SharedCatalog::MultiStepOperationSettings settings;
    settings.max_blobsets_per_batch = storage_settings[MergeTreeSetting::max_parts_per_commit];
    settings.max_retries = max_retries;
    return settings;
}

}

void StorageSharedCatalogMergeTree::backupData(
    BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::backupData");
    /// Activates the table, so that a table that cannot be served fails before anything is written.
    getTailer();

    /// Every host of `BACKUP ON CLUSTER` has the same parts: one of them writes the data to the paths of all.
    auto coordination = backup_entries_collector.getBackupCoordination();
    const String table_path = catalog_paths->root;
    coordination->addReplicatedDataPath(table_path, data_path_in_backup);
    /// As for `KeeperMap` tables, whose data is shared too, the coordination assigns the data to one host.
    coordination->addKeeperMapTable(table_path, catalog_node->registry().nodeId(), data_path_in_backup);

    std::optional<std::unordered_set<String>> partition_ids;
    if (partitions)
        partition_ids = getPartitionIDsFromQuery(*partitions, backup_entries_collector.getContext());

    /// The definition in the backup was collected before: the parts must have the layout it describes.
    const auto metadata_snapshot = getInMemoryMetadataPtr(backup_entries_collector.getContext(), false);
    const UInt64 layout_version = layoutVersionOf(*metadata_snapshot);

    backup_entries_collector.addPostTask(
        [this, holder = shared_from_this(), &backup_entries_collector, coordination, table_path, data_path_in_backup,
         selected_partitions = std::move(partition_ids), layout_version]
        {
            auto task_component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::backupData");
            if (coordination->getKeeperMapDataPath(table_path) != data_path_in_backup)
                return;
            backupPartsOfCatalog(backup_entries_collector, coordination->getReplicatedDataPaths(table_path), selected_partitions, layout_version);
        });
}

void StorageSharedCatalogMergeTree::backupPartsOfCatalog(
    BackupEntriesCollector & backup_entries_collector,
    const Strings & data_paths_in_backup,
    const std::optional<std::unordered_set<String>> & partition_ids,
    UInt64 layout_version)
{
    using namespace SharedCatalog;
    const auto query_context = backup_entries_collector.getContext();
    const auto & backup_settings = backup_entries_collector.getBackupSettings();
    const String table_name = getStorageID().getNameForLogs();
    catalog_node->checkNotZombie();

    /// The backup has every part committed before it on any node.
    auto & catalog_tailer = getTailer();
    catalog_tailer.syncAndApplyToTip();
    const auto applied = catalog_tailer.appliedPosition();
    if (!applied || catalog_tailer.status() != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of table {} is not applied (status {}): cannot back up its data",
            table_name, static_cast<int>(catalog_tailer.status()));

    MultiStepOperation::PinRequest request;
    request.kind = OperationKind::Backup;
    request.owner = catalog_node->registry().owner();
    request.own_records = catalog_node->registry().ownRecords();
    request.applied_position = *applied;
    if (backup_settings.shared_catalog_in_place)
    {
        CatalogBackupRecord record;
        record.table = getStorageID().uuid;
        record.backup_uuid = backup_settings.backup_uuid.value();
        record.backup_id = backup_entries_collector.getBackupId();
        record.create_time_sec = static_cast<UInt64>(::time(nullptr));
        request.backup_id = CatalogBackupRecord::idOf(record.backup_uuid, record.table);
        request.in_place_backup = record;
    }
    const auto in_place_backup = request.in_place_backup;
    const String in_place_id = request.backup_id;

    auto operation = MultiStepOperation::pin(
        catalog_node->root(), getStorageID().uuid, std::move(request), makeCatalogZooKeeperGetter(catalog_node, query_context, "SharedCatalogBackup"),
        makeOperationSettings(*getSettings(), query_context->getSettingsRef()[Setting::insert_keeper_max_retries]), log.load());
    auto & operation_ref = *operation;
    /// Added at once: from here on, whatever fails, the hook ends the operation after the entries are destroyed.
    backup_entries_collector.addCompletionHook(
        std::make_unique<SharedCatalogBackupHook>(shared_from_this(), std::move(operation), in_place_backup, log.load()));

    if (const auto wait = catalog_tailer.waitForPosition(operation_ref.pinnedPosition(), APPLY_TIMEOUT_MS); wait != CatalogWaitResult::Reached)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "This node did not apply the catalog of table {} up to the position {} of the backup (wait result {})",
            table_name, operation_ref.pinnedPosition(), static_cast<int>(wait));
    const CatalogState state = catalog_tailer.stateSnapshot();
    operation_ref.checkSourcePosition(state.position().value());
    if (state.layoutVersion() != layout_version)
        throw Exception(ErrorCodes::CANNOT_BACKUP_TABLE,
            "An `ALTER` changed the layout of table {} (layout version {}, now {}) after `BACKUP` took its definition; retry the `BACKUP`",
            table_name, layout_version, state.layoutVersion());

    /// The parts, and per partition the least data version: an update or a mutation with a higher version is not in every part.
    VectorWithMemoryTracking<const CatalogPartRecord *> records;
    MapWithMemoryTracking<String, UInt64> min_data_versions;
    UInt64 min_data_version = std::numeric_limits<UInt64>::max();
    VectorWithMemoryTracking<UUID> blobsets;
    for (const auto & [_, record] : state.activeParts())
    {
        if (record.kind != CatalogPartKind::Regular || (partition_ids && !partition_ids->contains(record.partition_id)))
            continue;
        records.push_back(&record);
        auto & min_version = min_data_versions.emplace(record.partition_id, record.data_version).first->second;
        min_version = std::min(min_version, record.data_version);
        min_data_version = std::min(min_data_version, record.data_version);
        blobsets.insert(blobsets.end(), record.blobsets.begin(), record.blobsets.end());
    }
    std::sort(records.begin(), records.end(), [](const auto * lhs, const auto * rhs) { return catalogPartInfoFromRecord(*lhs) < catalogPartInfoFromRecord(*rhs); });

    /// A restored part gets a new block number, and the version of a patch part would not match it (I-PATCH): patch parts never
    /// leave their table (protocol section 9.2). A backup without them would lose the updates.
    for (const auto & [_, record] : state.activeParts())
    {
        if (record.kind != CatalogPartKind::Patch)
            continue;
        const String partition_id = basePartitionIdOf(record);
        if (const auto it = min_data_versions.find(partition_id); it != min_data_versions.end() && it->second < record.data_version)
            throw Exception(ErrorCodes::CANNOT_BACKUP_TABLE,
                "Partition {} of table {} has lightweight updates that are not applied to its parts, and patch parts cannot be backed up. "
                "Apply them with `ALTER TABLE ... APPLY PATCHES SETTINGS mutations_sync = 2` and retry the `BACKUP`", partition_id, table_name);
    }
    for (const auto & [version, mutation] : state.pendingMutations())
    {
        /// The definition in the backup is the new one, and only this table knows that the parts are not converted to it yet.
        if (mutation.is_conversion && min_data_version < version)
            throw Exception(ErrorCodes::CANNOT_BACKUP_TABLE,
                "An `ALTER` of table {} still converts its parts (mutation {}, see `system.mutations`): the parts do not match the definition of the "
                "table. Wait until it is done and retry the `BACKUP`", table_name, version);
    }

    operation_ref.reference(blobsets);

    BackupEntries entries;
    if (in_place_backup)
    {
        InPlaceBackupManifest manifest;
        manifest.id = in_place_id;
        manifest.table = getStorageID().uuid;
        manifest.position = state.position().value();
        manifest.disk_name = disk_name;
        manifest.objects_namespace = object_storage->getObjectsNamespace();
        manifest.parts.reserve(records.size());
        for (const auto * record : records)
            manifest.parts.push_back(*record);
        entries.emplace_back(InPlaceBackupManifest::FILE_NAME, std::make_shared<BackupEntryFromMemory>(manifest.serialize()));
    }
    else
    {
        MapWithMemoryTracking<UUID, DataPartPtr> loaded;
        for (const auto & part : getDataPartsVectorForInternalUsage())
            loaded.emplace(part->uuid, part);

        DataPartsVector parts;
        parts.reserve(records.size());
        for (const auto * record : records)
        {
            auto it = loaded.find(record->part_uuid);
            parts.push_back(it != loaded.end() ? it->second : loadPartFromCatalog(*record));
        }
        for (auto & part_entries : backupParts(parts, /*data_path_in_backup=*/ "", backup_settings, query_context))
            entries.insert(entries.end(), std::make_move_iterator(part_entries.backup_entries.begin()), std::make_move_iterator(part_entries.backup_entries.end()));

        /// As for other `MergeTree` tables, the unfinished mutations are written for information: `RESTORE` does not run them.
        for (const auto & [version, mutation] : state.pendingMutations())
            if (!records.empty() && min_data_version < version)
                entries.emplace_back(joinBackupPath("mutations", fmt::format("{:010}.txt", version)),
                    std::make_shared<BackupEntryFromMemory>(fmt::format("block number: {}\ncommands: {}\n", version, mutation.commands)));
    }

    for (const auto & data_path : data_paths_in_backup)
        for (const auto & [name, entry] : entries)
            backup_entries_collector.addBackupEntry(joinBackupPath(data_path, name), entry);

    LOG_INFO(log, "{} of {} parts at catalog position {} (operation {}, pinned position {})",
        in_place_backup ? "In-place backup" : "Backup", records.size(), state.position().value(), operation_ref.id(), operation_ref.pinnedPosition());
}

/// One `RESTORE` into one table. Shared by the data restore tasks, one per part. The last owner ends it: if a task failed or the
/// query was cancelled, the operation and the blobsets that are not committed are abandoned, and GC deletes what was written.
/// Batches that were committed before stay in the table, as the parts of any other failed `RESTORE`.
class StorageSharedCatalogMergeTree::RestoreSession
{
public:
    struct PartToRestore
    {
        /// The name in the backup and what it says about the part.
        String name;
        MergeTreePartInfo info;
        /// Only from an in-place backup.
        std::optional<SharedCatalog::CatalogPartRecord> source;
    };

    RestoreSession(
        std::shared_ptr<StorageSharedCatalogMergeTree> storage_,
        BackupPtr backup_,
        String data_path_in_backup_,
        ContextPtr query_context_,
        std::optional<SharedCatalog::AttachCommitRequest::InPlaceBackup> in_place_backup_,
        VectorWithMemoryTracking<PartToRestore> parts,
        bool restore_broken_parts_as_detached_,
        bool reset_level_);
    ~RestoreSession();

    size_t numParts() const { return positions.size(); }
    /// Writes part `index` to the blobset of its batch, and commits the batches that are complete.
    void restorePart(size_t index);

private:
    struct Batch
    {
        VectorWithMemoryTracking<PartToRestore> parts;
        std::optional<SharedCatalog::Blobset> blobset;
        VectorWithMemoryTracking<SharedCatalog::CatalogPartRecord> records;
        size_t parts_left = 0;
        bool committed = false;
    };

    SharedCatalog::Blobset getBlobset(Batch & batch);
    SharedCatalog::CatalogPartRecord writePart(const PartToRestore & source, const SharedCatalog::Blobset & blobset) const;
    void copyFiles(const String & part_path_in_backup, DataPartStorageFromManifest & storage_of_part) const;
    void referFiles(const SharedCatalog::CatalogPartRecord & source, DataPartStorageFromManifest & storage_of_part) const;
    void writeOwnFiles(const MergeTreePartInfo & info, DataPartStorageFromManifest & storage_of_part) const;
    MutableDataPartPtr loadPart(const PartToRestore & source, const UUID & part_uuid, const String & part_dir, const String & manifest_key) const;
    void commitCompleteBatches();
    void commitBatch(size_t index);
    /// The tasks run on several threads, and a connection with fault injection belongs to one: every write makes its own.
    SharedCatalog::MultiStepOperation::ZooKeeperGetter makeZooKeeperGetter() const
    {
        return storage->makeCatalogZooKeeperGetter(storage->catalog_node, query_context, "SharedCatalogRestore");
    }
    static bool isSkippedFile(const String & file_name);
    void checkNotCancelled() const;

    const std::shared_ptr<StorageSharedCatalogMergeTree> storage;
    const BackupPtr backup;
    const String data_path_in_backup;
    const ContextPtr query_context;
    const std::optional<SharedCatalog::AttachCommitRequest::InPlaceBackup> in_place_backup;
    const bool restore_broken_parts_as_detached;
    /// The level of the parts in the backup is not valid for this table, see `restoreDataFromBackup`.
    const bool reset_level;
    const size_t max_retries;
    const LoggerPtr log;

    /// The parts are written with this metadata, and every batch is checked against this state.
    StorageMetadataPtr metadata_snapshot;
    SharedCatalog::CatalogCommitBasis basis;

    std::unique_ptr<SharedCatalog::MultiStepOperation> operation;

    /// Part index -> batch and the index in it.
    VectorWithMemoryTracking<std::pair<size_t, size_t>> positions;
    std::mutex mutex;
    VectorWithMemoryTracking<Batch> batches;
    /// Batches are committed in order: the block numbers follow the order of the parts.
    size_t next_batch = 0;
    bool is_committing = false;
    bool has_failed = false;
};

StorageSharedCatalogMergeTree::RestoreSession::RestoreSession(
    std::shared_ptr<StorageSharedCatalogMergeTree> storage_,
    BackupPtr backup_,
    String data_path_in_backup_,
    ContextPtr query_context_,
    std::optional<SharedCatalog::AttachCommitRequest::InPlaceBackup> in_place_backup_,
    VectorWithMemoryTracking<PartToRestore> parts,
    bool restore_broken_parts_as_detached_,
    bool reset_level_)
    : storage(std::move(storage_))
    , backup(std::move(backup_))
    , data_path_in_backup(std::move(data_path_in_backup_))
    , query_context(std::move(query_context_))
    , in_place_backup(std::move(in_place_backup_))
    , restore_broken_parts_as_detached(restore_broken_parts_as_detached_)
    , reset_level(reset_level_)
    , max_retries(query_context->getSettingsRef()[Setting::insert_keeper_max_retries])
    , log(storage->log.load())
{
    using namespace SharedCatalog;
    const auto & node = *storage->catalog_node;

    const auto metadata_handle = storage->getInMemoryMetadataPtr(query_context, false);
    metadata_snapshot = metadata_handle;
    const auto current_basis = storage->getTailer().commitBasis();
    if (!current_basis || storage->getTailer().status() != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of table {} is not applied: cannot restore its data", storage->getStorageID().getNameForLogs());
    basis = *current_basis;
    if (const UInt64 layout = storage->layoutVersionOf(*metadata_snapshot); layout != basis.layout_version)
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "A layout-changing `ALTER` of table {} was committed at the start of the `RESTORE` (layout version {}, now {})",
            storage->getStorageID().getNameForLogs(), layout, basis.layout_version);

    /// The order of the parts is preserved, as in any `MergeTree` table.
    std::sort(parts.begin(), parts.end(), [](const auto & lhs, const auto & rhs)
    {
        return std::tie(lhs.info.min_block, lhs.name) < std::tie(rhs.info.min_block, rhs.name);
    });

    /// A part from an in-place backup may refer to many blobsets, and each is an operation of the commit.
    const size_t max_parts = std::max<size_t>(1, (*storage->getSettings())[MergeTreeSetting::max_parts_per_commit]);
    size_t references = 0;
    for (auto & part : parts)
    {
        const size_t part_references = 1 + (part.source ? part.source->blobsets.size() : 0);
        if (batches.empty() || batches.back().parts.size() >= max_parts || references + part_references > 2 * max_parts)
        {
            batches.emplace_back();
            references = 0;
        }
        references += part_references;
        auto & batch = batches.back();
        positions.emplace_back(batches.size() - 1, batch.parts.size());
        batch.parts.push_back(std::move(part));
    }
    for (auto & batch : batches)
    {
        batch.records.resize(batch.parts.size());
        batch.parts_left = batch.parts.size();
    }

    MultiStepOperation::StartRequest request;
    request.kind = OperationKind::Restore;
    request.owner = node.registry().owner();
    request.own_records = node.registry().ownRecords();
    if (in_place_backup)
        request.backup_id = in_place_backup->id;
    operation = MultiStepOperation::start(
        node.root(), storage->getStorageID().uuid, std::move(request), makeZooKeeperGetter(), makeOperationSettings(*storage->getSettings(), max_retries), log);
}

StorageSharedCatalogMergeTree::RestoreSession::~RestoreSession()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::RestoreSession::~RestoreSession");
    for (auto & batch : batches)
    {
        if (!batch.blobset || batch.committed)
            continue;
        try
        {
            /// Returns false if a commit that is not known to have applied did apply: then there is nothing to abandon.
            SharedCatalog::InsertCommit::abandonOwn(makeZooKeeperGetter(), storage->catalog_node->root(), *batch.blobset, "the restore failed", max_retries, log);
        }
        catch (...)
        {
            /// The self-cleanup of the node abandons a `writing` blobset that no writer tracks any more.
            tryLogCurrentException(log, "Cannot abandon a blobset of a failed restore");
        }
    }
    operation.reset();
}

SharedCatalog::Blobset StorageSharedCatalogMergeTree::RestoreSession::getBlobset(Batch & batch)
{
    using namespace SharedCatalog;
    std::lock_guard lock(mutex);
    const auto get_zookeeper = makeZooKeeperGetter();
    /// As for an insert, an intent with an unknown outcome is never sent again with the same UUID (protocol section 3.7).
    for (size_t attempt = 0; !batch.blobset; ++attempt)
    {
        try
        {
            batch.blobset.emplace(Blobset::create(
                *get_zookeeper(), storage->catalog_node->root(), storage->catalog_node->registry(), storage->getStorageID().uuid, "restore",
                storage->disk_name, storage->object_storage->getObjectsNamespace()));
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code) || attempt >= max_retries)
                throw;
            LOG_INFO(log, "M-INTENT of a restore failed with a hardware error (attempt {}), retrying with a new blobset: {}", attempt + 1, e.message());
        }
    }
    return *batch.blobset;
}

void StorageSharedCatalogMergeTree::RestoreSession::checkNotCancelled() const
{
    if (auto process_list_element = query_context->getProcessListElementSafe())
        process_list_element->checkTimeLimit();
}

bool StorageSharedCatalogMergeTree::RestoreSession::isSkippedFile(const String & file_name)
{
    /// The files that belong to the part in its old table: `writeOwnFiles` writes what the new part needs of them. As in
    /// `MergeTreeData::restorePartFromBackup`, transactions are not restored.
    return file_name.ends_with(VersionMetadata::TXN_VERSION_METADATA_FILE_NAME)
        || file_name.ends_with(VersionMetadata::TMP_TXN_VERSION_METADATA_FILE_NAME)
        || file_name.ends_with(IMergeTreeDataPart::METADATA_VERSION_FILE_NAME)
        || file_name == IMergeTreeDataPart::UUID_FILE_NAME
        || file_name == IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME;
}

void StorageSharedCatalogMergeTree::RestoreSession::copyFiles(const String & part_path_in_backup, DataPartStorageFromManifest & storage_of_part) const
{
    const auto write_settings = query_context->getWriteSettings();
    const auto disk = storage->getStoragePolicy()->getVolume(0)->getDisk();
    MapWithMemoryTracking<String, MutableDataPartStoragePtr> projections;
    for (const String & file_name : backup->listFiles(part_path_in_backup, /*recursive=*/ true))
    {
        checkNotCancelled();
        if (isSkippedFile(file_name))
            continue;

        DataPartStorageFromManifest * target = &storage_of_part;
        String target_name = file_name;
        if (const auto separator = file_name.find('/'); separator != String::npos)
        {
            /// The only directories of a part are its projections.
            const String directory = file_name.substr(0, separator);
            target_name = file_name.substr(separator + 1);
            auto it = projections.find(directory);
            if (it == projections.end())
            {
                storage_of_part.createProjection(directory);
                it = projections.emplace(directory, storage_of_part.getProjection(directory)).first;
            }
            target = &assert_cast<DataPartStorageFromManifest &>(*it->second);
        }

        const String path_in_backup = joinBackupPath(part_path_in_backup, file_name);
        if (target->isObjectFile(target_name))
        {
            /// The backup copies the file into a new object of the blobset, on the side of the storage if it can.
            const String path = fs::path(target->getRelativePath()) / target_name;
            backup->copyFileToDisk(
                path_in_backup, std::make_shared<RestoredFileDisk>(disk, *target, target_name, path), path, WriteMode::Rewrite, /*sync=*/ false);
            continue;
        }

        auto in = backup->readFile(path_in_backup);
        auto out = target->writeFile(target_name, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, write_settings);
        copyData(*in, *out, [this] { checkNotCancelled(); });
        out->finalize();
    }
}

void StorageSharedCatalogMergeTree::RestoreSession::referFiles(
    const SharedCatalog::CatalogPartRecord & source, DataPartStorageFromManifest & storage_of_part) const
{
    using namespace SharedCatalog;
    const DataPartStorageFromManifest source_storage(
        storage->getRelativeDataPath(), "backup_" + toString(source.part_uuid), storage->manifest_store,
        Blobset::manifestKey(source.manifest_blobset, source.manifestPartUUID()), storage->object_storage);

    for (auto it = source_storage.iterate(); it->isValid(); it->next())
    {
        if (it->isFile())
        {
            if (!isSkippedFile(it->name()))
                storage_of_part.createHardLinkFrom(source_storage, it->name(), it->name());
            continue;
        }
        storage_of_part.createProjection(it->name());
        const auto source_projection = source_storage.getProjection(it->name());
        auto projection = storage_of_part.getProjection(it->name());
        for (auto projection_it = source_projection->iterate(); projection_it->isValid(); projection_it->next())
            if (!isSkippedFile(projection_it->name()))
                projection->createHardLinkFrom(*source_projection, projection_it->name(), projection_it->name());
    }

    /// The references of the backup protect the blobsets of its record, and only those.
    for (const auto & referenced : storage_of_part.getReferencedBlobsets())
        if (std::ranges::find(source.blobsets, referenced) == source.blobsets.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} of the in-place backup {} refers to blobset {}, which its record does not list",
                source.part_uuid, in_place_backup->id, referenced);
}

void StorageSharedCatalogMergeTree::RestoreSession::writeOwnFiles(const MergeTreePartInfo & info, DataPartStorageFromManifest & storage_of_part) const
{
    const auto write_settings = query_context->getWriteSettings();
    {
        auto out = storage_of_part.writeFile(IMergeTreeDataPart::METADATA_VERSION_FILE_NAME, 4096, WriteMode::Rewrite, write_settings);
        writeIntText(metadata_snapshot->getMetadataVersion(), *out);
        out->finalize();
    }

    /// The part gets a new block number, so the block numbers stored in it are not valid any more.
    IMergeTreeDataPart::writeInvalidatedSystemColumnsFile(
        storage_of_part, "", IMergeTreeDataPart::getSystemColumnsToInvalidate(info), write_settings);

    /// The part gets a new UUID, which only its catalog record has.
    if (!storage_of_part.existsFile("checksums.txt"))
        return;
    MergeTreeDataPartChecksums checksums;
    {
        auto in = storage_of_part.readFile("checksums.txt", getReadSettings(), std::nullopt);
        if (!checksums.read(*in) || !checksums.files.erase(IMergeTreeDataPart::UUID_FILE_NAME))
            return;
    }
    auto out = storage_of_part.writeFile("checksums.txt", DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, write_settings);
    checksums.write(*out);
    out->finalize();
}

MergeTreeData::MutableDataPartPtr StorageSharedCatalogMergeTree::RestoreSession::loadPart(
    const PartToRestore & source, const UUID & part_uuid, const String & part_dir, const String & manifest_key) const
{
    /// From the sealed manifest, as every node will load it.
    auto part_storage = std::make_shared<DataPartStorageFromManifest>(
        storage->getRelativeDataPath(), part_dir, storage->manifest_store, manifest_key, storage->object_storage);
    auto part = MergeTreeDataPartBuilder(*storage, source.name, part_storage, getReadSettings(), PartDirIntent::OpenExisting)
        .withPartInfo(source.info)
        .withPartFormatFromDisk()
        .build();
    part->is_temp = false;
    /// Checks the sizes of the files, and that the partition ID is that of the partition key of this table.
    part->loadColumnsChecksumsIndexes(/*require_columns_checksums=*/ true, /*check_consistency=*/ true);
    part->uuid = part_uuid;

    /// Not loaded from a sealed manifest, see `loadPartFromCatalog`.
    if (metadata_snapshot->hasAnyTTL() && part_storage->existsFile("ttl.txt"))
    {
        SharedCatalog::CatalogPartRecord ttl;
        auto in = part_storage->readFile("ttl.txt", getReadSettings(), std::nullopt);
        readStringUntilEOF(ttl.ttl_infos, *in);
        part->ttl_infos = SharedCatalogPartsCollector::parseCatalogTTLInfos(ttl);
    }
    return part;
}

SharedCatalog::CatalogPartRecord StorageSharedCatalogMergeTree::RestoreSession::writePart(const PartToRestore & source, const SharedCatalog::Blobset & blobset) const
{
    using namespace SharedCatalog;
    const UUID part_uuid = UUIDHelpers::generateV4();
    const String part_dir = fmt::format("tmp_restore_{}_{}", source.name, part_uuid);
    const BlobsetJournal journal(blobset, storage->meta_store);
    DataPartStorageFromManifest part_storage(
        storage->getRelativeDataPath(), part_dir, storage->manifest_store, journal, part_uuid, storage->object_storage,
        /*fail_blob_write_after_n_=*/ 1,
        source.source ? DataPartStorageFromManifest::WriteKind::RestoreInPlace : DataPartStorageFromManifest::WriteKind::RestoreCopy);
    part_storage.createDirectories();
    if (source.source)
        referFiles(*source.source, part_storage);
    else
        copyFiles(joinBackupPath(data_path_in_backup, source.name), part_storage);
    writeOwnFiles(source.info, part_storage);
    part_storage.commitTransaction();

    MutableDataPartPtr part;
    try
    {
        part = loadPart(source, part_uuid, part_dir, blobset.manifestKey(part_uuid));
    }
    catch (...)
    {
        if (!restore_broken_parts_as_detached)
            throw;
        /// The protocol has no write that adds a part to the catalog as a detached one: `M-DETACH` takes an active part, whose data was
        /// read. A part that cannot be read must not become active, not even between two commits.
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Part {} of the backup is broken, and restoring it as a detached part (`restore_broken_parts_as_detached`) is not implemented yet for {}: {}",
            source.name, storage->getName(), getCurrentExceptionMessage(/*with_stacktrace=*/ false));
    }

    CatalogPartRecord record;
    record.part_uuid = part_uuid;
    record.partition_id = part->info.getPartitionId();
    record.bucket = source.source ? source.source->bucket : 0;
    record.kind = CatalogPartKind::Regular;
    record.has_explicit_range = false;
    record.level = reset_level ? 0 : part->info.level;
    record.metadata_version = static_cast<UInt64>(metadata_snapshot->getMetadataVersion());
    record.layout_version = basis.layout_version;
    record.rows = part->rows_count;
    record.bytes = part->getBytesOnDisk();
    SharedCatalogPartsCollector::fillCatalogTTLFields(record, *part, *metadata_snapshot);
    for (const auto & [projection_name, _] : part->getProjectionParts())
        record.projections.push_back(projection_name);
    record.storage_type = CatalogPartStorageType::PlainObject;
    record.creation_time_sec = static_cast<UInt64>(::time(nullptr));
    record.manifest_blobset = blobset.id();
    record.manifest_checksum = part_storage.getManifestChecksum();
    record.blobsets.push_back(blobset.id());
    for (const auto & referenced : part_storage.getReferencedBlobsets())
        if (referenced != blobset.id())
            record.blobsets.push_back(referenced);

    if (source.source && record.rows != source.source->rows)
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "Part {} of the in-place backup {} has {} rows, its record says {}",
            source.name, in_place_backup->id, record.rows, source.source->rows);
    return record;
}

void StorageSharedCatalogMergeTree::RestoreSession::restorePart(size_t index)
{
    checkNotCancelled();
    const auto [batch_index, part_index] = positions.at(index);
    /// The vector of batches does not change after the constructor, and `parts` of a batch neither.
    auto & batch = batches[batch_index];
    const auto & source = batch.parts[part_index];

    SharedCatalog::CatalogPartRecord record;
    try
    {
        record = writePart(source, getBlobset(batch));
    }
    catch (Exception & e)
    {
        e.addMessage("While restoring part {} of table {}", source.name, storage->getStorageID().getNameForLogs());
        throw;
    }

    {
        std::lock_guard lock(mutex);
        batch.records[part_index] = std::move(record);
        --batch.parts_left;
    }
    commitCompleteBatches();
}

void StorageSharedCatalogMergeTree::RestoreSession::commitCompleteBatches()
{
    std::unique_lock lock(mutex);
    /// The thread that commits looks again when it is done; after a failure nothing more is committed.
    if (is_committing || has_failed)
        return;
    is_committing = true;
    while (next_batch < batches.size() && batches[next_batch].parts_left == 0)
    {
        const size_t index = next_batch;
        lock.unlock();
        try
        {
            commitBatch(index);
        }
        catch (...)
        {
            lock.lock();
            has_failed = true;
            is_committing = false;
            throw;
        }
        lock.lock();
        ++next_batch;
    }
    is_committing = false;
}

void StorageSharedCatalogMergeTree::RestoreSession::commitBatch(size_t index)
{
    using namespace SharedCatalog;
    const auto & node = *storage->catalog_node;
    node.checkNotZombie();
    /// Nobody else uses a complete batch.
    auto & batch = batches[index];

    AttachCommitRequest request{
        .root = node.root(),
        .paths = *storage->catalog_paths,
        .blobset = *batch.blobset,
        .owner_node = node.registry().nodeId(),
        .owner_incarnation = node.registry().incarnation(),
        .basis = basis,
        .commit_id = UUIDHelpers::generateV4(),
        .parts = std::move(batch.records),
        .in_place_backup = in_place_backup,
        .copied_table = {},
    };
    const size_t part_count = request.parts.size();

    FailPointInjection::pauseFailPoint(FailPoints::scmt_op_before_final_commit);
    auto & catalog_tailer = storage->getTailer();
    AttachCommit commit(std::move(request), *operation, index + 1, makeZooKeeperGetter(), catalog_tailer, max_retries);
    const auto result = commit.run();
    batch.committed = true;
    batch.blobset.reset();
    FailPointInjection::pauseFailPoint(FailPoints::scmt_op_after_final_commit);

    if (index + 1 == batches.size())
        operation->finishBatches();

    LOG_INFO(log, "Restored batch {} of {} ({} parts) at catalog position {} ({} attempts, {} unknown outcomes)",
        index + 1, batches.size(), part_count, result.position, result.attempts, result.unknown_outcomes);

    if (const auto wait = catalog_tailer.waitForPosition(result.position, APPLY_TIMEOUT_MS); wait != CatalogWaitResult::Reached)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "The restored parts are committed to the catalog at position {}, but this node did not apply it (wait result {})",
            result.position, static_cast<int>(wait));
    storage->syncWorkingSet();
}

void StorageSharedCatalogMergeTree::restoreDataFromBackup(
    RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    using namespace SharedCatalog;
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::restoreDataFromBackup");

    /// As `MergeTreeData::restoreDataFromBackup`.
    if ((*getSettings())[MergeTreeSetting::table_readonly]
        && restorer.getRestoreSettings().create_table != RestoreTableCreationMode::kCreate)
        throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY,
            "Table is in readonly mode: RESTORE adds data to a table with `table_readonly` only if it creates the table, "
            "with the setting `create_table = 'create'`");

    auto backup = restorer.getBackup();
    if (!backup->hasFiles(data_path_in_backup))
        return;

    /// The data is shared: one host of `RESTORE ON CLUSTER` restores it, the others apply the catalog log.
    syncWorkingSetToCatalogTip();
    if (!restorer.getRestoreCoordination()->acquireInsertingDataIntoReplicatedTable(catalog_paths->root))
        return;
    catalog_node->checkNotZombie();

    if (!restorer.isNonEmptyTableAllowed() && !getTailer().stateSnapshot().activeParts().empty())
        RestorerFromBackup::throwTableIsNotEmpty(getStorageID());

    std::optional<std::unordered_set<String>> partition_ids;
    if (partitions)
        partition_ids = getPartitionIDsFromQuery(*partitions, restorer.getContext());

    std::optional<AttachCommitRequest::InPlaceBackup> in_place_backup;
    VectorWithMemoryTracking<RestoreSession::PartToRestore> parts;
    if (const String manifest_path = joinBackupPath(data_path_in_backup, InPlaceBackupManifest::FILE_NAME); backup->fileExists(manifest_path))
    {
        String data;
        readStringUntilEOF(data, *backup->readFile(manifest_path));
        auto manifest = InPlaceBackupManifest::parse(data);
        in_place_backup.emplace(AttachCommitRequest::InPlaceBackup{.id = manifest.id, .version = findInPlaceBackup(manifest, restorer.getContext())});
        for (auto & record : manifest.parts)
        {
            if (partition_ids && !partition_ids->contains(record.partition_id))
                continue;
            if (record.bucket >= bucket_map->bucketCount())
                throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "Part {} of the in-place backup {} is in bucket {}, but table {} has {} buckets",
                    record.part_uuid, manifest.id, record.bucket, getStorageID().getNameForLogs(), bucket_map->bucketCount());
            const auto info = catalogPartInfoFromRecord(record);
            parts.push_back({info.getPartNameV1(), info, std::move(record)});
        }
    }
    else
    {
        Strings part_names = backup->listFiles(data_path_in_backup, /*recursive=*/ false);
        std::erase(part_names, "mutations");
        for (auto & part_name : part_names)
        {
            const auto info = MergeTreePartInfo::tryParsePartName(part_name, format_version);
            if (!info)
                throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "File name {} is not a part's name", joinBackupPath(data_path_in_backup, part_name));
            /// The versions of patch parts are those of their old table (protocol section 9.2).
            if (info->isPatch())
                throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                    "The backup has the patch part {}, which cannot be restored into {}: back up the table after `ALTER TABLE ... APPLY PATCHES`",
                    part_name, getName());
            if (partition_ids && !partition_ids->contains(info->getPartitionId()))
                continue;
            parts.push_back({std::move(part_name), *info, std::nullopt});
        }
    }
    if (parts.empty())
        return;

    /// As `MergeTreeData::restorePartsFromBackup`: `FINAL` treats a part with a non-zero level as already collapsed, which holds
    /// only if the part was merged with the same merge semantics. The rollup rules of `Graphite` come from the server config, not
    /// from the table definition.
    const bool reset_level = merging_params.mode != MergingParams::Ordinary
        && (merging_params.mode == MergingParams::Graphite || !restorer.isTableDefinitionSameAsInBackup(*this));

    auto session = std::make_shared<RestoreSession>(
        std::static_pointer_cast<StorageSharedCatalogMergeTree>(shared_from_this()), backup, data_path_in_backup, restorer.getContext(),
        in_place_backup, std::move(parts), restorer.getRestoreSettings().restore_broken_parts_as_detached, reset_level);
    for (size_t i = 0; i < session->numParts(); ++i)
    {
        restorer.addDataRestoreTask([session, i]
        {
            auto task_component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::restoreDataFromBackup");
            session->restorePart(i);
        });
    }
}

int32_t StorageSharedCatalogMergeTree::findInPlaceBackup(
    const SharedCatalog::InPlaceBackupManifest & manifest, const ContextPtr & query_context) const
{
    using namespace SharedCatalog;
    if (manifest.disk_name != disk_name || manifest.objects_namespace != object_storage->getObjectsNamespace())
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
            "The data of an in-place backup is on disk `{}` (`{}`), but table {} is on disk `{}` (`{}`): it can be restored only on the same disk",
            manifest.disk_name, manifest.objects_namespace, getStorageID().getNameForLogs(), disk_name, object_storage->getObjectsNamespace());

    const String path = CatalogPaths::backupPath(catalog_node->root(), manifest.id);
    const auto get_zookeeper = makeCatalogZooKeeperGetter(catalog_node, query_context, "SharedCatalogRestore");
    const size_t max_retries = query_context->getSettingsRef()[Setting::insert_keeper_max_retries];
    String data;
    Coordination::Stat stat;
    bool found = false;
    for (size_t attempt = 0;; ++attempt)
    {
        try
        {
            auto zookeeper = get_zookeeper();
            zookeeper->sync(path);
            found = zookeeper->tryGet(path, data, &stat);
            break;
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code) || attempt >= max_retries)
                throw;
        }
    }
    if (!found || CatalogBackupRecord::parse(data).state != CatalogBackupState::Active)
        throw Exception(ErrorCodes::BACKUP_NOT_FOUND,
            "The data of the in-place backup {} is not in the shared catalog `{}`: the backup was deleted, or it belongs to another catalog",
            manifest.id, catalog_node->root());
    return stat.version;
}

}
