#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>

#include <Common/Exception.h>
#include <Disks/IStoragePolicy.h>
#include <Interpreters/Context.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/AlterCommands.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/PartitionCommands.h>
#include <Storages/MergeTree/SharedCatalog/BucketMap.h>


namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 bucket_count;
    extern const MergeTreeSettingsString shared_bucket_map;
}

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
}

StorageSharedCatalogMergeTree::StorageSharedCatalogMergeTree(
    const StorageID & table_id_,
    const String & /*relative_data_path_*/,
    const StorageInMemoryMetadata & metadata_,
    LoadingStrictnessLevel mode,
    ContextMutablePtr context_,
    const String & date_column_name,
    const MergingParams & merging_params_,
    std::unique_ptr<MergeTreeSettings> settings_)
    : MergeTreeData(
          table_id_,
          metadata_,
          context_,
          date_column_name,
          merging_params_,
          std::move(settings_),
          false, /// require_part_metadata
          mode)
{
    /// The data is in object storage, and the catalog says which blobs belong to which part, so there is nothing
    /// to place on several volumes, to move between them, or to load from a local directory.
    const auto volumes_count = getStoragePolicy()->getVolumes().size();
    if (volumes_count != 1)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "{} does not support a storage policy with several volumes, the policy of table {} has {}",
            getName(), getStorageID().getNameForLogs(), volumes_count);

    if (metadata_.hasUniqueKey())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "{} does not support `UNIQUE KEY`", getName());

    const auto settings = getSettings();
    const UInt64 bucket_count = (*settings)[MergeTreeSetting::bucket_count];
    const String shared_name = (*settings)[MergeTreeSetting::shared_bucket_map];
    if (shared_name.empty())
        bucket_map = std::make_shared<SharedCatalog::BucketMapHolder>(
            SharedCatalog::tableBucketMapRelativePath(table_id_.uuid), "", SharedCatalog::makeInitialBucketMap(bucket_count));
    else
        bucket_map = SharedCatalog::SharedBucketMapRegistry::instance().getOrCreate(
            shared_name, bucket_count, [bucket_count] { return SharedCatalog::makeInitialBucketMap(bucket_count); });
}

StorageSharedCatalogMergeTree::~StorageSharedCatalogMergeTree() = default;

void StorageSharedCatalogMergeTree::throwNotImplemented(const char * operation) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} is not implemented yet for {}", operation, getName());
}

void StorageSharedCatalogMergeTree::alter(const AlterCommands &, ContextPtr, AlterLockHolder &, DDLGuardPtr &)
{
    /// The catalog log is authoritative for the metadata of the table (design section 9.2).
    throwNotImplemented("`ALTER`");
}

Pipe StorageSharedCatalogMergeTree::alterPartition(
    const StorageMetadataPtr & metadata_snapshot, const PartitionCommands & commands, ContextPtr query_context)
{
    for (const auto & command : commands)
    {
        switch (command.type)
        {
            case PartitionCommand::FREEZE_PARTITION:
            case PartitionCommand::FREEZE_ALL_PARTITIONS:
            case PartitionCommand::UNFREEZE_PARTITION:
            case PartitionCommand::UNFREEZE_ALL_PARTITIONS:
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "`FREEZE` and `UNFREEZE` are not supported by {}: the data is in object storage, not in a local directory", getName());
            default:
                break;
        }
    }

    return MergeTreeData::alterPartition(metadata_snapshot, commands, query_context);
}

MutationCounters StorageSharedCatalogMergeTree::getMutationCounters() const
{
    return {};
}

std::map<std::string, MutationCommands> StorageSharedCatalogMergeTree::getUnfinishedMutationCommands() const
{
    return {};
}

std::vector<MergeTreeMutationStatus> StorageSharedCatalogMergeTree::getMutationsStatus() const
{
    return {};
}

MergeTreeData::MutationsSnapshotPtr StorageSharedCatalogMergeTree::getMutationsSnapshot(const IMutationsSnapshot::Params &) const
{
    throwNotImplemented("Reading");
}

CursorPromotersMap StorageSharedCatalogMergeTree::buildPromoters()
{
    throwNotImplemented("Streaming reads");
}

void StorageSharedCatalogMergeTree::dropPartNoWaitNoThrow(const String &)
{
    /// Must not throw. There is no part to drop until the engine can hold parts.
}

void StorageSharedCatalogMergeTree::dropPart(const String &, bool, ContextPtr)
{
    throwNotImplemented("`DROP PART`");
}

void StorageSharedCatalogMergeTree::dropPartition(const ASTPtr &, bool, ContextPtr)
{
    throwNotImplemented("`DROP PARTITION`");
}

PartitionCommandsResultInfo StorageSharedCatalogMergeTree::attachPartition(
    const PartitionCommand &, const StorageMetadataPtr &, ContextPtr)
{
    throwNotImplemented("`ATTACH PARTITION`");
}

void StorageSharedCatalogMergeTree::replacePartitionFrom(const StoragePtr &, const ASTPtr &, bool, ContextPtr)
{
    throwNotImplemented("`REPLACE PARTITION`");
}

void StorageSharedCatalogMergeTree::movePartitionToTable(const StoragePtr &, const ASTPtr &, ContextPtr)
{
    throwNotImplemented("`MOVE PARTITION TO TABLE`");
}

bool StorageSharedCatalogMergeTree::partIsAssignedToBackgroundOperation(const DataPartPtr &) const
{
    return false;
}

void StorageSharedCatalogMergeTree::attachRestoredParts(
    MutableDataPartsVector &&, const ContextPtr &, const std::optional<ZooKeeperRetriesInfo> &)
{
    throwNotImplemented("`RESTORE`");
}

void StorageSharedCatalogMergeTree::startBackgroundMovesIfNeeded()
{
    /// There are no background moves: the policy has one volume.
}

std::unique_ptr<MergeTreeSettings> StorageSharedCatalogMergeTree::getDefaultSettings() const
{
    return std::make_unique<MergeTreeSettings>(getContext()->getMergeTreeSettings());
}

}
