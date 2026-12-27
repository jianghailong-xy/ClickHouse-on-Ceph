#pragma once

#include <Storages/MergeTree/Compaction/MergePredicates/SharedCatalogMergePredicate.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/IPartsCollector.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>

#include <Storages/MergeTree/MergeTreeDataPartTTLInfo.h>

#include <Common/MapWithMemoryTracking.h>

namespace DB
{

/// Collects mergeable part ranges and partition statistics directly from the applied
/// `SharedCatalog::CatalogState` catalog index without reading part manifests or object storage
/// (work item `P1.18`, design section 8).
class SharedCatalogPartsCollector final : public IPartsCollector
{
public:
    /// `exclude_deleted_rows_`: the setting `exclude_deleted_rows_for_part_size_in_merge`.
    SharedCatalogPartsCollector(
        SharedCatalog::CatalogState state_, SharedCatalogMergePredicatePtr merge_pred_, bool exclude_deleted_rows_ = false);
    ~SharedCatalogPartsCollector() override = default;

    static MergeTreePartInfo partInfoFromCatalogRecord(const SharedCatalog::CatalogPartRecord & record);

    /// The TTL infos of the record (`ttl_infos`, the text of `ttl.txt` with its format header); throws on malformed text.
    static MergeTreeDataPartTTLInfos parseCatalogTTLInfos(const SharedCatalog::CatalogPartRecord & record);

    /// Fills the TTL fields of the catalog record of `part`: the table TTL bounds, the TTL infos, and, for a table with a
    /// `RECOMPRESS` TTL, the default codec (work item `P5.2`). The infos and the codec are stored only for tables with a
    /// TTL, so the records of other tables do not grow.
    static void fillCatalogTTLFields(
        SharedCatalog::CatalogPartRecord & record, const IMergeTreeDataPart & part, const StorageInMemoryMetadata & metadata);

    /// Fills `CatalogPartRecord::existing_rows` from `part`.
    static void fillCatalogExistingRows(SharedCatalog::CatalogPartRecord & record, const IMergeTreeDataPart & part);

    /// `IMergeTreeDataPart::checkAllTTLCalculated` over TTL infos from the catalog.
    static bool allTTLCalculated(const StorageInMemoryMetadata & metadata, const MergeTreeDataPartTTLInfos & ttl_infos, UInt64 rows);

    PartProperties buildPartPropertiesFromCatalogRecord(
        const SharedCatalog::CatalogPartRecord & record,
        const StorageMetadataPtr & metadata_snapshot,
        time_t current_time) const;

    CollectedPartsRanges grabAllPossibleRanges(
        const StorageMetadataPtr & metadata_snapshot,
        const StoragePolicyPtr & storage_policy,
        const time_t & current_time,
        const std::optional<PartitionIdsHint> & partitions_hint,
        LogSeriesLimiter & series_log) const override;

    [[nodiscard]] std::expected<PartsRange, PreformattedMessage> grabAllPartsInsidePartition(
        const StorageMetadataPtr & metadata_snapshot,
        const StoragePolicyPtr & storage_policy,
        const time_t & current_time,
        const std::string & partition_id) const override;

    /// Returns the catalog record matching `info` in the collector's snapshot, or nullptr if absent.
    const SharedCatalog::CatalogPartRecord * findRecord(const MergeTreePartInfo & info) const;

private:
    const SharedCatalog::CatalogState state;
    const SharedCatalogMergePredicatePtr merge_pred;
    const bool exclude_deleted_rows;

    /// `IMergeTreeDataPart::getExistingBytesOnDisk` over the record.
    UInt64 getSizeForMerge(const SharedCatalog::CatalogPartRecord & record) const;

    MapWithMemoryTracking<String, const SharedCatalog::CatalogPartRecord *> records_by_name;
};

using SharedCatalogPartsCollectorPtr = std::shared_ptr<const SharedCatalogPartsCollector>;

}
