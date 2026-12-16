#include <Storages/MergeTree/Compaction/PartsCollectors/SharedCatalogPartsCollector.h>

#include <Storages/MergeTree/Compaction/PartsCollectors/Common.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <algorithm>
#include <tuple>

namespace DB
{

namespace
{

struct CatalogPartEntry
{
    const SharedCatalog::CatalogPartRecord * record = nullptr;
    MergeTreePartInfo info;
};

}

SharedCatalogPartsCollector::SharedCatalogPartsCollector(
    SharedCatalog::CatalogState state_,
    SharedCatalogMergePredicatePtr merge_pred_)
    : state(std::move(state_))
    , merge_pred(std::move(merge_pred_))
{
    for (const auto & [_, record] : state.activeParts())
        records_by_name.emplace(partInfoFromCatalogRecord(record).getPartNameV1(), &record);
}

MergeTreePartInfo SharedCatalogPartsCollector::partInfoFromCatalogRecord(const SharedCatalog::CatalogPartRecord & record)
{
    return catalogPartInfoFromRecord(record);
}

PartProperties SharedCatalogPartsCollector::buildPartPropertiesFromCatalogRecord(
    const SharedCatalog::CatalogPartRecord & record,
    const StorageMetadataPtr & metadata_snapshot,
    time_t current_time)
{
    MergeTreePartInfo info = partInfoFromCatalogRecord(record);
    std::set<std::string> projection_names(record.projections.begin(), record.projections.end());

    const bool has_ttl_in_schema = metadata_snapshot && metadata_snapshot->hasAnyTTL();
    const bool all_ttl_calculated_if_any = !has_ttl_in_schema || record.has_ttl || record.rows == 0;

    std::optional<PartProperties::GeneralTTLInfo> general_ttl_info;
    if (has_ttl_in_schema)
    {
        if (record.has_ttl)
        {
            general_ttl_info.emplace(PartProperties::GeneralTTLInfo{
                .has_any_non_finished_ttls = true,
                .has_any_non_finished_row_delete_ttls = metadata_snapshot->hasRowsTTL(),
                .has_any_non_finished_group_by_ttls = false,
                .has_any_non_finished_column_ttls = false,
                .part_max_ttl = static_cast<time_t>(record.ttl_max_sec),
                .row_delete_min_ttl = static_cast<time_t>(record.ttl_min_sec),
                .group_by_min_ttl = 0,
                .group_by_min_of_max_ttl = 0,
                .column_min_ttl = 0,
            });
        }
        else
        {
            general_ttl_info.emplace(PartProperties::GeneralTTLInfo{
                .has_any_non_finished_ttls = false,
                .has_any_non_finished_row_delete_ttls = false,
                .has_any_non_finished_group_by_ttls = false,
                .has_any_non_finished_column_ttls = false,
                .part_max_ttl = 0,
                .row_delete_min_ttl = 0,
                .group_by_min_ttl = 0,
                .group_by_min_of_max_ttl = 0,
                .column_min_ttl = 0,
            });
        }
    }

    return PartProperties{
        .name = info.getPartNameV1(),
        .info = std::move(info),
        .projection_names = std::move(projection_names),
        .all_ttl_calculated_if_any = all_ttl_calculated_if_any,
        .is_in_volume_where_merges_avoid = false,
        .size = record.bytes,
        .age = current_time - static_cast<time_t>(record.creation_time_sec),
        .rows = record.rows,
        .general_ttl_info = std::move(general_ttl_info),
        .recompression_ttl_info = std::nullopt,
    };
}

CollectedPartsRanges SharedCatalogPartsCollector::grabAllPossibleRanges(
    const StorageMetadataPtr & metadata_snapshot,
    const StoragePolicyPtr &,
    const time_t & current_time,
    const std::optional<PartitionIdsHint> & partitions_hint,
    LogSeriesLimiter & series_log) const
{
    VectorWithMemoryTracking<CatalogPartEntry> entries;
    entries.reserve(state.activeParts().size());

    for (const auto & [_, record] : state.activeParts())
    {
        if (merge_pred->areMergesBlockedInPartition(record.partition_id))
            continue;
        if (partitions_hint && !partitions_hint->contains(record.partition_id))
            continue;
        entries.push_back({&record, partInfoFromCatalogRecord(record)});
    }

    std::sort(entries.begin(), entries.end(), [](const CatalogPartEntry & lhs, const CatalogPartEntry & rhs)
    {
        return std::tie(lhs.record->partition_id, lhs.record->bucket, lhs.info)
            < std::tie(rhs.record->partition_id, rhs.record->bucket, rhs.info);
    });

    /// Compute partition statistics across all eligible active parts BEFORE splitting on
    /// per-part mergeability predicates, matching `MergeTreePartsCollector`.
    PartitionsStatistics partitions_stats;
    for (const auto & entry : entries)
    {
        const auto & record = *entry.record;
        PartitionStatistics & stats = partitions_stats[record.partition_id];
        stats.part_count += 1;
        stats.min_age = std::min(stats.min_age, current_time - static_cast<time_t>(record.creation_time_sec));
        stats.total_size += record.bytes;
    }

    /// Group contiguous entries by `(partition_id, bucket)` so ranges never span partitions or buckets,
    /// then split each group on `canUsePartInMerges`.
    PartsRanges result_ranges;
    size_t idx = 0;
    while (idx < entries.size())
    {
        size_t end = idx + 1;
        while (end < entries.size()
            && entries[end].record->partition_id == entries[idx].record->partition_id
            && entries[end].record->bucket == entries[idx].record->bucket)
        {
            ++end;
        }

        std::vector<const SharedCatalog::CatalogPartRecord *> group;
        group.reserve(end - idx);
        for (size_t i = idx; i < end; ++i)
            group.push_back(entries[i].record);

        auto split_groups = splitRangeByPredicate(
            std::move(group),
            [this](const SharedCatalog::CatalogPartRecord * record)
            {
                return merge_pred->canUsePartInMerges(*record);
            },
            series_log);

        for (const auto & range_records : split_groups)
        {
            PartsRange range;
            range.reserve(range_records.size());
            for (const auto * record : range_records)
                range.push_back(buildPartPropertiesFromCatalogRecord(*record, metadata_snapshot, current_time));
            result_ranges.push_back(std::move(range));
        }

        idx = end;
    }

    return {std::move(result_ranges), std::move(partitions_stats)};
}

std::expected<PartsRange, PreformattedMessage> SharedCatalogPartsCollector::grabAllPartsInsidePartition(
    const StorageMetadataPtr & metadata_snapshot,
    const StoragePolicyPtr &,
    const time_t & current_time,
    const std::string & partition_id) const
{
    if (merge_pred->areMergesBlockedInPartition(partition_id))
        return std::unexpected(PreformattedMessage::create("Merges are blocked in partition {}", partition_id));

    VectorWithMemoryTracking<CatalogPartEntry> entries;
    for (const auto & [_, record] : state.activeParts())
    {
        if (record.partition_id == partition_id)
            entries.push_back({&record, partInfoFromCatalogRecord(record)});
    }

    std::sort(entries.begin(), entries.end(), [](const CatalogPartEntry & lhs, const CatalogPartEntry & rhs)
    {
        return std::tie(lhs.record->bucket, lhs.info) < std::tie(rhs.record->bucket, rhs.info);
    });

    if (entries.empty())
        return PartsRange{};

    const UInt32 expected_bucket = entries.front().record->bucket;
    std::vector<const SharedCatalog::CatalogPartRecord *> records;
    records.reserve(entries.size());
    for (const auto & entry : entries)
    {
        if (entry.record->bucket != expected_bucket)
        {
            return std::unexpected(PreformattedMessage::create(
                "Parts in partition {} span multiple buckets ({} and {})",
                partition_id, expected_bucket, entry.record->bucket));
        }
        records.push_back(entry.record);
    }

    if (auto check = checkAllPartsSatisfyPredicate(
            records,
            [this](const SharedCatalog::CatalogPartRecord * record)
            {
                return merge_pred->canUsePartInMerges(*record);
            });
        !check)
    {
        return std::unexpected(std::move(check.error()));
    }

    PartsRange range;
    range.reserve(records.size());
    for (const auto * record : records)
        range.push_back(buildPartPropertiesFromCatalogRecord(*record, metadata_snapshot, current_time));
    return range;
}

const SharedCatalog::CatalogPartRecord * SharedCatalogPartsCollector::findRecord(const MergeTreePartInfo & info) const
{
    auto it = records_by_name.find(info.getPartNameV1());
    if (it == records_by_name.end())
        return nullptr;
    return it->second;
}

}
