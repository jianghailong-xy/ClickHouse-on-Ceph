#include <Storages/MergeTree/Compaction/PartsCollectors/SharedCatalogPartsCollector.h>

#include <Storages/MergeTree/Compaction/PartsCollectors/Common.h>
#include <Storages/MergeTree/MergeTreeDataPartTTLInfo.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Common/Exception.h>

#include <algorithm>
#include <tuple>

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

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
    SharedCatalogMergePredicatePtr merge_pred_,
    bool exclude_deleted_rows_)
    : state(std::move(state_))
    , merge_pred(std::move(merge_pred_))
    , exclude_deleted_rows(exclude_deleted_rows_)
{
    for (const auto & [_, record] : state.activeParts())
        records_by_name.emplace(partInfoFromCatalogRecord(record).getPartNameV1(), &record);
}

MergeTreeDataPartTTLInfos SharedCatalogPartsCollector::parseCatalogTTLInfos(const SharedCatalog::CatalogPartRecord & record)
{
    /// The text of `ttl.txt` as `MergeTreeDataPartTTLInfos::write` produces it: the format header, then the JSON that
    /// `MergeTreeDataPartTTLInfos::read` parses (as `IMergeTreeDataPart::loadTTLInfos` reads the file).
    ReadBufferFromString in(record.ttl_infos);
    assertString("ttl format version: ", in);
    size_t format_version = 0;
    readText(format_version, in);
    assertChar('\n', in);
    if (format_version != 1)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Unknown TTL format version {} in the catalog record of a part", format_version);
    MergeTreeDataPartTTLInfos ttl_infos;
    ttl_infos.read(in);
    return ttl_infos;
}

void SharedCatalogPartsCollector::fillCatalogTTLFields(
    SharedCatalog::CatalogPartRecord & record, const IMergeTreeDataPart & part, const StorageInMemoryMetadata & metadata)
{
    record.has_ttl = part.ttl_infos.table_ttl.min != 0;
    record.ttl_min_sec = record.has_ttl ? static_cast<UInt32>(part.ttl_infos.table_ttl.min) : 0;
    record.ttl_max_sec = record.has_ttl ? static_cast<UInt32>(part.ttl_infos.table_ttl.max) : 0;
    record.ttl_infos.clear();
    record.default_codec.clear();
    if (!metadata.hasAnyTTL())
        return;
    if (part.ttl_infos.needWriteTTLFile())
    {
        WriteBufferFromString out(record.ttl_infos);
        part.ttl_infos.write(out);
        out.finalize();
    }
    if (metadata.hasAnyRecompressionTTL())
    {
        if (auto codec = getRecompressionCodecDescription(part))
            record.default_codec = std::move(*codec);
    }
}

void SharedCatalogPartsCollector::fillCatalogExistingRows(SharedCatalog::CatalogPartRecord & record, const IMergeTreeDataPart & part)
{
    record.existing_rows.reset();
    if (part.hasLightweightDelete() && part.existing_rows_count.has_value() && *part.existing_rows_count < part.rows_count)
        record.existing_rows = *part.existing_rows_count;
}

UInt64 SharedCatalogPartsCollector::getSizeForMerge(const SharedCatalog::CatalogPartRecord & record) const
{
    if (!exclude_deleted_rows || !record.existing_rows)
        return record.bytes;
    return static_cast<UInt64>(UInt128(record.bytes) * *record.existing_rows / record.rows);
}

bool SharedCatalogPartsCollector::allTTLCalculated(
    const StorageInMemoryMetadata & metadata, const MergeTreeDataPartTTLInfos & ttl_infos, UInt64 rows)
{
    /// `IMergeTreeDataPart::checkAllTTLCalculated` over the TTL infos of the record. The columns of the part are not in
    /// the record, so a column TTL counts as not calculated when the part has no bounds for it: at worst, `OPTIMIZE`
    /// with `optimize_skip_merged_partitions` merges such a single part again.
    if (!metadata.hasAnyTTL())
        return false;
    if (metadata.hasRowsTTL())
    {
        if (rows == 0)
            return true;
        if (ttl_infos.table_ttl.min == 0)
            return false;
    }
    for (const auto & [column, _] : metadata.getColumnTTLs())
        if (!ttl_infos.columns_ttl.contains(column))
            return false;
    for (const auto & move_desc : metadata.getMoveTTLs())
        if (!ttl_infos.moves_ttl.contains(move_desc.result_column))
            return false;
    for (const auto & group_by_desc : metadata.getGroupByTTLs())
        if (!ttl_infos.group_by_ttl.contains(group_by_desc.result_column))
            return false;
    for (const auto & rows_where_desc : metadata.getRowsWhereTTLs())
        if (!ttl_infos.rows_where_ttl.contains(rows_where_desc.result_column))
            return false;
    return true;
}

MergeTreePartInfo SharedCatalogPartsCollector::partInfoFromCatalogRecord(const SharedCatalog::CatalogPartRecord & record)
{
    return catalogPartInfoFromRecord(record);
}

PartProperties SharedCatalogPartsCollector::buildPartPropertiesFromCatalogRecord(
    const SharedCatalog::CatalogPartRecord & record,
    const StorageMetadataPtr & metadata_snapshot,
    time_t current_time) const
{
    MergeTreePartInfo info = partInfoFromCatalogRecord(record);
    std::set<std::string> projection_names(record.projections.begin(), record.projections.end());

    /// A patch part has no TTL: its rows go away with the rows they update.
    const bool has_ttl_in_schema = record.kind == SharedCatalog::CatalogPartKind::Regular && metadata_snapshot && metadata_snapshot->hasAnyTTL();
    bool all_ttl_calculated_if_any = !has_ttl_in_schema || record.has_ttl || record.rows == 0;

    std::optional<PartProperties::GeneralTTLInfo> general_ttl_info;
    std::optional<PartProperties::RecompressTTLInfo> recompression_ttl_info;
    if (has_ttl_in_schema && !record.ttl_infos.empty())
    {
        /// The full TTL infos of the part (work item `P5.2`): the same properties as `buildPartProperties` builds from
        /// a loaded part, so every TTL selector, recompression included, works over the applied state.
        const MergeTreeDataPartTTLInfos ttl_infos = parseCatalogTTLInfos(record);
        all_ttl_calculated_if_any = allTTLCalculated(*metadata_snapshot, ttl_infos, record.rows);
        /// The members of the TTL properties are `const`: the optionals are emplaced, not assigned.
        if (auto general = buildGeneralTTLInfo(metadata_snapshot, ttl_infos))
            general_ttl_info.emplace(*general);
        if (auto recompress = buildRecompressTTLInfo(
                metadata_snapshot, ttl_infos,
                record.default_codec.empty() ? std::nullopt : std::optional<std::string>(record.default_codec),
                current_time))
            recompression_ttl_info.emplace(*recompress);
    }
    else if (has_ttl_in_schema)
    {
        /// A record without TTL infos (written before work item `P5.2`, or a part without TTL data): only the bounds
        /// of the table TTL are known.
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
        .size = getSizeForMerge(record),
        .age = current_time - static_cast<time_t>(record.creation_time_sec),
        .rows = record.rows,
        .general_ttl_info = std::move(general_ttl_info),
        .recompression_ttl_info = std::move(recompression_ttl_info),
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
        stats.total_size += getSizeForMerge(record);
        /// The times of the last TTL merges, with `persist_ttl_merge_times`. Without the setting no part has them, and their absence
        /// is seen without parsing the text again.
        if (record.ttl_infos.contains("ttl_applied_at"))
        {
            const auto ttl_infos = parseCatalogTTLInfos(record);
            stats.delete_ttl_applied_at = std::max(stats.delete_ttl_applied_at, ttl_infos.delete_ttl_applied_at);
            stats.group_by_ttl_applied_at = std::max(stats.group_by_ttl_applied_at, ttl_infos.group_by_ttl_applied_at);
            stats.recompression_ttl_applied_at = std::max(stats.recompression_ttl_applied_at, ttl_infos.recompression_ttl_applied_at);
        }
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
