#include <Storages/MergeTree/Compaction/PartProperties.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BROKEN_PROJECTION;
}

namespace
{

std::string astToString(ASTPtr ast_ptr)
{
    if (!ast_ptr)
        return "";

    return ast_ptr->formatWithSecretsOneLine();
}

std::set<std::string> getCalculatedProjectionNames(const MergeTreeDataPartPtr & part)
{
    std::set<std::string> projection_names;

    /// A broken projection that holds lightweight-deleted rows still counts: its part has `_row_exists`, so a merge rebuilds or drops it.
    /// Such a projection is marked broken when its part is loaded (see `getProjectionPartDeletedRowsReason`) or by `CHECK TABLE`
    /// (see `checkProjectionContents`), both with the code `BROKEN_PROJECTION`.
    for (auto && [name, projection_part] : part->getProjectionParts())
        if (!projection_part->is_broken
            || (part->hasLightweightDelete() && projection_part->getBrokenExceptionCode() == ErrorCodes::BROKEN_PROJECTION))
            projection_names.insert(name);

    return projection_names;
}

}

PartProperties buildPartProperties(
    const MergeTreeDataPartPtr & part,
    const StorageMetadataPtr & metadata_snapshot,
    const StoragePolicyPtr & storage_policy,
    time_t current_time)
{
    return PartProperties{
        .name = part->name,
        .info = part->info,
        .projection_names = getCalculatedProjectionNames(part),
        .all_ttl_calculated_if_any = part->checkAllTTLCalculated(metadata_snapshot),
        .is_in_volume_where_merges_avoid = !part->shallParticipateInMerges(storage_policy),
        .size = part->getExistingBytesOnDisk(),
        .age = current_time - part->modification_time,
        .rows = part->rows_count,
        .general_ttl_info = buildGeneralTTLInfo(metadata_snapshot, part->ttl_infos),
        .recompression_ttl_info = buildRecompressTTLInfo(metadata_snapshot, part->ttl_infos, getRecompressionCodecDescription(*part), current_time),
    };
}

std::optional<PartProperties::GeneralTTLInfo> buildGeneralTTLInfo(
    const StorageMetadataPtr & metadata_snapshot, const MergeTreeDataPartTTLInfos & ttl_infos)
{
    if (!metadata_snapshot->hasAnyTTL())
        return std::nullopt;

    return PartProperties::GeneralTTLInfo{
        .has_any_non_finished_ttls = ttl_infos.hasAnyNonFinishedTTLs(),
        .has_any_non_finished_row_delete_ttls = ttl_infos.hasAnyNonFinishedRowDeleteTTLs(),
        .has_any_non_finished_group_by_ttls = ttl_infos.hasAnyNonFinishedGroupByTTLs(),
        .has_any_non_finished_column_ttls = ttl_infos.hasAnyNonFinishedColumnTTLs(),
        .part_max_ttl = ttl_infos.part_max_ttl,
        .row_delete_min_ttl = ttl_infos.getMinimalNonFinishedRowDeleteTTL(),
        .group_by_min_ttl = ttl_infos.getMinimalNonFinishedGroupByTTL(),
        .group_by_min_of_max_ttl = ttl_infos.getMinimalNonFinishedGroupByMaxTTL(),
        .column_min_ttl = ttl_infos.getMinimalNonFinishedColumnTTL(),
    };
}

std::optional<PartProperties::RecompressTTLInfo> buildRecompressTTLInfo(
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeDataPartTTLInfos & ttl_infos,
    const std::optional<std::string> & current_codec,
    time_t current_time)
{
    if (!metadata_snapshot->hasAnyRecompressionTTL())
        return std::nullopt;

    const auto & recompression_ttls = metadata_snapshot->getRecompressionTTLs();
    const auto ttl_description = selectTTLDescriptionForTTLInfos(recompression_ttls, ttl_infos.recompression_ttl, current_time, true);
    if (!ttl_description)
        return std::nullopt;

    /// If the part's own default codec is not known exactly (see `IMergeTreeDataPart::default_codec_is_approximate`),
    /// the comparison below cannot be trusted either way: treat the codec as unknown and always let the merge selector
    /// reconsider the part, rather than risk a wrong guess suppressing a recompression that is still needed.
    if (!current_codec)
        return PartProperties::RecompressTTLInfo{
            .will_change_codec = true,
            .next_recompress_ttl = ttl_infos.getMinimalMaxRecompressionTTL(),
        };

    /// FIXME: Implement in other way -- not string comparison
    const std::string next_codec = astToString(ttl_description->recompression_codec);
    return PartProperties::RecompressTTLInfo{
        .will_change_codec = (next_codec != *current_codec),
        .next_recompress_ttl = ttl_infos.getMinimalMaxRecompressionTTL(),
    };
}

std::optional<std::string> getRecompressionCodecDescription(const IMergeTreeDataPart & part)
{
    if (part.default_codec_is_approximate || !part.default_codec)
        return std::nullopt;
    return astToString(part.default_codec->getFullCodecDescription());
}

}
