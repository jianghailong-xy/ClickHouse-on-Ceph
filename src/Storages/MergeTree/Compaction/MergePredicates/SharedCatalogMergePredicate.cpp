#include <Storages/MergeTree/Compaction/MergePredicates/SharedCatalogMergePredicate.h>

#include <IO/WriteHelpers.h>
#include <fmt/ranges.h>

#include <algorithm>
#include <ranges>

namespace DB
{

MergeTreePartInfo catalogPartInfoFromRecord(const SharedCatalog::CatalogPartRecord & record)
{
    return MergeTreePartInfo(
        record.partition_id,
        static_cast<Int64>(record.min_block),
        static_cast<Int64>(record.max_block),
        record.level,
        record.data_version == record.min_block ? 0 : static_cast<Int64>(record.data_version));
}

SharedCatalogMergePredicate::SharedCatalogMergePredicate(
    SharedCatalog::CatalogState state_,
    SetWithMemoryTracking<UUID> currently_merging_parts_,
    const PartitionActionBlocker * merges_blocker_)
    : state(std::move(state_))
    , currently_merging_parts(std::move(currently_merging_parts_))
    , merges_blocker(merges_blocker_)
{
    std::vector<MergeTreePartInfo> part_infos;
    bool has_patches = false;

    for (const auto & [_, record] : state.activeParts())
    {
        auto info = catalogPartInfoFromRecord(record);
        part_buckets.emplace(info.getPartNameV1(), record.bucket);
        if (record.kind == SharedCatalog::CatalogPartKind::Patch)
            has_patches = true;
        part_infos.push_back(std::move(info));
    }

    if (has_patches)
    {
        data_versions_by_partition = getDataVersionsByPartition(part_infos);

        /// Protocol section 7.2 (notes): a `MUTATE` result committed after the basis gets the version of a mutation
        /// pending at the basis as its data version, so a merge of patch parts must not span those versions either.
        for (const auto & [version, mutation] : state.pendingMutations())
        {
            if (!mutation.partition_filter.empty())
            {
                if (auto it = data_versions_by_partition.find(mutation.partition_filter); it != data_versions_by_partition.end())
                    it->second.push_back(static_cast<Int64>(version));
                continue;
            }
            for (auto & [_, versions] : data_versions_by_partition)
                versions.push_back(static_cast<Int64>(version));
        }
        for (auto & [_, versions] : data_versions_by_partition)
        {
            std::sort(versions.begin(), versions.end());
            versions.erase(std::unique(versions.begin(), versions.end()), versions.end());
        }
    }
}

bool SharedCatalogMergePredicate::areMergesBlockedInPartition(const String & partition_id) const
{
    return merges_blocker && merges_blocker->isCancelledForPartition(partition_id);
}

std::expected<void, PreformattedMessage> SharedCatalogMergePredicate::canUsePartInMerges(const SharedCatalog::CatalogPartRecord & record) const
{
    if (record.kind != SharedCatalog::CatalogPartKind::Regular)
    {
        return std::unexpected(PreformattedMessage::create(
            "Patch part {} is not supported in P1 merges", toString(record.part_uuid)));
    }

    if (areMergesBlockedInPartition(record.partition_id))
    {
        return std::unexpected(PreformattedMessage::create(
            "Merges are blocked in partition {}", record.partition_id));
    }

    if (currently_merging_parts.contains(record.part_uuid))
    {
        return std::unexpected(PreformattedMessage::create(
            "Part {} ({}) is currently in a merging process",
            catalogPartInfoFromRecord(record).getPartNameV1(), toString(record.part_uuid)));
    }

    return {};
}

UInt64 SharedCatalogMergePredicate::getCurrentMutationVersion(UInt64 data_version, const String & partition_id) const
{
    const auto & mutations = state.pendingMutations();
    auto it = mutations.upper_bound(data_version);
    while (it != mutations.begin())
    {
        --it;
        const auto & mutation = it->second;
        if (mutation.partition_filter.empty() || mutation.partition_filter == partition_id)
            return mutation.version;
    }
    return 0;
}

std::expected<void, PreformattedMessage> SharedCatalogMergePredicate::canMergeParts(
    const PartProperties & left,
    const PartProperties & right) const
{
    if (left.info.getPartitionId() != right.info.getPartitionId())
        return std::unexpected(PreformattedMessage::create("Parts {} and {} belong to different partitions", left.name, right.name));

    if (left.info.isPatch() != right.info.isPatch())
    {
        return std::unexpected(PreformattedMessage::create(
            "One of parts ({}, {}) is patch part and another is regular part", left.name, right.name));
    }

    if (left.is_in_volume_where_merges_avoid || right.is_in_volume_where_merges_avoid)
    {
        return std::unexpected(PreformattedMessage::create(
            "One of parts ({}, {}) lies on volume where merges should be avoided", left.name, right.name));
    }

    if (auto left_bucket = part_buckets.find(left.name), right_bucket = part_buckets.find(right.name);
        left_bucket != part_buckets.end() && right_bucket != part_buckets.end() && left_bucket->second != right_bucket->second)
    {
        return std::unexpected(PreformattedMessage::create(
            "Parts {} (bucket {}) and {} (bucket {}) belong to different buckets",
            left.name, left_bucket->second, right.name, right_bucket->second));
    }

    if (left.projection_names != right.projection_names)
    {
        return std::unexpected(PreformattedMessage::create(
            "Parts have different projection sets: {} in '{}' and {} in '{}'",
            left.projection_names,
            left.name,
            right.projection_names,
            right.name));
    }

    const UInt64 left_mutation_version = getCurrentMutationVersion(left.info.getDataVersion(), left.info.getPartitionId());
    const UInt64 right_mutation_version = getCurrentMutationVersion(right.info.getDataVersion(), right.info.getPartitionId());
    if (left_mutation_version != right_mutation_version)
        return std::unexpected(PreformattedMessage::create("Parts {} and {} have different mutation version", left.name, right.name));

    if (left.info.isPatch())
    {
        auto original_partition_id = left.info.getOriginalPartitionId();
        auto spanned_version = findDataVersionInRange(
            data_versions_by_partition, original_partition_id, left.info.getDataVersion(), right.info.getDataVersion());
        if (spanned_version.has_value())
        {
            return std::unexpected(PreformattedMessage::create(
                "Merge of patch parts {} and {} would span data version {} of a part in partition {}",
                left.name, right.name, *spanned_version, original_partition_id));
        }
    }

    return {};
}

PartsRange SharedCatalogMergePredicate::getPatchesToApplyOnMerge(const PartsRange &) const
{
    /// Applying patch parts on merges arrives in P2.8.
    return {};
}

}
