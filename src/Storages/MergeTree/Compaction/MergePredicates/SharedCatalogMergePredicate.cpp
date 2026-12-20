#include <Storages/MergeTree/Compaction/MergePredicates/SharedCatalogMergePredicate.h>

#include <IO/WriteHelpers.h>
#include <fmt/ranges.h>

#include <algorithm>
#include <limits>
#include <ranges>
#include <utility>

namespace DB
{

MergeTreePartInfo catalogPartInfoFromRecord(const SharedCatalog::CatalogPartRecord & record)
{
    return MergeTreePartInfo(
        record.partition_id,
        static_cast<Int64>(record.min_block),
        static_cast<Int64>(record.max_block),
        record.level,
        record.kind == SharedCatalog::CatalogPartKind::Regular && record.data_version == record.min_block
            ? 0 : static_cast<Int64>(record.data_version));
}

SharedCatalogMergePredicate::SharedCatalogMergePredicate(
    SharedCatalog::CatalogState state_,
    SharedCatalog::MergeQueueUsage usage_,
    const PartitionActionBlocker * merges_blocker_,
    bool apply_patches_on_merge_)
    : state(std::move(state_))
    , usage(std::move(usage_))
    , merges_blocker(merges_blocker_)
{
    std::vector<MergeTreePartInfo> part_infos;
    /// By base partition: the patch parts, and the lowest version of those that are being merged.
    MapWithMemoryTracking<String, std::vector<MergeTreePartInfo>> patch_infos;
    MapWithMemoryTracking<String, Int64> version_bounds;

    for (const auto & [_, record] : state.activeParts())
    {
        auto info = catalogPartInfoFromRecord(record);
        part_buckets.emplace(info.getPartNameV1(), record.bucket);
        if (record.kind == SharedCatalog::CatalogPartKind::Patch)
        {
            const String base_partition_id = SharedCatalog::basePartitionIdOf(record);
            auto & bound = version_bounds.emplace(base_partition_id, std::numeric_limits<Int64>::max()).first->second;
            if (!apply_patches_on_merge_)
                bound = 0;
            else if (usage.sources.contains(record.part_uuid))
                bound = std::min(bound, info.min_block);
            patch_infos[base_partition_id].push_back(info);
        }
        part_infos.push_back(std::move(info));
    }

    if (!patch_infos.empty())
    {
        data_versions_by_partition = getDataVersionsByPartition(part_infos);

        /// The results of the queued assignments are not in the state yet.
        for (const auto & [partition_id, versions] : usage.result_data_versions)
        {
            for (const UInt64 version : versions)
                data_versions_by_partition[partition_id].push_back(static_cast<Int64>(version));
        }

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

        for (auto & [partition_id, infos] : patch_infos)
        {
            /// A patch part that holds several updates and reaches the bound is not applied at all, which lowers the bound to
            /// its first version.
            std::sort(infos.begin(), infos.end(), [](const auto & lhs, const auto & rhs) { return lhs.getDataVersion() < rhs.getDataVersion(); });
            Int64 bound = version_bounds.at(partition_id);
            for (bool lowered = true; std::exchange(lowered, false);)
            {
                for (const auto & info : infos)
                {
                    if (info.getDataVersion() >= bound && info.min_block < bound)
                    {
                        bound = info.min_block;
                        lowered = true;
                    }
                }
            }

            auto & patches = patches_by_partition[partition_id];
            for (auto & info : infos)
            {
                if (info.getDataVersion() >= bound)
                    patches.unapplicable_versions.push_back(info.getDataVersion());
                else
                    patches.applicable.push_back(std::move(info));
            }
        }
    }
}

bool SharedCatalogMergePredicate::areMergesBlockedInPartition(const String & partition_id) const
{
    return merges_blocker && merges_blocker->isCancelledForPartition(partition_id);
}

std::expected<void, PreformattedMessage> SharedCatalogMergePredicate::canUsePartInMerges(const SharedCatalog::CatalogPartRecord & record) const
{
    if (areMergesBlockedInPartition(record.partition_id))
    {
        return std::unexpected(PreformattedMessage::create(
            "Merges are blocked in partition {}", record.partition_id));
    }

    if (usage.applied_patches.contains(record.part_uuid))
    {
        return std::unexpected(PreformattedMessage::create(
            "Patch part {} ({}) is being applied by a merge",
            catalogPartInfoFromRecord(record).getPartNameV1(), toString(record.part_uuid)));
    }

    if (usage.skipped.contains(record.part_uuid))
    {
        return std::unexpected(PreformattedMessage::create(
            "Part {} ({}) is excluded from merges after too many failed attempts",
            catalogPartInfoFromRecord(record).getPartNameV1(), toString(record.part_uuid)));
    }

    if (usage.sources.contains(record.part_uuid))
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

    const UInt64 left_mutation_version = getCurrentMutationVersion(left.info.getDataVersion(), left.info.getOriginalPartitionId());
    const UInt64 right_mutation_version = getCurrentMutationVersion(right.info.getDataVersion(), right.info.getOriginalPartitionId());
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

    else if (auto it = patches_by_partition.find(left.info.getPartitionId()); it != patches_by_partition.end())
    {
        /// The result gets the highest mutation version of its sources. A source below a version that is not applied, merged
        /// with a source above it, would lose that update. Comparing the positions among the versions, and not each pair of
        /// versions, holds for a whole range when it holds for its neighbours.
        const auto & versions = it->second.unapplicable_versions;
        const auto left_position = std::ranges::upper_bound(versions, left.info.mutation);
        const auto right_position = std::ranges::upper_bound(versions, right.info.mutation);
        if (left_position != right_position)
        {
            return std::unexpected(PreformattedMessage::create(
                "Parts {} and {} are on different sides of patch version {}, which the merge would not apply",
                left.name, right.name, *std::min(left_position, right_position)));
        }
    }

    return {};
}

PartsRange SharedCatalogMergePredicate::getPatchesToApplyOnMerge(const PartsRange & range) const
{
    if (range.empty())
        return {};

    const auto & first_part = range.front().info;
    if (first_part.isPatch())
        return {};

    const String & partition_id = first_part.getPartitionId();
    auto it = patches_by_partition.find(partition_id);
    if (it == patches_by_partition.end() || it->second.applicable.empty())
        return {};

    /// Every part of the range is between the same two pending mutations (`canMergeParts`).
    return DB::getPatchesToApplyOnMerge(it->second.applicable, range, getNextMutationVersion(first_part.getDataVersion(), partition_id));
}

Int64 SharedCatalogMergePredicate::getNextMutationVersion(Int64 data_version, const String & partition_id) const
{
    const auto & mutations = state.pendingMutations();
    for (auto it = mutations.upper_bound(static_cast<UInt64>(data_version)); it != mutations.end(); ++it)
    {
        if (it->second.partition_filter.empty() || it->second.partition_filter == partition_id)
            return static_cast<Int64>(it->first);
    }
    return 0;
}

}
