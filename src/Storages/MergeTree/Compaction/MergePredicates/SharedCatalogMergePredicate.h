#pragma once

#include <Storages/MergeTree/Compaction/MergePredicates/IMergePredicate.h>
#include <Storages/MergeTree/PartitionActionBlocker.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>

#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>

namespace DB
{

/// Derives `MergeTreePartInfo` from a catalog part record (work item `P1.18`, protocol section 3.1).
/// Uses the same mapping as `StorageSharedCatalogMergeTree::loadPartFromCatalog`: an unmutated part's
/// `data_version == min_block` gives `mutation = 0`, so its part name carries no bogus mutation suffix.
MergeTreePartInfo catalogPartInfoFromRecord(const SharedCatalog::CatalogPartRecord & record);

/// Merge predicate evaluated over an applied `SharedCatalog::CatalogState` snapshot (work items `P1.18`, `P2.2`,
/// design section 8.2). Enforces partition/bucket locality, projection uniformity, pending mutation
/// boundaries, blocked partitions, and exclusion of parts already assigned to a merge (an assignment in
/// `T/merges/queue` or a merge executing on this node).
///
/// Pending mutation versions (as `ReplicatedMergeTree` does): two parts can be merged only if the same pending
/// mutations apply to both, that is, the highest pending mutation version at or below their data versions is the
/// same; and a merge of patch parts must not span the data version of a regular part or the version of a pending
/// mutation of its base partition (protocol section 7.2, notes).
class SharedCatalogMergePredicate final : public IMergePredicate
{
public:
    SharedCatalogMergePredicate(
        SharedCatalog::CatalogState state_,
        SetWithMemoryTracking<UUID> currently_merging_parts_,
        const PartitionActionBlocker * merges_blocker_ = nullptr);

    ~SharedCatalogMergePredicate() override = default;

    [[nodiscard]] std::expected<void, PreformattedMessage> canMergeParts(
        const PartProperties & left,
        const PartProperties & right) const override;

    [[nodiscard]] PartsRange getPatchesToApplyOnMerge(const PartsRange & range) const override;

    [[nodiscard]] std::expected<void, PreformattedMessage> canUsePartInMerges(const SharedCatalog::CatalogPartRecord & record) const;
    [[nodiscard]] bool areMergesBlockedInPartition(const String & partition_id) const;

    /// Returns the highest pending mutation version applicable to `partition_id` that is <= `data_version`, or 0.
    [[nodiscard]] UInt64 getCurrentMutationVersion(UInt64 data_version, const String & partition_id) const;

private:
    const SharedCatalog::CatalogState state;
    const SetWithMemoryTracking<UUID> currently_merging_parts;
    const PartitionActionBlocker * const merges_blocker;

    MapWithMemoryTracking<String, UInt32> part_buckets;
    DataVersionsByPartition data_versions_by_partition;
};

using SharedCatalogMergePredicatePtr = std::shared_ptr<const SharedCatalogMergePredicate>;

}
