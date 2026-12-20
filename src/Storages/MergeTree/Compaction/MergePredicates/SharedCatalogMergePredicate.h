#pragma once

#include <Storages/MergeTree/Compaction/MergePredicates/IMergePredicate.h>
#include <Storages/MergeTree/PartitionActionBlocker.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/MergeAssignment.h>

#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

/// Derives `MergeTreePartInfo` from a catalog part record (work item `P1.18`, protocol section 3.1).
/// Uses the same mapping as `StorageSharedCatalogMergeTree::loadPartFromCatalog`: an unmutated part's
/// `data_version == min_block` gives `mutation = 0`, so its part name carries no bogus mutation suffix. A patch part always
/// has its data version, the version of its updates, as the mutation version, as in `MergeTree` (work item `P2.8`).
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
///
/// Patch parts (work item `P2.8`). A merge of regular parts applies the patch parts above the data versions of its
/// sources and below the next pending mutation, and its result gets the highest applied version as its data version. So,
/// against the assignments in the queue (`MergeQueueUsage`):
///  - a patch part that a queued merge applies is not merged;
///  - a merge of patch parts does not span the data version that the result of a queued assignment is going to have;
///  - a merge applies no patch part that is being merged, and none above it, or the data version of its result could lie
///    inside the range of versions of the merged patch part, which could be neither applied nor skipped for it;
///  - regular parts are merged only if every patch part that is not applied stays above, or is already below, the data
///    version of all of them: the result has one data version, and a patch part below it counts as applied.
class SharedCatalogMergePredicate final : public IMergePredicate
{
public:
    SharedCatalogMergePredicate(
        SharedCatalog::CatalogState state_,
        SharedCatalog::MergeQueueUsage usage_,
        const PartitionActionBlocker * merges_blocker_ = nullptr,
        bool apply_patches_on_merge_ = true);

    ~SharedCatalogMergePredicate() override = default;

    [[nodiscard]] std::expected<void, PreformattedMessage> canMergeParts(
        const PartProperties & left,
        const PartProperties & right) const override;

    [[nodiscard]] PartsRange getPatchesToApplyOnMerge(const PartsRange & range) const override;

    [[nodiscard]] std::expected<void, PreformattedMessage> canUsePartInMerges(const SharedCatalog::CatalogPartRecord & record) const;
    [[nodiscard]] bool areMergesBlockedInPartition(const String & partition_id) const;

    /// Returns the highest pending mutation version applicable to `partition_id` that is <= `data_version`, or 0.
    [[nodiscard]] UInt64 getCurrentMutationVersion(UInt64 data_version, const String & partition_id) const;
    /// Returns the lowest pending mutation version applicable to `partition_id` that is above `data_version`, or 0.
    [[nodiscard]] Int64 getNextMutationVersion(Int64 data_version, const String & partition_id) const;

private:
    const SharedCatalog::CatalogState state;
    const SharedCatalog::MergeQueueUsage usage;
    const PartitionActionBlocker * const merges_blocker;

    /// The patch parts of a base partition.
    struct Patches
    {
        /// Those that a merge may apply.
        std::vector<MergeTreePartInfo> applicable;
        /// The data versions of the others, sorted.
        VectorWithMemoryTracking<Int64> unapplicable_versions;
    };

    MapWithMemoryTracking<String, UInt32> part_buckets;
    DataVersionsByPartition data_versions_by_partition;
    MapWithMemoryTracking<String, Patches> patches_by_partition;
};

using SharedCatalogMergePredicatePtr = std::shared_ptr<const SharedCatalogMergePredicate>;

}
