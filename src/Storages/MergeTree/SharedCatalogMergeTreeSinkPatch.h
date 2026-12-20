#pragma once

#include <Processors/Sinks/SinkToStorage.h>
#include <Storages/MergeTree/InsertBlockInfo.h>
#include <Storages/MergeTree/PatchParts/PatchPartIndex.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/PatchCommit.h>
#include <Common/Logger.h>
#include <Common/MapWithMemoryTracking.h>


namespace DB
{

class StorageSharedCatalogMergeTree;

/** The sink of one attempt of a lightweight update of `SharedCatalogMergeTree` (work item `P2.8`, design section 9.3,
  * protocol section 7.11).
  *
  * The rows come from a read at exactly the catalog position `P` of `basis`. One update is one commit: an atomic `multi`
  * of one patch part per touched base partition, all of the version `2P + 1`. So the rows are kept in memory until the end
  * of the update and then written, one part per partition; `max_uncompressed_bytes_in_patches` bounds them, as it bounds
  * the patch parts of the table.
  *
  * An update without rows commits nothing. If something that the update must not cross was committed after `P` (another
  * update, a range drop, a mutation), nothing is committed and `conflict` says what: the caller computes the update again
  * at a new position (`StorageSharedCatalogMergeTree::updateLightweight`).
  */
class SharedCatalogMergeTreeSinkPatch : public SinkToStorage
{
public:
    SharedCatalogMergeTreeSinkPatch(
        StorageSharedCatalogMergeTree & storage_,
        PatchPartMetadata patch_metadata_,
        SharedCatalog::CatalogCommitBasis basis_,
        ContextPtr context_);

    ~SharedCatalogMergeTreeSinkPatch() override;

    String getName() const override { return "SharedCatalogMergeTreeSinkPatch"; }
    void consume(Chunk & chunk) override;
    void onFinish() override;

    /// Why the update has to be computed again; empty if it was committed or had no rows. Valid after the pipeline finished.
    const String & conflict() const { return commit_conflict; }

private:
    struct PartitionRows
    {
        MergeTreePartition partition;
        Blocks blocks;
    };

    /// Writes the parts into one blobset and commits them.
    void writeAndCommit();

    StorageSharedCatalogMergeTree & storage;
    const PatchPartMetadata patch_metadata;
    const SharedCatalog::CatalogCommitBasis basis;
    ContextPtr context;
    LoggerPtr log;

    /// By the partition ID that the rows have in the patch metadata, which is the base partition ID.
    MapWithMemoryTracking<String, PartitionRows> rows_by_partition;
    size_t uncompressed_bytes = 0;
    String commit_conflict;
};

}
