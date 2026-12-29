#pragma once

#include <Processors/Sinks/SinkToStorage.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/Logger.h>


namespace DB
{

class DeduplicationInfo;
class StorageSharedCatalogMergeTree;

struct StorageSnapshot;
using StorageSnapshotPtr = std::shared_ptr<StorageSnapshot>;

/** The insert sink of `SharedCatalogMergeTree` (work item `P1.9`, design section 5.5, protocol section 7.1).
  *
  * Every insert block is split into parts, one per partition, and committed atomically, up to `max_parts_per_commit`
  * parts per commit; a block with more parts is committed in several commits. For each commit:
  *  1. the basis is taken from the applied catalog state: its position and layout version (protocol section 3.2);
  *  2. a blobset is created for the attempt (`M-INTENT`), and every part is written into it: the blobs, then the
  *     manifest (design section 5.3);
  *  3. the `multi` of `M-INSERT` commits the parts with their deduplication nodes, the `layout_version` check, the part
  *     records, the references, and the `ADD_PARTS` group (`SharedCatalog::InsertCommit`); its unknown outcome is
  *     resolved through the guard and the log. Every sub-insert of an asynchronous insert has a deduplication node per
  *     part; the duplicated ones are filtered out, and the part is written again into the same blobset (design section 5.11);
  *  4. the block number of each part is `2 · seq` of its part node, from `path_created`;
  *  5. the insert is acknowledged only after the node applied its own group, and the parts join the working set.
  * A commit that fails before it applies abandons its blobset (`M-ABANDON-OWN`), so the owner ends every attempt.
  * If a layout-changing `ALTER` refused the first commit of a flush of asynchronous inserts, the exception tells the queue that it can
  * repeat the flush from its buffer (`InsertMetadataOutdatedException`). The repetition is a new insert with the same hashes.
  */
class SharedCatalogMergeTreeSink : public SinkToStorage
{
public:
    SharedCatalogMergeTreeSink(
        StorageSharedCatalogMergeTree & storage_,
        StorageMetadataPtr metadata_snapshot_,
        size_t max_parts_per_block_,
        ContextPtr context_);

    ~SharedCatalogMergeTreeSink() override;

    String getName() const override { return "SharedCatalogMergeTreeSink"; }
    void onStart() override;
    void consume(Chunk & chunk) override;

private:
    void writeAndCommit(Chunk & chunk, const std::shared_ptr<DeduplicationInfo> & deduplication_info);

    StorageSharedCatalogMergeTree & storage;
    StorageMetadataPtr metadata_snapshot;
    const size_t max_parts_per_block;
    ContextPtr context;
    StorageSnapshotPtr storage_snapshot;
    LoggerPtr log;
    std::exception_ptr too_many_parts_exception;
    size_t num_blocks_processed = 0;
    /// Some rows of the `INSERT` are in the table, so it must not be repeated.
    bool has_committed_parts = false;
};

}
