#pragma once

#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>

namespace DB::SharedCatalog
{

/// Names the objects of a write attempt, and records every name in the journal of the blobset before it returns it (design section
/// 5.6): whatever happens to the writer afterwards, GC finds the object.
///
/// A record costs a round trip to the meta store, so the names of blobs are recorded in blocks, and the next files take theirs from
/// the block. The blocks grow, so a small part records few names that it does not use, and a part with thousands of files needs few
/// round trips. The journal may therefore name objects that were never written; GC deletes them like the others, and deleting an
/// object that does not exist is not an error.
///
/// The copies share their state, and may be used from several threads. All parts of one attempt should use copies of one journal.
class BlobsetJournal
{
public:
    static constexpr size_t FIRST_BLOCK_SIZE = 8;
    /// Below the number of entries that one omap operation of the RADOS layout takes, with room for manifests.
    static constexpr size_t MAX_BLOCK_SIZE = 512;

    BlobsetJournal(Blobset blobset_, std::shared_ptr<ICatalogMetaStore> store_);

    const Blobset & blobset() const;
    String manifestKey(const UUID & part) const { return blobset().manifestKey(part); }

    /// Announces that `recordManifest` will be called for `part`: its key is recorded together with the next block of blobs.
    void expectManifest(const UUID & part) const;

    /// A key for a new blob, which is in the journal. If the append fails, or its outcome is unknown, throws and never returns
    /// the keys of that append.
    String allocateBlob() const;
    /// The key of the manifest, which is in the journal.
    String recordManifest(const UUID & part) const;

private:
    struct State;
    std::shared_ptr<State> state;
};

}
