#include <Storages/MergeTree/SharedCatalog/BlobsetJournal.h>

namespace DB::SharedCatalog
{

String BlobsetJournal::record(String key) const
{
    /// The value tells the orphan scan (design section 5.6) which catalog root has the record of the blobset: several roots can
    /// share an object storage.
    store->mapAppend(blobset.journalKey(), {{key, blobset.catalogRoot()}});
    return key;
}

String BlobsetJournal::allocateBlob() const
{
    return record(blobset.newBlobKey());
}

String BlobsetJournal::recordManifest(const UUID & part) const
{
    return record(blobset.manifestKey(part));
}

}
