#include <Storages/MergeTree/SharedCatalog/BlobsetJournal.h>

namespace DB::SharedCatalog
{

String BlobsetJournal::record(String key) const
{
    store->mapAppend(blobset.journalKey(), {{key, {}}});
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
