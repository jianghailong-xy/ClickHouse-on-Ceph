#pragma once

#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>

namespace DB::SharedCatalog
{

/// Returns an object key only after its journal append has been acknowledged.
class BlobsetJournal
{
public:
    BlobsetJournal(Blobset blobset_, std::shared_ptr<ICatalogMetaStore> store_)
        : blobset(blobset_), store(std::move(store_)) {}

    String manifestKey(const UUID & part) const { return blobset.manifestKey(part); }
    String allocateBlob() const;
    String recordManifest(const UUID & part) const;

private:
    String record(String key) const;

    Blobset blobset;
    std::shared_ptr<ICatalogMetaStore> store;
};

}
