#pragma once

#include <Storages/MergeTree/SharedCatalog/ObjectListing.h>
#include <Storages/MergeTree/SharedCatalog/PartManifestStorePlain.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>

namespace DB::SharedCatalog
{

using CatalogMap = MapWithMemoryTracking<String, String>;

/// A page of `ICatalogMetaStore::listPage`.
struct ListedPage
{
    VectorWithMemoryTracking<ListedObject> objects;
    /// The cursor of the next page. Empty: there are no more. A page before the last one may have no objects.
    String next;
    /// How many objects the store looked at for this page: more than it returns where it cannot list a directory on its own.
    size_t walked = 0;
};

/// Where the catalog keeps its small objects: manifests, journals, snapshots and the state of GC (design section 5.15). There are two
/// layouts: plain objects in the object storage of the disk (`S3`, `Local`), and objects with an omap in the meta pool of
/// a `rados` disk. Every operation may be called from several threads and processes at once.
class ICatalogMetaStore : public IPlainObjectStore
{
public:
    /// Whether a map is one object (an omap on RADOS), so that `mapCreate` is supported and the entries of a map are read
    /// and written one by one. Otherwise `mapAppend` writes a chunk per call, and large documents are plain objects.
    virtual bool hasNativeMaps() const = 0;
    /// Creates a map with `entries` and `payload` (which `get` returns) in one atomic operation, unless there is one: then
    /// changes nothing and returns false. The caller bounds the size: `mapAppend` adds more entries.
    virtual bool mapCreate(const String & key, const CatalogMap & entries, const String & payload) = 0;
    /// Adds entries, and creates the map if it does not exist. Never reads the map, so concurrent writers do not disturb
    /// each other. An entry is never added again with another value.
    virtual void mapAppend(const String & key, const CatalogMap & entries) = 0;
    /// The entries with the names `keys`, or all of them. A map that does not exist has none.
    virtual CatalogMap mapRead(const String & key, const std::optional<VectorWithMemoryTracking<String>> & keys) = 0;
    /// Removes a keyed map with all its entries (GC removes the journal of a blobset, design section 5.6). Removing a
    /// map that does not exist is not an error. Returns the number of chunks or objects removed.
    virtual size_t mapRemove(const String & key) = 0;
    /// The keys of all objects below `directory`, at any depth, in no particular order. An object that is created or removed
    /// meanwhile may be missing, and a key may be returned whose object does not exist. GC finds the snapshot objects of a
    /// table with it (design section 5.8).
    virtual VectorWithMemoryTracking<String> listKeys(const String & directory) = 0;
    /// The objects below `directory`, page by page, for directories that are too large for `listKeys`. `cursor` is empty for the
    /// first page and `ListedPage::next` of the previous one afterwards; it stays valid for any time and in every process.
    /// `limit` is the size of a page, which the RADOS layout keeps only on average. All pages together have every object that
    /// exists during the whole listing, once, in an order of the store. `with_time`: also `last_modified_ms`, which costs a
    /// request per object on RADOS.
    virtual ListedPage listPage(const String & directory, const String & cursor, size_t limit, bool with_time) = 0;
    /// Removes objects; a missing one is not an error.
    virtual void removeKeys(const VectorWithMemoryTracking<String> & keys) = 0;
    /// Removes all objects below `directory`, and what the store keeps for `listKeys` of it. Returns the number of objects.
    virtual size_t removeDirectory(const String & directory) = 0;
    /// Names the place of the objects: two meta stores with the same identity are the same one.
    virtual String identity() const = 0;
    /// The value under `key` never decreases, whoever writes it and in whatever order.
    virtual void raiseMonotonic(const String & key, UInt64 value) = 0;
    virtual std::optional<UInt64> readMonotonic(const String & key) = 0;
};

/// The meta store of the disk with the object storage `storage`: in the meta pool for a `rados` disk, otherwise the plain
/// layout below `catalog_root`. On a `rados` disk, it deletes objects only with the object storage of GC
/// (`RadosObjectStorage::getGcObjectStorage`), or for an operator (`clickhouse disks`).
std::shared_ptr<ICatalogMetaStore> createCatalogMetaStore(ObjectStoragePtr storage, const String & catalog_root, bool for_operator = false);

/// Uses the configured object storage for both S3 and local blob storage.
std::shared_ptr<ICatalogMetaStore> createPlainCatalogMetaStore(ObjectStoragePtr storage, const String & catalog_root);

}
