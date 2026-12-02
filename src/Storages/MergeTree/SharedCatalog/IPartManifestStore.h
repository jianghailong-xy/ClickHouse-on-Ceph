#pragma once

#include <Storages/MergeTree/SharedCatalog/PartManifest.h>

#include <memory>

namespace DB::SharedCatalog
{

/// Access to part manifests (design section 5.3). There are two layouts, the plain object (this file's
/// implementation `PartManifestStorePlain`, for S3 / MinIO / `local_blob_storage`) and the omap layout on RADOS
/// (`P1R.13`). Both pass the same conformance suite.
///
/// The key is `manifests/<blobset_uuid>/<part_uuid>`. A manifest is immutable: it is created once and is removed
/// only together with its blobset, by GC.
class IPartManifestStore
{
public:
    virtual ~IPartManifestStore() = default;
    IPartManifestStore() = default;
    IPartManifestStore(const IPartManifestStore &) = delete;
    IPartManifestStore & operator=(const IPartManifestStore &) = delete;

    /// Writes the manifest if there is none under `key`. Returns false, and changes nothing, if one exists already
    /// (a retry of an attempt that lost the response, or a key collision). Either the complete manifest is visible
    /// afterwards or none: a reader never sees a partial manifest as valid.
    virtual bool create(const String & key, const PartManifest & manifest) = 0;

    /// Reads the whole manifest. Throws `FILE_DOESNT_EXIST` if there is none and `CORRUPTED_DATA` if it is invalid.
    virtual PartManifest read(const String & key) = 0;

    /// Reads only the small files with the given names, without transferring the other entries. A name that is not in
    /// the manifest is absent from the result. Throws like `read`.
    virtual MapWithMemoryTracking<String, String> readSmallFiles(const String & key, const VectorWithMemoryTracking<String> & names) = 0;

    /// The file list of the manifest (blob references of the part and of its projections), without small files.
    virtual PartManifest readFileList(const String & key) = 0;

    virtual bool exists(const String & key) = 0;

    /// Removes the manifest. Only GC calls this (design section 5.6). Returns false if there was none.
    virtual bool remove(const String & key) = 0;
};

using PartManifestStorePtr = std::shared_ptr<IPartManifestStore>;

}
