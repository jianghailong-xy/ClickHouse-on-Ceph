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

    /// Writes the manifest if the key is free. Returns false, and changes nothing, if the key is already occupied:
    /// a complete manifest, or an incomplete omap object left by a `create` that stopped after its first write.
    /// False does not mean that a complete manifest is visible. A reader never treats a partial manifest as valid:
    /// `read`, `readSmallFiles` and `readFileList` throw `CORRUPTED_DATA` when `h` is missing or invalid.
    virtual bool create(const String & key, const PartManifest & manifest) = 0;

    /// Reads the whole manifest. Throws `FILE_DOESNT_EXIST` if there is none and `CORRUPTED_DATA` if it is invalid.
    virtual PartManifest read(const String & key) = 0;

    /// Reads only the small files with the given names, without transferring the other entries. A name that is not in
    /// the manifest is absent from the result. Throws like `read`.
    virtual MapWithMemoryTracking<String, String> readSmallFiles(const String & key, const VectorWithMemoryTracking<String> & names) = 0;

    /// The file list of the manifest (blob references of the part and of its projections), without small files.
    virtual PartManifest readFileList(const String & key) = 0;

    /// True if an object occupies `key`. An incomplete omap object without a valid `h` occupies the key, so `exists`
    /// is true while every read throws `CORRUPTED_DATA`.
    virtual bool exists(const String & key) = 0;

    /// Removes the manifest. Only GC calls this (design section 5.6). Returns false if there was none.
    virtual bool remove(const String & key) = 0;
};

using PartManifestStorePtr = std::shared_ptr<IPartManifestStore>;

}
