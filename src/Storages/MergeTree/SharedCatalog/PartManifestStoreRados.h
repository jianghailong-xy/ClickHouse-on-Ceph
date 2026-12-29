#pragma once

#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>
#include <Storages/MergeTree/SharedCatalog/IPartManifestStore.h>

namespace DB::SharedCatalog
{

/// The omap layout of a part manifest (work item `P1R.13`; design section 5.3). One RADOS object
/// `manifests/<blobset_uuid>/<part_uuid>` in the meta pool:
///  - omap `f/<file>` and `p/<projection>/<file>` hold the blob reference of every part and projection file;
///  - omap `s/<file>` holds a small file up to `inline_value_max_bytes`, or the offset and length of a larger one
///    in the object's payload;
///  - omap `h` holds the format version, the number of other keys and their checksum, and is written last.
/// A reader treats a missing or invalid `h` as an incomplete manifest. Reads of the whole omap are paginated by the
/// meta store; `readSmallFiles` asks only for the named keys.
class PartManifestStoreRados : public IPartManifestStore
{
public:
    static constexpr UInt64 DEFAULT_INLINE_VALUE_MAX_BYTES = 64 * 1024;
    /// The keys and values that one write request of `create` carries, so a small file above it cannot be an omap value.
    static constexpr UInt64 MAX_BYTES_PER_CREATE = 4 * 1024 * 1024;

    explicit PartManifestStoreRados(
        std::shared_ptr<ICatalogMetaStore> store_,
        UInt64 inline_value_max_bytes_ = DEFAULT_INLINE_VALUE_MAX_BYTES);

    bool create(const String & key, const PartManifest & manifest) override;
    PartManifest read(const String & key) override;
    MapWithMemoryTracking<String, String> readSmallFiles(const String & key, const VectorWithMemoryTracking<String> & names) override;
    PartManifest readFileList(const String & key) override;
    bool exists(const String & key) override;
    bool remove(const String & key) override;

private:
    std::shared_ptr<ICatalogMetaStore> store;
    UInt64 inline_value_max_bytes;
};

/// The manifests of the meta store `store`: the omap layout if it has native maps (a `rados` disk), otherwise the plain one.
/// `inline_value_max_bytes` only decides how `create` of the omap layout writes; every store of a layout reads all of its manifests.
PartManifestStorePtr createPartManifestStore(
    std::shared_ptr<ICatalogMetaStore> store,
    UInt64 inline_value_max_bytes = PartManifestStoreRados::DEFAULT_INLINE_VALUE_MAX_BYTES);

}
