#pragma once

#include <Storages/MergeTree/SharedCatalog/IPartManifestStore.h>

#include <optional>

namespace DB::SharedCatalog
{

/// The operations of a whole-object store that the plain layout needs. These are the object-level operations of
/// `ICatalogMetaStore` (design section 5.15: `putIfAbsent`, `get`, `getRange`, `remove`); the plain layout is written
/// against this narrow interface so that it does not depend on the meta store, which comes with `P1.7`.
class IPlainObjectStore
{
public:
    virtual ~IPlainObjectStore() = default;

    /// Creates the object atomically if it does not exist. Returns false if it does.
    virtual bool putIfAbsent(const String & key, const String & bytes) = 0;

    /// Returns `std::nullopt` if there is no object.
    virtual std::optional<String> get(const String & key) = 0;

    /// Returns `length` bytes from `offset`; throws `FILE_DOESNT_EXIST` if there is no object, and
    /// `CANNOT_READ_ALL_DATA` if the range is outside of the object.
    virtual String getRange(const String & key, UInt64 offset, UInt64 length) = 0;

    /// Returns `std::nullopt` if there is no object.
    virtual std::optional<UInt64> size(const String & key) = 0;

    virtual bool remove(const String & key) = 0;
};

/// The plain layout: one object with the binary document of `PartManifestFormat` (a footer index). A partial read
/// takes the footer, then the index, then one range per requested entry.
class PartManifestStorePlain : public IPartManifestStore
{
public:
    explicit PartManifestStorePlain(std::shared_ptr<IPlainObjectStore> objects_) : objects(std::move(objects_)) {}

    bool create(const String & key, const PartManifest & manifest) override;
    PartManifest read(const String & key) override;
    MapWithMemoryTracking<String, String> readSmallFiles(const String & key, const VectorWithMemoryTracking<String> & names) override;
    PartManifest readFileList(const String & key) override;
    bool exists(const String & key) override;
    bool remove(const String & key) override;

private:
    VectorWithMemoryTracking<ManifestIndexEntry> readIndex(const String & key, UInt64 & document_size);

    std::shared_ptr<IPlainObjectStore> objects;
};

}
