#pragma once

#include <Common/SetWithMemoryTracking.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>

#include <mutex>

namespace DB::SharedCatalog
{

/// Decorator over any `IObjectStorage` that injects object-store faults controlled by `P0.8` / `P1.21` failpoints
/// (`design/fault-injection-test-plan.md` section 5):
///  - `scmt_object_storage_write_error`: fails before writing an object;
///  - `scmt_object_storage_write_lost_reply`: persists the object on `finalize`, then throws (write applied, reply lost);
///  - `scmt_object_storage_read_error`: fails when reading a blob (mid-`SELECT` error, never a silently short result);
///  - `scmt_object_storage_delete_error`: fails on `removeObjectIfExists` / `removeObjectsIfExist`;
///  - `scmt_object_storage_list_omit_recent`: hides objects recently written through this wrapper from `listObjects` /
///    `iterate` (eventual listing).
/// The first three skip the objects that GC writes for itself (`scmt/meta/{gc_state,tombstones,orphans}/`).
///
/// When no failpoint is enabled, all calls delegate directly to the underlying storage, except that a read of a blob
/// that does not exist fails with the retryable `SCMT_BLOB_MISSING` (work item `P1.13`, design section 5.6), whatever
/// error the underlying storage reports for it: `readObject` checks the existence of the object when opening or reading
/// it fails.
class FaultInjectingObjectStorage final : public IObjectStorage
{
public:
    explicit FaultInjectingObjectStorage(ObjectStoragePtr underlying_);

    std::string getName() const override { return underlying->getName(); }
    std::string getDiskName() const override { return underlying->getDiskName(); }
    ObjectStorageType getType() const override { return underlying->getType(); }
    std::string getRootPrefix() const override { return underlying->getRootPrefix(); }
    std::string getCommonKeyPrefix() const override { return underlying->getCommonKeyPrefix(); }
    std::string getDescription() const override { return underlying->getDescription(); }
    bool exists(const StoredObject & object) const override { return underlying->exists(object); }
    bool existsOrHasAnyChild(const std::string & path) const override { return underlying->existsOrHasAnyChild(path); }

    void listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const override;
    ObjectStorageIteratorPtr iterate(
        const std::string & path_prefix,
        size_t max_keys,
        bool with_tags,
        const std::optional<std::string> & start_after) const override;

    ObjectMetadata getObjectMetadata(const std::string & path, bool with_tags) const override
    {
        return underlying->getObjectMetadata(path, with_tags);
    }

    std::optional<ObjectMetadata> tryGetObjectMetadata(const std::string & path, bool with_tags) const override
    {
        return underlying->tryGetObjectMetadata(path, with_tags);
    }

    std::unique_ptr<ReadBufferFromFileBase> readObject(
        const StoredObject & object,
        const ReadSettings & read_settings,
        std::optional<size_t> read_hint = {},
        bool use_external_buffer = false,
        bool restrict_seek = false) const override;

    void prepareRead(
        ObjectStoragePtr storage,
        const StoredObjects & objects,
        const ReadSettings & read_settings,
        std::optional<size_t> read_hint,
        ReadPipeline & pipeline) const override;

    std::unique_ptr<WriteBufferFromFileBase> writeObject(
        const StoredObject & object,
        WriteMode mode,
        std::optional<ObjectAttributes> attributes = {},
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE,
        const WriteSettings & write_settings = {}) override;

    bool isRemote() const override { return underlying->isRemote(); }

    void removeObjectIfExists(const StoredObject & object) override;
    void removeObjectsIfExist(const StoredObjects & objects, StoredObjects * successful_objects = nullptr) override;

    void copyObject(
        const StoredObject & object_from,
        const StoredObject & object_to,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        std::optional<ObjectAttributes> object_to_attributes = {}) override
    {
        underlying->copyObject(object_from, object_to, read_settings, write_settings, std::move(object_to_attributes));
    }

    void shutdown() override { underlying->shutdown(); }
    void startup() override { underlying->startup(); }

    String getObjectsNamespace() const override { return underlying->getObjectsNamespace(); }
    std::string getUniqueId(const std::string & path) const override { return underlying->getUniqueId(path); }
    bool supportsCache() const override { return underlying->supportsCache(); }
    const std::string & getCacheName() const override { return underlying->getCacheName(); }
    bool isReadOnly() const override { return underlying->isReadOnly(); }
    bool supportParallelWrite() const override { return underlying->supportParallelWrite(); }
    bool supportsAtomicWrite() const override { return underlying->supportsAtomicWrite(); }
    bool supportsPrefixListing() const override { return underlying->supportsPrefixListing(); }

    ObjectStorageKeyGeneratorPtr createKeyGenerator() const override { return underlying->createKeyGenerator(); }
    ObjectStoragePtr getUnderlying() override { return underlying; }
    ReadSettings patchSettings(const ReadSettings & read_settings) const override { return underlying->patchSettings(read_settings); }
    WriteSettings patchSettings(const WriteSettings & write_settings) const override { return underlying->patchSettings(write_settings); }

    /// Clears the set of keys tracked as recently written for `scmt_object_storage_list_omit_recent`.
    void clearRecentWrites();

protected:
    ObjectStoragePtr cloneImpl() const override
    {
        return std::make_shared<FaultInjectingObjectStorage>(underlying->clone());
    }

private:
    bool isOmittedFromListing(const std::string & path) const;

    ObjectStoragePtr underlying;
    mutable std::mutex recent_mutex;
    SetWithMemoryTracking<String> recent_writes;
};

/// Unwraps cache/wrapper `IObjectStorage` decorators to reach the innermost backing storage
/// (e.g. `S3ObjectStorage` or `LocalObjectStorage` beneath `CachedObjectStorage`).
ObjectStoragePtr unwrapUnderlyingObjectStorage(ObjectStoragePtr storage);

}
