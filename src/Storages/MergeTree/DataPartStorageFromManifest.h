#pragma once

#include <Storages/MergeTree/IDataPartStorage.h>
#include <Storages/MergeTree/SharedCatalog/IPartManifestStore.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>

namespace DB
{

/// Read side of the manifest part storage (design `clickhouse-on-ceph.md`, section 5.3, work item
/// `P1.6`): the files of a `SharedCatalogMergeTree` part are read through the part's manifest and the
/// object storage directly, and the small files (`columns.txt`, `checksums.txt`, `count.txt`, ...) are
/// served from the manifest itself. There is no local disk: every path this class reports is synthetic
/// and nothing in storage depends on the part name, so "renaming" a temporary part to its final name is
/// a no-op.
///
/// The write side is work item `P1.7`; every method that would change the part throws.
class DataPartStorageFromManifest final : public IDataPartStorage
{
public:
    /// Loads the manifest of the part (`manifest_key` is `manifests/<blobset_uuid>/<part_uuid>`, design
    /// section 5.3). Throws `FILE_DOESNT_EXIST` if there is no manifest and `CORRUPTED_DATA` if it is
    /// invalid, propagated from the manifest store.
    DataPartStorageFromManifest(
        std::string root_path_,
        std::string part_dir_,
        SharedCatalog::PartManifestStorePtr manifest_store_,
        std::string manifest_key_,
        ObjectStoragePtr object_storage_);

    MergeTreeDataPartStorageType getType() const override { return MergeTreeDataPartStorageType::FromManifest; }

    /// The paths are synthetic (there is no local disk); they exist for logging and diagnostics.
    std::string getFullPath() const override;
    std::string getRelativePath() const override;
    std::string getPartDirectory() const override;
    std::string getFullRootPath() const override;
    std::string getParentDirectory() const override;

    /// `name` is the projection directory name, `<projection>.proj`.
    MutableDataPartStoragePtr getProjection(const std::string & name, bool use_parent_transaction = true) override; // NOLINT
    DataPartStoragePtr getProjection(const std::string & name) const override;

    /// The manifest exists by construction.
    bool exists() const override { return true; }

    bool existsFile(const std::string & name) const override;
    bool existsDirectory(const std::string & name) const override;

    /// There is no modification time in a manifest; the blobset of the part is immutable.
    Poco::Timestamp getLastModified() const override { return {}; }
    Poco::Timestamp getFileLastModified(const String &) const override { return {}; }

    DataPartStorageIteratorPtr iterate() const override;

    size_t getFileSize(const std::string & file_name) const override;
    /// There are no hardlinks: a blob is either the part's own or shared through the catalog.
    UInt32 getRefCount(const std::string &) const override { return 0; }
    /// The blob keys of the file, empty for a small file served from the manifest.
    std::vector<std::string> getRemotePaths(const std::string & file_name) const override;

    UInt64 calculateTotalSizeOnDisk() const override;

    void prepareRead(
        const std::string & name,
        const ReadSettings & settings,
        std::optional<size_t> read_hint,
        ReadPipeline & pipeline) const override;

    /// Removal of parts is done by garbage collection (design section 5.6), never per part.
    void remove(
        CanRemoveCallback && can_remove_callback,
        const MergeTreeDataPartChecksums & checksums,
        std::list<ProjectionChecksums> projections,
        bool is_temp,
        LoggerPtr log) override;

    std::optional<String> getRelativePathForPrefix(
        LoggerPtr log, const String & prefix, bool detached, bool broken) const override;

    void setRelativePath(const std::string & path) override;

    std::string getDiskName() const override;
    std::string getDiskType() const override;
    bool isStoredOnRemoteDisk() const override { return object_storage->isRemote(); }
    bool supportParallelWrite() const override { return false; }
    bool isBroken() const override { return false; }
    /// The read side never rewrites part metadata (checksums.txt, columns.txt), the write side is `P1.7`.
    bool isReadonly() const override { return true; }
    /// There is no local disk.
    std::string getDiskPath() const override { return {}; }

    /// The manifest key, `manifests/<blobset_uuid>/<part_uuid>`, identifies the part's contents.
    String getUniqueId() const override;

    ReplicatedFilesDescription getReplicatedFilesDescription(const NameSet & file_names) const override;
    ReplicatedFilesDescription getReplicatedFilesDescriptionForRemoteDisk(const NameSet & file_names) const override;

    void backup(
        const MergeTreeDataPartChecksums & checksums,
        const NameSet & files_without_checksums,
        const String & path_in_backup,
        const BackupSettings & backup_settings,
        bool make_temporary_hard_links,
        BackupEntries & backup_entries,
        TemporaryFilesOnDisks * temp_dirs,
        bool is_projection_part,
        bool allow_backup_broken_projection) const override;

    std::shared_ptr<IDataPartStorage> freeze(
        const std::string & to,
        const std::string & dir_path,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        std::function<void(const DiskPtr &)> save_metadata_callback,
        const ClonePartParams & params) const override;

    std::shared_ptr<IDataPartStorage> freezeRemote(
        const std::string & to,
        const std::string & dir_path,
        const DiskPtr & dst_disk,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        std::function<void(const DiskPtr &)> save_metadata_callback,
        const ClonePartParams & params) const override;

    std::shared_ptr<IDataPartStorage> clonePart(
        const std::string & to,
        const std::string & dir_path,
        const DiskPtr & disk,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        LoggerPtr log,
        const std::function<void()> & cancellation_hook) const override;

    void changeRootPath(const std::string & from_root, const std::string & to_root) override;

    /// Nothing in storage depends on the part name: only the synthetic paths are updated, there is
    /// nothing to rename (design section 5.3).
    void rename(
        std::string new_root_path,
        std::string new_part_dir,
        LoggerPtr log,
        bool remove_new_dir_if_exists,
        bool fsync_part_dir) override;

    /// Write side (`P1.7`) — everything below throws.
    void createDirectories() override;
    void createProjection(const std::string & name) override;

    std::unique_ptr<WriteBufferFromFileBase> writeFile(
        const String & name,
        size_t buf_size,
        WriteMode mode,
        const WriteSettings & settings) override;

    std::unique_ptr<WriteBufferFromFileBase> writeTransactionFile(const String & txn_file_name, WriteMode mode) const override;

    void createFile(const String & name) override;
    void moveFile(const String & from_name, const String & to_name) override;
    void replaceFile(const String & from_name, const String & to_name) override;

    void removeFile(const String & name) override;
    void removeFileIfExists(const String & name) override;
    void removeRecursive() override;
    void removeSharedRecursive(bool keep_in_remote_fs) override;

    void createHardLinkFrom(const IDataPartStorage & source, const std::string & from, const std::string & to) override;
    void copyFileFrom(const IDataPartStorage & source, const std::string & from, const std::string & to) override;

    /// There are no transactions on the read side; the write side of `P1.7` accumulates the manifest
    /// and commits it together with the blobset instead.
    void beginTransaction() override;
    void commitTransaction() override;
    void precommitTransaction() override;
    void undoTransaction() override {}
    bool hasActiveTransaction() const override { return false; }
    bool hasSharedTransaction() const override { return false; }

    bool isCaseInsensitive() const override { return false; }

private:
    /// The view of a projection: its files are the projection file list of the parent's manifest.
    DataPartStorageFromManifest(
        std::string root_path_,
        std::string part_dir_,
        MapWithMemoryTracking<String, SharedCatalog::ManifestBlobRef> files_,
        std::string manifest_key_,
        ObjectStoragePtr object_storage_);

    static constexpr std::string_view PROJECTION_SUFFIX = ".proj";

    const SharedCatalog::ManifestBlobRef & blobRef(const std::string & file_name) const;
    String fullPath() const;

    std::string root_path;
    std::string part_dir;

    ObjectStoragePtr object_storage;
    std::string manifest_key;

    MapWithMemoryTracking<String, SharedCatalog::ManifestBlobRef> files;
    MapWithMemoryTracking<String, String> small_files;
    /// Projection directory name (without `.proj`) to its file list; empty for a projection view.
    MapWithMemoryTracking<String, MapWithMemoryTracking<String, SharedCatalog::ManifestBlobRef>> projection_files;
};

}
