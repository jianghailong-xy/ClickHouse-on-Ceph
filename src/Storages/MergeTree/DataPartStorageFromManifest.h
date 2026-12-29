#pragma once

#include <Storages/MergeTree/IDataPartStorage.h>
#include <Storages/MergeTree/SharedCatalog/IPartManifestStore.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/IDisk.h>
#include <Storages/MergeTree/SharedCatalog/BlobsetJournal.h>

namespace DB
{

/// Read side of the manifest part storage (design `clickhouse-on-ceph.md`, section 5.3, work item
/// `P1.6`): the files of a `SharedCatalogMergeTree` part are read through the part's manifest and the
/// object storage directly, and the small files (`columns.txt`, `checksums.txt`, `count.txt`, ...) are
/// served from the manifest itself. There is no local disk: every path this class reports is synthetic
/// and nothing in storage depends on the part name, so "renaming" a temporary part to its final name is
/// a no-op.
///
/// A writer accumulates one manifest shared with its projections and publishes it before catalog commit.
class DataPartStorageFromManifest final : public IDataPartStorage, public std::enable_shared_from_this<DataPartStorageFromManifest>
{
public:
    /// Loads the manifest of the part (`manifest_key` is `manifests/<blobset_uuid>/<part_uuid>`, design
    /// section 5.3). Throws `FILE_DOESNT_EXIST` if there is no manifest and `CORRUPTED_DATA` if it is
    /// invalid, propagated from the manifest store, and `INVALID_CONFIG_PARAMETER` if a blob is in another namespace
    /// than that of `object_storage_`.
    DataPartStorageFromManifest(
        std::string root_path_,
        std::string part_dir_,
        SharedCatalog::PartManifestStorePtr manifest_store_,
        std::string manifest_key_,
        ObjectStoragePtr object_storage_);

    enum class WriteKind : UInt8
    {
        Insert,
        /// A merge or a mutation.
        Merge,
        /// A lightweight update.
        Patch,
        /// `RESTORE` from a copying backup (`M-ATTACH-COPY`).
        RestoreCopy,
        /// `RESTORE` from an in-place backup (`M-RESTORE-ATTACH`): only the manifest is new.
        RestoreInPlace,
    };

    DataPartStorageFromManifest(
        String root_path_, String part_dir_, SharedCatalog::PartManifestStorePtr manifest_store_,
        SharedCatalog::BlobsetJournal journal_, UUID part_uuid_, ObjectStoragePtr object_storage_,
        UInt64 fail_blob_write_after_n_ = 1, WriteKind write_kind_ = WriteKind::Insert);

    MergeTreeDataPartStorageType getType() const override { return MergeTreeDataPartStorageType::FromManifest; }

    /// The paths are synthetic (there is no local disk); they exist for logging and diagnostics.
    std::string getFullPath() const override;
    std::string getRelativePath() const override;
    std::string getPartDirectory() const override;
    std::string getFullRootPath() const override;
    std::string getParentDirectory() const override;

    /// `name` is the projection directory name, `<projection>.proj`.
    MutableDataPartStoragePtr getProjection(const std::string & name, bool use_parent_transaction = true) override; // NOLINT
    MutableDataPartStoragePtr getProjectionNoInitialize(const std::string & name, bool use_parent_transaction = true) override; // NOLINT
    MutableDataPartStoragePtr getSyntheticProjection(const std::string & name, bool use_parent_transaction = true) override; // NOLINT
    DataPartStoragePtr getProjection(const std::string & name) const override;

    bool exists() const override;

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
        LoggerPtr log, const String & prefix, bool detached, bool broken, const NameTakenChecker & name_taken_anywhere) const override;

    void setRelativePath(const std::string & path) override;

    std::string getDiskName() const override;
    std::string getDiskType() const override;
    bool isStoredOnRemoteDisk() const override { return object_storage->isRemote(); }
    bool supportParallelWrite() const override { return object_storage->supportParallelWrite(); }
    bool isBroken() const override { return false; }
    bool isReadonly() const override;
    /// There is no local disk.
    std::string getDiskPath() const override { return {}; }

    /// The manifest key, `manifests/<blobset_uuid>/<part_uuid>`, identifies the part's contents.
    String getUniqueId() const override;

    /// The checksum of the manifest document sealed by `commitTransaction`, recorded in the catalog record of the
    /// part (protocol section 5.2). Throws `LOGICAL_ERROR` before the manifest is sealed.
    UInt64 getManifestChecksum() const;

    /// The blobsets of all blobs the manifest refers to, sorted: the part's own and those of reused files (`R` in
    /// protocol section 7.2).
    VectorWithMemoryTracking<UUID> getReferencedBlobsets() const;

    ReplicatedFilesDescription getReplicatedFilesDescription(const NameSet & file_names) const override;
    ReplicatedFilesDescription getReplicatedFilesDescriptionForRemoteDisk(const NameSet & file_names) const override;

    void backup(
        const MergeTreeDataPartChecksums & checksums,
        const NameSet & files_without_checksums,
        const String & path_in_backup,
        const BackupSettings & backup_settings,
        bool make_temporary_hard_links,
        const std::shared_ptr<const void> & files_holder,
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

    void createDirectories() override;
    void createProjection(const std::string & name) override;

    std::unique_ptr<WriteBufferFromFileBase> writeFile(
        const String & name,
        size_t buf_size,
        WriteMode mode,
        const WriteSettings & settings) override;

    std::unique_ptr<WriteBufferFromFileBase> writeTransactionFile(const String & txn_file_name, WriteMode mode) const override;

    /// Whether `writeFile` stores the file `name` as an object of its own, rather than in the manifest.
    bool isObjectFile(const String & name) const;

    /// Writes the file `name`, which must be an object file, with a function that writes the object itself, as
    /// `IDisk::writeFileUsingBlobWritingFunction`: `RESTORE` copies a file of a backup on the side of the storage this way. The
    /// key is allocated in the journal of the blobset as for `writeFile`, so the object is protected and cleaned up the same way.
    void writeFileUsingBlobWritingFunction(const String & name, WriteMode mode, IDisk::WriteBlobFunction && write_blob_function);

    void createFile(const String & name) override;
    void moveFile(const String & from_name, const String & to_name) override;
    void replaceFile(const String & from_name, const String & to_name) override;

    void removeFile(const String & name) override;
    void removeFileIfExists(const String & name) override;
    void removeRecursive() override;
    void removeSharedRecursive(bool keep_in_remote_fs) override;

    /// There are no hardlinks: the manifest refers to the same blob as the source part (or repeats a small file).
    void createHardLinkFrom(const IDataPartStorage & source, const std::string & from, const std::string & to) override;
    void copyFileFrom(const IDataPartStorage & source, const std::string & from, const std::string & to) override;

    /// There are no transactions on the read side; the write side of `P1.7` accumulates the manifest
    /// and commits it together with the blobset instead.
    void beginTransaction() override;
    void commitTransaction() override;
    /// Changes nothing: the manifest is written once, by `commitTransaction`, and the blobs are already in the object storage.
    void checkpointTransaction() override;
    void precommitTransaction() override;
    void undoTransaction() override;
    bool hasActiveTransaction() const override;
    bool hasSharedTransaction() const override;

    bool isCaseInsensitive() const override { return false; }

private:
    struct State;
    struct SyntheticTag {};
    DataPartStorageFromManifest(const DataPartStorageFromManifest & parent, String projection_, bool is_tmp_projection_ = false);
    DataPartStorageFromManifest(SyntheticTag, const DataPartStorageFromManifest & parent, String projection_, bool is_tmp_projection_);
    std::pair<String, bool> parseProjectionName(const std::string & name) const;
    void requireWritable() const;
    void requireNoPendingWrites() const;
    void renameFile(const String & from, const String & to, bool replace);

    static constexpr std::string_view PROJECTION_SUFFIX = ".proj";
    static constexpr std::string_view TMP_PROJECTION_SUFFIX = ".tmp_proj";

    const SharedCatalog::ManifestBlobRef & blobRef(const std::string & file_name) const;
    String fullPath() const;

    std::string root_path;
    std::string part_dir;

    ObjectStoragePtr object_storage;
    std::string manifest_key;

    std::shared_ptr<State> state;
    String projection;
    bool is_tmp_projection = false;
    bool directory_created = true;
    using FileMap = MapWithMemoryTracking<String, SharedCatalog::ManifestBlobRef>;
    FileMap * files;
    const MapWithMemoryTracking<String, String> & small_files;
    const MapWithMemoryTracking<String, FileMap> & projection_files;
};

}
