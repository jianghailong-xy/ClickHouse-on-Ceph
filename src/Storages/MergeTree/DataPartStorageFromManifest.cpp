#include <Storages/MergeTree/DataPartStorageFromManifest.h>

#include <Backups/BackupPathUtils.h>

#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadPipeline.h>
#include <IO/ReadSettings.h>
#include <IO/WriteBufferFromFileDecorator.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteSettings.h>
#include <IO/copyData.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/BackupEntryFromPartStorage.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Common/FailPoint.h>
#include <Common/SetWithMemoryTracking.h>

#include <base/EnumReflection.h>

#include <algorithm>

namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int FILE_DOESNT_EXIST;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
    extern const char scmt_insert_pause_before_blob_write[];
    extern const char scmt_insert_before_blob_write[];
    extern const char scmt_insert_after_blob_write[];
    extern const char scmt_insert_blob_write_fail_after_n[];
    extern const char scmt_insert_between_blobs_and_manifest[];
    extern const char scmt_insert_after_manifest_write[];
    extern const char scmt_merge_after_blob_write[];
    extern const char scmt_merge_after_manifest_write[];
    extern const char scmt_patch_after_blob_write[];
    extern const char scmt_patch_after_manifest_write[];
    extern const char scmt_attach_copy_after_blob_write[];
    extern const char scmt_attach_copy_after_manifest_write[];
    extern const char scmt_restore_attach_after_blob_write[];
    extern const char scmt_restore_attach_after_manifest_write[];
}

struct DataPartStorageFromManifest::State
{
    SharedCatalog::PartManifest manifest;
    MapWithMemoryTracking<String, FileMap> tmp_projection_files;
    SharedCatalog::PartManifestStorePtr store;
    std::optional<SharedCatalog::BlobsetJournal> journal;
    UUID part_uuid{};
    std::mutex mutex;
    SetWithMemoryTracking<std::pair<String, String>> pending;
    bool sealed = false;
    bool aborted = false;
    UInt64 manifest_checksum = 0;
    UInt64 fail_blob_write_after_n = 1;
    UInt64 blob_writes = 0;
    WriteKind write_kind = WriteKind::Insert;
};

namespace
{

const SharedCatalog::PartManifest empty_projection_metadata;

/// Every blob of a part is in the namespace of the disk that has its manifest: the bucket, or on RADOS the data pool with the
/// namespace of the tenant (design section 4.10). A blob of another namespace is never shared but copied, and all reads go to the
/// object storage of the disk, so a reference to another namespace would read a wrong object, or none.
void checkNamespaces(const SharedCatalog::PartManifest & manifest, const String & manifest_key, const IObjectStorage & object_storage)
{
    const String expected = object_storage.getObjectsNamespace();
    const auto check = [&](const String & file, const SharedCatalog::ManifestBlobRef & ref)
    {
        if (ref.blob_namespace != expected)
            throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
                "File {} of manifest {} is blob {} in the namespace `{}`, and the disk `{}` of this server is in the namespace `{}`: the disk "
                "is not the one that the part was written to",
                file, manifest_key, ref.blob_key, ref.blob_namespace, object_storage.getDiskName(), expected);
    };
    for (const auto & [name, ref] : manifest.files)
        check(name, ref);
    for (const auto & [projection, files] : manifest.projection_files)
        for (const auto & [name, ref] : files)
            check(projection + ".proj/" + name, ref);
}

class ManifestFileWriter final : public WriteBufferFromFileDecorator
{
public:
    using OnFinish = std::function<void(WriteBuffer &, size_t)>;
    ManifestFileWriter(std::unique_ptr<WriteBuffer> out, OnFinish finish_)
        : WriteBufferFromFileDecorator(std::move(out)), finish(std::move(finish_))
    {
    }

private:
    void finalizeImpl() override
    {
        WriteBufferFromFileDecorator::finalizeImpl();
        finish(*impl, count());
    }

    OnFinish finish;
};

bool isInlinePartFile(const String & name)
{
    return name == "columns.txt" || name == "checksums.txt" || name == "count.txt" || name == "partition.dat"
        || name == "ttl.txt" || name == "serialization.json" || name == "metadata_version.txt"
        || name == "default_compression_codec.txt" || name == "uuid.txt"
        || name == IMergeTreeDataPart::COLUMNS_SUBSTREAMS_FILE_NAME || name == IMergeTreeDataPart::SECONDARY_INDEX_COLUMN_TYPES_FILE_NAME
        || name == IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME || (name.starts_with("minmax_") && name.ends_with(".idx"));
}

void failAfterBlobWrite(DataPartStorageFromManifest::WriteKind write_kind)
{
    using WriteKind = DataPartStorageFromManifest::WriteKind;
    switch (write_kind)
    {
        case WriteKind::Insert:
            fiu_do_on(FailPoints::scmt_insert_after_blob_write, { throw Exception(ErrorCodes::ABORTED, "Injected failure after blob write"); });
            break;
        case WriteKind::Merge:
            fiu_do_on(FailPoints::scmt_merge_after_blob_write, { throw Exception(ErrorCodes::ABORTED, "Injected failure after merge blob write"); });
            break;
        case WriteKind::Patch:
            fiu_do_on(FailPoints::scmt_patch_after_blob_write, { throw Exception(ErrorCodes::ABORTED, "Injected failure after patch blob write"); });
            break;
        case WriteKind::RestoreCopy:
            fiu_do_on(FailPoints::scmt_attach_copy_after_blob_write, { throw Exception(ErrorCodes::ABORTED, "Injected failure after blob write of a copying restore"); });
            break;
        case WriteKind::RestoreInPlace:
            fiu_do_on(FailPoints::scmt_restore_attach_after_blob_write, { throw Exception(ErrorCodes::ABORTED, "Injected failure after blob write of an in-place restore"); });
            break;
    }
}

void failAfterManifestWrite(DataPartStorageFromManifest::WriteKind write_kind)
{
    using WriteKind = DataPartStorageFromManifest::WriteKind;
    switch (write_kind)
    {
        case WriteKind::Insert:
            fiu_do_on(FailPoints::scmt_insert_after_manifest_write, { throw Exception(ErrorCodes::ABORTED, "Injected failure after manifest write"); });
            break;
        case WriteKind::Merge:
            fiu_do_on(FailPoints::scmt_merge_after_manifest_write, { throw Exception(ErrorCodes::ABORTED, "Injected failure after merge manifest write"); });
            break;
        case WriteKind::Patch:
            fiu_do_on(FailPoints::scmt_patch_after_manifest_write, { throw Exception(ErrorCodes::ABORTED, "Injected failure after patch manifest write"); });
            break;
        case WriteKind::RestoreCopy:
            fiu_do_on(FailPoints::scmt_attach_copy_after_manifest_write, { throw Exception(ErrorCodes::ABORTED, "Injected failure after manifest write of a copying restore"); });
            break;
        case WriteKind::RestoreInPlace:
            fiu_do_on(FailPoints::scmt_restore_attach_after_manifest_write, { throw Exception(ErrorCodes::ABORTED, "Injected failure after manifest write of an in-place restore"); });
            break;
    }
}

/// Iterates the entries of a manifest: the blob files and the small files as files, and each
/// projection as a directory named `<projection>.proj`, in sorted order.
class DataPartStorageFromManifestIterator final : public IDataPartStorageIterator
{
public:
    struct Entry
    {
        String name;
        bool is_file;
    };

    DataPartStorageFromManifestIterator(VectorWithMemoryTracking<Entry> entries_, String directory_)
        : entries(std::move(entries_))
        , directory(std::move(directory_))
    {
    }

    void next() override { ++index; }
    [[nodiscard]] bool isValid() const override { return index < entries.size(); }
    [[nodiscard]] bool isFile() const override { return entries[index].is_file; }
    [[nodiscard]] std::string name() const override { return entries[index].name; }
    [[nodiscard]] std::string path() const override { return directory.empty() ? entries[index].name : directory + "/" + entries[index].name; }

private:
    VectorWithMemoryTracking<Entry> entries;
    String directory;
    size_t index = 0;
};

}

DataPartStorageFromManifest::DataPartStorageFromManifest(
    std::string root_path_,
    std::string part_dir_,
    SharedCatalog::PartManifestStorePtr manifest_store_,
    std::string manifest_key_,
    ObjectStoragePtr object_storage_)
    : root_path(std::move(root_path_))
    , part_dir(std::move(part_dir_))
    , object_storage(std::move(object_storage_))
    , manifest_key(std::move(manifest_key_))
    , state(std::make_shared<State>())
    , files(&state->manifest.files)
    , small_files(state->manifest.small_files)
    , projection_files(state->manifest.projection_files)
{
    state->manifest = manifest_store_->read(manifest_key);
    checkNamespaces(state->manifest, manifest_key, *object_storage);
    state->sealed = true;
}

DataPartStorageFromManifest::DataPartStorageFromManifest(
    String root_path_, String part_dir_, SharedCatalog::PartManifestStorePtr manifest_store_,
    SharedCatalog::BlobsetJournal journal_, UUID part_uuid_, ObjectStoragePtr object_storage_,
    UInt64 fail_blob_write_after_n_, WriteKind write_kind_)
    : root_path(std::move(root_path_))
    , part_dir(std::move(part_dir_))
    , object_storage(std::move(object_storage_))
    , manifest_key(journal_.manifestKey(part_uuid_))
    , state(std::make_shared<State>())
    , files(&state->manifest.files)
    , small_files(state->manifest.small_files)
    , projection_files(state->manifest.projection_files)
{
    directory_created = false;
    state->store = std::move(manifest_store_);
    state->journal = std::move(journal_);
    state->part_uuid = part_uuid_;
    state->fail_blob_write_after_n = std::max<UInt64>(1, fail_blob_write_after_n_);
    state->write_kind = write_kind_;
    state->journal->expectManifest(part_uuid_);
}

DataPartStorageFromManifest::DataPartStorageFromManifest(
    const DataPartStorageFromManifest & parent, String projection_, bool is_tmp_projection_)
    : root_path(parent.fullPath())
    , part_dir(projection_ + String(is_tmp_projection_ ? TMP_PROJECTION_SUFFIX : PROJECTION_SUFFIX))
    , object_storage(parent.object_storage)
    , manifest_key(parent.manifest_key)
    , state(parent.state)
    , projection(std::move(projection_))
    , is_tmp_projection(is_tmp_projection_)
    , files(is_tmp_projection ? &state->tmp_projection_files.at(projection) : &state->manifest.projection_files.at(projection))
    , small_files(empty_projection_metadata.small_files)
    , projection_files(empty_projection_metadata.projection_files)
{
}

DataPartStorageFromManifest::DataPartStorageFromManifest(
    SyntheticTag, const DataPartStorageFromManifest & parent, String projection_, bool is_tmp_projection_)
    : root_path(parent.fullPath())
    , part_dir(projection_ + String(is_tmp_projection_ ? TMP_PROJECTION_SUFFIX : PROJECTION_SUFFIX))
    , object_storage(parent.object_storage)
    , manifest_key(parent.manifest_key)
    , state(std::make_shared<State>())
    , projection(std::move(projection_))
    , is_tmp_projection(is_tmp_projection_)
    , directory_created(false)
    , files(&state->manifest.files)
    , small_files(state->manifest.small_files)
    , projection_files(state->manifest.projection_files)
{
    state->sealed = true;
}

String DataPartStorageFromManifest::fullPath() const
{
    return root_path.empty() ? part_dir : root_path + "/" + part_dir;
}

std::string DataPartStorageFromManifest::getFullPath() const
{
    return fullPath();
}

std::string DataPartStorageFromManifest::getRelativePath() const
{
    return fullPath();
}

std::string DataPartStorageFromManifest::getPartDirectory() const
{
    return part_dir;
}

std::string DataPartStorageFromManifest::getFullRootPath() const
{
    return root_path;
}

std::string DataPartStorageFromManifest::getParentDirectory() const
{
    return {};
}

MutableDataPartStoragePtr DataPartStorageFromManifest::getProjection(const std::string & name, bool /*use_parent_transaction*/) // NOLINT
{
    std::lock_guard lock(state->mutex);
    if (name.ends_with(PROJECTION_SUFFIX))
    {
        auto projection_name = name.substr(0, name.size() - PROJECTION_SUFFIX.size());
        auto it = projection_files.find(projection_name);
        if (it == projection_files.end())
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "No projection {} in manifest of part {}", projection_name, fullPath());
        return std::shared_ptr<DataPartStorageFromManifest>(new DataPartStorageFromManifest(*this, std::move(projection_name), false));
    }

    if (name.ends_with(TMP_PROJECTION_SUFFIX))
    {
        auto projection_name = name.substr(0, name.size() - TMP_PROJECTION_SUFFIX.size());
        auto it = state->tmp_projection_files.find(projection_name);
        if (it == state->tmp_projection_files.end())
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "No temporary projection {} in manifest of part {}", projection_name, fullPath());
        return std::shared_ptr<DataPartStorageFromManifest>(new DataPartStorageFromManifest(*this, std::move(projection_name), true));
    }

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Not a projection directory: {} in part {}", name, fullPath());
}

std::pair<String, bool> DataPartStorageFromManifest::parseProjectionName(const std::string & name) const
{
    if (!projection.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid nested projection {}", name);

    if (name.ends_with(PROJECTION_SUFFIX) && name.size() > PROJECTION_SUFFIX.size())
        return {name.substr(0, name.size() - PROJECTION_SUFFIX.size()), false};
    if (name.ends_with(TMP_PROJECTION_SUFFIX) && name.size() > TMP_PROJECTION_SUFFIX.size())
        return {name.substr(0, name.size() - TMP_PROJECTION_SUFFIX.size()), true};

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid projection {}", name);
}

MutableDataPartStoragePtr DataPartStorageFromManifest::getProjectionNoInitialize(const std::string & name, bool) // NOLINT
{
    std::lock_guard lock(state->mutex);
    requireWritable();
    auto [dir, is_tmp] = parseProjectionName(name);

    auto & target_map = is_tmp ? state->tmp_projection_files : state->manifest.projection_files;
    if (!target_map.try_emplace(dir).second)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Projection {} already exists in writing manifest {}", name, manifest_key);
    auto result = std::shared_ptr<DataPartStorageFromManifest>(new DataPartStorageFromManifest(*this, std::move(dir), is_tmp));
    result->directory_created = false;
    return result;
}

MutableDataPartStoragePtr DataPartStorageFromManifest::getSyntheticProjection(const std::string & name, bool) // NOLINT
{
    auto [dir, is_tmp] = parseProjectionName(name);
    return std::shared_ptr<DataPartStorageFromManifest>(new DataPartStorageFromManifest(SyntheticTag{}, *this, std::move(dir), is_tmp));
}

bool DataPartStorageFromManifest::exists() const
{
    std::lock_guard lock(state->mutex);
    return directory_created;
}

DataPartStoragePtr DataPartStorageFromManifest::getProjection(const std::string & name) const
{
    return const_cast<DataPartStorageFromManifest *>(this)->getProjection(name, false); // NOLINT
}

bool DataPartStorageFromManifest::existsFile(const std::string & name) const
{
    std::lock_guard lock(state->mutex);
    return files->contains(name) || small_files.contains(name);
}

bool DataPartStorageFromManifest::existsDirectory(const std::string & name) const
{
    std::lock_guard lock(state->mutex);
    if (name.ends_with(PROJECTION_SUFFIX))
        return projection_files.contains(name.substr(0, name.size() - PROJECTION_SUFFIX.size()));
    if (name.ends_with(TMP_PROJECTION_SUFFIX))
        return state->tmp_projection_files.contains(name.substr(0, name.size() - TMP_PROJECTION_SUFFIX.size()));
    return false;
}

DataPartStorageIteratorPtr DataPartStorageFromManifest::iterate() const
{
    std::lock_guard lock(state->mutex);
    VectorWithMemoryTracking<DataPartStorageFromManifestIterator::Entry> entries;
    entries.reserve(files->size() + small_files.size() + projection_files.size());
    for (const auto & [name, _] : *files)
        entries.push_back({name, true});
    for (const auto & [name, _] : small_files)
        entries.push_back({name, true});
    for (const auto & [name, _] : projection_files)
        entries.push_back({name + String(PROJECTION_SUFFIX), false});
    std::sort(entries.begin(), entries.end(), [](const auto & lhs, const auto & rhs) { return lhs.name < rhs.name; });
    return std::make_unique<DataPartStorageFromManifestIterator>(std::move(entries), fullPath());
}

const SharedCatalog::ManifestBlobRef & DataPartStorageFromManifest::blobRef(const std::string & file_name) const
{
    auto it = files->find(file_name);
    if (it == files->end())
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "No file {} in manifest of part {}", file_name, fullPath());
    return it->second;
}

size_t DataPartStorageFromManifest::getFileSize(const std::string & file_name) const
{
    std::lock_guard lock(state->mutex);
    if (auto it = files->find(file_name); it != files->end())
        return it->second.size;
    if (auto it = small_files.find(file_name); it != small_files.end())
        return it->second.size();
    throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "No file {} in manifest of part {}", file_name, fullPath());
}

std::vector<std::string> DataPartStorageFromManifest::getRemotePaths(const std::string & file_name) const
{
    std::lock_guard lock(state->mutex);
    if (auto it = files->find(file_name); it != files->end())
        return {it->second.blob_key};
    return {};
}

UInt64 DataPartStorageFromManifest::calculateTotalSizeOnDisk() const
{
    std::lock_guard lock(state->mutex);
    UInt64 total = 0;
    for (const auto & [name, ref] : *files)
        total += ref.size;
    for (const auto & [name, contents] : small_files)
        total += contents.size();
    /// As on a disk, where the projections are subdirectories of the part.
    for (const auto & [projection_name, projection_file_map] : projection_files)
        for (const auto & [name, ref] : projection_file_map)
            total += ref.size;
    return total;
}

void DataPartStorageFromManifest::prepareRead(
    const std::string & name,
    const ReadSettings & settings,
    std::optional<size_t> read_hint,
    ReadPipeline & pipeline) const
{
    StoredObjects storage_objects;
    {
        std::lock_guard lock(state->mutex);
        /// Small files (`columns.txt`, `checksums.txt`, `count.txt`, ...) are served from the manifest itself.
        if (auto it = small_files.find(name); it != small_files.end())
        {
            ReadPipeline::BufferCreator creator =
                [contents = it->second, file_name = name](const StoredObject &, const ReadSettings &, bool, bool) -> std::unique_ptr<ReadBufferFromFileBase>
                {
                    return std::make_unique<ReadBufferFromOwnMemoryFile>(file_name, contents);
                };
            pipeline.setSource(std::move(creator), StoredObjects{StoredObject(name, fullPath() + "/" + name, it->second.size())}, settings);
            return;
        }

        const auto & ref = blobRef(name);
        storage_objects.emplace_back(ref.blob_key, fullPath() + "/" + name, ref.size);
    }

    auto read_settings = settings;
    const bool file_cache_enabled = object_storage->supportsCache() && read_settings.enable_filesystem_cache;

    /// Avoid cache fragmentation by choosing a bigger buffer size when filesystem cache is active,
    /// mirroring `DiskObjectStorage::prepareRead`.
    const bool prefer_bigger_buffer_size = read_settings.filesystem_cache_settings.prefer_bigger_buffer_size
        && !read_settings.filesystem_cache_settings.read_if_exists_otherwise_bypass
        && file_cache_enabled;
    if (prefer_bigger_buffer_size)
        read_settings.remote_fs_settings.buffer_size = std::max<size_t>(
            read_settings.remote_fs_settings.buffer_size, read_settings.remote_fs_settings.large_buffer_size);

    pipeline.needGather();
    object_storage->prepareRead(object_storage, storage_objects, read_settings, read_hint, pipeline);

    auto global_context = Context::getGlobalContextInstance();
    if (global_context && read_settings.reader_executor.enabled && read_settings.reader_executor.use_long_connections)
        pipeline.needLongConnectionLimit(global_context->getLongConnectionLimit());

    /// Manifest blobs are immutable UUID-addressed objects, so page cache entries remain valid without invalidation.
    if (read_settings.page_cache_settings.cache
        && read_settings.use_page_cache_for_disks_without_file_cache
        && !file_cache_enabled)
    {
        String cache_disk_name = object_storage->getDiskName();
        if (cache_disk_name.empty())
            cache_disk_name = object_storage->getName();

        auto cache_path_prefix = fmt::format("{}:{}:",
            cache_disk_name,
            magic_enum::enum_name(object_storage->getType()));
        const auto object_namespace = object_storage->getObjectsNamespace();
        if (!object_namespace.empty())
            cache_path_prefix += object_namespace + "/";

        pipeline.needMemoryCache(std::move(cache_path_prefix), read_settings.page_cache_settings);
    }

    if (global_context && read_settings.remote_fs_settings.method == RemoteFSReadMethod::threadpool)
    {
        auto & reader = global_context->getThreadPoolReader(FilesystemReaderType::ASYNCHRONOUS_REMOTE_FS_READER);
        pipeline.needAsyncPrefetch(
            reader,
            global_context->getAsyncReadCounters(),
            global_context->getFilesystemReadPrefetchesLog());
    }
}

void DataPartStorageFromManifest::remove(
    CanRemoveCallback &&,
    const MergeTreeDataPartChecksums &,
    std::list<ProjectionChecksums>,
    bool,
    LoggerPtr)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR,
        "Parts in the shared catalog are removed by garbage collection (design section 5.6), not per part: {}", fullPath());
}

std::optional<String> DataPartStorageFromManifest::getRelativePathForPrefix(
    LoggerPtr, const String &, bool, bool, const NameTakenChecker &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "SharedCatalogMergeTree parts are not placed under prefixes on a local disk; attach and detach are catalog operations (design section 5.3)");
}

void DataPartStorageFromManifest::setRelativePath(const std::string &)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "In-memory parts do not exist in the shared catalog");
}

std::string DataPartStorageFromManifest::getDiskName() const
{
    /// The object storage of a disk with a cache knows the name of its own layer, which is the name of the disk, as the name of
    /// the cache.
    return object_storage->supportsCache() ? object_storage->getCacheName() : object_storage->getDiskName();
}

std::string DataPartStorageFromManifest::getDiskType() const
{
    return String(magic_enum::enum_name(object_storage->getType()));
}

String DataPartStorageFromManifest::getUniqueId() const
{
    return manifest_key;
}

IDataPartStorage::ReplicatedFilesDescription DataPartStorageFromManifest::getReplicatedFilesDescription(const NameSet &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Fetching of shared catalog parts is done through the manifest and the object storage, not through file descriptions");
}

IDataPartStorage::ReplicatedFilesDescription DataPartStorageFromManifest::getReplicatedFilesDescriptionForRemoteDisk(const NameSet &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Fetching of shared catalog parts is done through the manifest and the object storage, not through file descriptions");
}

void DataPartStorageFromManifest::backup(
    const MergeTreeDataPartChecksums & checksums,
    const NameSet & files_without_checksums,
    const String & path_in_backup,
    const BackupSettings &,
    bool make_temporary_hard_links,
    const std::shared_ptr<const void> & files_holder,
    BackupEntries & backup_entries,
    TemporaryFilesOnDisks *,
    bool is_projection_part,
    bool allow_backup_broken_projection) const
{
    /// The objects are kept by the multi-step operation of the backup (design section 5.14).
    if (make_temporary_hard_links)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} has no files that a backup can hold with hard links", fullPath());

    auto files_to_backup = files_without_checksums;
    for (const auto & [name, _] : checksums.files)
        if (!name.ends_with(PROJECTION_SUFFIX))
            files_to_backup.insert(name);

    /// A file that is an object is the whole object: the backup writer may copy it on the side of the storage, with a client of
    /// the disk of the object storage. The objects stay protected as for a read: by the operation of the backup, until the
    /// entries are written (design section 5.14).
    DiskPtr source_disk;
    const auto global_context = Context::getGlobalContextInstance();
    if (const String disk_name = object_storage->getDiskName(); global_context && !disk_name.empty())
    {
        const auto disks = global_context->getDisksMap();
        if (const auto it = disks.find(disk_name); it != disks.end()
            && it->second->getObjectStorage()->getObjectsNamespace() == object_storage->getObjectsNamespace())
            source_disk = it->second;
    }

    const String part_path_in_backup = joinBackupPath(path_in_backup, part_dir);
    const auto storage = shared_from_this();
    for (const auto & name : files_to_backup)
    {
        if (is_projection_part && allow_backup_broken_projection && !existsFile(name))
            continue;
        std::optional<UInt128> hash;
        if (auto it = checksums.files.find(name); it != checksums.files.end())
            hash = it->second.file_hash;
        std::optional<IBackupEntry::SourceObject> source_object;
        if (source_disk)
        {
            std::lock_guard lock(state->mutex);
            if (const auto it = files->find(name); it != files->end())
                source_object = IBackupEntry::SourceObject{
                    .disk = source_disk, .key = it->second.blob_key, .objects_namespace = it->second.blob_namespace, .size = it->second.size};
        }
        backup_entries.emplace_back(
            joinBackupPath(part_path_in_backup, name), std::make_shared<BackupEntryFromPartStorage>(storage, files_holder, name, hash, std::move(source_object)));
    }
}

std::shared_ptr<IDataPartStorage> DataPartStorageFromManifest::freeze(
    const std::string &,
    const std::string &,
    const ReadSettings &,
    const WriteSettings &,
    std::function<void(const DiskPtr &)>,
    const ClonePartParams &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "FREEZE of SharedCatalogMergeTree parts is refused by the engine");
}

std::shared_ptr<IDataPartStorage> DataPartStorageFromManifest::freezeRemote(
    const std::string &,
    const std::string &,
    const DiskPtr &,
    const ReadSettings &,
    const WriteSettings &,
    std::function<void(const DiskPtr &)>,
    const ClonePartParams &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "FREEZE of SharedCatalogMergeTree parts is refused by the engine");
}

std::shared_ptr<IDataPartStorage> DataPartStorageFromManifest::clonePart(
    const std::string &,
    const std::string &,
    const DiskPtr &,
    const ReadSettings &,
    const WriteSettings &,
    LoggerPtr,
    const std::function<void()> &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cloning of SharedCatalogMergeTree parts is a later work item; clones go through the manifest, not hardlinks");
}

void DataPartStorageFromManifest::changeRootPath(const std::string & from_root, const std::string & to_root)
{
    if (!root_path.starts_with(from_root))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Root path {} of part {} does not start with {}", root_path, fullPath(), from_root);
    root_path = to_root + root_path.substr(from_root.size());
}

void DataPartStorageFromManifest::rename(
    std::string new_root_path,
    std::string new_part_dir,
    LoggerPtr,
    bool remove_new_dir_if_exists,
    bool)
{
    std::lock_guard lock(state->mutex);
    if (!projection.empty() && is_tmp_projection && new_part_dir.ends_with(PROJECTION_SUFFIX)
        && new_part_dir.size() > PROJECTION_SUFFIX.size())
    {
        requireWritable();
        requireNoPendingWrites();

        String new_proj = new_part_dir.substr(0, new_part_dir.size() - PROJECTION_SUFFIX.size());
        if (!remove_new_dir_if_exists && state->manifest.projection_files.contains(new_proj))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Projection {} already exists in manifest {}", new_proj, manifest_key);

        auto tmp_it = state->tmp_projection_files.find(projection);
        if (tmp_it == state->tmp_projection_files.end())
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Temporary projection {} does not exist in manifest {}", projection, manifest_key);

        auto [dest_it, _] = state->manifest.projection_files.insert_or_assign(new_proj, std::move(tmp_it->second));
        state->tmp_projection_files.erase(tmp_it);
        projection = std::move(new_proj);
        is_tmp_projection = false;
        files = &dest_it->second;
    }

    /// "Renaming" a temporary part to its final name is a no-op because nothing in storage depends on
    /// the name (design section 5.3); only the synthetic paths follow.
    root_path = std::move(new_root_path);
    part_dir = std::move(new_part_dir);
}

void DataPartStorageFromManifest::requireWritable() const
{
    if (!state->journal || state->sealed || state->aborted)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Manifest {} is not writable", manifest_key);
}

void DataPartStorageFromManifest::requireNoPendingWrites() const
{
    if (!projection.empty())
    {
        for (const auto & [slot_dir, _] : state->pending)
        {
            if (slot_dir == part_dir)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Projection {} of manifest {} has unfinished writes", part_dir, manifest_key);
        }
        return;
    }

    if (!state->pending.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Manifest {} has unfinished writes", manifest_key);
}

bool DataPartStorageFromManifest::isReadonly() const
{
    return !hasActiveTransaction();
}

bool DataPartStorageFromManifest::hasActiveTransaction() const
{
    std::lock_guard lock(state->mutex);
    return state->journal && !state->sealed && !state->aborted;
}

bool DataPartStorageFromManifest::hasSharedTransaction() const
{
    return !projection.empty() && hasActiveTransaction();
}

void DataPartStorageFromManifest::createDirectories()
{
    std::lock_guard lock(state->mutex);
    requireWritable();
    directory_created = true;
}

void DataPartStorageFromManifest::createProjection(const std::string & name)
{
    std::lock_guard lock(state->mutex);
    requireWritable();
    if (!projection.empty() || !name.ends_with(PROJECTION_SUFFIX) || name.size() == PROJECTION_SUFFIX.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid projection {}", name);
    state->manifest.projection_files.try_emplace(name.substr(0, name.size() - PROJECTION_SUFFIX.size()));
}

std::unique_ptr<WriteBufferFromFileBase> DataPartStorageFromManifest::writeFile(
    const String & name, size_t buf_size, WriteMode mode, const WriteSettings & settings)
{
    const String slot_dir = projection.empty() ? String{} : part_dir;
    auto slot = std::make_pair(slot_dir, name);
    WriteKind write_kind = WriteKind::Insert;
    {
        std::lock_guard lock(state->mutex);
        if (!state->journal)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot write to a loaded manifest part");
        requireWritable();
        if (mode != WriteMode::Rewrite || !state->pending.emplace(slot).second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Concurrent write or append to manifest file {}", name);
        write_kind = state->write_kind;
    }

    /// A failed or cancelled write leaves the slot pending: an incomplete manifest cannot be sealed.
    String key;
    std::unique_ptr<WriteBuffer> out;
    if (projection.empty() && isInlinePartFile(name))
        out = std::make_unique<WriteBufferFromOwnString>();
    else
    {
        key = state->journal->allocateBlob();
        if (write_kind == WriteKind::Insert)
        {
            UInt64 blob_index = 0;
            UInt64 target_n = 1;
            {
                std::lock_guard lock(state->mutex);
                blob_index = ++state->blob_writes;
                target_n = state->fail_blob_write_after_n;
            }
            /// The key is in the journal, and the object does not exist: a test kills the process here.
            FailPointInjection::pauseFailPoint(FailPoints::scmt_insert_pause_before_blob_write);
            fiu_do_on(FailPoints::scmt_insert_before_blob_write, { throw Exception(ErrorCodes::ABORTED, "Injected failure before blob write"); });
            if (blob_index == target_n)
            {
                fiu_do_on(FailPoints::scmt_insert_blob_write_fail_after_n,
                {
                    throw Exception(ErrorCodes::ABORTED, "Injected failure on blob write {}", blob_index);
                });
            }
        }
        out = object_storage->writeObject(StoredObject(key), mode, {}, buf_size, settings);
    }

    auto finish = [shared = state,
                   file_slot = std::move(slot),
                   blob_key = std::move(key),
                   ns = object_storage->getObjectsNamespace(),
                   proj = projection,
                   tmp_proj = is_tmp_projection]
        (WriteBuffer & buffer, size_t bytes)
    {
        std::lock_guard lock(shared->mutex);
        const auto & [_, file] = file_slot;
        if (blob_key.empty())
        {
            shared->manifest.small_files[file] = std::move(static_cast<WriteBufferFromOwnString &>(buffer).str());
            shared->manifest.files.erase(file);
        }
        else
        {
            failAfterBlobWrite(shared->write_kind);
            auto & entries = proj.empty()
                ? shared->manifest.files
                : (tmp_proj ? shared->tmp_projection_files.at(proj) : shared->manifest.projection_files.at(proj));
            entries[file] = {blob_key, ns, bytes};
            if (proj.empty())
                shared->manifest.small_files.erase(file);
        }
        shared->pending.erase(file_slot);
    };
    return std::make_unique<ManifestFileWriter>(std::move(out), std::move(finish));
}

bool DataPartStorageFromManifest::isObjectFile(const String & name) const
{
    return !projection.empty() || !isInlinePartFile(name);
}

void DataPartStorageFromManifest::writeFileUsingBlobWritingFunction(
    const String & name, WriteMode mode, IDisk::WriteBlobFunction && write_blob_function)
{
    if (!isObjectFile(name))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "File {} of part {} is stored in the manifest, not as an object", name, fullPath());
    const String slot_dir = projection.empty() ? String{} : part_dir;
    const auto slot = std::make_pair(slot_dir, name);
    {
        std::lock_guard lock(state->mutex);
        if (!state->journal)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot write to a loaded manifest part");
        requireWritable();
        /// Only a `RESTORE` writes files this way, and the failpoints of an insert are not checked here.
        if (state->write_kind == WriteKind::Insert)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "An insert writes file {} of part {} with a blob writing function", name, fullPath());
        if (mode != WriteMode::Rewrite || !state->pending.emplace(slot).second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Concurrent write or append to manifest file {}", name);
    }

    /// A failed write leaves the slot pending, as in `writeFile`: an incomplete manifest cannot be sealed.
    const String key = state->journal->allocateBlob();
    const String objects_namespace = object_storage->getObjectsNamespace();
    const size_t bytes = std::move(write_blob_function)(Strings{key, objects_namespace}, WriteMode::Rewrite, /*object_attributes=*/ std::nullopt);

    std::lock_guard lock(state->mutex);
    failAfterBlobWrite(state->write_kind);
    auto & entries = projection.empty()
        ? state->manifest.files
        : (is_tmp_projection ? state->tmp_projection_files.at(projection) : state->manifest.projection_files.at(projection));
    entries[name] = {key, objects_namespace, bytes};
    if (projection.empty())
        state->manifest.small_files.erase(name);
    state->pending.erase(slot);
}

std::unique_ptr<WriteBufferFromFileBase> DataPartStorageFromManifest::writeTransactionFile(const String &, WriteMode) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Transactions are not supported in the shared catalog");
}

void DataPartStorageFromManifest::createFile(const String & name)
{
    auto buffer = writeFile(name, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, {});
    buffer->finalize();
}

void DataPartStorageFromManifest::renameFile(const String & from, const String & to, bool replace)
{
    std::lock_guard lock(state->mutex);
    requireWritable();
    if (from == to)
        return;
    const String slot_dir = projection.empty() ? String{} : part_dir;
    auto & small = state->manifest.small_files;
    if ((!replace && (files->contains(to) || (projection.empty() && small_files.contains(to))))
        || state->pending.contains({slot_dir, from}) || state->pending.contains({slot_dir, to}))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot move manifest file {} to {}", from, to);
    if (auto it = files->find(from); it != files->end())
    {
        files->insert_or_assign(to, it->second);
        files->erase(it);
        if (projection.empty())
            small.erase(to);
    }
    else if (auto src = small.find(from); projection.empty() && src != small.end())
    {
        small.insert_or_assign(to, src->second);
        small.erase(src);
        files->erase(to);
    }
    else
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Missing manifest file {}", from);
}

void DataPartStorageFromManifest::moveFile(const String & from, const String & to)
{
    renameFile(from, to, false);
}

void DataPartStorageFromManifest::replaceFile(const String & from, const String & to)
{
    renameFile(from, to, true);
}

void DataPartStorageFromManifest::removeFile(const String & name)
{
    std::lock_guard lock(state->mutex);
    requireWritable();
    const String slot_dir = projection.empty() ? String{} : part_dir;
    if (state->pending.contains({slot_dir, name}))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Manifest file {} is open", name);
    if (!files->erase(name) && (!projection.empty() || !state->manifest.small_files.erase(name)))
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Missing manifest file {}", name);
}

void DataPartStorageFromManifest::removeFileIfExists(const String & name)
{
    std::lock_guard lock(state->mutex);
    requireWritable();
    const String slot_dir = projection.empty() ? String{} : part_dir;
    if (state->pending.contains({slot_dir, name}))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Manifest file {} is open", name);
    files->erase(name);
    if (projection.empty())
        state->manifest.small_files.erase(name);
}

void DataPartStorageFromManifest::removeRecursive()
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Parts in the shared catalog are removed by garbage collection (design section 5.6), not per part");
}

void DataPartStorageFromManifest::removeSharedRecursive(bool)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Parts in the shared catalog are removed by garbage collection (design section 5.6), not per part");
}

void DataPartStorageFromManifest::createHardLinkFrom(const IDataPartStorage & source, const std::string & from, const std::string & to)
{
    /// A mutation reuses the files it does not change (design sections 5.6 and 9.1): the new manifest refers to the blobs of
    /// the source part. The commit adds a reference to every blobset returned by `getReferencedBlobsets`.
    const auto * source_storage = dynamic_cast<const DataPartStorageFromManifest *>(&source);
    if (!source_storage)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot refer to file {} of part {} from manifest {}: the part has no manifest",
            from, source.getFullPath(), manifest_key);

    /// One lock at a time: the two storages may share their state.
    std::optional<SharedCatalog::ManifestBlobRef> blob;
    std::optional<String> small_file;
    {
        std::lock_guard source_lock(source_storage->state->mutex);
        if (auto it = source_storage->files->find(from); it != source_storage->files->end())
            blob = it->second;
        else if (auto small_it = source_storage->small_files.find(from); projection.empty() && small_it != source_storage->small_files.end())
            small_file = small_it->second;
        else
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "No file {} in manifest of part {}", from, source.getFullPath());
    }

    std::lock_guard lock(state->mutex);
    requireWritable();
    const String slot_dir = projection.empty() ? String{} : part_dir;
    if (files->contains(to) || small_files.contains(to) || state->pending.contains({slot_dir, to}))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot refer to file {}: manifest {} already has file {}", from, manifest_key, to);

    if (blob)
        files->emplace(to, *blob);
    else
        state->manifest.small_files.emplace(to, *small_file);
}

void DataPartStorageFromManifest::copyFileFrom(const IDataPartStorage & source, const std::string & from, const std::string & to)
{
    auto in = source.readFile(from, getReadSettings(), std::nullopt);
    auto out = writeFile(to, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, getWriteSettings());
    copyData(*in, *out);
    out->finalize();
}

VectorWithMemoryTracking<UUID> DataPartStorageFromManifest::getReferencedBlobsets() const
{
    std::lock_guard lock(state->mutex);
    SetWithMemoryTracking<UUID> blobsets;
    const auto add = [&](const FileMap & file_map)
    {
        for (const auto & [_, ref] : file_map)
            blobsets.insert(SharedCatalog::Blobset::blobsetOfBlobKey(ref.blob_key));
    };
    add(state->manifest.files);
    for (const auto & [_, file_map] : state->manifest.projection_files)
        add(file_map);
    return {blobsets.begin(), blobsets.end()};
}

void DataPartStorageFromManifest::beginTransaction()
{
    std::lock_guard lock(state->mutex);
    requireWritable();
}

void DataPartStorageFromManifest::checkpointTransaction()
{
    std::lock_guard lock(state->mutex);
    requireWritable();
    requireNoPendingWrites();
}

void DataPartStorageFromManifest::precommitTransaction()
{
    std::lock_guard lock(state->mutex);
    requireWritable();
    requireNoPendingWrites();
}

void DataPartStorageFromManifest::commitTransaction()
{
    std::lock_guard lock(state->mutex);
    requireWritable();
    requireNoPendingWrites();
    if (!projection.empty())
        return;

    if (state->write_kind == WriteKind::Insert)
    {
        fiu_do_on(FailPoints::scmt_insert_between_blobs_and_manifest, { throw Exception(ErrorCodes::ABORTED, "Injected failure before manifest write"); });
    }
    checkNamespaces(state->manifest, manifest_key, *object_storage);
    const auto key = state->journal->recordManifest(state->part_uuid);
    if (!state->store->create(key, state->manifest))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Manifest {} already exists", key);
    state->manifest_checksum = SharedCatalog::PartManifestFormat::checksum(SharedCatalog::PartManifestFormat::serialize(state->manifest));
    state->sealed = true;
    failAfterManifestWrite(state->write_kind);
}

UInt64 DataPartStorageFromManifest::getManifestChecksum() const
{
    std::lock_guard lock(state->mutex);
    if (!state->sealed)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Manifest {} is not sealed", manifest_key);
    return state->manifest_checksum;
}

void DataPartStorageFromManifest::undoTransaction()
{
    std::lock_guard lock(state->mutex);
    if (state->journal)
        state->aborted = true;
}

}
