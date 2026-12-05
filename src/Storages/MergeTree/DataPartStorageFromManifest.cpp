#include <Storages/MergeTree/DataPartStorageFromManifest.h>

#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadPipeline.h>

#include <base/EnumReflection.h>

#include <algorithm>

namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int FILE_DOESNT_EXIST;
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
}

namespace
{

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
{
    auto manifest = manifest_store_->read(manifest_key);
    files = std::move(manifest.files);
    small_files = std::move(manifest.small_files);
    projection_files = std::move(manifest.projection_files);
}

DataPartStorageFromManifest::DataPartStorageFromManifest(
    std::string root_path_,
    std::string part_dir_,
    MapWithMemoryTracking<String, SharedCatalog::ManifestBlobRef> files_,
    std::string manifest_key_,
    ObjectStoragePtr object_storage_)
    : root_path(std::move(root_path_))
    , part_dir(std::move(part_dir_))
    , object_storage(std::move(object_storage_))
    , manifest_key(std::move(manifest_key_))
    , files(std::move(files_))
{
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
    if (!name.ends_with(PROJECTION_SUFFIX))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Not a projection directory: {} in part {}", name, fullPath());

    auto projection_name = name.substr(0, name.size() - PROJECTION_SUFFIX.size());
    auto it = projection_files.find(projection_name);
    if (it == projection_files.end())
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "No projection {} in manifest of part {}", projection_name, fullPath());

    return std::shared_ptr<DataPartStorageFromManifest>(new DataPartStorageFromManifest(fullPath(), name, it->second, manifest_key, object_storage));
}

DataPartStoragePtr DataPartStorageFromManifest::getProjection(const std::string & name) const
{
    return const_cast<DataPartStorageFromManifest *>(this)->getProjection(name, false); // NOLINT
}

bool DataPartStorageFromManifest::existsFile(const std::string & name) const
{
    return files.contains(name) || small_files.contains(name);
}

bool DataPartStorageFromManifest::existsDirectory(const std::string & name) const
{
    if (!name.ends_with(PROJECTION_SUFFIX))
        return false;
    return projection_files.contains(name.substr(0, name.size() - PROJECTION_SUFFIX.size()));
}

DataPartStorageIteratorPtr DataPartStorageFromManifest::iterate() const
{
    VectorWithMemoryTracking<DataPartStorageFromManifestIterator::Entry> entries;
    entries.reserve(files.size() + small_files.size() + projection_files.size());
    for (const auto & [name, _] : files)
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
    auto it = files.find(file_name);
    if (it == files.end())
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "No file {} in manifest of part {}", file_name, fullPath());
    return it->second;
}

size_t DataPartStorageFromManifest::getFileSize(const std::string & file_name) const
{
    if (auto it = files.find(file_name); it != files.end())
        return it->second.size;
    if (auto it = small_files.find(file_name); it != small_files.end())
        return it->second.size();
    throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "No file {} in manifest of part {}", file_name, fullPath());
}

std::vector<std::string> DataPartStorageFromManifest::getRemotePaths(const std::string & file_name) const
{
    if (auto it = files.find(file_name); it != files.end())
        return {it->second.blob_key};
    return {};
}

UInt64 DataPartStorageFromManifest::calculateTotalSizeOnDisk() const
{
    UInt64 total = 0;
    for (const auto & [name, ref] : files)
        total += ref.size;
    for (const auto & [name, contents] : small_files)
        total += contents.size();
    return total;
}

void DataPartStorageFromManifest::prepareRead(
    const std::string & name,
    const ReadSettings & settings,
    std::optional<size_t> read_hint,
    ReadPipeline & pipeline) const
{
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
    pipeline.setSource(object_storage, StoredObjects{StoredObject(ref.blob_key, fullPath() + "/" + name, ref.size)}, settings, read_hint);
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
    LoggerPtr, const String &, bool, bool) const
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
    return object_storage->getName();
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
    const MergeTreeDataPartChecksums &,
    const NameSet &,
    const String &,
    const BackupSettings &,
    bool,
    BackupEntries &,
    TemporaryFilesOnDisks *,
    bool,
    bool) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Backup of SharedCatalogMergeTree parts is a later work item (design section 5.14)");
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
    bool,
    bool)
{
    /// "Renaming" a temporary part to its final name is a no-op because nothing in storage depends on
    /// the name (design section 5.3); only the synthetic paths follow.
    root_path = std::move(new_root_path);
    part_dir = std::move(new_part_dir);
}

void DataPartStorageFromManifest::createDirectories()
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The write side of DataPartStorageFromManifest is work item P1.7");
}

void DataPartStorageFromManifest::createProjection(const std::string &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The write side of DataPartStorageFromManifest is work item P1.7");
}

std::unique_ptr<WriteBufferFromFileBase> DataPartStorageFromManifest::writeFile(
    const String &, size_t, WriteMode, const WriteSettings &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The write side of DataPartStorageFromManifest is work item P1.7");
}

std::unique_ptr<WriteBufferFromFileBase> DataPartStorageFromManifest::writeTransactionFile(const String &, WriteMode) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Transactions are not supported in the shared catalog");
}

void DataPartStorageFromManifest::createFile(const String &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The write side of DataPartStorageFromManifest is work item P1.7");
}

void DataPartStorageFromManifest::moveFile(const String &, const String &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The write side of DataPartStorageFromManifest is work item P1.7");
}

void DataPartStorageFromManifest::replaceFile(const String &, const String &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The write side of DataPartStorageFromManifest is work item P1.7");
}

void DataPartStorageFromManifest::removeFile(const String &)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "The manifest of a committed part is immutable; files are removed only with the blobset by garbage collection");
}

void DataPartStorageFromManifest::removeFileIfExists(const String &)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "The manifest of a committed part is immutable; files are removed only with the blobset by garbage collection");
}

void DataPartStorageFromManifest::removeRecursive()
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Parts in the shared catalog are removed by garbage collection (design section 5.6), not per part");
}

void DataPartStorageFromManifest::removeSharedRecursive(bool)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Parts in the shared catalog are removed by garbage collection (design section 5.6), not per part");
}

void DataPartStorageFromManifest::createHardLinkFrom(const IDataPartStorage &, const std::string &, const std::string &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The write side of DataPartStorageFromManifest reuses blobs through the manifest, not hardlinks (work item P1.7)");
}

void DataPartStorageFromManifest::copyFileFrom(const IDataPartStorage &, const std::string &, const std::string &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The write side of DataPartStorageFromManifest is work item P1.7");
}

void DataPartStorageFromManifest::beginTransaction()
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Transactions do not exist on the read side of the manifest part storage");
}

void DataPartStorageFromManifest::commitTransaction()
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Transactions do not exist on the read side of the manifest part storage");
}

void DataPartStorageFromManifest::precommitTransaction()
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Transactions do not exist on the read side of the manifest part storage");
}

}
