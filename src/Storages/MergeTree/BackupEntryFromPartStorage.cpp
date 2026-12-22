#include <Storages/MergeTree/BackupEntryFromPartStorage.h>

#include <Common/Exception.h>
#include <IO/ReadBufferFromFileBase.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

BackupEntryFromPartStorage::BackupEntryFromPartStorage(
    DataPartStoragePtr storage_,
    std::shared_ptr<const void> files_holder_,
    String file_name_,
    std::optional<UInt128> checksum_,
    std::optional<SourceObject> source_object_)
    : files_holder(std::move(files_holder_))
    , storage(std::move(storage_))
    , file_name(std::move(file_name_))
    , size(storage->getFileSize(file_name))
    , checksum(checksum_)
    , source_object(std::move(source_object_))
{
    if (source_object && (!source_object->disk || source_object->size != size))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The object {} of file {} of part {} has {} bytes, the file has {}",
            source_object->key, file_name, storage->getFullPath(), source_object->size, size);
}

std::unique_ptr<SeekableReadBuffer> BackupEntryFromPartStorage::getReadBuffer(const ReadSettings & read_settings) const
{
    return storage->readFile(file_name, read_settings, size);
}

DataSourceDescription BackupEntryFromPartStorage::getDataSourceDescription() const
{
    /// Not the description of the object storage: the file is not a file of a disk. A native copy goes by `getSourceObject`.
    DataSourceDescription description;
    description.type = DataSourceType::RAM;
    description.description = storage->getDiskName();
    return description;
}

}
