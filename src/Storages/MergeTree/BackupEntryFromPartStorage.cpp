#include <Storages/MergeTree/BackupEntryFromPartStorage.h>

#include <IO/ReadBufferFromFileBase.h>


namespace DB
{

BackupEntryFromPartStorage::BackupEntryFromPartStorage(DataPartStoragePtr storage_, String file_name_, std::optional<UInt128> checksum_)
    : storage(std::move(storage_))
    , file_name(std::move(file_name_))
    , size(storage->getFileSize(file_name))
    , checksum(checksum_)
{
}

std::unique_ptr<SeekableReadBuffer> BackupEntryFromPartStorage::getReadBuffer(const ReadSettings & read_settings) const
{
    return storage->readFile(file_name, read_settings, size);
}

DataSourceDescription BackupEntryFromPartStorage::getDataSourceDescription() const
{
    /// Not the description of the object storage: the file is not on a disk, so it cannot be copied natively.
    DataSourceDescription description;
    description.type = DataSourceType::RAM;
    description.description = storage->getDiskName();
    return description;
}

}
