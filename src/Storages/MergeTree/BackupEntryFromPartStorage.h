#pragma once

#include <Backups/BackupEntryWithChecksumCalculation.h>
#include <Storages/MergeTree/IDataPartStorage.h>


namespace DB
{

/// A file of a data part that is not a file of a disk: it is read through the storage of the part (`DataPartStorageFromManifest`,
/// where a file is an object that a manifest names, or bytes inside the manifest). The storage is held by the entry, but not
/// the objects: whoever makes the entry has to keep them from being deleted.
class BackupEntryFromPartStorage final : public BackupEntryWithChecksumCalculation
{
public:
    /// `checksum` is the hash of the file from `checksums.txt`, if the file is listed there. `source_object_` is the object that
    /// holds the whole file, if there is one and its disk is known: then the backup writer may copy it on the side of the storage.
    /// `files_holder_` is kept until the entry is destroyed (see `IDataPartStorage::backup`).
    BackupEntryFromPartStorage(
        DataPartStoragePtr storage_,
        std::shared_ptr<const void> files_holder_,
        String file_name_,
        std::optional<UInt128> checksum_,
        std::optional<SourceObject> source_object_ = {});

    UInt64 getSize() const override { return size; }
    std::unique_ptr<SeekableReadBuffer> getReadBuffer(const ReadSettings & read_settings) const override;
    DataSourceDescription getDataSourceDescription() const override;
    std::optional<SourceObject> getSourceObject() const override { return source_object; }

private:
    std::optional<UInt128> getPrecalculatedChecksum() const override { return checksum; }
    bool isPartialChecksumAllowed() const override { return false; }

    const std::shared_ptr<const void> files_holder;
    const DataPartStoragePtr storage;
    const String file_name;
    const UInt64 size;
    const std::optional<UInt128> checksum;
    const std::optional<SourceObject> source_object;
};

}
