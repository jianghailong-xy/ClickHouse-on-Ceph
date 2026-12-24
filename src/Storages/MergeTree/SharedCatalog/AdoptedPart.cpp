#include <Storages/MergeTree/SharedCatalog/AdoptedPart.h>

#include <Common/assert_cast.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadSettings.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteSettings.h>
#include <IO/copyData.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Storages/MergeTree/DataPartStorageFromManifest.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeDataPartChecksum.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/SharedCatalog/MultiStepOperation.h>

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 max_parts_per_commit;
}

namespace SharedCatalog
{

MultiStepOperationSettings makeOperationSettings(const MergeTreeSettings & storage_settings, size_t max_retries)
{
    MultiStepOperationSettings settings;
    settings.max_blobsets_per_batch = storage_settings[MergeTreeSetting::max_parts_per_commit];
    settings.max_retries = max_retries;
    return settings;
}

bool isFileOfOldTable(const String & file_name)
{
    return file_name.ends_with(VersionMetadata::TXN_VERSION_METADATA_FILE_NAME)
        || file_name.ends_with(VersionMetadata::TMP_TXN_VERSION_METADATA_FILE_NAME)
        || file_name.ends_with(IMergeTreeDataPart::METADATA_VERSION_FILE_NAME)
        || file_name == IMergeTreeDataPart::UUID_FILE_NAME
        || file_name == IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME;
}

namespace
{

/// Calls `transfer(source, target, file_name)` for every file of the part and of its projections that the new part takes over.
template <typename Transfer>
void forEachFile(const DataPartStorageFromManifest & source, DataPartStorageFromManifest & target, Transfer && transfer)
{
    for (auto it = source.iterate(); it->isValid(); it->next())
    {
        if (it->isFile())
        {
            if (!isFileOfOldTable(it->name()))
                transfer(source, target, it->name());
            continue;
        }

        /// The only directories of a part are its projections.
        target.createProjection(it->name());
        const auto source_projection = source.getProjection(it->name());
        auto target_projection = target.getProjection(it->name());
        for (auto projection_it = source_projection->iterate(); projection_it->isValid(); projection_it->next())
            if (!isFileOfOldTable(projection_it->name()))
                transfer(*source_projection, assert_cast<DataPartStorageFromManifest &>(*target_projection), projection_it->name());
    }
}

}

void referToFiles(const DataPartStorageFromManifest & source, DataPartStorageFromManifest & target)
{
    forEachFile(source, target, [](const IDataPartStorage & from, DataPartStorageFromManifest & to, const String & file_name)
    {
        to.createHardLinkFrom(from, file_name, file_name);
    });
}

void copyFiles(
    const DataPartStorageFromManifest & source,
    DataPartStorageFromManifest & target,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    const std::function<void()> & check_cancelled)
{
    forEachFile(source, target, [&](const IDataPartStorage & from, DataPartStorageFromManifest & to, const String & file_name)
    {
        check_cancelled();
        auto in = from.readFile(file_name, read_settings, std::nullopt);
        auto out = to.writeFile(file_name, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, write_settings);
        copyData(*in, *out, check_cancelled);
        out->finalize();
    });
}

void writeFilesOfNewTable(
    const MergeTreePartInfo & info,
    Int32 metadata_version,
    DataPartStorageFromManifest & part_storage,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings)
{
    {
        auto out = part_storage.writeFile(IMergeTreeDataPart::METADATA_VERSION_FILE_NAME, 4096, WriteMode::Rewrite, write_settings);
        writeIntText(metadata_version, *out);
        out->finalize();
    }

    /// The part gets a new block number, so the block numbers stored in it are not valid any more.
    IMergeTreeDataPart::writeInvalidatedSystemColumnsFile(
        part_storage, "", IMergeTreeDataPart::getSystemColumnsToInvalidate(info), write_settings);

    /// The part gets a new UUID, which only its catalog record has.
    if (!part_storage.existsFile("checksums.txt"))
        return;
    MergeTreeDataPartChecksums checksums;
    {
        auto in = part_storage.readFile("checksums.txt", read_settings, std::nullopt);
        if (!checksums.read(*in) || !checksums.files.erase(IMergeTreeDataPart::UUID_FILE_NAME))
            return;
    }
    auto out = part_storage.writeFile("checksums.txt", DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, write_settings);
    checksums.write(*out);
    out->finalize();
}

}

}
