#pragma once

#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <base/types.h>

#include <functional>

namespace DB
{

class DataPartStorageFromManifest;
struct MergeTreeSettings;
struct ReadSettings;
struct WriteSettings;

namespace SharedCatalog
{

struct MultiStepOperationSettings;

MultiStepOperationSettings makeOperationSettings(const MergeTreeSettings & storage_settings, size_t max_retries);

/// A part that comes from elsewhere (a backup, or another table by `ATTACH` / `REPLACE PARTITION FROM`) gets a new UUID, a new
/// block number and the metadata of the table that adopts it. So it always gets a manifest of its own, whether that manifest refers
/// to the objects of the source part or to copies of them.

/// Whether the file belongs to the part only in its old table: `writeFilesOfNewTable` writes what the new part needs instead.
/// As in `MergeTreeData::restorePartFromBackup`, transactions are not taken over.
bool isFileOfOldTable(const String & file_name);

/// `target` refers to the objects of `source`, also of its projections. The commit adds references to their blobsets
/// (`DataPartStorageFromManifest::getReferencedBlobsets`).
void referToFiles(const DataPartStorageFromManifest & source, DataPartStorageFromManifest & target);

/// `target` gets new objects with the data of `source`, also of its projections. `check_cancelled` is called regularly.
void copyFiles(
    const DataPartStorageFromManifest & source,
    DataPartStorageFromManifest & target,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    const std::function<void()> & check_cancelled);

/// Writes the files that depend on the table of the part: the metadata version, the system columns whose stored values are not
/// valid any more, and `checksums.txt` without the UUID, which only the catalog record has. `info` is that of the source part.
void writeFilesOfNewTable(
    const MergeTreePartInfo & info,
    Int32 metadata_version,
    DataPartStorageFromManifest & part_storage,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings);

}

}
