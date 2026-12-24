#include <Storages/MergeTree/SharedCatalog/UncommittedTables.h>

#include <Databases/DatabasesCommon.h>
#include <Disks/IDisk.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>

namespace DB::SharedCatalog::UncommittedTables
{

namespace
{

constexpr auto DIRECTORY = "shared_catalog/uncommitted_tables/";

DiskPtr recordsDisk()
{
    return Context::getGlobalContextInstance()->getDatabaseDisk();
}

String filePrefix(const UUID & database_uuid)
{
    return toString(database_uuid) + ".";
}

String filePath(const UUID & database_uuid, const UUID & table_uuid)
{
    return DIRECTORY + filePrefix(database_uuid) + toString(table_uuid);
}

}

void add(const UUID & database_uuid, const UUID & table_uuid)
{
    const auto disk = recordsDisk();
    disk->createDirectories(DIRECTORY);
    /// Only the name of the file matters, so a partial write does no harm.
    writeMetadataFile(disk, filePath(database_uuid, table_uuid), "1", /*fsync_metadata=*/ true);
}

void remove(const UUID & database_uuid, const UUID & table_uuid)
{
    recordsDisk()->removeFileIfExists(filePath(database_uuid, table_uuid));
}

VectorWithMemoryTracking<UUID> list(const UUID & database_uuid)
{
    VectorWithMemoryTracking<UUID> table_uuids;
    const auto disk = recordsDisk();
    if (!disk->existsDirectory(DIRECTORY))
        return table_uuids;
    const String prefix = filePrefix(database_uuid);
    for (const auto it = disk->iterateDirectory(DIRECTORY); it->isValid(); it->next())
    {
        const String name = it->name();
        if (name.starts_with(prefix))
            table_uuids.push_back(parseFromString<UUID>(std::string_view(name).substr(prefix.size())));
    }
    return table_uuids;
}

}
