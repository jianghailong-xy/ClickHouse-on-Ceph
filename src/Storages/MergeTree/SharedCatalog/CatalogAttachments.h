#pragma once

#include <Storages/MergeTree/SharedCatalog/TableLifecycle.h>

#include <functional>

namespace DB
{
class IDatabase;
}

namespace DB::SharedCatalog::CatalogAttachments
{

using ZooKeeperGetter = TableLifecycle::ZooKeeperGetter;

String containerPath(const String & table_root);
String ownerPath(const String & table_root, const String & owner);

String replicatedDatabaseOwner(const String & zookeeper_name, const String & zookeeper_path);
String databaseOwner(const IDatabase & database);

/// The attach part of `M-TABLE-CREATE`: registers one persistent owner of the catalog. All replicas of a `Replicated`
/// database use the same owner. Registration is a no-op for a legacy catalog without the attachment container.
void registerAttachment(
    const ZooKeeperGetter & get_zookeeper,
    const CatalogTablePaths & paths,
    const String & owner,
    size_t max_retries,
    LoggerPtr log);

/// Moves an attachment between logical databases in one `multi`: creates the destination before removing the source,
/// so no concurrent last-user drop can observe an ownerless catalog. A completed move and a legacy catalog are no-ops.
void moveAttachment(
    const ZooKeeperGetter & get_zookeeper,
    const CatalogTablePaths & paths,
    const String & from_owner,
    const String & to_owner,
    size_t max_retries,
    LoggerPtr log);

/// `M-TABLE-DROP`: removes `owner` and writes `T/dropped` only if no other owner remains. The attachment container's
/// data version serializes this decision with `registerAttachment`. A catalog without the registry is marked dropped.
void dropAttachmentAndMarkDropped(
    const ZooKeeperGetter & get_zookeeper,
    const CatalogTablePaths & paths,
    const String & owner,
    const String & entry,
    size_t max_retries,
    LoggerPtr log);

/// `M-TABLE-DROP` by the cleanup of a `Replicated` database after its last replica. Several cleanups of one database can
/// run at once, and once one of them has finished, a new database at the same Keeper path registers the same `owner`.
/// `is_still_dropped` tells whether the cleanup of that database is still unfinished. It is asked between the read of the
/// attachment container and the write that checks its version: a cleanup finishes only after it removed the owner from
/// every catalog, so a new database that has the owner registered it after the answer, and the version changed.
/// Returns false, without a write, if `is_still_dropped` does.
///
/// Differs from a `DROP TABLE` also in what it leaves live: a catalog without the registry, which cannot prove that it
/// has no other owner, and a catalog that an `UNDROP TABLE` entry made live, from which it only removes the owner.
bool dropAttachmentOfDroppedDatabase(
    const ZooKeeperGetter & get_zookeeper,
    const CatalogTablePaths & paths,
    const String & owner,
    const std::function<bool()> & is_still_dropped,
    size_t max_retries,
    LoggerPtr log);

}
