#pragma once

#include <Storages/MergeTree/SharedCatalog/TableLifecycle.h>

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
/// data version serializes this decision with `registerAttachment`. Automatic last-replica database cleanup passes
/// `allow_legacy = false`, because a catalog without the registry cannot prove that it has no other owner.
void dropAttachmentAndMarkDropped(
    const ZooKeeperGetter & get_zookeeper,
    const CatalogTablePaths & paths,
    const String & owner,
    const String & entry,
    bool allow_legacy,
    size_t max_retries,
    LoggerPtr log);

}
