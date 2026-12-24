#pragma once

#include <Core/UUID.h>
#include <Common/VectorWithMemoryTracking.h>

/// The catalogs in which a query registers a database without a DDL log as an owner before the database has the table (work item
/// `P1.19`; design section 5.12, protocol section 11.4). A file per table on the database disk of the server,
/// in `shared_catalog/uncommitted_tables/`, named by the UUIDs of the database and the table. If the query fails, or the server
/// stops, nothing else on the server names the catalog. The file stays then, and `DROP DATABASE` finds the catalog by it.
///
/// A file can also stay for a table that the database has, if the server stops before it is removed. That does no harm: the
/// owner is gone once the table is dropped or moved to another database.
///
/// A `Replicated` database has such records in Keeper instead (`DatabaseReplicated::recordCatalogOfInitialQuery`).
namespace DB::SharedCatalog::UncommittedTables
{

/// Called before the query creates the catalog or registers the owner.
void add(const UUID & database_uuid, const UUID & table_uuid);

/// Called once the database has the table, or does not own its catalog any more. Nothing if there is no record.
void remove(const UUID & database_uuid, const UUID & table_uuid);

VectorWithMemoryTracking<UUID> list(const UUID & database_uuid);

}
