#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/StorageTableProxy.h>
#include <base/defines.h>

#include <functional>
#include <mutex>

namespace DB
{

/** The stand-in for a `SharedCatalog*MergeTree` table that the server loads from the stub of a `Replicated` database when
  * the node has no definition of the table in its metadata cache (follow-up of work item `P1.19`; design section 5.12,
  * "Startup without Keeper"). Only the catalog has the definition then, and reading it needs Keeper, which the startup of
  * the server must not depend on.
  *
  * The stand-in is attached to the database without Keeper. It knows the name, the UUID and the engine of the table, and
  * never invents the rest: `system.tables` lists the table, `system.columns` has no columns of it, and every query that
  * needs the structure or the data fails with the retryable `SCMT_TABLE_NOT_SERVED`. A background task reads the
  * definition from the catalog, retrying with the backoff of the activation of the table, and creates the table from it as
  * the startup does from a cached definition. A query that comes before the first attempt makes it itself; once an attempt
  * failed, queries fail at once instead of waiting for Keeper. The database then replaces the stand-in with the table, as
  * it does for the tables of `lazy_load_tables`.
  *
  * The table can be dropped while its definition is not known, also if its catalog no longer exists and the definition
  * never will be: the drop needs only the UUID.
  */
class StorageSharedCatalogTableStub final : public StorageTableProxy, WithContext
{
public:
    /// Creates the table `table_id` with `definition`, not started. Called without locks of the database.
    using CreateTable = std::function<StoragePtr(const StorageID & table_id, const String & definition)>;

    StorageSharedCatalogTableStub(const StorageID & table_id_, String engine_name_, CreateTable create_table_, ContextPtr context_);

    /// The engine is in the stub.
    String getName() const override { return getEngineName(); }

    /// The loaded table. Throws `SCMT_TABLE_NOT_SERVED` if the definition cannot be read from the catalog now.
    StoragePtr getNested() const override;

    /// Starts to load the table in the background.
    void startup() override;
    void shutdown(bool is_drop) override;

    /// Queries take the metadata of the table after this call: it is loaded here, or the query fails. The observers of
    /// all tables do not call it, and see a table without columns.
    void updateExternalDynamicMetadataIfExists(ContextPtr query_context) override;

    /// What observers and DDL ask about, answered without the definition: the same for every table of the family.
    bool supportsReplication() const override { return false; }
    bool supportsTransactions() const override { return false; }
    bool hasUnreplicatedTableDataOnDisk() const override { return false; }
    Strings getDataPaths() const override;
    ColumnSizeByName getColumnSizes() const override;

    /// As for a table that is not activated: the size of the table is not known on this node.
    void checkTableCanBeDropped(ContextPtr query_context) const override;
    void checkTableSizeBelowDropLimit(ContextPtr query_context) const override;
    /// Removes the cached definition of the node, the only thing it keeps of the table.
    void drop() override;

    /// `M-TABLE-DROP` and `M-TABLE-UNDROP`, see `StorageSharedCatalogMergeTree`.
    void markDroppedInCatalog(const String & entry) const;
    void undropInCatalog() const;

private:
    void runLoadTask();
    /// Reads the definition from the catalog and creates the table. Returns false, with `load_error` set, on failure.
    bool tryLoadUnlocked() const TSA_REQUIRES(load_mutex);

    const CreateTable create_table;
    const LoggerPtr log;

    /// Serializes the attempts, with the Keeper requests in them. Unlike `nested_mutex` of the base, it is never taken by
    /// the operations that the database runs under its own mutex (`renameInMemory`), because creating a table resolves
    /// other tables, for example the dictionary of a `dictGet`.
    mutable std::mutex load_mutex;
    /// The error of the last attempt, empty before the first one.
    mutable String load_error TSA_GUARDED_BY(load_mutex);
    bool shutdown_called TSA_GUARDED_BY(load_mutex) = false;
    /// Used by the load task alone.
    UInt64 load_retry_ms = 0;
    /// Declared last: the task uses the other members until it is stopped.
    BackgroundSchedulePoolTaskHolder load_task;
};

/// Whether `table` (which may be null) is a table of the `SharedCatalog*MergeTree` family. Never loads a table: the stand-in
/// above and the stand-in of `lazy_load_tables` know the engine, which is in the `CREATE` query. So it can be asked under the
/// mutex of a database, which loading a table can lock again, and about every table of a database. A table that it returns
/// true for may therefore be not loaded yet.
bool isSharedCatalogTable(const StoragePtr & table);

/// Throws if an `ALTER`, `DELETE` or `UPDATE` of `table` (which may be null) is distributed with `ON CLUSTER`, on the initiator
/// (`cluster` is not empty) and on a host that executes the query of another initiator, which may not have the table (work
/// item `P2.7`, design section 9.2): the one group in the shared catalog is in effect on every node, and every host would
/// commit one more.
void rejectOnClusterForSharedCatalogTable(const StoragePtr & table, const String & cluster, const ContextPtr & context);

}
