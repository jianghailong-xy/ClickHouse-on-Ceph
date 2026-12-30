#pragma once

#include <Core/Field.h>
#include <Core/Types.h>
#include <Core/UUID.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>

#include <optional>
#include <string_view>

namespace DB
{
class ASTCreateQuery;
class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;
}

namespace DB::SharedCatalog
{

/// How long the deduplication hashes of a table live: `replicated_deduplication_window` and
/// `replicated_deduplication_window_seconds`. A hash that is outside of either of them is removed, as in `ReplicatedMergeTree`.
struct DeduplicationWindow
{
    UInt64 hashes = 0;
    UInt64 seconds = 0;
};

/// The definition of a `SharedCatalog*MergeTree` table in its catalog and the stub statement of a `Replicated` database
/// (work item `P1.19`; design section 5.12).
///
/// The catalog owns the definition of the table: the columns, the keys, the indices, the projections, the TTL, the
/// settings and the comment. A `Replicated` database stores a stub instead of the statement, in Keeper and on disk:
/// `ATTACH TABLE <name> UUID '<uuid>' ENGINE = SharedCatalog<Mode>MergeTree(<engine arguments>)`, which never changes.
/// The full statement of a stub is composed from the definition: from the node's local metadata cache, or from the
/// catalog when the node has none (a new replica). The engine declares `supports_schema_inference` for it, so a
/// database attaches the columnless stub.
namespace TableDefinition
{
    /// Whether `engine_name` is an engine of the `SharedCatalog*MergeTree` family.
    bool isSharedCatalogEngine(std::string_view engine_name);

    /// Whether `create` creates a table of the family (not a view with an inner table of the family).
    bool isSharedCatalogTable(const ASTCreateQuery & create);

    /// Whether `create` is the stub of a table of the family: its engine without a column list.
    bool isStub(const ASTCreateQuery & create);

    /// The definition of the table that `create` creates, as its catalog keeps it: the statement without the database,
    /// the name, the UUID and the flags of the query, `ATTACH TABLE _ (...) ENGINE = ...`. It is replayable: `compose`
    /// builds the same table from it on any node.
    String fromCreateQuery(const ASTCreateQuery & create);

    /// The stub of the table that `create` creates: the query with its engine and the engine's arguments only.
    ASTPtr makeStub(const ASTCreateQuery & create);

    /// Replaces the columns, the storage definition and the comment of `stub` with those of `definition`. Throws
    /// `CORRUPTED_DATA` if `definition` is not a definition of a table of the family with columns, and
    /// `METADATA_MISMATCH` if its engine, with the engine's arguments, is not the stub's.
    void expandStub(ASTCreateQuery & stub, const String & definition);

    /// The full statement of `stub`: a copy of it, expanded with `definition` (`expandStub`).
    ASTPtr compose(const ASTCreateQuery & stub, const String & definition);

    /// The value of a table setting that the statement of `definition` names; nullopt if it does not. The settings of a loaded table
    /// (`MergeTreeData::getSettings`) have a value for every setting: for one that the statement does not name it is the default of this
    /// server, which can be another one than that of the server on which the table was created.
    std::optional<Field> settingOf(const String & definition, std::string_view name);

    /// The disk of the table with `definition`, chosen as the table chooses it (its `disk` or `storage_policy`, or the default of
    /// the `merge_tree` section of the server). GC finds the snapshots of a table with it, on a node that may not have the
    /// table (`P1.17`). A custom disk of the definition that the node does not have yet is created.
    DiskPtr disk(const String & definition, const ContextPtr & context);

    /// The deduplication window of the table with `definition`, for GC (`P1.10`).
    DeduplicationWindow deduplicationWindow(const String & definition, const ContextPtr & context);
}

/// The table metadata text of the catalog: `T/metadata`, and the metadata of the `CREATE_TABLE` group (protocol section
/// 5.1 and appendix A). The text of `ReplicatedMergeTreeTableMetadata`, then `columns:` and the columns, then
/// `definition:` and the definition (`TableDefinition::fromCreateQuery`). Catalogs created before `P1.19` have no
/// definition; a stub of such a table cannot be composed (fail closed), its full statement still attaches.
struct CatalogTableMetadataText
{
    String table_metadata;
    String columns;
    /// Empty if the catalog has none.
    String definition;

    String serialize() const;
    /// The content of the node `T/metadata` with the text `text` of `serialize` (protocol appendix A).
    static String serializeRecord(const String & text);
    /// Throws `CORRUPTED_DATA` if the text has no columns.
    static CatalogTableMetadataText parse(const String & text);
    /// Parses the content of the node `T/metadata`.
    static CatalogTableMetadataText parseRecord(const String & data);
};

/// The node's local metadata cache (design section 5.12): a non-authoritative copy of the definition of every
/// `SharedCatalog*MergeTree` table the node has, keyed by the table UUID, in `shared_catalog/metadata_cache/<uuid>.sql`
/// on the database disk. A database composes the full statement of a stub from it at startup, without Keeper: it loads
/// the table with its structure and computes its loading and referential dependencies from it. The table writes it
/// when it learns its definition from the catalog or from the statement that created the catalog, and removes it when
/// it is dropped on the node. The catalog always wins: the table checks its definition against the catalog when it
/// loads its parts (`checkCatalogTableMetadata`).
namespace MetadataCache
{
    String path(const UUID & table_uuid);
    std::optional<String> read(const UUID & table_uuid);
    /// Replaces the file atomically; nothing if it has the content already.
    void write(const UUID & table_uuid, const String & definition);
    void remove(const UUID & table_uuid);
}

/// Reads the definition of the table `table_uuid` from its catalog (`T/metadata`, after `sync`). Throws `UNKNOWN_TABLE`
/// if the catalog does not exist and `CORRUPTED_DATA` if it has no definition.
String readDefinitionFromCatalog(const ContextPtr & context, const UUID & table_uuid);

/// The definition of the table `table_uuid` for its stub: from the local metadata cache, or from the catalog.
String resolveDefinition(const ContextPtr & context, const UUID & table_uuid);

}
