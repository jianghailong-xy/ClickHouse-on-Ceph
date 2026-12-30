#pragma once

#include <Core/Names.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/MergeTree/MergeTreeData.h>

namespace DB
{
class AlterCommands;
class ColumnsDescription;
class IMergeTreeDataPart;
class MutationCommands;
struct StorageInMemoryMetadata;
}

namespace DB::SharedCatalog
{

/// The sharding key of a table (work item `P4.2`; design sections 7.1 and 7.2): the columns that the table setting `sharding_key`
/// names. Their `sipHash64` decides in which bucket of the bucket map a row is. A table without the key is not divided.
///
/// The nodes that read the buckets of a table together can be at different positions of its catalog. A row is returned exactly
/// once if it has the same hash at all of these positions. So:
///  - No statement changes a stored value of the key. A `MATERIALIZED` column is computed again when a column that its expression
///    reads is updated, so this concerns the columns of the key and all columns that they are computed from (`dependencies`): the
///    statements that change or remove the values of one of them are refused.
///  - No `ALTER` changes the set of these columns: an update of a column that is in only one of the two sets can be pending, or
///    can be read with the older metadata.
///  - Every part stores the columns of the key. The value of a column that a part does not have is computed by every read.
///  - Rows that a merge or `FINAL` combines have the same hash (`check`).
class ShardingKey
{
public:
    /// The key of a table that is not divided.
    ShardingKey() = default;

    /// Parses the value of the setting: `a`, `a, b` or `(a, b)`; empty for no key. Throws if it is not a list of columns.
    explicit ShardingKey(const String & text);

    bool empty() const { return column_names.empty(); }
    const Names & columnNames() const { return column_names; }

    /// `a, b`. Empty for no key.
    String toString() const;

    /// `sipHash64(a, b)`, whose values the buckets divide.
    ASTPtr hashAST() const;

    /// Checks the key with the metadata of a table that is created, or with the metadata that an `ALTER` would leave.
    void check(const StorageInMemoryMetadata & metadata, const MergeTreeData::MergingParams & merging_params, const ContextPtr & context) const;

    /// The columns of the key and all columns that they are computed from.
    NameSet dependencies(const ColumnsDescription & columns, const ContextPtr & context) const;

    /// Refuses the commands of an `ALTER` that change or remove values of the key. `metadata` is the metadata before it.
    void checkAlter(const AlterCommands & commands, const StorageInMemoryMetadata & metadata, const ContextPtr & context) const;

    /// Refuses an `ALTER` after which the key is computed from other columns.
    void checkDependenciesAreKept(
        const StorageInMemoryMetadata & old_metadata, const StorageInMemoryMetadata & new_metadata, const ContextPtr & context) const;

    /// Refuses a mutation or a lightweight update that changes or removes values of the key.
    void checkMutation(const MutationCommands & commands, const StorageInMemoryMetadata & metadata, const ContextPtr & context) const;

    /// Refuses a part of another table or of a backup that does not store the columns of the key.
    void checkPart(const IMergeTreeDataPart & part) const;

    bool operator==(const ShardingKey &) const = default;

private:
    /// Whether rows that are equal in `key_columns` have the same hash.
    bool isDeterminedBy(const Names & key_columns) const;

    [[noreturn]] void throwChangesValues(int code, std::string_view action, const String & column) const;

    Names column_names;
};

/// The sharding key of the table with `definition` (`TableDefinition`): the setting `sharding_key` that the statement names.
ShardingKey shardingKeyOfDefinition(const String & definition);

}
