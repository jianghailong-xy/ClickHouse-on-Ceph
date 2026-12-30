#include <Storages/MergeTree/SharedCatalog/ShardingKey.h>

#include <Storages/MergeTree/SharedCatalog/TableDefinition.h>

#include <Common/Exception.h>
#include <Common/quoteString.h>
#include <Core/Defines.h>
#include <Core/SettingsFields.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Interpreters/MaterializedColumnDependencies.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/parseQuery.h>
#include <Storages/AlterCommands.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MutationCommands.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <fmt/ranges.h>

#include <algorithm>

namespace DB::ErrorCodes
{
    extern const int ALTER_OF_COLUMN_IS_FORBIDDEN;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_UPDATE_COLUMN;
    extern const int DATA_TYPE_CANNOT_BE_USED_IN_KEY;
    extern const int ILLEGAL_COLUMN;
    extern const int INCOMPATIBLE_COLUMNS;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
}

namespace DB::SharedCatalog
{

namespace
{

/// The types with which every row has a hash, and equal values have equal hashes. `Nullable` is not one of them: the hash of `NULL`
/// is `NULL`, which is in no bucket. `0.0` and `-0.0` are equal and have different hashes. A merge changes the values of
/// `SimpleAggregateFunction`, whose type is that of its argument with another name.
bool isShardingKeyType(const DataTypePtr & type)
{
    if (typeid_cast<const DataTypeCustomSimpleAggregateFunction *>(type->getCustomName()))
        return false;

    switch (type->getTypeId())
    {
        case TypeIndex::LowCardinality:
            return isShardingKeyType(assert_cast<const DataTypeLowCardinality &>(*type).getDictionaryType());
        case TypeIndex::UInt8:
        case TypeIndex::UInt16:
        case TypeIndex::UInt32:
        case TypeIndex::UInt64:
        case TypeIndex::UInt128:
        case TypeIndex::UInt256:
        case TypeIndex::UInt512:
        case TypeIndex::Int8:
        case TypeIndex::Int16:
        case TypeIndex::Int32:
        case TypeIndex::Int64:
        case TypeIndex::Int128:
        case TypeIndex::Int256:
        case TypeIndex::Int512:
        case TypeIndex::Decimal32:
        case TypeIndex::Decimal64:
        case TypeIndex::Decimal128:
        case TypeIndex::Decimal256:
        case TypeIndex::Decimal512:
        case TypeIndex::Date:
        case TypeIndex::Date32:
        case TypeIndex::DateTime:
        case TypeIndex::DateTime64:
        case TypeIndex::Time:
        case TypeIndex::Time64:
        case TypeIndex::String:
        case TypeIndex::FixedString:
        case TypeIndex::Enum8:
        case TypeIndex::Enum16:
        case TypeIndex::UUID:
        case TypeIndex::IPv4:
        case TypeIndex::IPv6:
            return true;
        default:
            return false;
    }
}

/// Whether the stored values and their hashes are the same after `MODIFY COLUMN`: the type stays, or an `Enum` gets new values.
bool keepsStoredValues(const DataTypePtr & from, const DataTypePtr & to)
{
    if (from->equals(*to))
        return true;
    if (from->getTypeId() != to->getTypeId())
        return false;
    const auto * to_enum = dynamic_cast<const IDataTypeEnum *>(to.get());
    return to_enum && to_enum->contains(*from);
}

/// Whether a statement on `column` concerns one of `names`. A statement can name a `Nested` column by its prefix, or a part of a column.
bool concerns(const NameSet & names, const String & column)
{
    return std::ranges::any_of(names, [&](const String & name)
    {
        return name == column || name.starts_with(column + ".") || column.starts_with(name + ".");
    });
}

}

ShardingKey::ShardingKey(const String & text)
{
    if (text.empty())
        return;

    ParserExpressionList parser(/*allow_alias_without_as_keyword_=*/ false);
    const ASTPtr list = parseQuery(
        parser, text.data(), text.data() + text.size(), "sharding key", /*max_query_size=*/ 0,
        DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

    ASTs elements = list->children;
    if (elements.size() == 1)
    {
        const auto * tuple = elements.front()->as<ASTFunction>();
        if (tuple && tuple->name == "tuple" && tuple->arguments)
            elements = ASTs(tuple->arguments->children);
    }
    if (elements.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The setting `sharding_key` names no column: '{}'", text);

    for (const auto & element : elements)
    {
        const auto * identifier = element->as<ASTIdentifier>();
        if (!identifier || identifier->isParam() || !identifier->tryGetAlias().empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The setting `sharding_key` is a list of columns, but {} in '{}' is not a column. To divide a table by an expression, "
                "add a `MATERIALIZED` column with the expression and name that column: inserts then compute the value once",
                element->formatForErrorMessage(), text);
        if (std::ranges::contains(column_names, identifier->name()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The setting `sharding_key` names column {} twice: '{}'", backQuote(identifier->name()), text);
        column_names.push_back(identifier->name());
    }
}

String ShardingKey::toString() const
{
    String result;
    for (const auto & name : column_names)
    {
        if (!result.empty())
            result += ", ";
        result += backQuoteIfNeed(name);
    }
    return result;
}

ASTPtr ShardingKey::hashAST() const
{
    auto arguments = make_intrusive<ASTExpressionList>();
    for (const auto & name : column_names)
        arguments->children.push_back(make_intrusive<ASTIdentifier>(name));
    auto function = make_intrusive<ASTFunction>();
    function->name = "sipHash64";
    function->arguments = arguments;
    function->children.push_back(function->arguments);
    return function;
}

bool ShardingKey::isDeterminedBy(const Names & key_columns) const
{
    return std::ranges::contains(key_columns, hashAST()->getColumnName())
        || std::ranges::all_of(column_names, [&](const String & name) { return std::ranges::contains(key_columns, name); });
}

void ShardingKey::check(
    const StorageInMemoryMetadata & metadata, const MergeTreeData::MergingParams & merging_params, const ContextPtr & context) const
{
    if (empty())
        return;

    const auto & columns = metadata.getColumns();
    for (const auto & name : column_names)
    {
        const auto * column = columns.tryGet(name);
        if (!column)
            throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
                "The setting `sharding_key` names {}, which is not a column of the table. To use a part of a column, a virtual column or an "
                "expression, add a `MATERIALIZED` column with it", backQuote(name));
        if (column->default_desc.kind == ColumnDefaultKind::Alias || column->default_desc.kind == ColumnDefaultKind::Ephemeral)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "Column {} cannot be in the sharding key: it is an `{}` column, whose values are not stored",
                backQuote(name), DB::toString(column->default_desc.kind));
        if (!isShardingKeyType(column->type))
            throw Exception(ErrorCodes::DATA_TYPE_CANNOT_BE_USED_IN_KEY,
                "Column {} cannot be in the sharding key: its type is {}. The type must be an integer, `Decimal`, a date or time, `String`, "
                "`FixedString`, `UUID`, `IPv4`, `IPv6`, `Enum`, `Bool`, or `LowCardinality` of one of them: with these every row has a hash, "
                "and equal values have equal hashes", backQuote(name), column->type->getName());
    }

    const NameSet key_dependencies = dependencies(columns, context);
    for (const auto & [name, _] : metadata.getColumnTTLs())
        if (concerns(key_dependencies, name))
            throwChangesValues(ErrorCodes::BAD_ARGUMENTS, "set a `TTL` for", name);

    for (const auto & ttl : metadata.getGroupByTTLs())
    {
        if (!isDeterminedBy(ttl.group_by_keys))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`TTL ... GROUP BY {}` combines rows, and all rows that are combined must be in one bucket: its key must have every column of "
                "the sharding key ({}) or the expression `{}`",
                fmt::join(ttl.group_by_keys, ", "), toString(), hashAST()->getColumnName());
        for (const auto & assignment : ttl.set_parts)
            if (concerns(key_dependencies, assignment.column_name))
                throwChangesValues(ErrorCodes::BAD_ARGUMENTS, "let `TTL ... GROUP BY ... SET` assign", assignment.column_name);
    }

    if (merging_params.mode == MergeTreeData::MergingParams::Ordinary)
        return;
    if (merging_params.mode == MergeTreeData::MergingParams::Graphite)
    {
        const auto & path_column = merging_params.graphite_params.path_column_name;
        if (column_names != Names{path_column})
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The engine combines the rows of a path, and all rows that are combined must be in one bucket: the sharding key must be the "
                "column of the path, {}, not {}", backQuote(path_column), toString());
        return;
    }
    if (!isDeterminedBy(metadata.getSortingKeyColumns()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The `{}` engine combines rows that are equal in the sorting key, and all rows that are combined must be in one bucket: the "
            "sorting key must have every column of the sharding key ({}) or the expression `{}`",
            "SharedCatalog" + merging_params.getModeName() + "MergeTree", toString(), hashAST()->getColumnName());
}

NameSet ShardingKey::dependencies(const ColumnsDescription & columns, const ContextPtr & context) const
{
    /// The same graph by which the server computes `MATERIALIZED` columns again. A column with a `DEFAULT` expression is computed by the
    /// insert only.
    const MaterializedColumnDependencies materialized_columns(columns, context);
    NameSet result;
    Names to_visit = column_names;
    while (!to_visit.empty())
    {
        String column = std::move(to_visit.back());
        to_visit.pop_back();
        if (const auto * node = materialized_columns.findNode(column); node && !result.contains(column))
            to_visit.insert(to_visit.end(), node->dependencies.begin(), node->dependencies.end());
        result.insert(std::move(column));
    }
    return result;
}

void ShardingKey::checkAlter(const AlterCommands & commands, const StorageInMemoryMetadata & metadata, const ContextPtr & context) const
{
    if (empty())
        return;

    const auto & columns = metadata.getColumns();
    const NameSet key_dependencies = dependencies(columns, context);
    for (const auto & command : commands)
    {
        if (command.ignore)
            continue;

        if (command.type == AlterCommand::DROP_COLUMN)
        {
            if (concerns(key_dependencies, command.column_name))
                throwChangesValues(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN, command.clear ? "clear" : "drop", command.column_name);
        }
        else if (command.type == AlterCommand::RENAME_COLUMN)
        {
            if (concerns(key_dependencies, command.column_name))
                throwChangesValues(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN, "rename", command.column_name);
        }
        else if (command.type == AlterCommand::MODIFY_COLUMN)
        {
            if (!command.data_type || !std::ranges::contains(column_names, command.column_name))
                continue;
            if (!keepsStoredValues(columns.get(command.column_name).type, command.data_type))
                throwChangesValues(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN, "change the type of", command.column_name);
        }
    }
}

void ShardingKey::checkDependenciesAreKept(
    const StorageInMemoryMetadata & old_metadata, const StorageInMemoryMetadata & new_metadata, const ContextPtr & context) const
{
    if (empty() || dependencies(old_metadata.getColumns(), context) == dependencies(new_metadata.getColumns(), context))
        return;
    throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
        "The `ALTER` changes from which columns the sharding key ({}) is computed, and an update of one of these columns can be pending. "
        "A `MATERIALIZED` or `ALIAS` expression of the key can only be replaced by one that reads the same columns", toString());
}

void ShardingKey::checkMutation(const MutationCommands & commands, const StorageInMemoryMetadata & metadata, const ContextPtr & context) const
{
    if (empty())
        return;

    const NameSet key_dependencies = dependencies(metadata.getColumns(), context);
    for (const auto & column : commands.getAllUpdatedColumns())
        if (concerns(key_dependencies, column))
            throwChangesValues(ErrorCodes::CANNOT_UPDATE_COLUMN, "update", column);

    for (const auto & command : commands)
    {
        if (command.type == MutationCommand::MATERIALIZE_COLUMN && concerns(key_dependencies, command.column_name))
            throwChangesValues(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN, "materialize", command.column_name);
        if (command.type == MutationCommand::DROP_COLUMN && concerns(key_dependencies, command.column_name))
            throwChangesValues(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN, "clear", command.column_name);
    }
}

void ShardingKey::checkPart(const IMergeTreeDataPart & part) const
{
    for (const auto & name : column_names)
    {
        const auto column = part.tryGetColumn(name);
        if (column && part.hasColumnFiles(*column))
            continue;
        throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS,
            "Part {} does not store column {}, which is in the sharding key ({}) of the table: every read would compute its value again, and "
            "the value could change. Execute `ALTER TABLE ... MATERIALIZE COLUMN {}` in the table that the part comes from, for a backup before it "
            "is made, and repeat the statement, or copy the rows with `INSERT INTO ... SELECT`",
            part.name, backQuote(name), toString(), backQuoteIfNeed(name));
    }
}

void ShardingKey::throwChangesValues(int code, std::string_view action, const String & column) const
{
    throw Exception(code,
        "Cannot {} column {}: the sharding key ({}) of the table depends on it. The hash of the key decides which node reads a row, so a row "
        "whose key changes could be returned twice or not at all", action, backQuote(column), toString());
}

ShardingKey shardingKeyOfDefinition(const String & definition)
{
    const auto setting = TableDefinition::settingOf(definition, "sharding_key");
    return setting ? ShardingKey(SettingFieldString(*setting).value) : ShardingKey();
}

}
