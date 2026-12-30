#include <Storages/MergeTree/SharedCatalog/TableDefinition.h>

#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/logger_useful.h>
#include <Core/Defines.h>
#include <Databases/DatabasesCommon.h>
#include <Disks/IDisk.h>
#include <Disks/IVolume.h>
#include <Disks/StoragePolicy.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Interpreters/CreateQueryUUIDs.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/StorageID.h>
#include <Parsers/parseQuery.h>
#include <Storages/MergeTree/MergeTreeSettings.h>

#include <mutex>

namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int METADATA_MISMATCH;
    extern const int UNKNOWN_FORMAT_VERSION;
    extern const int UNKNOWN_TABLE;
}

namespace DB::MergeTreeSetting
{
    extern const MergeTreeSettingsString disk;
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window;
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window_seconds;
    extern const MergeTreeSettingsString storage_policy;
}

namespace DB::SharedCatalog
{

namespace
{

constexpr std::string_view COLUMNS_MARKER = "columns:\n";
constexpr std::string_view DEFINITION_MARKER = "definition:\n";
constexpr std::string_view METADATA_CACHE_DIRECTORY = "shared_catalog/metadata_cache/";

/// Serializes the writers of the cache in this process; a file is replaced atomically, so readers need no lock.
std::mutex metadata_cache_mutex;

DiskPtr metadataCacheDisk()
{
    return Context::getGlobalContextInstance()->getDatabaseDisk();
}

/// The engine with its arguments, as text: the stub and the definition of a table must agree on it.
String engineText(const ASTFunction & engine)
{
    String res = engine.name + "(";
    if (engine.arguments)
    {
        for (size_t i = 0; i < engine.arguments->children.size(); ++i)
        {
            if (i > 0)
                res += ", ";
            res += engine.arguments->children[i]->formatWithSecretsOneLine();
        }
    }
    return res + ")";
}

}

bool TableDefinition::isSharedCatalogEngine(std::string_view engine_name)
{
    return engine_name.starts_with("SharedCatalog") && engine_name.ends_with("MergeTree");
}

bool TableDefinition::isSharedCatalogTable(const ASTCreateQuery & create)
{
    return !create.isView() && !create.is_dictionary && create.storage && create.storage->engine
        && isSharedCatalogEngine(create.storage->engine->name);
}

bool TableDefinition::isStub(const ASTCreateQuery & create)
{
    return isSharedCatalogTable(create)
        && (!create.columns_list || !create.columns_list->columns || create.columns_list->columns->children.empty());
}

String TableDefinition::fromCreateQuery(const ASTCreateQuery & create)
{
    const auto definition_ast = create.clone();
    auto & definition = definition_ast->as<ASTCreateQuery &>();
    cleanupObjectDefinitionFromTemporaryFlags(definition);
    definition.attach = true;
    definition.attach_short_syntax = false;
    definition.setIsTemporary(false);
    definition.reset(definition.database);
    definition.setTable(TABLE_WITH_UUID_NAME_PLACEHOLDER);
    /// The UUID names the catalog: the definition is the same on every node, under any name.
    resetUUIDs(definition);

    /// With secrets: the definition is replayed on other nodes (an inline `disk` can carry credentials), as the
    /// statement of a `Replicated` database in Keeper is.
    WriteBufferFromOwnString out;
    IAST::FormatSettings settings(/*one_line=*/ false);
    definition.format(out, settings);
    writeChar('\n', out);
    return out.str();
}

ASTPtr TableDefinition::makeStub(const ASTCreateQuery & create)
{
    const auto stub_ast = create.clone();
    auto & stub = stub_ast->as<ASTCreateQuery &>();
    stub.reset(stub.columns_list);
    stub.reset(stub.comment);
    auto storage = make_intrusive<ASTStorage>();
    storage->set(storage->engine, create.storage->engine->clone());
    stub.set(stub.storage, storage);
    return stub_ast;
}

void TableDefinition::expandStub(ASTCreateQuery & stub, const String & definition_text)
{
    ParserCreateQuery parser;
    const ASTPtr definition_ast = parseQuery(
        parser, definition_text, /*max_query_size=*/ 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    const auto * definition = definition_ast->as<ASTCreateQuery>();
    if (!definition || !definition->storage || !definition->storage->engine || !definition->columns_list
        || !definition->columns_list->columns || definition->columns_list->columns->children.empty()
        || !isSharedCatalogEngine(definition->storage->engine->name))
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The definition of table {} in its catalog is not a definition of a `SharedCatalog*MergeTree` table with columns: {}",
            stub.uuid, definition_text);

    const String stub_engine = engineText(*stub.storage->engine);
    const String definition_engine = engineText(*definition->storage->engine);
    if (stub_engine != definition_engine)
        throw Exception(ErrorCodes::METADATA_MISMATCH,
            "The engine of table {} is {} in its statement and {} in the definition of its catalog", stub.uuid, stub_engine, definition_engine);

    stub.set(stub.columns_list, definition->columns_list->clone());
    stub.set(stub.storage, definition->storage->clone());
    if (definition->comment)
        stub.set(stub.comment, definition->comment->clone());
    else
        stub.reset(stub.comment);
}

ASTPtr TableDefinition::compose(const ASTCreateQuery & stub, const String & definition_text)
{
    auto full_ast = stub.clone();
    expandStub(full_ast->as<ASTCreateQuery &>(), definition_text);
    return full_ast;
}

namespace
{

ASTPtr parseTableDefinition(const String & definition_text)
{
    ParserCreateQuery parser;
    ASTPtr definition_ast = parseQuery(
        parser, definition_text, /*max_query_size=*/ 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    const auto * definition = definition_ast->as<ASTCreateQuery>();
    if (!definition || !TableDefinition::isSharedCatalogTable(*definition))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The definition of a table in its catalog is not of a `SharedCatalog*MergeTree` table");
    return definition_ast;
}

MergeTreeSettings loadSettings(const String & definition_text, const ContextPtr & context)
{
    const ASTPtr definition_ast = parseTableDefinition(definition_text);
    MergeTreeSettings settings = context->getMergeTreeSettings();
    settings.loadFromQuery(*definition_ast->as<ASTCreateQuery &>().storage, context, /*is_loading_from_existing_metadata=*/ true);
    return settings;
}

}

std::optional<Field> TableDefinition::settingOf(const String & definition_text, std::string_view name)
{
    const ASTPtr definition_ast = parseTableDefinition(definition_text);
    const auto * settings = definition_ast->as<ASTCreateQuery &>().storage->settings;
    if (!settings)
        return std::nullopt;
    if (const Field * value = settings->changes.tryGet(name))
        return *value;
    return std::nullopt;
}

DiskPtr TableDefinition::disk(const String & definition_text, const ContextPtr & context)
{
    const auto settings = loadSettings(definition_text, context);
    const auto policy = settings[MergeTreeSetting::disk].changed
        ? context->getStoragePolicyFromDisk(settings[MergeTreeSetting::disk])
        : context->getStoragePolicy(settings[MergeTreeSetting::storage_policy]);
    return policy->getVolume(0)->getDisk();
}

DeduplicationWindow TableDefinition::deduplicationWindow(const String & definition_text, const ContextPtr & context)
{
    const auto settings = loadSettings(definition_text, context);
    return {
        .hashes = settings[MergeTreeSetting::replicated_deduplication_window],
        .seconds = settings[MergeTreeSetting::replicated_deduplication_window_seconds]};
}

String CatalogTableMetadataText::serialize() const
{
    String res = table_metadata;
    res += COLUMNS_MARKER;
    res += columns;
    if (!definition.empty())
    {
        res += DEFINITION_MARKER;
        res += definition;
    }
    return res;
}

String CatalogTableMetadataText::serializeRecord(const String & text)
{
    WriteBufferFromOwnString out;
    writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), out);
    writeStringBinary(text, out);
    return out.str();
}

CatalogTableMetadataText CatalogTableMetadataText::parse(const String & text)
{
    const auto columns_pos = text.find(COLUMNS_MARKER);
    if (columns_pos == String::npos)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The table metadata of a catalog has no columns");

    CatalogTableMetadataText res;
    res.table_metadata = text.substr(0, columns_pos);
    const size_t columns_begin = columns_pos + COLUMNS_MARKER.size();
    /// The columns are one per line, escaped, and end with a line feed: a line `definition:` is never one of them.
    const auto definition_pos = text.find(String("\n") + String(DEFINITION_MARKER), columns_begin == 0 ? 0 : columns_begin - 1);
    if (definition_pos == String::npos || definition_pos + 1 < columns_begin)
    {
        res.columns = text.substr(columns_begin);
        return res;
    }
    res.columns = text.substr(columns_begin, definition_pos + 1 - columns_begin);
    res.definition = text.substr(definition_pos + 1 + DEFINITION_MARKER.size());
    return res;
}

CatalogTableMetadataText CatalogTableMetadataText::parseRecord(const String & data)
{
    ReadBufferFromString in(data);
    char format = 0;
    readChar(format, in);
    if (static_cast<UInt8>(format) != CATALOG_FORMAT_VERSION)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unknown format version {} of the table metadata of a catalog", static_cast<int>(format));
    String text;
    readStringBinary(text, in);
    return parse(text);
}

String MetadataCache::path(const UUID & table_uuid)
{
    return String(METADATA_CACHE_DIRECTORY) + toString(table_uuid) + ".sql";
}

std::optional<String> MetadataCache::read(const UUID & table_uuid)
{
    const auto disk = metadataCacheDisk();
    const String file = path(table_uuid);
    if (!disk->existsFile(file))
        return std::nullopt;
    return readMetadataFile(disk, file);
}

void MetadataCache::write(const UUID & table_uuid, const String & definition)
{
    std::lock_guard lock(metadata_cache_mutex);
    if (read(table_uuid) == definition)
        return;
    const auto disk = metadataCacheDisk();
    disk->createDirectories(String(METADATA_CACHE_DIRECTORY));
    const String file = path(table_uuid);
    /// As `DatabaseOnDisk` writes the metadata of a table: a reader never sees a partial file.
    if (disk->supportsAtomicFileCreation())
    {
        writeMetadataFile(disk, file, definition, /*fsync_metadata=*/ true);
        return;
    }
    const String tmp_file = file + ".tmp";
    writeMetadataFile(disk, tmp_file, definition, /*fsync_metadata=*/ true);
    disk->replaceFile(tmp_file, file);
}

void MetadataCache::remove(const UUID & table_uuid)
{
    std::lock_guard lock(metadata_cache_mutex);
    metadataCacheDisk()->removeFileIfExists(path(table_uuid));
}

String readDefinitionFromCatalog(const ContextPtr & context, const UUID & table_uuid)
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalog::readDefinitionFromCatalog");
    const CatalogTablePaths paths(CatalogPaths::tablePath(CatalogNode::rootFromConfig(context), table_uuid));
    const auto zookeeper = context->getZooKeeper();
    /// A node that has not seen the `M-TABLE-CREATE` of another node yet reads it after `sync`.
    zookeeper->sync(paths.root);
    String data;
    if (!zookeeper->tryGet(paths.metadata(), data))
        throw Exception(ErrorCodes::UNKNOWN_TABLE,
            "The table with UUID {} has no catalog under {}: a definition without columns attaches the table to the catalog of "
            "an existing table", table_uuid, paths.root);

    auto parsed = CatalogTableMetadataText::parseRecord(data);
    if (parsed.definition.empty())
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The catalog {} of the table has no definition: it was created before work item P1.19, attach the table with its "
            "full statement", paths.root);
    return std::move(parsed.definition);
}

String resolveDefinition(const ContextPtr & context, const UUID & table_uuid)
{
    if (auto cached = MetadataCache::read(table_uuid))
        return std::move(*cached);
    LOG_DEBUG(getLogger("SharedCatalog"), "The node has no definition of table {} in its metadata cache: reading it from the catalog", table_uuid);
    return readDefinitionFromCatalog(context, table_uuid);
}

}
