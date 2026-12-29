#include <Storages/System/StorageSystemScmtCatalogFormatCheck.h>

#include <base/defines.h>

#include <Columns/IColumn.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Storages/MergeTree/SharedCatalog/BucketMap.h>
#include <fmt/format.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>

namespace DB
{

namespace
{

using namespace SharedCatalog;

String uuidText(const UUID & uuid)
{
    String out;
    WriteBufferFromString buf(out);
    writeUUIDText(uuid, buf);
    buf.finalize();
    return out;
}

UUID sampleUUID(const String & seed)
{
    return UUIDHelpers::makeUUIDv4FromHash(seed);
}

String groupTypeName(CatalogLogGroupType type)
{
    switch (type)
    {
        case CatalogLogGroupType::CreateTable: return "CREATE_TABLE";
        case CatalogLogGroupType::AddParts: return "ADD_PARTS";
        case CatalogLogGroupType::ReplaceParts: return "REPLACE_PARTS";
        case CatalogLogGroupType::DropRange: return "DROP_RANGE";
        case CatalogLogGroupType::Mutation: return "MUTATION";
        case CatalogLogGroupType::KillMutation: return "KILL_MUTATION";
        case CatalogLogGroupType::AlterMetadata: return "ALTER_METADATA";
        case CatalogLogGroupType::Patch: return "PATCH";
        case CatalogLogGroupType::Detach: return "DETACH";
        case CatalogLogGroupType::DropDetached: return "DROP_DETACHED";
        case CatalogLogGroupType::Attach: return "ATTACH";
        case CatalogLogGroupType::Move: return "MOVE";
    }
    UNREACHABLE();
}

CatalogLogHeader sampleHeader(CatalogLogGroupType type)
{
    CatalogLogHeader header;
    header.type = type;
    header.part_count = 2;
    header.commit_id = sampleUUID("commit");
    header.issuer_node = "node-1";
    header.issuer_incarnation = 7;
    header.basis = 12345;
    header.wall_time_sec = 1765000000;
    switch (type)
    {
        case CatalogLogGroupType::CreateTable:
            header.part_count = 0;
            header.metadata = "CREATE TABLE t (x UInt64) ENGINE = SharedCatalogMergeTree ORDER BY x";
            break;
        case CatalogLogGroupType::AddParts:
            header.committing_blobset = sampleUUID("blobset");
            break;
        case CatalogLogGroupType::ReplaceParts:
            header.part_count = 1;
            header.replace_kind = CatalogReplaceKind::Mutate;
            header.assignment = "assignment-0000000042";
            header.committing_blobset = sampleUUID("blobset");
            header.source_parts = {sampleUUID("source-1"), sampleUUID("source-2")};
            header.affected_rows = {{.mutation_version = 24680, .command_index = 0, .rows = 1000}};
            break;
        case CatalogLogGroupType::DropRange:
            header.part_count = 0;
            header.fence_versions = {{"2026-12", 1}, {"2026-11", 3}};
            break;
        case CatalogLogGroupType::Mutation:
            header.part_count = 0;
            header.mutation_commands = "UPDATE x SET y = 1 WHERE z = 2";
            header.mutation_scope = {.kind = CatalogMutationScopeKind::PartitionsAtBasis, .partition_ids = {"2026-12"}};
            header.checked_metadata_version = 4;
            header.new_mutation_fence_version = 2;
            break;
        case CatalogLogGroupType::KillMutation:
            header.part_count = 0;
            header.killed_mutation_version = 24690;
            break;
        case CatalogLogGroupType::AlterMetadata:
            header.part_count = 0;
            header.alter_metadata = "metadata-with-new-column";
            header.new_metadata_version = 5;
            header.new_layout_version = 6;
            header.alter_mutation_fence_version = 3;
            header.conversion_commands = "ALTER TABLE t MODIFY COLUMN x UInt64";
            break;
        case CatalogLogGroupType::Patch:
            header.patch_position = 12340;
            header.committing_blobset = sampleUUID("blobset");
            header.fence_versions = {{"2026-12", 1}};
            break;
        case CatalogLogGroupType::Detach:
            header.part_count = 0;
            header.part_uuids = {sampleUUID("part-1"), sampleUUID("part-2")};
            header.fence_versions = {{"2026-12", 2}};
            break;
        case CatalogLogGroupType::DropDetached:
            header.part_count = 0;
            header.part_uuids = {sampleUUID("part-1")};
            break;
        case CatalogLogGroupType::Attach:
            header.attach_source = CatalogAttachSource::Detached;
            header.detached_sources = {sampleUUID("old-1"), sampleUUID("old-2")};
            break;
        case CatalogLogGroupType::Move:
            header.part_count = 0;
            header.part_uuids = {sampleUUID("part-1"), sampleUUID("part-2")};
            header.fence_versions = {{"2026-12", 2}};
            header.attach_table = sampleUUID("table");
            header.attach_operation = toString(sampleUUID("operation"));
            break;
    }
    return header;
}

CatalogPartRecord samplePartRecord()
{
    CatalogPartRecord record;
    record.part_uuid = sampleUUID("part");
    record.partition_id = "2026-12";
    record.bucket = 3;
    record.metadata_version = 2;
    record.layout_version = 1;
    record.rows = 123456;
    record.bytes = 9876543;
    record.has_ttl = true;
    record.ttl_min_sec = 1765000000;
    record.ttl_max_sec = 1769000000;
    record.projections = {"proj-1", "proj-2"};
    record.creation_time_sec = 1765000000;
    record.manifest_blobset = sampleUUID("manifest-blobset");
    record.manifest_checksum = 0xDEADBEEF;
    record.blobsets = {sampleUUID("blobset-1"), sampleUUID("blobset-2")};
    return record;
}

}

ColumnsDescription StorageSystemScmtCatalogFormatCheck::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"category", make_intrusive<DataTypeString>(), "What the row exercises: `header`, `part_node`, `part_record`, `sequence`, or `path`."},
        {"name", make_intrusive<DataTypeString>(), "The entry type, the sample, or the path kind."},
        {"bytes", make_intrusive<DataTypeUInt64>(), "The size of the encoded form in bytes."},
        {"round_trip_ok", make_intrusive<DataTypeUInt8>(), "Whether parsing the encoded form reproduced the original."},
        {"detail", make_intrusive<DataTypeString>(), "The parsed sequence number or the built path."},
    };
}

void StorageSystemScmtCatalogFormatCheck::fillData(MutableColumns & res_columns, ContextPtr, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    auto insert_row = [&](String category, String name, UInt64 bytes, bool round_trip_ok, String detail)
    {
        size_t i = 0;
        res_columns[i++]->insert(std::move(category));
        res_columns[i++]->insert(std::move(name));
        res_columns[i++]->insert(bytes);
        res_columns[i++]->insert(round_trip_ok);
        res_columns[i++]->insert(std::move(detail));
    };

    /// One sample header of every group type, serialized and parsed back.
    for (auto type : {CatalogLogGroupType::CreateTable, CatalogLogGroupType::AddParts, CatalogLogGroupType::ReplaceParts,
        CatalogLogGroupType::DropRange, CatalogLogGroupType::Mutation, CatalogLogGroupType::KillMutation,
        CatalogLogGroupType::AlterMetadata, CatalogLogGroupType::Patch, CatalogLogGroupType::Detach,
        CatalogLogGroupType::DropDetached, CatalogLogGroupType::Attach, CatalogLogGroupType::Move})
    {
        CatalogLogHeader header = sampleHeader(type);
        String serialized = header.serialize();
        bool round_trip_ok = CatalogLogHeader::parse(serialized) == header;
        insert_row("header", groupTypeName(type), serialized.size(), round_trip_ok, "");
    }

    /// The part node: the catalog record of a part (protocol section 5.2).
    {
        CatalogPartRecord record = samplePartRecord();
        String serialized = record.serialize();
        bool round_trip_ok = CatalogPartRecord::parse(serialized) == record;
        insert_row("part_node", "inserted", serialized.size(), round_trip_ok, "");
    }

    /// The record of `T/parts/<part_uuid>` (protocol section 4.2).
    {
        CatalogPartStateRecord record;
        record.blobsets = {sampleUUID("blobset-1"), sampleUUID("blobset-2")};
        String serialized = record.serialize();
        bool round_trip_ok = CatalogPartStateRecord::parse(serialized) == record;
        insert_row("part_record", "active", serialized.size(), round_trip_ok, "");
    }

    /// Bucket maps (`P4.3`, protocol Appendix A): a table's own initial map, a map of four shards with replicas after a
    /// rebalance, and the reference of a table that uses a shared map.
    {
        TableBucketMapRecord initial;
        initial.own = makeInitialBucketMap(16);
        String serialized = initial.serialize();
        bool round_trip_ok = TableBucketMapRecord::parse(serialized) == initial && BucketMap::parse(serialized) == *initial.own;
        insert_row("bucket_map", "initial_16", serialized.size(), round_trip_ok, "epoch 1, shard all");

        VectorWithMemoryTracking<BucketMapShard> shards;
        for (size_t i = 0; i < 4; ++i)
            shards.push_back(BucketMapShard{.name = fmt::format("s{}", i), .replicas = {fmt::format("n{}a", i), fmt::format("n{}b", i)}});
        BucketMap rebalanced = makeInitialBucketMap(16, std::move(shards));
        rebalanced.epoch = 7;
        serialized = rebalanced.serialize();
        round_trip_ok = BucketMap::parse(serialized) == rebalanced;
        insert_row("bucket_map", "four_shards_16", serialized.size(), round_trip_ok, "epoch 7, 4 shards of 2 replicas");

        TableBucketMapRecord reference;
        reference.shared_name = "orders_customers";
        reference.shared_bucket_count = 16;
        serialized = reference.serialize();
        round_trip_ok = TableBucketMapRecord::parse(serialized) == reference;
        insert_row("bucket_map", "shared_reference", serialized.size(), round_trip_ok, sharedBucketMapRelativePath(reference.shared_name));
    }

    /// Sequence number names: the padded and the long form, parsed back, never ordered as strings.
    for (UInt64 seq : {0UL, 42UL, 9999999999UL, 10000000000UL})
    {
        String name = CatalogPaths::formatLogEntryName(seq);
        bool round_trip_ok = CatalogPaths::tryParseLogEntrySequence(name) == seq;
        insert_row("sequence", name, name.size(), round_trip_ok, std::to_string(seq));
    }

    /// Representative paths of the frozen layout (protocol section 4.1).
    const String root = "/clickhouse/scmt";
    const UUID table_uuid = sampleUUID("table");
    const UUID blobset_uuid = sampleUUID("blobset");
    const UUID part_uuid = sampleUUID("part");
    const CatalogTablePaths table(CatalogPaths::tablePath(root, table_uuid));
    insert_row("path", "table", table.root.size(), true, table.root);
    insert_row("path", "log_entry", table.logEntry(42).size(), CatalogPaths::parseLogEntrySequence(CatalogPaths::formatLogEntryName(42)) == 42, table.logEntry(42));
    insert_row("path", "part", table.part(part_uuid).size(), true, table.part(part_uuid));
    insert_row("path", "fence", table.fence("2026-12").size(), true, table.fence("2026-12"));
    insert_row("path", "blobset_ref", CatalogPaths::blobsetRefPath(root, blobset_uuid, uuidText(part_uuid)).size(), true,
        CatalogPaths::blobsetRefPath(root, blobset_uuid, uuidText(part_uuid)));
}

}
