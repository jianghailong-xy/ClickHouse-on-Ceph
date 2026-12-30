#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>

#include <Common/Exception.h>
#include <Core/UUID.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#include <gtest/gtest.h>

using namespace DB;
using namespace DB::SharedCatalog;

namespace
{

UUID makeUUID(const String & seed)
{
    return UUIDHelpers::makeUUIDv4FromHash(seed);
}

String uuidText(const UUID & uuid)
{
    String out;
    WriteBufferFromString buf(out);
    writeUUIDText(uuid, buf);
    buf.finalize();
    return out;
}

/// Flips the format version byte of a serialized entry to one this build does not support.
String withUnsupportedVersion(String data)
{
    data[0] = static_cast<char>(CATALOG_FORMAT_VERSION + 1);
    return data;
}

}

/// Keeper pads sequence numbers to 10 digits (`src/Coordination/KeeperStorageImpl.cpp`); beyond 10^10 the name is
/// longer. The sequence number is always parsed, never compared as a string (design section 5.4, protocol 3.1).
TEST(CatalogSequenceNumber, FormatAndParse)
{
    EXPECT_EQ(CatalogPaths::formatLogEntryName(0), "entry-0000000000");
    EXPECT_EQ(CatalogPaths::formatLogEntryName(42), "entry-0000000042");
    EXPECT_EQ(CatalogPaths::formatLogEntryName(9999999999), "entry-9999999999");
    /// Beyond 10^10 the padded names are longer than 10 digits, matching Keeper's minimum-width formatting.
    EXPECT_EQ(CatalogPaths::formatLogEntryName(10000000000), "entry-10000000000");
    EXPECT_EQ(CatalogPaths::formatLogEntryName(UINT64_MAX), "entry-18446744073709551615");

    EXPECT_EQ(CatalogPaths::parseLogEntrySequence("entry-0000000000"), 0);
    EXPECT_EQ(CatalogPaths::parseLogEntrySequence("entry-0000000042"), 42);
    EXPECT_EQ(CatalogPaths::parseLogEntrySequence("entry-9999999999"), 9999999999);
    EXPECT_EQ(CatalogPaths::parseLogEntrySequence("entry-10000000000"), 10000000000);
    EXPECT_EQ(CatalogPaths::parseLogEntrySequence("entry-18446744073709551615"), UINT64_MAX);

    /// Round trip over the whole naming range that matters.
    for (UInt64 seq : {0UL, 1UL, 999999999UL, 9999999999UL, 10000000000UL, 123456789012345678UL})
        EXPECT_EQ(CatalogPaths::parseLogEntrySequence(CatalogPaths::formatLogEntryName(seq)), seq);
}

/// The property that justifies parsing: lexicographic order of names stops matching numeric order past 10^10,
/// because the longer name sorts before the shorter one.
TEST(CatalogSequenceNumber, NeverStringOrder)
{
    const String a = CatalogPaths::formatLogEntryName(9999999999);
    const String b = CatalogPaths::formatLogEntryName(10000000000);
    EXPECT_GT(a, b); /// string order says `a` is after `b`
    EXPECT_LT(CatalogPaths::parseLogEntrySequence(a), CatalogPaths::parseLogEntrySequence(b)); /// numeric order is the opposite
}

TEST(CatalogSequenceNumber, MalformedNames)
{
    EXPECT_FALSE(CatalogPaths::tryParseLogEntrySequence("entry-").has_value());
    EXPECT_FALSE(CatalogPaths::tryParseLogEntrySequence("entry-x1").has_value());
    EXPECT_FALSE(CatalogPaths::tryParseLogEntrySequence("entry-42x").has_value());
    EXPECT_FALSE(CatalogPaths::tryParseLogEntrySequence("part-0000000042").has_value());
    EXPECT_FALSE(CatalogPaths::tryParseLogEntrySequence("entry--1").has_value());
    EXPECT_FALSE(CatalogPaths::tryParseLogEntrySequence("entry-18446744073709551616").has_value()); /// overflows UInt64
    EXPECT_THROW(CatalogPaths::parseLogEntrySequence("part-0000000042"), Exception);
    EXPECT_TRUE(CatalogPaths::isLogEntryName("entry-0000000042"));
    EXPECT_FALSE(CatalogPaths::isLogEntryName("assignment-0000000042"));
    /// The generic helper serves the other sequential prefixes (merge assignments, leader candidates).
    EXPECT_EQ(CatalogPaths::parseSequentialName("assignment-", "assignment-0000000042"), 42);
}

/// The frozen layout (protocol section 4.1): the paths the library builds are exactly the paths of the tree.
TEST(CatalogPaths, FrozenLayout)
{
    const String root = "/clickhouse/scmt";
    const UUID table_uuid = makeUUID("table");
    const UUID blobset_uuid = makeUUID("blobset");
    const UUID part_uuid = makeUUID("part");
    const CatalogTablePaths t(CatalogPaths::tablePath(root, table_uuid));
    const String troot = root + "/tables/" + uuidText(table_uuid);

    EXPECT_EQ(t.root, troot);
    EXPECT_EQ(CatalogPaths::clusterIdPath(root), root + "/cluster_id");
    EXPECT_EQ(CatalogPaths::gcGenerationPath(root), root + "/gc_generation");
    EXPECT_EQ(CatalogPaths::gcClockPath(root), root + "/gc/clock");
    EXPECT_EQ(CatalogPaths::gcLatchPath(root), root + "/gc/latch");
    EXPECT_EQ(CatalogPaths::gcReleasedPath(root, "r1"), root + "/gc/released/r1");
    EXPECT_EQ(CatalogPaths::gcLeaderCandidatePrefix(root), root + "/leaders/gc/candidate-");
    EXPECT_EQ(CatalogPaths::nodePath(root, "n1"), root + "/nodes/n1");
    EXPECT_EQ(CatalogPaths::nodeAttemptsPath(root, "n1"), root + "/nodes/n1/attempts");
    EXPECT_EQ(CatalogPaths::nodeAttemptPath(root, "n1", blobset_uuid), root + "/nodes/n1/attempts/" + uuidText(blobset_uuid));
    EXPECT_EQ(CatalogPaths::blobsetPath(root, blobset_uuid), root + "/blobsets/" + uuidText(blobset_uuid));
    EXPECT_EQ(CatalogPaths::blobsetRefsPath(root, blobset_uuid), root + "/blobsets/" + uuidText(blobset_uuid) + "/refs");
    EXPECT_EQ(CatalogPaths::blobsetRefPath(root, blobset_uuid, uuidText(part_uuid)),
        root + "/blobsets/" + uuidText(blobset_uuid) + "/refs/" + uuidText(part_uuid));
    EXPECT_EQ(CatalogPaths::blobsetRefPath(root, blobset_uuid, "op-o1"),
        root + "/blobsets/" + uuidText(blobset_uuid) + "/refs/op-o1");
    EXPECT_EQ(CatalogPaths::backupPath(root, "b1"), root + "/backups/b1");
    EXPECT_EQ(CatalogPaths::backupBatchPath(root, "b1", 7), root + "/backups/b1/batches/7");

    EXPECT_EQ(t.metadata(), troot + "/metadata");
    EXPECT_EQ(t.layoutVersion(), troot + "/layout_version");
    EXPECT_EQ(t.mutationFence(), troot + "/mutation_fence");
    EXPECT_EQ(t.tableFence(), troot + "/table_fence");
    EXPECT_EQ(t.log(), troot + "/log");
    EXPECT_EQ(t.logEntryPrefix(), troot + "/log/entry-");
    EXPECT_EQ(t.logEntry(42), troot + "/log/entry-0000000042");
    EXPECT_EQ(CatalogPaths::parseLogEntrySequence(t.logEntry(42).substr(t.log().size() + 1)), 42);
    EXPECT_EQ(t.snapshot(), troot + "/snapshot");
    EXPECT_EQ(t.gcHorizon(), troot + "/gc_horizon");
    EXPECT_EQ(t.parts(), troot + "/parts");
    EXPECT_EQ(t.part(part_uuid), troot + "/parts/" + uuidText(part_uuid));
    EXPECT_EQ(t.fences(), troot + "/fences");
    EXPECT_EQ(t.fence("2026-12"), troot + "/fences/2026-12");
    EXPECT_EQ(t.patchFences(), troot + "/patch_fences");
    EXPECT_EQ(t.patchFence("2026-12"), troot + "/patch_fences/2026-12");
    EXPECT_EQ(t.dedupPartition("2026-12"), troot + "/dedup/2026-12");
    EXPECT_EQ(t.dedupEntry("2026-12", "hash1"), troot + "/dedup/2026-12/hash1");
    EXPECT_EQ(t.readers(), troot + "/readers");
    EXPECT_EQ(t.reader("r1"), troot + "/readers/r1");
    EXPECT_EQ(t.ops(), troot + "/ops");
    EXPECT_EQ(t.op("o1"), troot + "/ops/o1");
    EXPECT_EQ(t.opBatch("o1", 3), troot + "/ops/o1/batches/3");
    EXPECT_EQ(t.bucketMap(), troot + "/bucket_map");
    EXPECT_EQ(t.mergeQueue(), troot + "/merges/queue");
    EXPECT_EQ(t.assignmentPrefix(), troot + "/merges/queue/assignment-");
    EXPECT_EQ(t.schedulerCandidatePrefix(), troot + "/leaders/scheduler/candidate-");
    EXPECT_EQ(t.dropped(), troot + "/dropped");
}

namespace
{

CatalogLogHeader makeHeader(CatalogLogGroupType type)
{
    CatalogLogHeader header;
    header.type = type;
    header.part_count = 2;
    header.commit_id = makeUUID("commit");
    header.issuer_node = "node-1";
    header.issuer_incarnation = 7;
    header.basis = 12345;
    header.wall_time_sec = 1765000000;
    return header;
}

}

TEST(CatalogLogHeader, RoundTripEveryType)
{
    {
        auto header = makeHeader(CatalogLogGroupType::CreateTable);
        header.part_count = 0;
        header.metadata = "CREATE TABLE t (x UInt64) ENGINE = SharedCatalogMergeTree ORDER BY x";
        header.catalog_format = 1;
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);
        EXPECT_EQ(catalogLogEntryKind(header.serialize()), CatalogLogEntryKind::Header);
    }
    {
        auto header = makeHeader(CatalogLogGroupType::AddParts);
        header.committing_blobset = makeUUID("blobset");
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);
    }
    {
        auto header = makeHeader(CatalogLogGroupType::ReplaceParts);
        header.part_count = 1;
        header.replace_kind = CatalogReplaceKind::Mutate;
        header.assignment = "assignment-0000000042";
        header.committing_blobset = makeUUID("blobset");
        header.source_parts = {makeUUID("source-1"), makeUUID("source-2")};
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);
        header.affected_rows = {{.mutation_version = 24680, .command_index = 3, .rows = 1000}, {.mutation_version = 24690, .command_index = 0, .rows = 1}};
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);
    }
    {
        auto header = makeHeader(CatalogLogGroupType::DropRange);
        header.part_count = 0;
        header.table_wide_drop = false;
        header.fence_versions = {{"2026-12", 1}, {"2026-11", 3}};
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);
    }
    {
        /// A table-wide drop, and a `REPLACE PARTITION` with its source.
        auto header = makeHeader(CatalogLogGroupType::DropRange);
        header.part_count = 0;
        header.table_wide_drop = true;
        header.new_table_fence_version = 9;
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);
        header.attach_table = makeUUID("source-table");
        header.attach_operation = "op-1";
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);
    }
    {
        auto header = makeHeader(CatalogLogGroupType::Mutation);
        header.part_count = 0;
        header.mutation_commands = "UPDATE x SET y = 1 WHERE z = 2";
        header.checked_metadata_version = 4;
        header.new_mutation_fence_version = 2;
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);
        for (const auto kind : {CatalogMutationScopeKind::Partitions, CatalogMutationScopeKind::PartitionsAtBasis})
        {
            header.mutation_scope = {.kind = kind, .partition_ids = {"2026-11", "2026-12"}};
            EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);
            header.mutation_scope.partition_ids.clear();
            EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);
        }
    }
    {
        auto header = makeHeader(CatalogLogGroupType::KillMutation);
        header.part_count = 0;
        header.killed_mutation_version = 24690;
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);
    }
    {
        auto header = makeHeader(CatalogLogGroupType::AlterMetadata);
        header.part_count = 0;
        header.alter_metadata = "metadata-with-new-column";
        header.new_metadata_version = 5;
        header.new_layout_version = 6;
        header.alter_mutation_fence_version = 3;
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);
        header.conversion_commands = "ALTER TABLE t MODIFY COLUMN x UInt64";
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);
    }
    {
        auto header = makeHeader(CatalogLogGroupType::Patch);
        header.patch_position = 12340;
        header.committing_blobset = makeUUID("blobset");
        header.fence_versions = {{"2026-12", 1}};
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);
    }
    {
        auto header = makeHeader(CatalogLogGroupType::Detach);
        header.part_count = 0;
        header.part_uuids = {makeUUID("part-1"), makeUUID("part-2")};
        header.fence_versions = {{"2026-12", 2}};
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);
    }
    {
        auto header = makeHeader(CatalogLogGroupType::Move);
        header.part_count = 0;
        header.part_uuids = {makeUUID("part-1"), makeUUID("part-2")};
        header.fence_versions = {{"2026-12", 2}};
        header.attach_table = makeUUID("target-table");
        header.attach_operation = "op-1";
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);
    }
    {
        auto header = makeHeader(CatalogLogGroupType::DropDetached);
        header.part_count = 0;
        header.part_uuids = {makeUUID("part-1")};
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);
    }
    {
        auto header = makeHeader(CatalogLogGroupType::Attach);
        header.attach_source = CatalogAttachSource::Detached;
        header.detached_sources = {makeUUID("old-1"), makeUUID("old-2")};
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);

        header.attach_source = CatalogAttachSource::Operation;
        header.detached_sources.clear();
        header.attach_table = makeUUID("source-table");
        header.attach_operation = "op-1";
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);

        header.attach_source = CatalogAttachSource::Copy;
        header.attach_operation.clear();
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);

        header.attach_source = CatalogAttachSource::Backup;
        header.attach_table = UUIDHelpers::Nil;
        header.attach_backup = "backup-1";
        EXPECT_EQ(CatalogLogHeader::parse(header.serialize()), header);
    }
}

TEST(CatalogPartRecord, RoundTrip)
{
    /// An inserted part: no explicit range, everything else populated.
    CatalogPartRecord record;
    record.part_uuid = makeUUID("part");
    record.partition_id = "2026-12";
    record.kind = CatalogPartKind::Regular;
    record.metadata_version = 2;
    record.layout_version = 1;
    record.rows = 123456;
    record.bytes = 9876543;
    record.has_ttl = true;
    record.ttl_min_sec = 1765000000;
    record.ttl_max_sec = 1769000000;
    record.projections = {"proj-1", "proj-2"};
    record.storage_type = CatalogPartStorageType::PlainObject;
    record.creation_time_sec = 1765000000;
    record.manifest_blobset = makeUUID("manifest-blobset");
    record.manifest_checksum = 0xDEADBEEF;
    record.blobsets = {makeUUID("blobset-1"), makeUUID("blobset-2")};

    EXPECT_EQ(CatalogPartRecord::parse(record.serialize()), record);
    EXPECT_EQ(catalogLogEntryKind(record.serialize()), CatalogLogEntryKind::PartNode);

    /// An insert with `optimize_on_insert = 1` sets `level = 1` without an explicit range.
    record.level = 1;
    EXPECT_EQ(CatalogPartRecord::parse(record.serialize()), record);
    record.level = 0;

    /// A merge result: explicit range, level and data version; no TTL (the format drops the values), no projections.
    record.has_explicit_range = true;
    record.min_block = 100;
    record.max_block = 200;
    record.level = 1;
    record.data_version = 300;
    record.has_ttl = false;
    record.ttl_min_sec = 0;
    record.ttl_max_sec = 0;
    record.projections.clear();
    EXPECT_EQ(CatalogPartRecord::parse(record.serialize()), record);

    /// A patch part of a `PATCH` group computed at position `P`: `[2P + 1, 2P + 1]`, level 0 (protocol 3.1).
    record.kind = CatalogPartKind::Patch;
    record.min_block = 24681;
    record.max_block = 24681;
    record.level = 0;
    record.data_version = 24681;
    EXPECT_EQ(CatalogPartRecord::parse(record.serialize()), record);
}

/// The number after the partition ID was the bucket of the part, before a bucket became a range of a hash (`P4.2`). A record
/// with another value than 0 was written by a server that knows more than this one: it is refused.
TEST(CatalogPartRecord, ReservedNumberIsZero)
{
    CatalogPartRecord record;
    record.part_uuid = makeUUID("part");
    record.partition_id = "2026-12";
    record.manifest_blobset = makeUUID("manifest-blobset");
    record.blobsets = {makeUUID("blobset-1")};

    String data = record.serialize();
    const size_t position = data.find(record.partition_id) + record.partition_id.size();
    ASSERT_EQ(data.at(position), 0);
    EXPECT_EQ(CatalogPartRecord::parse(data), record);
    data[position] = 1;
    EXPECT_THROW(CatalogPartRecord::parse(data), Exception);
}

TEST(CatalogPartRecord, NonExplicitRangeNonZeroLevelRoundTrip)
{
    CatalogPartRecord record;
    record.part_uuid = makeUUID("part-level");
    record.partition_id = "2026-12";
    record.kind = CatalogPartKind::Regular;
    record.has_explicit_range = false;
    record.level = 3;
    record.metadata_version = 7;
    record.layout_version = 2;
    record.rows = 42;
    record.bytes = 1024;
    record.storage_type = CatalogPartStorageType::PlainObject;
    record.creation_time_sec = 1765000000;
    record.manifest_blobset = makeUUID("manifest-level");
    record.manifest_checksum = 0xCAFE;
    record.blobsets = {makeUUID("bs-level")};

    const String serialized_level_3 = record.serialize();
    const CatalogPartRecord parsed = CatalogPartRecord::parse(serialized_level_3);
    EXPECT_EQ(parsed, record);
    EXPECT_FALSE(parsed.has_explicit_range);
    EXPECT_EQ(parsed.level, 3U);
    EXPECT_EQ(parsed.metadata_version, 7ULL);
    EXPECT_EQ(parsed.layout_version, 2ULL);

    record.level = 0;
    EXPECT_NE(record.serialize(), serialized_level_3);

    /// Combined format (`P1.23` `level` + `P5.2` TTL flags, `ttl_infos`, and `default_codec`) with `has_explicit_range = false`.
    record.level = 3;
    record.has_ttl = true;
    record.ttl_min_sec = 1765000000;
    record.ttl_max_sec = 1769000000;
    record.ttl_infos = "ttl format version: 1\n{\"table\":{\"min\":1765000000,\"max\":1769000000}}\n";
    record.default_codec = "CODEC(ZSTD(1))";
    const String serialized_combined = record.serialize();
    const CatalogPartRecord parsed_combined = CatalogPartRecord::parse(serialized_combined);
    EXPECT_EQ(parsed_combined, record);
    EXPECT_FALSE(parsed_combined.has_explicit_range);
    EXPECT_EQ(parsed_combined.level, 3U);
    EXPECT_TRUE(parsed_combined.has_ttl);
    EXPECT_EQ(parsed_combined.ttl_min_sec, 1765000000U);
    EXPECT_EQ(parsed_combined.ttl_max_sec, 1769000000U);
    EXPECT_EQ(parsed_combined.ttl_infos, record.ttl_infos);
    EXPECT_EQ(parsed_combined.default_codec, record.default_codec);

    /// The number of the rows that a lightweight `DELETE` left (`P5.7`), below the number of all rows.
    record.existing_rows = record.rows - 1;
    EXPECT_EQ(CatalogPartRecord::parse(record.serialize()), record);
    record.existing_rows = record.rows;
    EXPECT_THROW(CatalogPartRecord::parse(record.serialize()), Exception);
    record.existing_rows.reset();
    EXPECT_EQ(parsed_combined.metadata_version, 7ULL);
    EXPECT_EQ(parsed_combined.layout_version, 2ULL);

    record.level = 0;
    EXPECT_NE(record.serialize(), serialized_combined);
}

/// A part attached from detached keeps the manifest of its old UUID (protocol section 7.6). A record without the field is encoded
/// as before.
TEST(CatalogPartRecord, ManifestPartUUID)
{
    CatalogPartRecord record;
    record.part_uuid = makeUUID("attached");
    record.partition_id = "2026-12";
    record.manifest_blobset = makeUUID("bs");
    record.manifest_checksum = 0xCAFE;
    record.blobsets = {makeUUID("bs")};
    EXPECT_EQ(record.manifestPartUUID(), record.part_uuid);
    const String without = record.serialize();

    record.manifest_part_uuid = makeUUID("written-as");
    const String with = record.serialize();
    EXPECT_EQ(with.size(), without.size() + 16);
    const auto parsed = CatalogPartRecord::parse(with);
    EXPECT_EQ(parsed, record);
    EXPECT_EQ(parsed.manifestPartUUID(), makeUUID("written-as"));

    /// The flag without a different UUID is corruption.
    record.manifest_part_uuid = record.part_uuid;
    EXPECT_THROW(CatalogPartRecord::parse(record.serialize()), Exception);
}

/// The block range, level and data version derived from the sequence number for groups that add parts without an
/// explicit range (protocol sections 3.1 and 5.1).
TEST(CatalogPartRecord, DeriveFromSequence)
{
    CatalogPartRecord record;
    record.deriveFromSequence(12345);
    EXPECT_EQ(record.min_block, 2 * 12345);
    EXPECT_EQ(record.max_block, 2 * 12345);
    EXPECT_EQ(record.data_version, 2 * 12345);
    EXPECT_EQ(record.level, 0);
    /// An attached part keeps the level of its source part.
    record.deriveFromSequence(12345, 4);
    EXPECT_EQ(record.level, 4);
}

TEST(CatalogPartStateRecord, RoundTrip)
{
    CatalogPartStateRecord record;
    record.detached = false;
    record.blobsets = {makeUUID("blobset-1"), makeUUID("blobset-2")};
    EXPECT_EQ(CatalogPartStateRecord::parse(record.serialize()), record);
    record.detached = true;
    EXPECT_EQ(CatalogPartStateRecord::parse(record.serialize()), record);
}

/// Versioned formats (protocol section 4.3, rule 4): a format version higher than supported fails closed, a wrong
/// entry kind is rejected, truncated or padded data is corrupted data.
TEST(CatalogLogEntry, FailClosed)
{
    CatalogLogHeader header;
    header.type = CatalogLogGroupType::AddParts;
    header.commit_id = makeUUID("commit");
    header.issuer_node = "node-1";
    header.committing_blobset = makeUUID("blobset");
    String serialized = header.serialize();

    EXPECT_THROW(CatalogLogHeader::parse(withUnsupportedVersion(serialized)), Exception);
    EXPECT_THROW(catalogLogEntryKind(withUnsupportedVersion(serialized)), Exception);

    CatalogPartRecord record;
    record.part_uuid = makeUUID("part");
    record.partition_id = "2026-12";
    String part_serialized = record.serialize();
    /// A header parser on a part node, and a part parser on a header, are rejected by the kind byte.
    EXPECT_THROW(CatalogLogHeader::parse(part_serialized), Exception);
    EXPECT_THROW(CatalogPartRecord::parse(serialized), Exception);
    /// Trailing bytes are rejected.
    EXPECT_THROW(CatalogPartRecord::parse(part_serialized + "x"), Exception);
    /// Truncated data is rejected.
    for (size_t cut : {1UL, 2UL, serialized.size() / 2, serialized.size() - 1})
        EXPECT_THROW(CatalogLogHeader::parse(serialized.substr(0, cut)), Exception);

    CatalogPartStateRecord state_record;
    state_record.blobsets = {makeUUID("blobset")};
    EXPECT_THROW(CatalogPartStateRecord::parse(withUnsupportedVersion(state_record.serialize())), Exception);
}

/// Malformed payloads from outside the wire are rejected, never read out of bounds.
TEST(CatalogLogEntry, CorruptedPayloads)
{
    EXPECT_THROW(CatalogLogHeader::parse(""), Exception);
    EXPECT_THROW(catalogLogEntryKind(""), Exception);
    EXPECT_THROW(catalogLogEntryKind("\x01"), Exception);
    EXPECT_THROW(catalogLogEntryKind("\x01?"), Exception); /// unknown kind byte
}
