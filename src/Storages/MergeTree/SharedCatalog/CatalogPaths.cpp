#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>

#include <Common/Exception.h>
#include <Core/UUID.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#include <charconv>

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}
}

namespace DB::SharedCatalog
{

namespace
{

/// The text of a UUID in the canonical form `61f0c404-5cb3-11e7-907b-a6006ad3dba0`.
String uuidText(const UUID & uuid)
{
    String out;
    WriteBufferFromString buf(out);
    writeUUIDText(uuid, buf);
    buf.finalize();
    return out;
}

constexpr UInt64 SEQUENCE_PAD_WIDTH = 10;

}

namespace CatalogPaths
{

String clusterIdPath(const String & root) { return root + "/cluster_id"; }
String gcGenerationPath(const String & root) { return root + "/gc_generation"; }
String gcClockPath(const String & root) { return root + "/gc/clock"; }
String gcLatchPath(const String & root) { return root + "/gc/latch"; }
String gcReleasedDirPath(const String & root) { return root + "/gc/released"; }
String gcReleasedPath(const String & root, const String & release_id) { return gcReleasedDirPath(root) + "/" + release_id; }
String gcLeaderCandidatePrefix(const String & root) { return root + "/leaders/gc/candidate-"; }

String nodePath(const String & root, const String & node_id) { return root + "/nodes/" + node_id; }
String nodeAttemptsPath(const String & root, const String & node_id) { return nodePath(root, node_id) + "/attempts"; }
String nodeAttemptPath(const String & root, const String & node_id, const UUID & blobset_uuid)
{
    return nodeAttemptsPath(root, node_id) + "/" + uuidText(blobset_uuid);
}

String blobsetPath(const String & root, const UUID & blobset_uuid) { return root + "/blobsets/" + uuidText(blobset_uuid); }
String blobsetRefsPath(const String & root, const UUID & blobset_uuid) { return blobsetPath(root, blobset_uuid) + "/refs"; }
String blobsetRefPath(const String & root, const UUID & blobset_uuid, const String & ref_id)
{
    return blobsetRefsPath(root, blobset_uuid) + "/" + ref_id;
}

String backupPath(const String & root, const String & backup_id) { return root + "/backups/" + backup_id; }
String backupBatchesPath(const String & root, const String & backup_id) { return backupPath(root, backup_id) + "/batches"; }
String backupBatchPath(const String & root, const String & backup_id, UInt64 batch)
{
    return backupBatchesPath(root, backup_id) + "/" + std::to_string(batch);
}

String tablePath(const String & root, const UUID & table_uuid) { return root + "/tables/" + uuidText(table_uuid); }

String formatSequentialName(std::string_view prefix, UInt64 sequence)
{
    /// Matches the padding of ClickHouse Keeper (`src/Coordination/KeeperStorageImpl.cpp`): at least ten digits,
    /// longer names beyond 10^10.
    String name(prefix);
    String digits = std::to_string(sequence);
    if (digits.size() < SEQUENCE_PAD_WIDTH)
        name.append(SEQUENCE_PAD_WIDTH - digits.size(), '0');
    name += digits;
    return name;
}

std::optional<UInt64> tryParseSequentialName(std::string_view prefix, std::string_view name)
{
    if (name.size() <= prefix.size() || name.substr(0, prefix.size()) != prefix)
        return std::nullopt;
    std::string_view digits = name.substr(prefix.size());
    UInt64 sequence = 0;
    auto result = std::from_chars(digits.data(), digits.data() + digits.size(), sequence);
    if (result.ec != std::errc() || result.ptr != digits.data() + digits.size())
        return std::nullopt;
    return sequence;
}

UInt64 parseSequentialName(std::string_view prefix, std::string_view name)
{
    auto sequence = tryParseSequentialName(prefix, name);
    if (!sequence)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The node name `{}` is not a sequential node name with the prefix `{}`",
            name, prefix);
    return *sequence;
}

String formatLogEntryName(UInt64 sequence) { return formatSequentialName("entry-", sequence); }
std::optional<UInt64> tryParseLogEntrySequence(std::string_view name)
{
    return tryParseSequentialName("entry-", name);
}
UInt64 parseLogEntrySequence(std::string_view name) { return parseSequentialName("entry-", name); }
bool isLogEntryName(std::string_view name) { return tryParseLogEntrySequence(name).has_value(); }

}

CatalogTablePaths::CatalogTablePaths(String table_root) : root(std::move(table_root))
{
}

String CatalogTablePaths::metadata() const { return root + "/metadata"; }
String CatalogTablePaths::layoutVersion() const { return root + "/layout_version"; }
String CatalogTablePaths::mutationFence() const { return root + "/mutation_fence"; }
String CatalogTablePaths::tableFence() const { return root + "/table_fence"; }

String CatalogTablePaths::log() const { return root + "/log"; }
String CatalogTablePaths::logEntryPrefix() const { return root + "/log/entry-"; }
String CatalogTablePaths::logEntry(UInt64 sequence) const
{
    return root + "/log/" + CatalogPaths::formatLogEntryName(sequence);
}

String CatalogTablePaths::snapshot() const { return root + "/snapshot"; }
String CatalogTablePaths::gcHorizon() const { return root + "/gc_horizon"; }

String CatalogTablePaths::parts() const { return root + "/parts"; }
String CatalogTablePaths::part(const UUID & part_uuid) const { return parts() + "/" + uuidText(part_uuid); }

String CatalogTablePaths::fences() const { return root + "/fences"; }
String CatalogTablePaths::fence(const String & partition_id) const { return fences() + "/" + partition_id; }
String CatalogTablePaths::patchFences() const { return root + "/patch_fences"; }
String CatalogTablePaths::patchFence(const String & partition_id) const { return patchFences() + "/" + partition_id; }

String CatalogTablePaths::dedup() const { return root + "/dedup"; }
String CatalogTablePaths::dedupPartition(const String & partition_id) const { return dedup() + "/" + partition_id; }
String CatalogTablePaths::dedupEntry(const String & partition_id, const String & hash) const
{
    return dedupPartition(partition_id) + "/" + hash;
}

String CatalogTablePaths::readers() const { return root + "/readers"; }
String CatalogTablePaths::reader(const String & reader_id) const { return readers() + "/" + reader_id; }

String CatalogTablePaths::ops() const { return root + "/ops"; }
String CatalogTablePaths::op(const String & op_id) const { return ops() + "/" + op_id; }
String CatalogTablePaths::opBatches(const String & op_id) const { return op(op_id) + "/batches"; }
String CatalogTablePaths::opBatch(const String & op_id, UInt64 batch) const
{
    return opBatches(op_id) + "/" + std::to_string(batch);
}

String CatalogTablePaths::bucketMap() const { return root + "/bucket_map"; }

String CatalogTablePaths::mergeQueue() const { return root + "/merges/queue"; }
String CatalogTablePaths::assignmentPrefix() const { return mergeQueue() + "/assignment-"; }

String CatalogTablePaths::schedulerCandidatePrefix() const { return root + "/leaders/scheduler/candidate-"; }

String CatalogTablePaths::dropped() const { return root + "/dropped"; }

}
