#pragma once

#include <base/types.h>
#include <base/UUID.h>

#include <optional>
#include <string>
#include <string_view>

namespace DB::SharedCatalog
{

/// The Keeper paths of the frozen catalog layout (protocol specification, section 4). Every function takes the
/// catalog root `R` (for example `/clickhouse/scmt`) or builds on a table root the table root (the path `R/tables/<uuid>`) and
/// returns full paths. Everything created under `R` is one of these paths; a new node needs a new revision of the
/// specification and of `catalog_format` (protocol section 4.3, rule 1).
namespace CatalogPaths
{
    /// Root-level nodes (protocol section 4.1, R).
    String clusterIdPath(const String & root);
    String gcGenerationPath(const String & root);
    String gcClockPath(const String & root);
    String gcLatchPath(const String & root);
    /// The parent of the release records (`R/gc/released`).
    String gcReleasedDirPath(const String & root);
    String gcReleasedPath(const String & root, const String & release_id);
    /// Prefix for the ephemeral sequential GC leader candidate nodes (design section 5.16).
    String gcLeaderCandidatePrefix(const String & root);

    String nodePath(const String & root, const String & node_id);
    String nodeAttemptsPath(const String & root, const String & node_id);
    String nodeAttemptPath(const String & root, const String & node_id, const UUID & blobset_uuid);

    String blobsetPath(const String & root, const UUID & blobset_uuid);
    /// The reference container of the R1 rule; exists iff the blobset is `writing` or `committed`.
    String blobsetRefsPath(const String & root, const UUID & blobset_uuid);
    /// `<ref_id>` is `<part_uuid>`, `op-<op_id>` or `backup-<backup_id>` (protocol section 4.1).
    String blobsetRefPath(const String & root, const UUID & blobset_uuid, const String & ref_id);
    String backupPath(const String & root, const String & backup_id);
    String backupBatchesPath(const String & root, const String & backup_id);
    String backupBatchPath(const String & root, const String & backup_id, UInt64 batch);

    String tablePath(const String & root, const UUID & table_uuid);

    /// Names of sequential children. ClickHouse Keeper pads the sequence number to 10 digits
    /// (`src/Coordination/KeeperStorageImpl.cpp`); beyond 10^10 the name is longer, so the lexicographic order of
    /// names stops matching the numeric order. ALWAYS parse the number and NEVER compare names as strings
    /// (design section 5.4, protocol section 3.1, semantics K2).
    String formatSequentialName(std::string_view prefix, UInt64 sequence);
    /// Returns nullopt for a name that does not consist of the prefix and digits, or overflows `UInt64`.
    std::optional<UInt64> tryParseSequentialName(std::string_view prefix, std::string_view name);
    /// Throws `BAD_ARGUMENTS` on the same failures as `tryParseSequentialName`.
    UInt64 parseSequentialName(std::string_view prefix, std::string_view name);

    /// The catalog log entry names (`log/entry-<seq>`): the sequence number of an entry is its position
    /// in the log, from which block numbers are derived (design section 5.4, protocol section 3.1).
    String formatLogEntryName(UInt64 sequence);
    std::optional<UInt64> tryParseLogEntrySequence(std::string_view name);
    UInt64 parseLogEntrySequence(std::string_view name);
    bool isLogEntryName(std::string_view name);
}

/// The paths under one table's root `T` (protocol section 4.1, T).
class CatalogTablePaths
{
public:
    explicit CatalogTablePaths(String table_root);

    const String root;

    String metadata() const;
    String layoutVersion() const;
    String mutationFence() const;
    String tableFence() const;

    String log() const;
    /// The path passed to a sequential `create` of a log entry: Keeper appends the padded sequence number.
    String logEntryPrefix() const;
    String logEntry(UInt64 sequence) const;

    String snapshot() const;
    String gcHorizon() const;

    String parts() const;
    String part(const UUID & part_uuid) const;

    String fences() const;
    String fence(const String & partition_id) const;
    String patchFences() const;
    String patchFence(const String & partition_id) const;

    String dedup() const;
    String dedupPartition(const String & partition_id) const;
    String dedupEntry(const String & partition_id, const String & hash) const;

    String readers() const;
    String reader(const String & reader_id) const;

    String ops() const;
    String op(const String & op_id) const;
    String opBatches(const String & op_id) const;
    String opBatch(const String & op_id, UInt64 batch) const;

    String bucketMap() const;

    String mergeQueue() const;
    /// The path passed to a sequential `create` of a merge assignment: Keeper appends the padded sequence number.
    String assignmentPrefix() const;

    /// Prefix for the ephemeral sequential scheduler leader candidate nodes (design section 5.16).
    String schedulerCandidatePrefix() const;

    String dropped() const;
};

}
