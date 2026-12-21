#pragma once

#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogWriteId.h>
#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>

#include <Common/Logger.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <base/UUID.h>
#include <base/types.h>

#include <functional>
#include <string_view>

namespace DB::SharedCatalog
{

/// The state of `R/backups/<id>` (protocol section 9.7). A reader goes by the state; the Keeper data version is only a guard.
enum class CatalogBackupState : char
{
    /// Created by `M-OP-PIN` of the backup, whose operation still runs.
    Writing = 'W',
    /// `M-BACKUP-ACTIVATE`: the backup is complete, its `backup-<id>` references keep the blobsets of its parts.
    Active = 'A',
    /// `M-BACKUP-DELETE`: its references are being removed.
    Deleting = 'D',
};

/// The content of `R/backups/<id>`, the in-place backup of one table (work item `P5.5`; protocol section 9.7 and Appendix
/// A): format version, state byte, the owner's node ID (string), incarnation (varint) and process ID (string), the operation
/// ID (string), the table UUID, the UUID of the `BACKUP` query, its ID in `system.backups` (string), and the creation time in
/// seconds (varint, the clock of the owner, informational).
///
/// The ID is the UUID of the `BACKUP` query, `-`, and the UUID of the table (`idOf`): one `BACKUP DATABASE` creates one record per table, and
/// they are deleted together.
struct CatalogBackupRecord
{
    CatalogBackupState state = CatalogBackupState::Writing;
    NodeOwner owner;
    String op_id;
    UUID table{};
    UUID backup_uuid{};
    String backup_id;
    UInt64 create_time_sec = 0;

    String serialize() const;
    /// Throws `UNKNOWN_FORMAT_VERSION` for an unsupported format version and `CORRUPTED_DATA` for a malformed record.
    static CatalogBackupRecord parse(std::string_view data);

    static String idOf(const UUID & backup_uuid, const UUID & table);
};

/// `<ref_id>` of the reference of the backup `id` (`backup-<id>`, protocol section 4.1).
String backupRefId(const String & id);
/// `<release_id>` of the release record of batch `batch` of the backup `id` (`backup-<id>-<k>`, protocol section 9.7).
String backupReleaseId(const String & id, UInt64 batch);

/// Deletes the in-place backup `id` in state `writing`, `active` or `deleting`: `M-BACKUP-DELETE`, `M-BACKUP-RELEASE` per
/// batch, which hands the blobsets to GC, and `M-BACKUP-FINISH` (protocol section 9.7). Every step reads before it writes, so
/// a deletion that was interrupted is continued, and two processes may delete the same backup. Returns false if there is
/// no such backup.
class CatalogBackupDeletion
{
public:
    /// Sends one `multi` (GC prepends `GC-FENCE`). `failed` is the index of the operation that failed.
    using Sender = std::function<Coordination::Error(CatalogWriteId write_id, const Coordination::Requests & ops, size_t & failed)>;
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;

    CatalogBackupDeletion(String root_, ZooKeeperGetter get_zookeeper_, Sender sender_, size_t max_retries_, LoggerPtr log_);

    bool run(const String & id) const;

private:
    template <typename F>
    auto retryUnknown(const char * what, F && step) const;

    /// The version of the record in state `deleting`, or nullopt if there is no record.
    std::optional<int32_t> markDeleting(const String & id) const;
    void releaseBatch(const String & id, UInt64 batch, int32_t version) const;
    void finish(const String & id, int32_t version) const;

    const String root;
    const ZooKeeperGetter get_zookeeper;
    const Sender sender;
    const size_t max_retries;
    const LoggerPtr log;
};

/// `SYSTEM DROP SCMT BACKUP`: deletes the in-place backups of every table of one `BACKUP` query, named by its ID in
/// `system.backups` or by its UUID. Returns the number of tables. Throws `BACKUP_NOT_FOUND` if there is none, `BAD_ARGUMENTS` if
/// several queries used the same ID, and `CONCURRENT_ACCESS_NOT_SUPPORTED` while the backup is being written.
size_t dropCatalogBackups(
    const String & root,
    const CatalogBackupDeletion::ZooKeeperGetter & get_zookeeper,
    const String & backup_id_or_uuid,
    size_t max_retries,
    LoggerPtr log);

/// The file that an in-place backup of a table stores instead of the files of its parts (design section 5.14): the snapshot of
/// the backed up part of the catalog at the position of the backup, and what a restore needs to find and check the shared data.
struct InPlaceBackupManifest
{
    static constexpr auto FILE_NAME = "scmt_in_place_backup.bin";

    /// `<id>` of `R/backups/<id>`.
    String id;
    UUID table{};
    UInt64 position = 0;
    /// The object storage of the data: a restore needs a table on the same one.
    String disk_name;
    String objects_namespace;
    /// The active regular parts at `position`, with resolved block ranges.
    VectorWithMemoryTracking<CatalogPartRecord> parts;

    String serialize() const;
    static InPlaceBackupManifest parse(std::string_view data);
};

}
