#pragma once

#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>
#include <Storages/MergeTree/SharedCatalog/OwnRecordTracker.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <base/UUID.h>

#include <string_view>

namespace DB::SharedCatalog
{

/// The state of `R/blobsets/{b}` (protocol section 8.1). The Keeper data version follows it: 0 `writing`, 1 `committed`
/// or `abandoned`, 2 `deleting`. The state byte is the second byte of the record, after the format version.
enum class BlobsetState : char
{
    Writing = 'W',
    Committed = 'C',
    Abandoned = 'A',
    Deleting = 'D',
};

/// A parsed record of `R/blobsets/{b}` (protocol section 8.2): what GC needs to judge the owner's liveness (section
/// 8.4) and to find the journal and the objects of the attempt (`storage`, the disk name, and `objects_namespace`).
struct BlobsetRecord
{
    BlobsetState state = BlobsetState::Writing;
    NodeOwner owner;
    UUID id;
    UUID table;
    String kind;
    String storage;
    String objects_namespace;
    /// Only for `abandoned`.
    String reason;

    /// Throws `UNKNOWN_FORMAT_VERSION` for an unsupported format version and `CORRUPTED_DATA` for a malformed record.
    static BlobsetRecord parse(std::string_view data);

    /// The full record `data` with another state, for the versioned `set` of a transition by GC (`M-GC-ABANDON`,
    /// `M-GC-DELETE`): every other field unchanged, `abandoned` appends the reason (protocol sections 3.3, 8.7, 8.8).
    static String withState(std::string_view data, BlobsetState state, const String & reason = {});
};

/// A writer obtains this handle only after Keeper has acknowledged all three creates in `M-INTENT`.
///
/// The attempt is tracked in `registry.ownRecords()` from before `M-INTENT` is sent until the last copy of the handle
/// is destroyed, so the owner's self-cleanup never abandons it meanwhile (protocol section 8.3). A writer keeps a copy
/// until it committed or abandoned the blobset, or gave up on an unknown outcome; the self-cleanup then abandons a
/// blobset that is still `writing`. After an unknown outcome of `M-INTENT` itself, `create` untracks the attempt and
/// asks for a self-cleanup (`OwnRecordTracker::notifyUnknownOutcome`): the lost intent may apply later.
class Blobset
{
public:
    /// The operations of `M-INTENT` for a new blobset UUID (protocol section 8.2), prepared but not sent, for a write
    /// that sends them inside its own `multi`: `M-CLAIM` (protocol section 11.5). The attempt is tracked from
    /// `prepareIntent` on (the rule of protocol section 8.3), by `tracking`; the writer drops the intent to give up on it.
    struct Intent
    {
        UUID id;
        String root;
        String record;
        Coordination::Requests ops;
        OwnRecordTracker::HandlePtr tracking;
    };

    static Intent prepareIntent(
        const String & root,
        const NodeRegistry & registry,
        const UUID & table,
        const String & kind,
        const String & storage,
        const String & blob_namespace);

    /// The handle of a blobset whose intent applied (as part of the writer's `multi`).
    static Blobset fromAppliedIntent(Intent intent);

    static Blobset create(
        ZooKeeperWithFaultInjection & keeper,
        const String & root,
        const NodeRegistry & registry,
        const UUID & table,
        const String & kind,
        const String & storage,
        const String & blob_namespace);

    static Blobset create(
        zkutil::ZooKeeper & keeper,
        const String & root,
        const NodeRegistry & registry,
        const UUID & table,
        const String & kind,
        const String & storage,
        const String & blob_namespace);

    UUID id() const { return blobset_id; }
    /// The catalog root `R` whose `R/blobsets` has the record.
    const String & catalogRoot() const { return catalog_root; }
    String newBlobKey() const;
    /// The blobset a blob key belongs to: the inverse of `newBlobKey`. Throws `CORRUPTED_DATA` for any other key.
    static UUID blobsetOfBlobKey(std::string_view blob_key);
    String manifestKey(const UUID & part) const { return manifestKey(blobset_id, part); }
    /// `manifests/<blobset_uuid>/<part_uuid>` (design section 5.3): the manifest of a part from its catalog record.
    static String manifestKey(const UUID & blobset, const UUID & part);
    String journalKey() const;

    /// The full record with another state, for the versioned `set` of a transition: `COMMIT-BLOBSET` writes
    /// `committed` with every other field unchanged, `M-ABANDON-OWN` writes `abandoned` and appends the reason
    /// (protocol sections 3.3, 3.4, 8.3).
    String recordWithState(BlobsetState state, const String & reason = {}) const;

    /// Reads the state of a record. Throws `UNKNOWN_FORMAT_VERSION` for an unsupported format version (fail closed)
    /// and `CORRUPTED_DATA` for a record too short or with an unknown state.
    static BlobsetState parseState(std::string_view data);

private:
    Blobset(UUID id_, String catalog_root_, String record_, OwnRecordTracker::HandlePtr tracking_)
        : blobset_id(id_), catalog_root(std::move(catalog_root_)), record(std::move(record_)), tracking(std::move(tracking_))
    {
    }
    UUID blobset_id;
    String catalog_root;
    /// The record written by `M-INTENT`, state `writing`.
    String record;
    /// Shared by the copies of the handle: the attempt is tracked while one of them exists.
    OwnRecordTracker::HandlePtr tracking;
};

}
