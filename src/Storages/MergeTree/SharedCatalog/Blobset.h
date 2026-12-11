#pragma once

#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>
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

/// A writer obtains this handle only after Keeper has acknowledged all three creates in `M-INTENT`.
class Blobset
{
public:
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
    String newBlobKey() const;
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
    Blobset(UUID id_, String record_) : blobset_id(id_), record(std::move(record_)) {}
    UUID blobset_id;
    /// The record written by `M-INTENT`, state `writing`.
    String record;
};

}
