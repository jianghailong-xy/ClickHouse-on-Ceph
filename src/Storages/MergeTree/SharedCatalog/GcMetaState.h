#pragma once

#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>

#include <base/UUID.h>

namespace DB::SharedCatalog
{

/// What GC keeps in the meta store of a disk for one catalog root (work item `P1.16`; design sections 5.6, 5.15; protocol
/// sections 8.5, 8.7, 8.9). It survives the loss, the replacement and the restore of Keeper, so GC can tell from it that
/// Keeper is not the one it wrote to. The keys name the catalog root of the configuration, not the `cluster_id`: a replaced
/// Keeper must find the state of the old one.
///
///  - `gc_state/{root}/cluster_id`: the content of `R/cluster_id`, written once.
///  - `gc_state/{root}/generation`: the value of the last `M-GC-GENERATION`; it only rises.
///  - `tombstones/{root}/blobsets/{b}`, `tombstones/{root}/tables/{t}`: GC ended this blobset, or purged this table. It is
///    written before the Keeper node is removed, so an object whose node does not exist belongs to a deleted blobset only if
///    there is a tombstone. The UUID is written without dashes: a search of the storage for the UUID of a blobset then finds
///    its objects only.
///  - `orphans/{root}/{scan_id}/`: the candidates of an orphan scan (`OrphanScanner`).
class GcMetaState
{
public:
    enum class Kind : UInt8
    {
        Blobset,
        Table,
    };

    GcMetaState(std::shared_ptr<ICatalogMetaStore> store_, const String & catalog_root);

    /// Returns the stored value, which is `current` if there was none.
    String getOrCreateClusterId(const String & current);

    /// The stored value, if any.
    std::optional<String> clusterId();
    /// `gc_state/{root}/cluster_id`: a namespace of a RADOS pool that has it was used by GC of a catalog with this root.
    const String & clusterIdKey() const { return cluster_id_key; }

    std::optional<UInt64> generation();
    /// Never lowers the value.
    void raiseGeneration(UInt64 value);

    void writeTombstone(Kind kind, const UUID & id);
    bool hasTombstone(Kind kind, const UUID & id);
    /// Removes the tombstones written before `before_ms` (the clock of the object storage). Returns their number.
    /// `check_stop` is called between the requests.
    size_t expireTombstones(Int64 before_ms, const std::function<void()> & check_stop);

    /// Whether this catalog root wrote the journal of the blobset (`BlobsetJournal`).
    bool ownsJournal(const UUID & blobset);

    /// `tombstones/{root}`.
    const String & tombstonesDirectory() const { return tombstones_directory; }

    /// `orphans/{root}`.
    const String & orphansDirectory() const { return orphans_directory; }
    ICatalogMetaStore & metaStore() { return *store; }

private:
    String tombstoneKey(Kind kind, const UUID & id) const;

    std::shared_ptr<ICatalogMetaStore> store;
    const String catalog_root;
    const String state_directory;
    const String cluster_id_key;
    const String tombstones_directory;
    const String orphans_directory;
};

}
