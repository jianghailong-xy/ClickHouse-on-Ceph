#pragma once

#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>

#include <memory>

namespace DB
{
class RadosCluster;
}

namespace DB::SharedCatalog
{

struct RadosCatalogMetaStoreSettings
{
    /// The meta pool, which must be replicated, and the namespace of the tenant (design sections 4.3, 4.10).
    String pool;
    String nspace;
    /// The bound of the concurrent removals of `removeKeys`.
    size_t max_inflight_ops = 64;
    bool read_only = false;
    /// Only the garbage collection deletes objects, with its own cephx user (`P3.2`, design section 4.10). Ceph's capability `w` includes
    /// the deletion, so the meta store of the tables refuses it.
    bool allow_removals = true;
};

/// The meta store in the meta pool of a `rados` disk (work item `P1R.14`; design section 5.15). A key is the name of a RADOS object:
///  - an object of `putIfAbsent` or `mapCreate` has its bytes in the payload, and is created exclusively with one operation;
///  - a map is the omap of one object: a journal has an entry per object of its blobset, and appending never reads it;
///  - a monotonic value is the omap entry `value` (20 decimal digits), which only an atomic compare and write
///    (`rados_write_op_omap_cmp2`) changes.
///
/// RADOS lists the objects of a pool only as a whole, in hash order. `listPage` therefore goes over PG slices, and the
/// cursor is `{slice}/{number of slices}`: the listing of a directory costs one walk over the pool, however many pages it has.
/// The snapshot objects of one table, which GC lists after every snapshot, have an index instead: the omap of the object
/// `snapshots/{table_uuid}` has an entry for every object below it. The entry is written before the object and removed after
/// it, like that of a journal, so the index never misses an object of a snapshot that was published. The orphan scan does not
/// use the index, so it also finds what a zombie writes after the purge of the table.
std::shared_ptr<ICatalogMetaStore> createRadosCatalogMetaStore(std::shared_ptr<RadosCluster> cluster, RadosCatalogMetaStoreSettings settings);

}
