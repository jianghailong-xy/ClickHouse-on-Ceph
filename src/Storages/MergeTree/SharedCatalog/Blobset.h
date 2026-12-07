#pragma once

#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>
#include <base/UUID.h>

namespace DB::SharedCatalog
{

/// A writer obtains this handle only after Keeper has acknowledged all three creates in `M-INTENT`.
class Blobset
{
public:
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
    String manifestKey(const UUID & part) const;
    String journalKey() const;

private:
    explicit Blobset(UUID id_) : blobset_id(id_) {}
    UUID blobset_id;
};

}
