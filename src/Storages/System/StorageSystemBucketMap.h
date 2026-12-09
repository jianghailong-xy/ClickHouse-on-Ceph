#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>

namespace DB
{

/// `system.bucket_map` (work item `P4.3`; design sections 5.13, 7.3): one row per bucket of every
/// `SharedCatalog*MergeTree` table, with the map the node uses: its source node in the catalog, its epoch, the shard
/// that serves the bucket and the shard's replicas, and the oldest epoch still in use on the node, which the node
/// publishes in `readers/*`.
class StorageSystemBucketMap final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemBucketMap"; }

    static ColumnsDescription getColumnsDescription();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;

    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const override;
};

}
