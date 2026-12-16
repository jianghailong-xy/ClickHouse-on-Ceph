#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>

namespace DB
{

/// `system.scmt_gc` (work item `P1.22`; design sections 5.13, 5.6): one row with the GC state of the catalog this
/// node's server is attached to: whether the fail-closed latch `R/gc/latch` is set, whether this node is eligible
/// and currently the GC leader, and what the last round of this process did. Empty while no table of this process
/// started the catalog node: reading the system table never starts it. The orphan candidates of the orphan scan
/// (work item `P1.16`) and the remaining columns of design section 5.13 are completed in `P6.1`.
class StorageSystemScmtGc final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemScmtGc"; }

    static ColumnsDescription getColumnsDescription();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;

    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const override;
};

}
