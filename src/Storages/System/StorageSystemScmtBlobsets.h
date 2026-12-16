#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>

namespace DB
{

/// `system.scmt_blobsets` (work item `P1.22`; design sections 5.13, 5.6): one row per blobset record
/// `R/blobsets/{b}` of the catalog this node's server is attached to, with the record's state (`writing`,
/// `committed`, `abandoned`, `deleting`; protocol section 8.1), its owner, its table, and the number of
/// references of its `refs` container (the R1 rule). Empty while no table of this process started the catalog
/// node: reading the system table never starts it.
class StorageSystemScmtBlobsets final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemScmtBlobsets"; }

    static ColumnsDescription getColumnsDescription();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;

    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const override;
};

}
