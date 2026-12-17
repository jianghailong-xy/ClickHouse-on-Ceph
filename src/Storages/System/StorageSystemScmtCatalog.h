#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>

namespace DB
{

/// `system.scmt_catalog` (work item `P1.22`; design section 5.13): one row per activated
/// `SharedCatalogMergeTree` table of this node, with the state of its catalog log applier: the applied position,
/// the latest snapshot the applier saw, the lag behind the log tip, and the log groups the applier skipped
/// (the defense-in-depth checks of protocol section 5.3). A table that is not activated has no row: reading the
/// system table never activates one.
class StorageSystemScmtCatalog final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemScmtCatalog"; }

    static ColumnsDescription getColumnsDescription();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;

    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const override;
};

}
