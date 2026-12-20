#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>

namespace DB
{

/// `system.merge_assignments` (work item `P2.4`; design sections 5.13 and 8.4): one row per assignment in
/// `T/merges/queue` of every activated `SharedCatalogMergeTree` table of this node, including the last exception
/// and the not-before time of a failed attempt. Reading the table never activates a table.
class StorageSystemMergeAssignments final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemMergeAssignments"; }

    static ColumnsDescription getColumnsDescription();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;

    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const override;
};

}
