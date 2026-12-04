#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>

namespace DB
{

/// A debug system table that exercises the catalog schema library (`P1.3`): every catalog log group type, the
/// part node and part record formats, sequence number names and Keeper paths are serialized and parsed back in
/// `fillData`, and each row reports the size of the encoded form and whether the round trip reproduced the
/// original. It is the SQL entry point used by the stateless test of the catalog schema library; the real catalog
/// tables (`system.scmt_catalog`, ...) of `P1.22` build on the same library.
class StorageSystemScmtCatalogFormatCheck final : public IStorageSystemOneBlock
{
protected:
    void fillData(MutableColumns & res_columns, ContextPtr, const ActionsDAG::Node *, std::vector<UInt8>) const override;

    using IStorageSystemOneBlock::IStorageSystemOneBlock;

public:
    std::string getName() const override { return "SystemScmtCatalogFormatCheck"; }

    static ColumnsDescription getColumnsDescription();
};

}
