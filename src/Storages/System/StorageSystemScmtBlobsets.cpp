#include <Storages/System/StorageSystemScmtBlobsets.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Columns/ColumnString.h>
#include <Core/UUID.h>
#include <IO/ReadHelpers.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>

#include <algorithm>


namespace DB
{

ColumnsDescription StorageSystemScmtBlobsets::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"blobset", make_intrusive<DataTypeUUID>(), "UUID of the blobset (`R/blobsets/<b>`)."},
        {"table", make_intrusive<DataTypeUUID>(), "UUID of the table the blobset was written for."},
        {"state", make_intrusive<DataTypeString>(),
            "State of the record (protocol section 8.1): `writing`, `committed`, `abandoned`, or `deleting`."},
        {"kind", make_intrusive<DataTypeString>(), "Kind of the blobset (for example `insert`, `merge`)."},
        {"storage", make_intrusive<DataTypeString>(), "Name of the disk that holds the objects of the blobset."},
        {"objects_namespace", make_intrusive<DataTypeString>(), "Namespace of the objects on the disk."},
        {"owner_node", make_intrusive<DataTypeString>(), "Node ID of the owner that created the blobset."},
        {"owner_incarnation", make_intrusive<DataTypeUInt64>(), "Incarnation of the owner."},
        {"refs", make_intrusive<DataTypeUInt64>(),
            "References in the `refs` container (the R1 rule: it exists exactly while the blobset is `writing` or "
            "`committed`). 0 when the container is gone."},
        {"reason", make_intrusive<DataTypeString>(), "Why the blobset was abandoned, empty otherwise."},
    };
}

void StorageSystemScmtBlobsets::fillData(MutableColumns & res_columns, ContextPtr, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalog::SystemScmtBlobsets");
    const auto node = SharedCatalog::CatalogNode::getIfStarted();
    if (!node)
        return;

    auto zookeeper = node->getZooKeeper();
    const String blobsets_dir = node->root() + "/blobsets";

    Strings names;
    if (zookeeper->tryGetChildren(blobsets_dir, names) == Coordination::Error::ZNONODE)
        return;
    std::sort(names.begin(), names.end());

    for (const auto & name : names)
    {
        const auto blobset_uuid = parseFromString<UUID>(name);
        String data;
        if (!zookeeper->tryGet(SharedCatalog::CatalogPaths::blobsetPath(node->root(), blobset_uuid), data))
            continue; /// GC removed it between the listing and the read.
        const auto record = SharedCatalog::BlobsetRecord::parse(data);

        Strings refs;
        zookeeper->tryGetChildren(SharedCatalog::CatalogPaths::blobsetRefsPath(node->root(), blobset_uuid), refs);

        const char * state = "writing";
        if (record.state == SharedCatalog::BlobsetState::Committed)
            state = "committed";
        else if (record.state == SharedCatalog::BlobsetState::Abandoned)
            state = "abandoned";
        else if (record.state == SharedCatalog::BlobsetState::Deleting)
            state = "deleting";

        size_t i = 0;
        res_columns[i++]->insert(record.id);
        res_columns[i++]->insert(record.table);
        res_columns[i++]->insert(state);
        res_columns[i++]->insert(record.kind);
        res_columns[i++]->insert(record.storage);
        res_columns[i++]->insert(record.objects_namespace);
        res_columns[i++]->insert(record.owner.node);
        res_columns[i++]->insert(record.owner.incarnation);
        res_columns[i++]->insert(refs.size());
        res_columns[i++]->insert(record.reason);
    }
}

}

namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemScmtBlobsets) }
