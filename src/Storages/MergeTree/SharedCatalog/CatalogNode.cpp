#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>

#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <base/getFQDNOrHostName.h>
#include <Common/logger_useful.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/UUID.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/StorageID.h>

#include <Poco/Util/AbstractConfiguration.h>

#include <mutex>

namespace DB::ErrorCodes
{
    extern const int ABORTED;
}

namespace DB::SharedCatalog
{

namespace
{

constexpr UInt64 HEARTBEAT_INTERVAL_MS = 5000;

String serializeClusterId(const UUID & cluster)
{
    WriteBufferFromOwnString out;
    writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), out);
    writeBinaryLittleEndian(UUIDHelpers::getHighBytes(cluster), out);
    writeBinaryLittleEndian(UUIDHelpers::getLowBytes(cluster), out);
    return out.str();
}

String serializeGcGeneration(UInt64 generation)
{
    WriteBufferFromOwnString out;
    writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), out);
    writeVarUInt(generation, out);
    return out.str();
}

}

void CatalogNode::bootstrap(zkutil::ZooKeeper & zookeeper, const String & root)
{
    if (zookeeper.exists(CatalogPaths::clusterIdPath(root)))
        return;

    /// Step 1: `create-if-absent` of the root and its ancestors.
    zookeeper.createAncestors(root);
    zookeeper.createIfNotExists(root, "");

    /// Steps 2-4 in one `multi`: either the catalog is bootstrapped completely, or not at all.
    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeCreateRequest(CatalogPaths::clusterIdPath(root), serializeClusterId(UUIDHelpers::generateV4()), zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(CatalogPaths::gcGenerationPath(root), serializeGcGeneration(0), zkutil::CreateMode::Persistent));
    for (const char * child : {"/gc", "/gc/clock", "/gc/released", "/leaders", "/leaders/gc", "/nodes", "/blobsets", "/backups", "/tables"})
        ops.emplace_back(zkutil::makeCreateRequest(root + child, "", zkutil::CreateMode::Persistent));

    Coordination::Responses responses;
    const auto code = zookeeper.tryMulti(ops, responses);
    if (code == Coordination::Error::ZOK)
        return;
    /// `ZNODEEXISTS` at operation 2: another node bootstrapped the catalog meanwhile. An unknown outcome is resolved by
    /// reading `cluster_id`, the guard of this write (protocol section 3.7).
    if (code == Coordination::Error::ZNODEEXISTS || Coordination::isHardwareError(code))
    {
        if (zookeeper.exists(CatalogPaths::clusterIdPath(root)))
            return;
    }
    throw zkutil::KeeperException::fromPath(code, root);
}

CatalogNode::CatalogNode(ContextPtr global_context_, String root_, String node_id_)
    : global_context(std::move(global_context_))
    , catalog_root(std::move(root_))
    , node_registry(catalog_root, node_id_, toString(UUIDHelpers::generateV4()), getFQDNOrHostName(), "query")
    , log(getLogger("SharedCatalogNode"))
{
    auto zookeeper = getZooKeeper();
    bootstrap(*zookeeper, catalog_root);
    node_registry.start(*zookeeper);
    LOG_INFO(log, "Started catalog node `{}` with incarnation {} and process {} under {}",
        node_registry.nodeId(), node_registry.incarnation(), node_registry.processId(), catalog_root);

    heartbeat_task = global_context->getSchedulePool()->createTask(StorageID::createEmpty(), "SCMTNodeHeartbeat", [this] { heartbeat(); });
    heartbeat_task->activateAndSchedule();
}

CatalogNode::~CatalogNode()
{
    if (heartbeat_task)
        heartbeat_task->deactivate();
}

std::shared_ptr<CatalogNode> CatalogNode::get(const ContextPtr & context)
{
    static std::mutex mutex;
    static std::weak_ptr<CatalogNode> instance;

    std::lock_guard lock(mutex);
    if (auto existing = instance.lock())
        return existing;

    const auto global_context = context->getGlobalContext();
    const auto & config = global_context->getConfigRef();
    String root = config.getString("shared_catalog.root", "/clickhouse/scmt");
    String node_id = config.getString("shared_catalog.node_id", getFQDNOrHostName() + "-" + toString(global_context->getTCPPort()));

    std::shared_ptr<CatalogNode> created(new CatalogNode(global_context, std::move(root), std::move(node_id)));
    instance = created;
    return created;
}

zkutil::ZooKeeperPtr CatalogNode::getZooKeeper() const
{
    return global_context->getZooKeeper();
}

void CatalogNode::checkNotZombie() const
{
    if (zombie.load())
        throw Exception(ErrorCodes::ABORTED,
            "The catalog node `{}` lost its node record to another process: this process is a zombie and does no catalog work",
            node_registry.nodeId());
}

void CatalogNode::heartbeat()
{
    if (zombie.load())
        return;
    try
    {
        node_registry.heartbeat(*getZooKeeper());
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::ABORTED)
        {
            zombie.store(true);
            LOG_ERROR(log, "{}", e.message());
            return;
        }
        /// A Keeper error: the next heartbeat retries. Liveness is hygiene, not safety (protocol section 8.4).
        tryLogCurrentException(log, "Cannot write the heartbeat of the catalog node");
    }
    heartbeat_task->scheduleAfter(HEARTBEAT_INTERVAL_MS);
}

}
