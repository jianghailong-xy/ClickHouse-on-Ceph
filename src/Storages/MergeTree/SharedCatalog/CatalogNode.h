#pragma once

#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Interpreters/Context_fwd.h>
#include <Common/Logger.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <atomic>
#include <functional>
#include <memory>

namespace DB::SharedCatalog
{

/// The catalog runtime of this server process (work item `P1.9`): the catalog root in Keeper, `M-BOOTSTRAP`
/// (protocol section 11.3), the node record with `M-NODE-START` and a periodic `M-NODE-HEARTBEAT` (protocol
/// section 11.1). Every `SharedCatalogMergeTree` table of the process shares one instance; it lives while a table
/// uses it, and a new instance starts with a new process ID, as a process start does.
///
/// Server configuration:
///     <shared_catalog>
///         <root>/clickhouse/scmt</root>       <!-- the catalog root `R` -->
///         <node_id>host-9000</node_id>        <!-- unique per server; default: FQDN and TCP port -->
///     </shared_catalog>
class CatalogNode
{
public:
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;

    static std::shared_ptr<CatalogNode> get(const ContextPtr & context);

    ~CatalogNode();

    const String & root() const { return catalog_root; }
    const NodeRegistry & registry() const { return node_registry; }

    /// The current Keeper session of the server.
    zkutil::ZooKeeperPtr getZooKeeper() const;

    /// A `ZooKeeperWithFaultInjection` wrapper configured from `query_context` (or the global context).
    ZooKeeperWithFaultInjectionPtr getZooKeeperWithFaultInjection(
        const ContextPtr & query_context, const String & name, LoggerPtr logger, bool is_insert = false) const;

    /// Throws `ABORTED` once a heartbeat found that this process is a zombie (protocol section 11.1): another
    /// process took over the node ID, or the node record was removed. A zombie stops all catalog work.
    void checkNotZombie() const;

    /// Creates the root-level nodes of the catalog if they do not exist (`M-BOOTSTRAP`, idempotent).
    static void bootstrap(const ZooKeeperGetter & get_zookeeper, const String & root, size_t max_retries = 10);
    static void bootstrap(zkutil::ZooKeeper & zookeeper, const String & root);

private:
    CatalogNode(ContextPtr global_context_, String root_, String node_id_);

    void heartbeat();

    const ContextPtr global_context;
    const String catalog_root;
    NodeRegistry node_registry;
    LoggerPtr log;
    std::atomic<bool> zombie{false};
    /// Declared last: it is deactivated first in the destructor, before the members it uses.
    BackgroundSchedulePoolTaskHolder heartbeat_task;
};

using CatalogNodePtr = std::shared_ptr<CatalogNode>;

}
