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
///         <reader_position_update_interval_ms>30000</reader_position_update_interval_ms>
///     </shared_catalog>
///
/// `reader_position_update_interval_ms` is the interval of the batched `M-READER-UPDATE` of protocol section 10.4.1
/// (the decision of `P0.7`), for all tables of the node.
class ReaderRegistry;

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

    /// The node's reader registry (work item `P1.12`): one thread that writes the reader positions of every table on
    /// the node and runs the upkeep of their registrations. Tables add their registration at startup.
    ReaderRegistry & readerRegistry() const { return *reader_registry; }

    /// Creates the root-level nodes of the catalog if they do not exist (`M-BOOTSTRAP`, idempotent).
    static void bootstrap(const ZooKeeperGetter & get_zookeeper, const String & root, size_t max_retries = 10);
    static void bootstrap(zkutil::ZooKeeper & zookeeper, const String & root);

private:
    CatalogNode(ContextPtr global_context_, String root_, String node_id_, UInt64 reader_position_update_interval_ms);

    void heartbeat();

    const ContextPtr global_context;
    const String catalog_root;
    NodeRegistry node_registry;
    LoggerPtr log;
    std::atomic<bool> zombie{false};
    std::unique_ptr<ReaderRegistry> reader_registry;
    /// Declared last: it is deactivated first in the destructor, before the members it uses.
    BackgroundSchedulePoolTaskHolder heartbeat_task;
};

using CatalogNodePtr = std::shared_ptr<CatalogNode>;

}
