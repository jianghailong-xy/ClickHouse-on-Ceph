#pragma once

#include <Common/ZooKeeper/ZooKeeper.h>
#include <base/types.h>

#include <optional>

namespace DB::SharedCatalog
{

/// The content of `nodes/<node_id>` (protocol section 11.1). The heartbeat is the `mtime` of the node, not a field.
struct NodeRecord
{
    UInt64 incarnation = 0;
    String process;
    String host;
    String role;

    String serialize() const;
    static NodeRecord parse(const String & data);
};

/// The owner of a blobset, an operation or an assignment: node ID, incarnation and process ID (protocol section 3).
struct NodeOwner
{
    String node;
    UInt64 incarnation = 0;
    String process;
};

/// The node registry of one catalog deployment (design section 5.6, protocol section 11.1):
/// `M-NODE-START`, `M-NODE-HEARTBEAT`, `M-NODE-REMOVE`, and the evaluation of owner liveness (protocol section 8.4)
/// in Keeper time. All methods take the Keeper session as an argument, because the caller owns its reconnects.
class NodeRegistry
{
public:
    /// `root` is the catalog root in Keeper (for example `/clickhouse/scmt`), `process` is a random ID chosen at every start.
    NodeRegistry(String root_, String node_id_, String process_, String host_, String role_);

    /// `M-NODE-START`. Creates the node with incarnation 1 or increments the incarnation.
    /// Throws `BAD_ARGUMENTS` if another process with the same node ID started concurrently.
    void start(zkutil::ZooKeeper & zookeeper);

    /// `M-NODE-HEARTBEAT`. A versioned `set` that does not change the data, which refreshes `mtime`.
    /// Throws `ABORTED` if this process is a zombie (another process ID in the node, or the node was removed).
    void heartbeat(zkutil::ZooKeeper & zookeeper);

    /// `M-NODE-REMOVE`. Only with no attempts left; `ZNOTEMPTY` is thrown otherwise.
    void remove(zkutil::ZooKeeper & zookeeper);

    UInt64 incarnation() const { return record.incarnation; }
    const String & nodeId() const { return node_id; }
    const String & processId() const { return record.process; }
    NodeOwner owner() const { return {node_id, record.incarnation, record.process}; }
    String nodePath() const { return root + "/nodes/" + node_id; }

    /// The owner is dead if the node does not exist, its incarnation or process ID differs, or its heartbeat is older
    /// than `timeout_ms` relative to the Keeper time `clock_mtime_ms` (the `mtime` of `gc/clock`, set by GC).
    /// Never uses the local clock.
    static bool isOwnerDead(zkutil::ZooKeeper & zookeeper, const String & root, const NodeOwner & owner, Int64 clock_mtime_ms, Int64 timeout_ms);

    /// The pure part of the verdict, for tests.
    static bool isOwnerDead(const std::optional<NodeRecord> & current, Int64 node_mtime_ms, const NodeOwner & owner, Int64 clock_mtime_ms, Int64 timeout_ms);

private:
    /// Reads the node after `sync`.
    std::optional<NodeRecord> readAfterSync(zkutil::ZooKeeper & zookeeper, Coordination::Stat & stat) const;

    const String root;
    const String node_id;
    const String host;
    const String role;
    NodeRecord record;
    int32_t version = -1;
};

}
