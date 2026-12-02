#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>

#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/classification.hpp>

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ABORTED;
    extern const int CORRUPTED_DATA;
}
}

namespace DB::SharedCatalog
{

String NodeRecord::serialize() const
{
    return "format version: 1\nincarnation: " + std::to_string(incarnation) + "\nprocess: " + process + "\nhost: " + host
        + "\nrole: " + role + "\n";
}

NodeRecord NodeRecord::parse(const String & data)
{
    NodeRecord result;
    bool has_incarnation = false;
    bool has_process = false;

    std::vector<String> lines;
    boost::split(lines, data, boost::is_any_of("\n"));
    for (const auto & line : lines)
    {
        auto pos = line.find(": ");
        if (pos == String::npos)
            continue;
        String key = line.substr(0, pos);
        String value = line.substr(pos + 2);
        if (key == "incarnation")
        {
            result.incarnation = std::stoull(value);
            has_incarnation = true;
        }
        else if (key == "process")
        {
            result.process = value;
            has_process = true;
        }
        else if (key == "host")
            result.host = value;
        else if (key == "role")
            result.role = value;
    }
    if (!has_incarnation || !has_process)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Malformed node record: `{}`", data);
    return result;
}

NodeRegistry::NodeRegistry(String root_, String node_id_, String process_, String host_, String role_)
    : root(std::move(root_)), node_id(std::move(node_id_)), host(std::move(host_)), role(std::move(role_))
{
    record.process = std::move(process_);
    record.host = host;
    record.role = role;
}

std::optional<NodeRecord> NodeRegistry::readAfterSync(zkutil::ZooKeeper & zookeeper, Coordination::Stat & stat) const
{
    zookeeper.sync(nodePath());
    String data;
    if (!zookeeper.tryGet(nodePath(), data, &stat))
        return std::nullopt;
    return NodeRecord::parse(data);
}

void NodeRegistry::start(zkutil::ZooKeeper & zookeeper)
{
    const String path = nodePath();
    String process = record.process;

    for (;;)
    {
        Coordination::Stat stat;
        String data;
        NodeRecord candidate = record;

        if (!zookeeper.tryGet(path, data, &stat))
        {
            candidate.incarnation = 1;
            Coordination::Requests ops;
            /// `nodes` is created by the bootstrap; the attempts container is created with the node.
            ops.emplace_back(zkutil::makeCreateRequest(path, candidate.serialize(), zkutil::CreateMode::Persistent));
            ops.emplace_back(zkutil::makeCreateRequest(path + "/attempts", "", zkutil::CreateMode::Persistent));
            Coordination::Responses responses;
            auto code = zookeeper.tryMulti(ops, responses);
            if (code == Coordination::Error::ZOK)
            {
                record = candidate;
                version = 0;
                return;
            }
            /// Unknown outcome or a conflict: read after `sync` and decide below.
        }
        else
        {
            auto previous = NodeRecord::parse(data);
            if (previous.process == process)
            {
                /// A write of this very process already applied (the response of an earlier attempt was lost): adopt it.
                record = previous;
                version = stat.version;
                return;
            }
            candidate.incarnation = previous.incarnation + 1;
            auto code = zookeeper.trySet(path, candidate.serialize(), stat.version, &stat);
            if (code == Coordination::Error::ZOK)
            {
                record = candidate;
                version = stat.version;
                return;
            }
            if (code != Coordination::Error::ZBADVERSION && !Coordination::isHardwareError(code))
                throw zkutil::KeeperException::fromPath(code, path);
        }

        Coordination::Stat after_stat;
        auto current = readAfterSync(zookeeper, after_stat);
        if (!current)
            continue;
        if (current->process == process)
        {
            /// Our write applied and its response was lost.
            record = *current;
            version = after_stat.version;
            return;
        }
        /// Another process ID: either a late heartbeat of the previous process moved the version (retry), or another
        /// process with this node ID started concurrently (the incarnation is higher than we saw).
        if (!data.empty() && current->incarnation == NodeRecord::parse(data).incarnation)
            continue;
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Another process {} with the node ID `{}` started concurrently (incarnation {}); node IDs must be unique",
            current->process, node_id, current->incarnation);
    }
}

void NodeRegistry::heartbeat(zkutil::ZooKeeper & zookeeper)
{
    const String path = nodePath();
    Coordination::Stat stat;
    auto code = zookeeper.trySet(path, record.serialize(), version, &stat);
    if (code == Coordination::Error::ZOK)
    {
        version = stat.version;
        return;
    }
    if (code != Coordination::Error::ZBADVERSION && !Coordination::isHardwareError(code))
    {
        if (code == Coordination::Error::ZNONODE)
            throw Exception(ErrorCodes::ABORTED, "The node `{}` was removed: this process is a zombie", path);
        throw zkutil::KeeperException::fromPath(code, path);
    }

    auto current = readAfterSync(zookeeper, stat);
    if (!current)
        throw Exception(ErrorCodes::ABORTED, "The node `{}` was removed: this process is a zombie", path);
    if (current->process != record.process)
        throw Exception(ErrorCodes::ABORTED, "The node `{}` is owned by process {}: this process is a zombie", path, current->process);
    /// An earlier heartbeat applied with its response lost: adopt the version.
    version = stat.version;
}

void NodeRegistry::remove(zkutil::ZooKeeper & zookeeper)
{
    const String path = nodePath();
    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeRemoveRequest(path + "/attempts", -1));
    ops.emplace_back(zkutil::makeRemoveRequest(path, version));
    Coordination::Responses responses;
    auto code = zookeeper.tryMulti(ops, responses);
    if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNONODE)
        throw zkutil::KeeperException::fromPath(code, path);
}

bool NodeRegistry::isOwnerDead(
    const std::optional<NodeRecord> & current, Int64 node_mtime_ms, const NodeOwner & owner, Int64 clock_mtime_ms, Int64 timeout_ms)
{
    if (!current)
        return true;
    if (current->incarnation != owner.incarnation || current->process != owner.process)
        return true;
    return clock_mtime_ms - node_mtime_ms > timeout_ms;
}

bool NodeRegistry::isOwnerDead(
    zkutil::ZooKeeper & zookeeper, const String & root, const NodeOwner & owner, Int64 clock_mtime_ms, Int64 timeout_ms)
{
    Coordination::Stat stat;
    String data;
    std::optional<NodeRecord> current;
    if (zookeeper.tryGet(root + "/nodes/" + owner.node, data, &stat))
        current = NodeRecord::parse(data);
    return isOwnerDead(current, stat.mtime, owner, clock_mtime_ms, timeout_ms);
}

}
