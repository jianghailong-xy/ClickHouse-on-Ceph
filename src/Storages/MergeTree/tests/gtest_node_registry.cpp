#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperArgs.h>

#include <gtest/gtest.h>

using namespace DB;
using namespace DB::SharedCatalog;

namespace
{

const String ROOT = "/scmt";

zkutil::ZooKeeper::Ptr makeZooKeeper()
{
    zkutil::ZooKeeperArgs args;
    args.implementation = "testkeeper";
    auto zk = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(args);
    zk->createAncestors(ROOT + "/nodes/x");
    return zk;
}

NodeRegistry makeRegistry(const String & node, const String & process)
{
    return NodeRegistry(ROOT, node, process, "host", "worker");
}

Coordination::Stat statOf(zkutil::ZooKeeper & zk, const String & path)
{
    Coordination::Stat stat;
    zk.get(path, &stat);
    return stat;
}

}

/// M-NODE-START: create with incarnation 1 and the `attempts` container in one `multi`.
TEST(NodeRegistry, StartCreates)
{
    auto zk = makeZooKeeper();
    auto registry = makeRegistry("n1", "p1");
    registry.start(*zk);
    EXPECT_EQ(registry.incarnation(), UInt64{1});
    EXPECT_TRUE(zk->exists(ROOT + "/nodes/n1/attempts"));
    auto record = NodeRecord::parse(zk->get(ROOT + "/nodes/n1"));
    EXPECT_EQ(record.incarnation, UInt64{1});
    EXPECT_EQ(record.process, "p1");
}

/// M-NODE-START after a restart: a new process increments the incarnation; the process ID changes.
TEST(NodeRegistry, RestartIncrementsIncarnation)
{
    auto zk = makeZooKeeper();
    auto first = makeRegistry("n1", "p1");
    first.start(*zk);
    auto second = makeRegistry("n1", "p2");
    second.start(*zk);
    EXPECT_EQ(second.incarnation(), UInt64{2});
    auto third = makeRegistry("n1", "p3");
    third.start(*zk);
    EXPECT_EQ(third.incarnation(), UInt64{3});
    EXPECT_EQ(NodeRecord::parse(zk->get(ROOT + "/nodes/n1")).process, "p3");
}

/// Unknown outcome: the write of this very process already applied; start adopts it and does not increment again.
TEST(NodeRegistry, StartAdoptsOwnAppliedWrite)
{
    auto zk = makeZooKeeper();
    auto first = makeRegistry("n1", "p1");
    first.start(*zk);
    auto second = makeRegistry("n1", "p2");
    second.start(*zk);
    auto retry = makeRegistry("n1", "p2"); /// the same process retries after a lost response
    retry.start(*zk);
    EXPECT_EQ(retry.incarnation(), UInt64{2});
    EXPECT_EQ(NodeRecord::parse(zk->get(ROOT + "/nodes/n1")).incarnation, UInt64{2});
    retry.heartbeat(*zk); /// the adopted version is usable
}

/// M-NODE-HEARTBEAT: a versioned set that does not change the data and moves the version (mtime).
TEST(NodeRegistry, HeartbeatBumpsVersionKeepsData)
{
    auto zk = makeZooKeeper();
    auto registry = makeRegistry("n1", "p1");
    registry.start(*zk);
    String before = zk->get(ROOT + "/nodes/n1");
    auto v0 = statOf(*zk, ROOT + "/nodes/n1").version;
    registry.heartbeat(*zk);
    registry.heartbeat(*zk);
    EXPECT_EQ(zk->get(ROOT + "/nodes/n1"), before);
    EXPECT_EQ(statOf(*zk, ROOT + "/nodes/n1").version, v0 + 2);
}

/// M-NODE-HEARTBEAT: an earlier heartbeat applied with its response lost (version moved, our process ID in the node).
TEST(NodeRegistry, HeartbeatAdoptsVersionOfOwnLostWrite)
{
    auto zk = makeZooKeeper();
    auto registry = makeRegistry("n1", "p1");
    registry.start(*zk);
    zk->set(ROOT + "/nodes/n1", zk->get(ROOT + "/nodes/n1")); /// a heartbeat the registry did not see
    registry.heartbeat(*zk);
    registry.heartbeat(*zk);
}

/// M-NODE-HEARTBEAT: another process ID in the node, or no node, means a zombie.
TEST(NodeRegistry, HeartbeatZombie)
{
    auto zk = makeZooKeeper();
    auto old_process = makeRegistry("n1", "p1");
    old_process.start(*zk);
    auto new_process = makeRegistry("n1", "p2");
    new_process.start(*zk);
    EXPECT_THROW(old_process.heartbeat(*zk), Exception);
    new_process.remove(*zk);
    EXPECT_THROW(new_process.heartbeat(*zk), Exception);
}

/// M-NODE-START over a record with a higher incarnation (left by another process): the new start takes over with incarnation + 1.
TEST(NodeRegistry, StartTakesOverHigherIncarnation)
{
    auto zk = makeZooKeeper();
    auto a = makeRegistry("n1", "p1");
    a.start(*zk);
    /// Simulate the race: between our read and write another process raised the incarnation.
    NodeRecord other;
    other.incarnation = 5;
    other.process = "other";
    zk->set(ROOT + "/nodes/n1", other.serialize());
    /// A new start sees incarnation 5 and takes over (restart semantics); concurrency is only detectable by the failure path,
    /// which the Keeper cannot be forced into here, so assert the takeover result.
    auto b = makeRegistry("n1", "p2");
    b.start(*zk);
    EXPECT_EQ(b.incarnation(), UInt64{6});
}

/// M-NODE-REMOVE: removes `attempts` and the node; refuses with attempts left.
TEST(NodeRegistry, Remove)
{
    auto zk = makeZooKeeper();
    auto registry = makeRegistry("n1", "p1");
    registry.start(*zk);
    zk->create(ROOT + "/nodes/n1/attempts/b1", "", zkutil::CreateMode::Persistent);
    EXPECT_ANY_THROW(registry.remove(*zk));
    EXPECT_TRUE(zk->exists(ROOT + "/nodes/n1"));
    zk->remove(ROOT + "/nodes/n1/attempts/b1");
    registry.remove(*zk);
    EXPECT_FALSE(zk->exists(ROOT + "/nodes/n1"));
}

/// Liveness (protocol 8.4) in Keeper time: all times are the Keeper mtimes passed in, never the local clock.
TEST(NodeRegistry, OwnerLiveness)
{
    NodeRecord record;
    record.incarnation = 3;
    record.process = "p";
    NodeOwner owner{"n1", 3, "p"};
    const Int64 timeout = 1000;

    EXPECT_FALSE(NodeRegistry::isOwnerDead(record, 10000, owner, 10000, timeout));
    EXPECT_FALSE(NodeRegistry::isOwnerDead(record, 10000, owner, 11000, timeout)); /// exactly at the timeout
    EXPECT_TRUE(NodeRegistry::isOwnerDead(record, 10000, owner, 11001, timeout));  /// heartbeat older than the timeout
    EXPECT_FALSE(NodeRegistry::isOwnerDead(record, 10000, owner, 9000, timeout));  /// clock behind the heartbeat: alive

    NodeOwner other_incarnation{"n1", 2, "p"};
    EXPECT_TRUE(NodeRegistry::isOwnerDead(record, 10000, other_incarnation, 10000, timeout));
    NodeOwner other_process{"n1", 3, "q"};
    EXPECT_TRUE(NodeRegistry::isOwnerDead(record, 10000, other_process, 10000, timeout));
    EXPECT_TRUE(NodeRegistry::isOwnerDead(std::nullopt, 0, owner, 10000, timeout)); /// removed node
}

/// The Keeper-backed verdict: node `mtime` against the `gc/clock` mtime passed in; the local clock is not consulted.
TEST(NodeRegistry, OwnerLivenessFromKeeper)
{
    auto zk = makeZooKeeper();
    auto registry = makeRegistry("n1", "p1");
    registry.start(*zk);
    Int64 heartbeat_mtime = statOf(*zk, ROOT + "/nodes/n1").mtime;

    EXPECT_FALSE(NodeRegistry::isOwnerDead(*zk, ROOT, registry.owner(), heartbeat_mtime + 500, 1000));
    EXPECT_TRUE(NodeRegistry::isOwnerDead(*zk, ROOT, registry.owner(), heartbeat_mtime + 5000, 1000));
    /// Far in the future of the local clock but Keeper clock close to the heartbeat: alive.
    EXPECT_FALSE(NodeRegistry::isOwnerDead(*zk, ROOT, registry.owner(), heartbeat_mtime, 1000));
    NodeOwner stale{"n1", 1, "old"};
    EXPECT_TRUE(NodeRegistry::isOwnerDead(*zk, ROOT, stale, heartbeat_mtime, 1000));
    NodeOwner missing{"nX", 1, "p"};
    EXPECT_TRUE(NodeRegistry::isOwnerDead(*zk, ROOT, missing, heartbeat_mtime, 1000));
}
