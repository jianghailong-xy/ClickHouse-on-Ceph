/// `SharedCatalogMergeTree` on a Keeper without an optional feature: a catalog write that needs the feature fails at once
/// with an exception that names it, and the request is never sent. Keeper would drop the session on such a request,
/// which is an unknown outcome for the issuer, so a commit would be retried until its attempts run out.

#include <gtest/gtest.h>

#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/GarbageCollector.h>
#include <Storages/MergeTree/SharedCatalog/InsertCommit.h>
#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>
#include <Storages/MergeTree/tests/scmt_test_keeper.h>
#include <Storages/MergeTree/tests/scmt_test_operations.h>

#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <base/EnumReflection.h>

using namespace DB;
using namespace DB::SharedCatalog;
using namespace scmt_test;

namespace DB::ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

/// `fn` fails with `SUPPORT_IS_DISABLED` and names `feature`.
template <typename Fn>
void expectMissingFeature(KeeperFeatureFlag feature, Fn && fn)
{
    const String name(magic_enum::enum_name(feature));
    try
    {
        fn();
        ADD_FAILURE() << "No exception without the Keeper feature " << name;
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::SUPPORT_IS_DISABLED) << e.message();
        EXPECT_NE(e.message().find("`" + name + "`"), String::npos) << e.message();
    }
}

struct FeaturesEnv
{
    SharedKeeperHarness harness;
    const String root = harness.catalog_root;
    const CatalogTablePaths & paths = harness.table_paths;
    NodeRegistry registry{root, "node-1", "process-1", "host", "query"};
    std::unique_ptr<CatalogLogTailer> tailer;

    FeaturesEnv()
    {
        CatalogNode::bootstrap(getter(), root);
        harness.bootstrapTable();
        registry.start(getter());
        tailer = std::make_unique<CatalogLogTailer>(paths, [this] { return harness.newSession().first; });
    }

    ~FeaturesEnv() { FailPointInjection::disableAllFailPoints(); }

    /// A new session per call, as the server reconnects after Keeper dropped the session.
    std::function<ZooKeeperWithFaultInjectionPtr()> getter() const
    {
        return [this] { return std::make_shared<ZooKeeperWithFaultInjection>(harness.newSession().first); };
    }

    Blobset createBlobset() const
    {
        return Blobset::create(*getter()(), root, registry, harness.table_uuid, "insert", "local", "");
    }

    InsertCommitRequest insertRequest(const Blobset & blobset, const String & part_seed, const String & dedup_hash)
    {
        EXPECT_EQ(tailer->syncAndApplyToTip(), CatalogTailerStatus::Running);
        const auto basis = tailer->commitBasis();
        InsertCommitPart part;
        part.record = makePart(part_seed, "0");
        part.record.manifest_blobset = blobset.id();
        part.record.blobsets = {blobset.id()};
        if (!dedup_hash.empty())
            part.dedup_hashes.push_back(dedup_hash);
        return InsertCommitRequest{
            .root = root,
            .paths = paths,
            .blobset = blobset,
            .owner_node = registry.nodeId(),
            .owner_incarnation = registry.incarnation(),
            .basis_position = basis->position,
            .layout_version = basis->layout_version,
            .commit_id = UUIDHelpers::generateV4(),
            .parts = {std::move(part)},
        };
    }

    BlobsetState blobsetState(const Blobset & blobset) const
    {
        return Blobset::parseState(harness.writer_zk->get(CatalogPaths::blobsetPath(root, blobset.id())));
    }

    size_t logEntries() const { return harness.writer_zk->getChildren(paths.log()).size(); }
};

}

/// A catalog node does not start: nothing is written under the catalog root.
TEST(CatalogKeeperFeatures, BootstrapRefusesKeeperWithoutRequiredFeatures)
{
    for (const auto feature : {KeeperFeatureFlag::CHECK_NOT_EXISTS, KeeperFeatureFlag::CREATE_IF_NOT_EXISTS})
    {
        SharedKeeperHarness harness;
        const auto getter = [&] { return std::make_shared<ZooKeeperWithFaultInjection>(harness.newSession().first); };

        harness.features->disable(feature);
        expectMissingFeature(feature, [&] { CatalogNode::bootstrap(getter, harness.catalog_root); });
        EXPECT_FALSE(harness.writer_zk->exists(harness.catalog_root));

        harness.features->enableAll();
        CatalogNode::bootstrap(getter, harness.catalog_root);

        /// Also when another node bootstrapped the catalog before.
        harness.features->disable(feature);
        expectMissingFeature(feature, [&] { CatalogNode::bootstrap(getter, harness.catalog_root); });
        EXPECT_EQ(harness.features->unsupportedRequests(), 0u);
    }
}

/// The session moves to a Keeper without the feature after the node started.
TEST(CatalogKeeperFeatures, DeduplicatedInsert)
{
    FeaturesEnv env;
    const size_t initial_entries = env.logEntries();
    env.harness.features->disable(KeeperFeatureFlag::CREATE_IF_NOT_EXISTS);

    const auto refused = env.createBlobset();
    expectMissingFeature(KeeperFeatureFlag::CREATE_IF_NOT_EXISTS, [&]
    {
        InsertCommit(env.insertRequest(refused, "refused", "hash"), env.getter(), *env.tailer, /*max_retries=*/ 3).run();
    });
    EXPECT_EQ(env.harness.features->unsupportedRequests(), 0u);
    /// The outcome is definitive: the attempt is abandoned and nothing was committed.
    EXPECT_EQ(env.blobsetState(refused), BlobsetState::Abandoned);
    EXPECT_EQ(env.logEntries(), initial_entries);

    /// An insert without deduplication hashes does not need the feature.
    const auto plain = env.createBlobset();
    EXPECT_TRUE(InsertCommit(env.insertRequest(plain, "plain", ""), env.getter(), *env.tailer, 3).run().position);

    /// The refused insert left no deduplication hash: its retry commits once Keeper has the feature.
    env.harness.features->enableAll();
    const auto retried = env.createBlobset();
    const auto result = InsertCommit(env.insertRequest(retried, "retried", "hash"), env.getter(), *env.tailer, 3).run();
    EXPECT_TRUE(result.position);
    EXPECT_EQ(result.attempts, 1u);
    EXPECT_EQ(env.blobsetState(retried), BlobsetState::Committed);
}

/// The outcome of the first attempt is unknown, and the next session has no such feature: the owner abandons the blobset,
/// which makes the outcome definitive, and reports the feature.
TEST(CatalogKeeperFeatures, InsertAfterUnknownOutcome)
{
    FeaturesEnv env;
    const size_t initial_entries = env.logEntries();
    const auto blobset = env.createBlobset();
    auto request = env.insertRequest(blobset, "part", "hash");

    FailPointInjection::enableFailPoint("scmt_m_insert_before");
    size_t sessions = 0;
    const auto get_zookeeper = [&]
    {
        if (++sessions == 2)
            env.harness.features->disable(KeeperFeatureFlag::CREATE_IF_NOT_EXISTS);
        return env.getter()();
    };
    expectMissingFeature(KeeperFeatureFlag::CREATE_IF_NOT_EXISTS, [&]
    {
        InsertCommit(std::move(request), get_zookeeper, *env.tailer, /*max_retries=*/ 3).run();
    });
    EXPECT_EQ(env.harness.features->unsupportedRequests(), 0u);
    EXPECT_EQ(env.blobsetState(blobset), BlobsetState::Abandoned);
    EXPECT_EQ(env.logEntries(), initial_entries);
}

TEST(CatalogKeeperFeatures, GarbageCollectorRound)
{
    FeaturesEnv env;
    TempDirGuard dir("scmt_features");
    const auto object_storage = std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("test_disk", dir.path.string(), false));
    const BlobsetStorage storage{object_storage, createPlainCatalogMetaStore(object_storage, "scmt/")};
    GarbageCollectorSettings settings;
    settings.interval_ms = 0;
    /// One session, as the leader's candidate is ephemeral.
    auto session = std::make_shared<ZooKeeperWithFaultInjection>(env.harness.newSession().first);
    GarbageCollector gc(env.root, env.registry.owner(), [session] { return session; },
        [&](const String &, const String &) { return storage; }, [&](const String &) { return storage; }, settings, getLogger("CatalogKeeperFeatures"), testDeduplicationWindow);

    const auto before = gc.runRound();
    ASSERT_TRUE(before.leader);
    EXPECT_EQ(before.errors, 0u);

    env.harness.features->disable(KeeperFeatureFlag::CHECK_NOT_EXISTS);
    expectMissingFeature(KeeperFeatureFlag::CHECK_NOT_EXISTS, [&] { gc.runRound(); });
    EXPECT_EQ(env.harness.features->unsupportedRequests(), 0u);
    EXPECT_FALSE(session->expired());

    /// The refused round wrote nothing: the next one takes the next generation.
    env.harness.features->enableAll();
    const auto after = gc.runRound();
    EXPECT_TRUE(after.leader);
    EXPECT_EQ(after.errors, 0u);
    EXPECT_EQ(after.generation, before.generation + 1);
}

/// Every catalog `multi` goes through `catalogTryMulti` or `catalogMulti`, which check each kind of request that needs an
/// optional feature.
TEST(CatalogKeeperFeatures, EveryOptionalRequestOfMulti)
{
    auto remove_recursive = std::make_shared<Coordination::RemoveRecursiveRequest>();
    remove_recursive->path = "/a";
    const std::pair<KeeperFeatureFlag, Coordination::RequestPtr> requests[] = {
        {KeeperFeatureFlag::CREATE_IF_NOT_EXISTS, zkutil::makeCreateRequest("/a", "", zkutil::CreateMode::Persistent, /*ignore_if_exists=*/ true)},
        {KeeperFeatureFlag::CHECK_NOT_EXISTS, zkutil::makeCheckRequest("/a", -1, /*not_exists=*/ true)},
        {KeeperFeatureFlag::CHECK_STAT, zkutil::makeCheckRequest("/a", -1, /*not_exists=*/ false, Coordination::Stat{})},
        {KeeperFeatureFlag::TRY_REMOVE, zkutil::makeRemoveRequest("/a", -1, /*try_remove=*/ true)},
        {KeeperFeatureFlag::REMOVE_RECURSIVE, remove_recursive},
    };
    for (const auto & [feature, request] : requests)
    {
        SharedKeeperHarness harness;
        ZooKeeperWithFaultInjection zk(harness.newSession().first);
        harness.features->disable(feature);
        const Coordination::Requests ops{zkutil::makeCreateRequest("/b", "", zkutil::CreateMode::Persistent), request};
        Coordination::Responses responses;
        expectMissingFeature(feature, [&] { catalogTryMulti(CatalogWriteId::MInsert, zk, ops, responses); });
        expectMissingFeature(feature, [&] { catalogMulti(CatalogWriteId::MInsert, zk, ops); });
        EXPECT_EQ(harness.features->unsupportedRequests(), 0u);
        EXPECT_FALSE(zk.expired());

        /// The same requests without the optional variant need no feature.
        const Coordination::Requests plain{ops.front(), zkutil::makeCheckRequest("/b", 0)};
        EXPECT_EQ(catalogTryMulti(CatalogWriteId::MInsert, zk, plain, responses), Coordination::Error::ZOK);
    }
}
