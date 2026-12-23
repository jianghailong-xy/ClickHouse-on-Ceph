#include <Storages/MergeTree/SharedCatalog/CatalogAttachments.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/TableLifecycle.h>
#include <Storages/MergeTree/tests/scmt_test_keeper.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>

#include <gtest/gtest.h>

#include <functional>

/// Tests of the order of `DROP` and `UNDROP` in the shared catalog, `T/dropped` (work items `P1.15`, `P1.19`; protocol
/// section 11.4). The order is fail-closed: a write without a DDL entry never replaces a state that an entry of a
/// `Replicated` database recorded, so that a drop that is local to one node cannot mark a table `dropped` that the DDL
/// log keeps `live`, and GC never purges it. The paths that reach these writes from SQL are covered by the stateless test
/// `06002_scmt_replicated_database` and the integration test `test_scmt_replicated_database`; a `live` state tagged with
/// an entry cannot be reached from SQL yet (`UNDROP` is refused in a `Replicated` database), so it is tested here.

namespace DB::ErrorCodes
{
    extern const int UNKNOWN_DATABASE;
    extern const int UNKNOWN_TABLE;
}

using namespace scmt_test;

namespace
{

struct LifecycleEnv
{
    SharedKeeperHarness harness;
    const CatalogTablePaths & paths = harness.table_paths;
    LoggerPtr log = getLogger("TableLifecycleTest");

    LifecycleEnv() { harness.bootstrapTable(); }

    TableLifecycle::ZooKeeperGetter getter() const
    {
        auto session = harness.writer_zk;
        return [session] { return std::make_shared<ZooKeeperWithFaultInjection>(session); };
    }

    void setState(CatalogTableDropState state, const String & entry) const
    {
        const String data = CatalogDroppedRecord{state, entry}.serialize();
        if (harness.writer_zk->exists(paths.dropped()))
            harness.writer_zk->set(paths.dropped(), data);
        else
            harness.writer_zk->create(paths.dropped(), data, zkutil::CreateMode::Persistent);
    }

    CatalogDroppedRecord state() const { return CatalogDroppedRecord::parse(harness.writer_zk->get(paths.dropped())); }

    void drop(const String & entry) const { TableLifecycle::markDropped(getter(), paths, entry, /*max_retries=*/ 3, log); }
    void undrop(const String & entry) const { TableLifecycle::markUndropped(getter(), paths, entry, /*max_retries=*/ 3, log); }

    void attach(const String & owner, const std::function<bool()> & can_register = {}) const
    {
        CatalogAttachments::registerAttachment(getter(), paths, owner, can_register, /*max_retries=*/ 3, log);
    }
    void checkAttachment(const String & owner) const
    {
        CatalogAttachments::checkAttachment(getter(), paths, owner, /*max_retries=*/ 3, log);
    }
    void move(const String & from_owner, const String & to_owner) const
    {
        CatalogAttachments::moveAttachment(getter(), paths, from_owner, to_owner, /*max_retries=*/ 3, log);
    }
    void dropAttachment(const String & owner) const
    {
        CatalogAttachments::dropAttachmentAndMarkDropped(getter(), paths, owner, /*entry=*/ "", /*max_retries=*/ 3, log);
    }
    bool dropAttachmentOfDatabase(const String & owner, const std::function<bool()> & is_still_dropped = [] { return true; }) const
    {
        return CatalogAttachments::dropAttachmentOfDroppedDatabase(getter(), paths, owner, is_still_dropped, /*max_retries=*/ 3, log);
    }
    bool hasDropRecord() const { return harness.writer_zk->exists(paths.dropped()); }
    bool ownerExists(const String & owner) const
    {
        return harness.writer_zk->exists(CatalogAttachments::ownerPath(paths.root, owner));
    }
};

const String Q3 = "query-0000000003";
const String Q5 = "query-0000000005";
const String Q7 = "query-0000000007";

}

/// Only a write that is known to be newer replaces a recorded state.
TEST(CatalogTableLifecycle, EntryOrderIsFailClosed)
{
    using TableLifecycle::entryIsNewer;
    /// Local DDL over local DDL, and an entry of the DDL log over local DDL.
    EXPECT_TRUE(entryIsNewer("", ""));
    EXPECT_TRUE(entryIsNewer("", Q5));
    /// Entries of the DDL log by their sequence numbers.
    EXPECT_TRUE(entryIsNewer(Q5, Q7));
    EXPECT_FALSE(entryIsNewer(Q5, Q5));
    EXPECT_FALSE(entryIsNewer(Q7, Q5));
    /// Sequence numbers are compared as numbers, never as names (protocol section 3.1).
    EXPECT_TRUE(entryIsNewer("query-9999999999", "query-10000000000"));
    /// A write without an entry never replaces an entry.
    EXPECT_FALSE(entryIsNewer(Q5, ""));
    /// An entry that does not parse is newer than nothing, and nothing is newer than it.
    EXPECT_FALSE(entryIsNewer("", "query-x"));
    EXPECT_FALSE(entryIsNewer(Q5, "queue-0000000007"));
    EXPECT_FALSE(entryIsNewer("query-x", Q7));
}

/// `M-TABLE-DROP` without an entry, as a drop that is local to a node made before `P1.19`, leaves a table that an
/// entry made `live` alone; a newer entry drops it, an older one does not.
TEST(CatalogTableLifecycle, DropKeepsTableLiveByNewerOrUnorderedEntry)
{
    LifecycleEnv env;
    env.setState(CatalogTableDropState::Live, Q5);

    env.drop("");
    EXPECT_EQ(env.state(), (CatalogDroppedRecord{CatalogTableDropState::Live, Q5}));
    env.drop("query-x");
    EXPECT_EQ(env.state(), (CatalogDroppedRecord{CatalogTableDropState::Live, Q5}));
    env.drop(Q3);
    EXPECT_EQ(env.state(), (CatalogDroppedRecord{CatalogTableDropState::Live, Q5}));

    env.drop(Q7);
    EXPECT_EQ(env.state(), (CatalogDroppedRecord{CatalogTableDropState::Dropped, Q7}));
}

/// Local DDL keeps working as in `P1.15`: without entries, every `DROP` and `UNDROP` applies.
TEST(CatalogTableLifecycle, LocalDdlAppliesOverLocalDdl)
{
    LifecycleEnv env;
    env.drop("");
    EXPECT_EQ(env.state(), (CatalogDroppedRecord{CatalogTableDropState::Dropped, ""}));
    env.undrop("");
    EXPECT_EQ(env.state(), (CatalogDroppedRecord{CatalogTableDropState::Live, ""}));
    env.drop("");
    EXPECT_EQ(env.state(), (CatalogDroppedRecord{CatalogTableDropState::Dropped, ""}));
    /// An entry of the DDL log applies over local DDL.
    env.undrop(Q5);
    EXPECT_EQ(env.state(), (CatalogDroppedRecord{CatalogTableDropState::Live, Q5}));
}

/// `M-TABLE-UNDROP` that cannot be ordered against the `DROP` that an entry recorded fails, and the table stays
/// `dropped`: it must not report a table restored that GC then purges. A late `UNDROP` of the DDL log is a no-op.
TEST(CatalogTableLifecycle, UndropFailsAgainstUnorderedDrop)
{
    LifecycleEnv env;
    env.setState(CatalogTableDropState::Dropped, Q5);

    EXPECT_EQ(errorCodeOf([&] { env.undrop(""); }), ErrorCodes::UNKNOWN_TABLE);
    EXPECT_EQ(env.state(), (CatalogDroppedRecord{CatalogTableDropState::Dropped, Q5}));
    EXPECT_EQ(errorCodeOf([&] { env.undrop("query-x"); }), ErrorCodes::UNKNOWN_TABLE);
    EXPECT_EQ(env.state(), (CatalogDroppedRecord{CatalogTableDropState::Dropped, Q5}));

    env.undrop(Q3);
    EXPECT_EQ(env.state(), (CatalogDroppedRecord{CatalogTableDropState::Dropped, Q5}));

    env.undrop(Q7);
    EXPECT_EQ(env.state(), (CatalogDroppedRecord{CatalogTableDropState::Live, Q7}));
}

TEST(CatalogAttachments, OnlyTheLastOwnerMarksDropped)
{
    LifecycleEnv env;
    const String owner_a = "replicated::/databases/a";
    const String owner_b = "database:01234567-89ab-cdef-0123-456789abcdef";
    env.attach(owner_a);
    env.attach(owner_b);

    env.dropAttachment(owner_a);
    EXPECT_FALSE(env.hasDropRecord());
    EXPECT_FALSE(env.ownerExists(owner_a));
    EXPECT_TRUE(env.ownerExists(owner_b));

    env.attach(owner_a);
    env.dropAttachment(owner_b);
    EXPECT_FALSE(env.hasDropRecord());
    EXPECT_TRUE(env.ownerExists(owner_a));
    EXPECT_FALSE(env.ownerExists(owner_b));

    env.dropAttachment(owner_a);
    ASSERT_TRUE(env.hasDropRecord());
    EXPECT_EQ(env.state(), (CatalogDroppedRecord{CatalogTableDropState::Dropped, ""}));
    EXPECT_FALSE(env.ownerExists(owner_a));
    EXPECT_EQ(errorCodeOf([&] { env.attach(owner_b); }), ErrorCodes::UNKNOWN_TABLE);
}

TEST(CatalogAttachments, MoveTransfersOwnerBeforeDrop)
{
    LifecycleEnv env;
    const String owner_a = "database:01234567-89ab-cdef-0123-456789abcdef";
    const String owner_b = "database:fedcba98-7654-3210-fedc-ba9876543210";
    env.attach(owner_a);

    env.move(owner_a, owner_b);
    EXPECT_FALSE(env.ownerExists(owner_a));
    EXPECT_TRUE(env.ownerExists(owner_b));
    EXPECT_FALSE(env.hasDropRecord());

    env.dropAttachment(owner_a);
    EXPECT_FALSE(env.hasDropRecord());
    env.dropAttachment(owner_b);
    ASSERT_TRUE(env.hasDropRecord());
    EXPECT_EQ(env.state(), (CatalogDroppedRecord{CatalogTableDropState::Dropped, ""}));
    EXPECT_FALSE(env.ownerExists(owner_b));
}

TEST(CatalogAttachments, CompetingDropPreventsMove)
{
    LifecycleEnv env;
    const String owner_a = "database:01234567-89ab-cdef-0123-456789abcdef";
    const String owner_b = "database:fedcba98-7654-3210-fedc-ba9876543210";
    env.attach(owner_a);

    bool injected = false;
    env.harness.writer_control->on_multi = [&](std::span<const Coordination::RequestPtr> requests) -> std::optional<Coordination::Error>
    {
        if (injected || std::ranges::none_of(requests, [&](const auto & request) { return request->getPath() == CatalogAttachments::ownerPath(env.paths.root, owner_b); }))
            return std::nullopt;
        injected = true;
        env.harness.writer_control->on_multi = {};
        env.dropAttachment(owner_a);
        return std::nullopt;
    };

    EXPECT_EQ(errorCodeOf([&] { env.move(owner_a, owner_b); }), ErrorCodes::UNKNOWN_TABLE);
    env.harness.writer_control->on_multi = {};
    EXPECT_TRUE(injected);
    ASSERT_TRUE(env.hasDropRecord());
    EXPECT_EQ(env.state(), (CatalogDroppedRecord{CatalogTableDropState::Dropped, ""}));
    EXPECT_FALSE(env.ownerExists(owner_a));
    EXPECT_FALSE(env.ownerExists(owner_b));
}

TEST(CatalogAttachments, ExistingOwnerCannotActivateDroppedCatalog)
{
    LifecycleEnv env;
    const String owner = "replicated::/databases/a";
    env.attach(owner);
    env.setState(CatalogTableDropState::Dropped, "");
    EXPECT_EQ(errorCodeOf([&] { env.attach(owner); }), ErrorCodes::UNKNOWN_TABLE);
}

TEST(CatalogAttachments, DatabaseCleanupRefusesLegacyCatalog)
{
    LifecycleEnv env;
    env.harness.writer_zk->remove(CatalogAttachments::containerPath(env.paths.root));

    EXPECT_TRUE(env.dropAttachmentOfDatabase("owner"));
    EXPECT_FALSE(env.hasDropRecord());

    env.dropAttachment("owner");
    ASSERT_TRUE(env.hasDropRecord());
    EXPECT_EQ(env.state(), (CatalogDroppedRecord{CatalogTableDropState::Dropped, ""}));
}

/// Another cleanup of the database finishes, and a new database at its path registers the same owner, after this cleanup
/// was told that the database is still dropped and before it writes.
TEST(CatalogAttachments, DatabaseCleanupKeepsOwnerOfNewDatabase)
{
    const String owner = "replicated::/databases/a";
    const String other_owner = "database:01234567-89ab-cdef-0123-456789abcdef";

    LifecycleEnv env;
    env.attach(owner);
    env.attach(other_owner);

    size_t asked = 0;
    EXPECT_FALSE(env.dropAttachmentOfDatabase(owner, [&]
    {
        if (asked++)
            return false;
        EXPECT_TRUE(env.dropAttachmentOfDatabase(owner));
        EXPECT_FALSE(env.ownerExists(owner));
        env.attach(owner);
        return true;
    }));
    EXPECT_EQ(asked, 2u);
    EXPECT_TRUE(env.ownerExists(owner));
    EXPECT_TRUE(env.ownerExists(other_owner));
    EXPECT_FALSE(env.hasDropRecord());
}

/// The catalog stays live by the entry of the `UNDROP`, and the dropped database is no longer its owner.
TEST(CatalogAttachments, DatabaseCleanupRemovesOwnerOfUndroppedCatalog)
{
    LifecycleEnv env;
    const String owner = "replicated::/databases/a";
    env.setState(CatalogTableDropState::Live, Q5);
    env.attach(owner);

    env.dropAttachment(owner);
    EXPECT_TRUE(env.ownerExists(owner));
    EXPECT_TRUE(env.dropAttachmentOfDatabase(owner));
    EXPECT_FALSE(env.ownerExists(owner));
    EXPECT_EQ(env.state(), (CatalogDroppedRecord{CatalogTableDropState::Live, Q5}));
}

/// The database is removed after the registration was told that it exists and before it writes. The cleanup of the database
/// finds no owner in the catalog, which another database keeps live, and still makes the registration fail.
TEST(CatalogAttachments, DatabaseCleanupStopsRegistrationInFlight)
{
    const String owner = "replicated::/databases/a";
    const String other_owner = "database:01234567-89ab-cdef-0123-456789abcdef";

    for (const bool undropped : {false, true})
    {
        LifecycleEnv env;
        /// Without another owner, only a `live` state that an `UNDROP` recorded keeps the catalog.
        if (undropped)
            env.setState(CatalogTableDropState::Live, Q5);
        else
            env.attach(other_owner);

        size_t asked = 0;
        EXPECT_EQ(errorCodeOf([&]
        {
            env.attach(owner, [&]
            {
                if (asked++)
                    return false;
                EXPECT_TRUE(env.dropAttachmentOfDatabase(owner));
                return true;
            });
        }), ErrorCodes::UNKNOWN_DATABASE);
        EXPECT_EQ(asked, 2u);
        EXPECT_FALSE(env.ownerExists(owner));
        EXPECT_EQ(env.ownerExists(other_owner), !undropped);
    }
}

/// The same with the `DROP TABLE` of another replica.
TEST(CatalogAttachments, DropStopsRegistrationInFlight)
{
    LifecycleEnv env;
    const String owner = "replicated::/databases/a";
    env.attach("database:01234567-89ab-cdef-0123-456789abcdef");

    size_t asked = 0;
    EXPECT_EQ(errorCodeOf([&]
    {
        env.attach(owner, [&]
        {
            if (asked++)
                return false;
            env.dropAttachment(owner);
            return true;
        });
    }), ErrorCodes::UNKNOWN_DATABASE);
    EXPECT_FALSE(env.ownerExists(owner));
    EXPECT_FALSE(env.hasDropRecord());
}

/// A table that its database already has is served only if the owner is there, and never registers it.
TEST(CatalogAttachments, CheckOfAttachmentDoesNotRegister)
{
    LifecycleEnv env;
    const String owner = "replicated::/databases/a";
    env.attach("database:01234567-89ab-cdef-0123-456789abcdef");
    EXPECT_EQ(errorCodeOf([&] { env.checkAttachment(owner); }), ErrorCodes::UNKNOWN_TABLE);
    EXPECT_FALSE(env.ownerExists(owner));

    env.attach(owner);
    env.checkAttachment(owner);

    env.setState(CatalogTableDropState::Dropped, "");
    EXPECT_EQ(errorCodeOf([&] { env.checkAttachment(owner); }), ErrorCodes::UNKNOWN_TABLE);

    LifecycleEnv legacy;
    legacy.harness.writer_zk->remove(CatalogAttachments::containerPath(legacy.paths.root));
    legacy.checkAttachment(owner);
}

TEST(CatalogAttachments, CompetingRegistrationPreventsLastOwnerDrop)
{
    LifecycleEnv env;
    const String owner_a = "replicated::/databases/a";
    const String owner_b = "database:01234567-89ab-cdef-0123-456789abcdef";
    env.attach(owner_a);

    bool injected = false;
    env.harness.writer_control->on_multi = [&](std::span<const Coordination::RequestPtr> requests) -> std::optional<Coordination::Error>
    {
        if (injected || std::ranges::none_of(requests, [&](const auto & request) { return request->getPath() == env.paths.dropped(); }))
            return std::nullopt;
        injected = true;
        env.harness.writer_control->on_multi = {};

        Coordination::Stat container_stat;
        const String container = CatalogAttachments::containerPath(env.paths.root);
        env.harness.writer_zk->exists(container, &container_stat);
        Coordination::Requests competing;
        competing.emplace_back(zkutil::makeSetRequest(container, "", container_stat.version));
        competing.emplace_back(zkutil::makeCreateRequest(
            CatalogAttachments::ownerPath(env.paths.root, owner_b), String(1, static_cast<char>(CATALOG_FORMAT_VERSION)),
            zkutil::CreateMode::Persistent));
        competing.emplace_back(zkutil::makeCheckRequest(env.paths.dropped(), -1, /*not_exists=*/ true));
        env.harness.writer_zk->multi(competing);
        return std::nullopt;
    };

    env.dropAttachment(owner_a);
    env.harness.writer_control->on_multi = {};
    EXPECT_TRUE(injected);
    EXPECT_FALSE(env.hasDropRecord());
    EXPECT_FALSE(env.ownerExists(owner_a));
    EXPECT_TRUE(env.ownerExists(owner_b));
}
