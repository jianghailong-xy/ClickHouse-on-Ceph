#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/TableLifecycle.h>
#include <Storages/MergeTree/tests/scmt_test_keeper.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>

#include <gtest/gtest.h>

/// Tests of the order of `DROP` and `UNDROP` in the shared catalog, `T/dropped` (work items `P1.15`, `P1.19`; protocol
/// section 11.4). The order is fail-closed: a write without a DDL entry never replaces a state that an entry of a
/// `Replicated` database recorded, so that a drop that is local to one node cannot mark a table `dropped` that the DDL
/// log keeps `live`, and GC never purges it. The paths that reach these writes from SQL are covered by the stateless test
/// `06002_scmt_replicated_database` and the integration test `test_scmt_replicated_database`; a `live` state tagged with
/// an entry cannot be reached from SQL yet (`UNDROP` is refused in a `Replicated` database), so it is tested here.

namespace DB::ErrorCodes
{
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
