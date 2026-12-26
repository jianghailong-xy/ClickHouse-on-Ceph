/// The objects of the meta pool of a `rados` disk (work item `P1R.14`) over a librados in memory: what the stateless tests with a
/// real cluster cannot do, which is to lose requests and replies, and to delay requests.

#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosMetaObjects.h>
#include <Disks/tests/fake_rados.h>
#include <Common/Exception.h>

#include <gtest/gtest.h>

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int FILE_DOESNT_EXIST;
    extern const int SOCKET_TIMEOUT;
}

using namespace DB;

namespace
{

using Omap = RadosMetaObjects::Omap;
using Fault = FakeRados::Fault;

struct Env
{
    RadosClusterPtr cluster = std::make_shared<RadosCluster>(RadosSettings{}, FakeRados::api());
    RadosMetaObjects objects{cluster, cluster->getIoCtx("meta", "tenant"), "rados://fake/meta/tenant"};
    FakeRados & fake = FakeRados::of(objects.getIoCtx());

    /// The next write requests have these faults, the ones after them have none.
    void fail(std::vector<Fault> faults) const
    {
        fake.write_fault = [planned = std::move(faults), next = size_t(0)](const std::string &) mutable
        {
            return next < planned.size() ? planned[next++] : Fault::None;
        };
    }
};

int errorCodeOf(const std::function<void()> & f)
{
    try
    {
        f();
    }
    catch (const Exception & e)
    {
        return e.code();
    }
    return 0;
}

}

TEST(RadosMetaObjects, CreationWithLostReplies)
{
    Env env;
    EXPECT_TRUE(env.objects.create("a", "payload", {{"k", "v"}}));
    EXPECT_FALSE(env.objects.create("a", "other", {{"k", "other"}}));
    EXPECT_EQ(env.objects.read("a", 0, 7), "payload");
    EXPECT_EQ(env.objects.getOmap("a"), (Omap{{"k", "v"}}));

    /// The object of the attempt whose reply was lost is ours, that of another writer is not.
    env.fail({Fault::LostReply});
    EXPECT_TRUE(env.objects.create("b", "x"));
    env.fail({Fault::LostRequest, Fault::LostReply});
    EXPECT_TRUE(env.objects.create("c", "x"));
    env.fail({Fault::LostRequest});
    EXPECT_FALSE(env.objects.create("a", "payload", {{"k", "v"}}));

    /// The first attempt is applied after the second one, or after the object of another writer.
    env.fail({Fault::Late});
    EXPECT_TRUE(env.objects.create("d", "x"));
    env.fake.applyLateRequests();
    EXPECT_EQ(env.objects.read("d", 0, 1), "x");
    env.fail({Fault::Late, Fault::Late, Fault::Late});
    EXPECT_EQ(errorCodeOf([&] { env.objects.create("e", "late"); }), ErrorCodes::SOCKET_TIMEOUT);
    EXPECT_TRUE(env.objects.create("e", "x"));
    env.fake.applyLateRequests();
    EXPECT_EQ(env.objects.size("e"), 1u);
}

TEST(RadosMetaObjects, RemovalWithLostReplies)
{
    Env env;
    EXPECT_FALSE(env.objects.remove("a"));
    env.objects.create("a", "x");
    env.fail({Fault::LostReply});
    EXPECT_TRUE(env.objects.remove("a"));
    EXPECT_FALSE(env.objects.size("a"));
    EXPECT_FALSE(env.objects.lastModifiedMilliseconds("a"));
}

TEST(RadosMetaObjects, ReadsAreNeverShort)
{
    Env env;
    env.objects.create("a", "0123456789");
    EXPECT_EQ(env.objects.read("a", 3, 4), "3456");
    EXPECT_EQ(env.objects.read("a", 10, 0), "");
    EXPECT_EQ(errorCodeOf([&] { env.objects.read("a", 5, 6); }), ErrorCodes::CANNOT_READ_ALL_DATA);
    EXPECT_EQ(errorCodeOf([&] { env.objects.read("b", 0, 1); }), ErrorCodes::FILE_DOESNT_EXIST);
}

TEST(RadosMetaObjects, LargeOmap)
{
    Env env;
    EXPECT_FALSE(env.objects.getOmap("a"));
    EXPECT_FALSE(env.objects.getOmapByNames("a", {"x"}));
    env.objects.removeOmapEntries("a", {"x"});
    EXPECT_FALSE(env.objects.size("a"));

    Omap entries;
    VectorWithMemoryTracking<String> names;
    for (size_t i = 0; i < 2500; ++i)
    {
        names.push_back("name " + std::to_string(i));
        entries.emplace(names.back(), std::to_string(i));
    }
    const size_t before = env.fake.write_requests;
    env.fail({Fault::LostReply, Fault::None, Fault::LostRequest});
    env.objects.setOmap("a", entries);
    EXPECT_EQ(env.fake.write_requests - before, 5u);
    EXPECT_EQ(env.objects.getOmap("a"), entries);

    /// An OSD with a smaller limit than we ask for returns shorter pages.
    env.fake.max_omap_entries_per_request = 7;
    EXPECT_EQ(env.objects.getOmap("a"), entries);
    env.fake.max_omap_entries_per_request = 1024;

    names.push_back("missing");
    EXPECT_EQ(env.objects.getOmapByNames("a", names), entries);
    EXPECT_EQ(env.objects.getOmapByNames("a", {}), Omap{});
    env.objects.removeOmapEntries("a", names);
    EXPECT_EQ(env.objects.getOmap("a"), Omap{});

    /// Limited by bytes: one entry per request.
    const size_t before_large = env.fake.write_requests;
    env.objects.setOmap("b", {{"1", String(3'000'000, 'x')}, {"2", String(3'000'000, 'y')}, {"3", String(5'000'000, 'z')}});
    EXPECT_EQ(env.fake.write_requests - before_large, 3u);
    EXPECT_EQ(env.objects.getOmap("b")->at("3").size(), 5'000'000u);

    EXPECT_EQ(errorCodeOf([&] { env.objects.setOmap("c", {{"", "x"}}); }), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(errorCodeOf([&] { env.objects.setOmap("c", {{String("a\0b", 3), "x"}}); }), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_FALSE(env.objects.size("c"));
}

TEST(RadosMetaObjects, RaisedEntryNeverDecreases)
{
    Env env;
    const auto value = [&] { return env.objects.getOmapByNames("a", {"v"})->at("v"); };
    EXPECT_TRUE(env.objects.raiseOmapEntry("a", "v", "05"));
    EXPECT_FALSE(env.objects.raiseOmapEntry("a", "v", "05"));
    EXPECT_FALSE(env.objects.raiseOmapEntry("a", "v", "04"));
    EXPECT_EQ(value(), "05");
    EXPECT_TRUE(env.objects.raiseOmapEntry("a", "v", "07"));
    EXPECT_EQ(value(), "07");
    /// Another entry of the object is compared on its own.
    EXPECT_TRUE(env.objects.raiseOmapEntry("a", "w", "01"));

    env.fail({Fault::LostReply});
    EXPECT_TRUE(env.objects.raiseOmapEntry("a", "v", "08"));

    /// Requests of a stopped process that arrive after a larger value change nothing, also when the object does not exist yet.
    env.fail({Fault::Late, Fault::Late, Fault::Late});
    EXPECT_EQ(errorCodeOf([&] { env.objects.raiseOmapEntry("a", "v", "10"); }), ErrorCodes::SOCKET_TIMEOUT);
    EXPECT_TRUE(env.objects.raiseOmapEntry("a", "v", "20"));
    env.fake.applyLateRequests();
    EXPECT_EQ(value(), "20");

    /// The request finds no object, and the creation is late.
    env.fail({Fault::None, Fault::Late, Fault::Late, Fault::Late});
    EXPECT_EQ(errorCodeOf([&] { env.objects.raiseOmapEntry("b", "v", "10"); }), ErrorCodes::SOCKET_TIMEOUT);
    EXPECT_TRUE(env.objects.raiseOmapEntry("b", "v", "20"));
    env.fake.applyLateRequests();
    EXPECT_EQ(env.objects.getOmapByNames("b", {"v"})->at("v"), "20");
}
