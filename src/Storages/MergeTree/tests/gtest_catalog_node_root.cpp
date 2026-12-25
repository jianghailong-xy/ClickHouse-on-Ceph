#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>

#include <Common/Exception.h>
#include <Common/tests/gtest_global_context.h>
#include <Interpreters/Context.h>
#include <Poco/Util/MapConfiguration.h>
#include <gtest/gtest.h>

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

using namespace DB;
using namespace DB::SharedCatalog;

namespace
{

ContextMutablePtr makeContextWithRoot(const String & root)
{
    auto context = Context::createCopy(getContext().context);
    auto config = Poco::AutoPtr<Poco::Util::MapConfiguration>(new Poco::Util::MapConfiguration);
    config->setString("shared_catalog.root", root);
    context->setConfig(config);
    return context;
}

}

TEST(CatalogNodeRootFromConfig, ValidRoots)
{
    EXPECT_EQ(CatalogNode::rootFromConfig(makeContextWithRoot("/clickhouse/scmt")), "/clickhouse/scmt");
    EXPECT_EQ(CatalogNode::rootFromConfig(makeContextWithRoot("/scmt")), "/scmt");
}

TEST(CatalogNodeRootFromConfig, InvalidRoots)
{
    for (const String & invalid : {"", "other:/clickhouse/scmt", "clickhouse/scmt", "/", "/clickhouse/scmt/"})
    {
        auto context = makeContextWithRoot(invalid);
        try
        {
            CatalogNode::rootFromConfig(context);
            FAIL() << "Expected BAD_ARGUMENTS for root: " << invalid;
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::BAD_ARGUMENTS) << "root: " << invalid << ", msg: " << e.displayText();
            EXPECT_NE(e.message().find("shared_catalog.root"), String::npos) << e.message();
        }
    }
}
