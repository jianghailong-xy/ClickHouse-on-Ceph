#include <Storages/MergeTree/MergeTreeDataPartTTLInfo.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>

#include <gtest/gtest.h>

using namespace DB;

TEST(MergeTreeDataPartTTLInfos, NoTTLBoundsAndNoTimes)
{
    MergeTreeDataPartTTLInfos infos;
    EXPECT_FALSE(infos.hasAnyTTLBounds());
    EXPECT_FALSE(infos.needWriteTTLFile());
}

TEST(MergeTreeDataPartTTLInfos, TTLBoundsNeedFile)
{
    MergeTreeDataPartTTLInfos infos;
    infos.part_min_ttl = 100;
    EXPECT_TRUE(infos.hasAnyTTLBounds());
    EXPECT_TRUE(infos.needWriteTTLFile());

    MergeTreeDataPartTTLInfos moves_only;
    moves_only.moves_ttl["d"].update(100);
    EXPECT_TRUE(moves_only.hasAnyTTLBounds());
    EXPECT_TRUE(moves_only.needWriteTTLFile());
}

TEST(MergeTreeDataPartTTLInfos, OnlyAppliedTimesNeedFile)
{
    /// A part left empty by a TTL rewrite has no TTL bounds, but must keep the times when the TTL was applied.
    for (const bool recompression : {false, true})
    {
        MergeTreeDataPartTTLInfos infos;
        (recompression ? infos.recompression_ttl_applied_at : infos.delete_ttl_applied_at) = 1'800'000'000;
        EXPECT_FALSE(infos.hasAnyTTLBounds());
        EXPECT_TRUE(infos.needWriteTTLFile());
    }
}

TEST(MergeTreeDataPartTTLInfos, OnlyAppliedTimesRoundTrip)
{
    MergeTreeDataPartTTLInfos infos;
    infos.delete_ttl_applied_at = 1'800'000'000;
    infos.recompression_ttl_applied_at = 1'800'000'100;

    WriteBufferFromOwnString out;
    infos.write(out);
    out.finalize();
    EXPECT_EQ(out.str(), "ttl format version: 1\n{\"delete_ttl_applied_at\":1800000000,\"recompression_ttl_applied_at\":1800000100}");

    ReadBufferFromString in(out.str());
    assertString("ttl format version: 1\n", in);
    MergeTreeDataPartTTLInfos read_infos;
    read_infos.read(in);
    EXPECT_FALSE(read_infos.hasAnyTTLBounds());
    EXPECT_EQ(read_infos.delete_ttl_applied_at, infos.delete_ttl_applied_at);
    EXPECT_EQ(read_infos.recompression_ttl_applied_at, infos.recompression_ttl_applied_at);
}

TEST(MergeTreeDataPartTTLInfos, SignedExtendedTimestampsRoundTrip)
{
    MergeTreeDataPartTTLInfos infos;
    infos.columns_ttl["str"].updateZeroAsNever(-2174774400);
    infos.columns_ttl["never"].updateZeroAsNever(0);
    infos.table_ttl.update(-2174774400);
    infos.table_ttl.update(6314112000);
    infos.rows_where_ttl["w"].update(-2174774400);

    WriteBufferFromOwnString out;
    infos.write(out);
    out.finalize();

    ReadBufferFromString in(out.str());
    assertString("ttl format version: 1\n", in);
    MergeTreeDataPartTTLInfos read_infos;
    read_infos.read(in);

    ASSERT_TRUE(read_infos.columns_ttl.contains("str"));
    EXPECT_EQ(read_infos.columns_ttl.at("str").min, -2174774400);
    EXPECT_EQ(read_infos.columns_ttl.at("str").max, -2174774400);
    ASSERT_TRUE(read_infos.columns_ttl.contains("never"));
    EXPECT_EQ(read_infos.columns_ttl.at("never").min, 0);
    EXPECT_EQ(read_infos.columns_ttl.at("never").max, MergeTreeDataPartTTLInfo::NEVER);
    EXPECT_EQ(read_infos.table_ttl.min, -2174774400);
    EXPECT_EQ(read_infos.table_ttl.max, 6314112000);
    ASSERT_TRUE(read_infos.rows_where_ttl.contains("w"));
    EXPECT_EQ(read_infos.rows_where_ttl.at("w").min, -2174774400);
    EXPECT_EQ(read_infos.rows_where_ttl.at("w").max, -2174774400);
    EXPECT_EQ(read_infos.part_min_ttl, -2174774400);
    EXPECT_EQ(read_infos.part_max_ttl, 6314112000);
}
