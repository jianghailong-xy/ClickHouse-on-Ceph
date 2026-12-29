#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/TestKeeper.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Core/UUID.h>
#include <Storages/MergeTree/tests/scmt_test_keeper.h>

#include <gtest/gtest.h>

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <utility>

namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_FORMAT_VERSION;
}

using namespace DB;
using namespace DB::SharedCatalog;

using namespace scmt_test;

TEST(CatalogSnapshotAndDroppedRecords, RoundTripAndFailClosed)
{
    CatalogSnapshotPointer initial;
    EXPECT_EQ(CatalogSnapshotPointer::parse(initial.serialize()), initial);

    CatalogSnapshotPointer populated;
    populated.position = 1234;
    populated.root = "snapshots/table/1234/root";
    UInt128 sum;
    sum.items[0] = 0x1122334455667788ULL;
    sum.items[1] = 0x99AABBCCDDEEFF00ULL;
    populated.checksum = sum;
    populated.truncated_below = 900;
    EXPECT_EQ(CatalogSnapshotPointer::parse(populated.serialize()), populated);

    String bad_version = populated.serialize();
    bad_version[0] = static_cast<char>(CATALOG_FORMAT_VERSION + 1);
    EXPECT_EQ(errorCodeOf([&] { CatalogSnapshotPointer::parse(bad_version); }), ErrorCodes::UNKNOWN_FORMAT_VERSION);
    EXPECT_EQ(errorCodeOf([&] { CatalogSnapshotPointer::parse(populated.serialize() + "x"); }), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(errorCodeOf([&] { CatalogSnapshotPointer::parse(populated.serialize().substr(0, 3)); }), ErrorCodes::CORRUPTED_DATA);

    for (auto drop_state : {CatalogTableDropState::Live, CatalogTableDropState::Dropped, CatalogTableDropState::Purging})
    {
        CatalogDroppedRecord rec{drop_state, "queue-0000000042"};
        EXPECT_EQ(CatalogDroppedRecord::parse(rec.serialize()), rec);
    }
    CatalogDroppedRecord rec{CatalogTableDropState::Purging, "queue-0000000009"};
    String bad_drop = rec.serialize();
    bad_drop[0] = static_cast<char>(CATALOG_FORMAT_VERSION + 1);
    EXPECT_EQ(errorCodeOf([&] { CatalogDroppedRecord::parse(bad_drop); }), ErrorCodes::UNKNOWN_FORMAT_VERSION);
    String invalid_state = rec.serialize();
    invalid_state[1] = 99;
    EXPECT_EQ(errorCodeOf([&] { CatalogDroppedRecord::parse(invalid_state); }), ErrorCodes::CORRUPTED_DATA);
}

TEST(CatalogState, FullLifecycleAllGroupTypes)
{
    CatalogState state;
    EXPECT_FALSE(state.hasPosition());
    EXPECT_EQ(state.nextExpectedSequence(), 0ULL);

    /// 0: CREATE_TABLE at sequence 0.
    auto create_hdr = makeHeader(CatalogLogGroupType::CreateTable, "c0");
    create_hdr.metadata = "CREATE TABLE t (x UInt64) ENGINE = SharedCatalogMergeTree ORDER BY x";
    state.applyGroup(0, create_hdr);
    EXPECT_EQ(state.position(), 0ULL);
    EXPECT_EQ(state.metadata(), create_hdr.metadata);
    EXPECT_EQ(state.metadataVersion(), 0ULL);
    EXPECT_EQ(state.layoutVersion(), 0ULL);
    EXPECT_EQ(state.mutationFenceVersion(), 0ULL);
    EXPECT_EQ(state.tableFenceVersion(), 0ULL);

    /// 1..4: ADD_PARTS with 2 parts in "202612" and 1 part in "202611".
    auto add1 = makeHeader(CatalogLogGroupType::AddParts, "c1");
    add1.part_count = 3;
    add1.committing_blobset = makeUUID("bs1");
    auto p1 = makePart("p1", "202612");
    auto p2 = makePart("p2", "202612");
    p2.level = 1;
    auto p3 = makePart("p3", "202611");
    state.applyGroup(1, add1, std::array{p1, p2, p3});
    EXPECT_EQ(state.position(), 4ULL);
    EXPECT_EQ(state.activeParts().size(), 3UL);
    /// Sequence numbers of the part nodes are 2, 3, 4 -> block numbers 4, 6, 8.
    EXPECT_EQ(state.findActivePart(p1.part_uuid)->min_block, 4ULL);
    EXPECT_EQ(state.findActivePart(p1.part_uuid)->level, 0U);
    EXPECT_EQ(state.findActivePart(p2.part_uuid)->min_block, 6ULL);
    EXPECT_EQ(state.findActivePart(p2.part_uuid)->level, 1U);
    EXPECT_EQ(state.findActivePart(p3.part_uuid)->min_block, 8ULL);
    EXPECT_EQ(state.findActivePart(p3.part_uuid)->data_version, 8ULL);

    /// 5..6: REPLACE_PARTS (Merge) consuming p1 and p2 into m12.
    auto merge_hdr = makeHeader(CatalogLogGroupType::ReplaceParts, "c2");
    merge_hdr.part_count = 1;
    merge_hdr.replace_kind = CatalogReplaceKind::Merge;
    merge_hdr.source_parts = {p1.part_uuid, p2.part_uuid};
    auto m12 = makePart("m12", "202612", 0, 200);
    m12.has_explicit_range = true;
    m12.min_block = 4;
    m12.max_block = 6;
    m12.level = 1;
    m12.data_version = 6;
    state.applyGroup(5, merge_hdr, std::array{m12});
    EXPECT_EQ(state.position(), 6ULL);
    EXPECT_EQ(state.findActivePart(p1.part_uuid), nullptr);
    EXPECT_EQ(state.findActivePart(p2.part_uuid), nullptr);
    ASSERT_NE(state.findActivePart(m12.part_uuid), nullptr);
    EXPECT_EQ(state.findActivePart(m12.part_uuid)->level, 1U);
    EXPECT_EQ(state.pendingRemovals().at(p1.part_uuid).removal_position, 6ULL);
    EXPECT_FALSE(state.pendingRemovals().at(p1.part_uuid).covered_by_range_drop);

    /// 7..8: PATCH on "202611" linearized at P = 6 (version 2 * 6 + 1 = 13), in a patch partition `patch-<32-hex>-202611`.
    const String patch_partition = "patch-0123456789abcdef0123456789abcdef-202611";
    auto patch_hdr = makeHeader(CatalogLogGroupType::Patch, "c3");
    patch_hdr.part_count = 1;
    patch_hdr.patch_position = 6;
    patch_hdr.fence_versions = {{"202611", 1}};
    auto patch_part = makePart("patch1", patch_partition);
    patch_part.kind = CatalogPartKind::Patch;
    state.applyGroup(7, patch_hdr, std::array{patch_part});
    EXPECT_EQ(state.position(), 8ULL);
    EXPECT_EQ(state.patchFenceVersion("202611"), 1ULL);
    ASSERT_NE(state.findActivePart(patch_part.part_uuid), nullptr);
    EXPECT_EQ(state.findActivePart(patch_part.part_uuid)->data_version, 13ULL);

    /// 9: DROP_RANGE on "202611" bumps range fence 0 -> 1 and covers BOTH p3 and patch_part (patch partition of "202611"), leaving m12 untouched.
    auto drop_hdr = makeHeader(CatalogLogGroupType::DropRange, "c4");
    drop_hdr.fence_versions = {{"202611", 1}};
    state.applyGroup(9, drop_hdr);
    EXPECT_EQ(state.position(), 9ULL);
    EXPECT_EQ(state.rangeFenceVersion("202611"), 1ULL);
    EXPECT_EQ(state.rangeFenceVersion("202612"), std::nullopt);
    EXPECT_EQ(state.findActivePart(p3.part_uuid), nullptr);
    EXPECT_EQ(state.findActivePart(patch_part.part_uuid), nullptr);
    EXPECT_NE(state.findActivePart(m12.part_uuid), nullptr);
    EXPECT_TRUE(state.pendingRemovals().at(p3.part_uuid).covered_by_range_drop);
    EXPECT_TRUE(state.pendingRemovals().at(patch_part.part_uuid).covered_by_range_drop);

    /// 10..11: DROP_RANGE with a new part (`REPLACE PARTITION` on "202612"): drops m12 (max_block 6 < 20), adds r12 at seq 11 (block 22).
    auto replace_part_hdr = makeHeader(CatalogLogGroupType::DropRange, "c5");
    replace_part_hdr.part_count = 1;
    replace_part_hdr.fence_versions = {{"202612", 1}};
    auto r12 = makePart("r12", "202612");
    r12.has_explicit_range = true;
    r12.level = 2;
    state.applyGroup(10, replace_part_hdr, std::array{r12});
    EXPECT_EQ(state.position(), 11ULL);
    EXPECT_EQ(state.rangeFenceVersion("202612"), 1ULL);
    EXPECT_EQ(state.findActivePart(m12.part_uuid), nullptr);
    ASSERT_NE(state.findActivePart(r12.part_uuid), nullptr);
    EXPECT_EQ(state.findActivePart(r12.part_uuid)->min_block, 22ULL);
    EXPECT_EQ(state.findActivePart(r12.part_uuid)->level, 2U);

    /// 12: MUTATION on "202612" (version 24 > r12's data_version 22 -> pending).
    auto mut1 = makeHeader(CatalogLogGroupType::Mutation, "c6");
    mut1.mutation_commands = "UPDATE x = x + 1 WHERE 1";
    mut1.mutation_scope = {.kind = CatalogMutationScopeKind::Partitions, .partition_ids = {"202612"}};
    mut1.checked_metadata_version = 0;
    mut1.new_mutation_fence_version = 1;
    state.applyGroup(12, mut1);
    EXPECT_EQ(state.mutationFenceVersion(), 1ULL);
    ASSERT_TRUE(state.pendingMutations().contains(24ULL));

    /// 13..14: REPLACE_PARTS (Mutate) mutating r12 -> r12_mut with data_version 24 completes mutation 24 automatically.
    auto mut_exec = makeHeader(CatalogLogGroupType::ReplaceParts, "c7");
    mut_exec.part_count = 1;
    mut_exec.replace_kind = CatalogReplaceKind::Mutate;
    mut_exec.source_parts = {r12.part_uuid};
    auto r12_mut = makePart("r12_mut", "202612");
    r12_mut.has_explicit_range = true;
    r12_mut.min_block = 22;
    r12_mut.max_block = 22;
    r12_mut.level = 2;
    r12_mut.data_version = 24;
    state.applyGroup(13, mut_exec, std::array{r12_mut});
    EXPECT_TRUE(state.pendingMutations().empty());

    /// 15: Second MUTATION (version 30), then 16: KILL_MUTATION, then 17: repeated KILL_MUTATION (idempotent no-op).
    auto mut2 = makeHeader(CatalogLogGroupType::Mutation, "c8");
    mut2.mutation_commands = "DELETE WHERE x = 0";
    mut2.checked_metadata_version = 0;
    mut2.new_mutation_fence_version = 2;
    state.applyGroup(15, mut2);
    ASSERT_TRUE(state.pendingMutations().contains(30ULL));

    auto kill_hdr = makeHeader(CatalogLogGroupType::KillMutation, "c9");
    kill_hdr.killed_mutation_version = 30;
    state.applyGroup(16, kill_hdr);
    EXPECT_TRUE(state.pendingMutations().empty());
    state.applyGroup(17, kill_hdr);
    EXPECT_EQ(state.position(), 17ULL);

    /// 18: Metadata-only ALTER_METADATA; 19: layout-changing ALTER_METADATA with conversion commands (version 38).
    auto alter_meta = makeHeader(CatalogLogGroupType::AlterMetadata, "c10");
    alter_meta.alter_metadata = "CREATE TABLE t (x UInt64) ENGINE = SharedCatalogMergeTree ORDER BY x COMMENT 'v1'";
    alter_meta.new_metadata_version = 1;
    alter_meta.new_layout_version = 0;
    alter_meta.alter_mutation_fence_version = 2;
    state.applyGroup(18, alter_meta);
    EXPECT_EQ(state.metadataVersion(), 1ULL);
    EXPECT_EQ(state.layoutVersion(), 0ULL);
    EXPECT_EQ(state.lastConversionLayout(), 0ULL);

    auto alter_conv = makeHeader(CatalogLogGroupType::AlterMetadata, "c11");
    alter_conv.alter_metadata = "CREATE TABLE t (x UInt128) ENGINE = SharedCatalogMergeTree ORDER BY x";
    alter_conv.new_metadata_version = 2;
    alter_conv.new_layout_version = 1;
    alter_conv.alter_mutation_fence_version = 3;
    alter_conv.conversion_commands = "MODIFY COLUMN x UInt128";
    state.applyGroup(19, alter_conv);
    EXPECT_EQ(state.metadataVersion(), 2ULL);
    EXPECT_EQ(state.layoutVersion(), 1ULL);
    EXPECT_EQ(state.mutationFenceVersion(), 3ULL);
    EXPECT_EQ(state.lastConversionLayout(), 1ULL);
    ASSERT_TRUE(state.pendingMutations().contains(38ULL));
    EXPECT_TRUE(state.pendingMutations().at(38ULL).is_conversion);

    /// 20..21: Convert r12_mut to layout 1 (data_version 38), then 22: DETACH, then 23..24: ATTACH from detached.
    auto conv_exec = makeHeader(CatalogLogGroupType::ReplaceParts, "c12");
    conv_exec.part_count = 1;
    conv_exec.replace_kind = CatalogReplaceKind::Mutate;
    conv_exec.source_parts = {r12_mut.part_uuid};
    auto r12_v1 = makePart("r12_v1", "202612", /*layout_version=*/1);
    r12_v1.has_explicit_range = true;
    r12_v1.min_block = 22;
    r12_v1.max_block = 22;
    r12_v1.level = 2;
    r12_v1.data_version = 38;
    state.applyGroup(20, conv_exec, std::array{r12_v1});
    EXPECT_TRUE(state.pendingMutations().empty());

    const size_t removals_before_detach = state.pendingRemovals().size();
    auto detach_hdr = makeHeader(CatalogLogGroupType::Detach, "c13");
    detach_hdr.part_uuids = {r12_v1.part_uuid};
    detach_hdr.fence_versions = {{"202612", 1}};
    state.applyGroup(22, detach_hdr);
    EXPECT_TRUE(state.activeParts().empty());
    ASSERT_NE(state.findDetachedPart(r12_v1.part_uuid), nullptr);
    EXPECT_EQ(state.pendingRemovals().size(), removals_before_detach);
    EXPECT_EQ(state.patchFenceVersion("202612"), 1ULL);

    /// Table-wide TRUNCATE (23) does not touch detached parts and preserves partition range fences.
    auto trunc_hdr = makeHeader(CatalogLogGroupType::DropRange, "c14");
    trunc_hdr.table_wide_drop = true;
    trunc_hdr.new_table_fence_version = 1;
    state.applyGroup(23, trunc_hdr);
    EXPECT_EQ(state.tableFenceVersion(), 1ULL);
    EXPECT_EQ(state.rangeFenceVersion("202612"), 1ULL);
    EXPECT_NE(state.findDetachedPart(r12_v1.part_uuid), nullptr);

    /// 24..25: ATTACH from detached re-adds under a new UUID with block 2 * 25 = 50. The level is that of the part node: the
    /// committing node decides whether that of the source (2) is kept.
    auto attach_hdr = makeHeader(CatalogLogGroupType::Attach, "c15");
    attach_hdr.part_count = 1;
    attach_hdr.attach_source = CatalogAttachSource::Detached;
    attach_hdr.detached_sources = {r12_v1.part_uuid};
    auto reattached = makePart("r12_reattached", "202612", /*layout_version=*/1);
    reattached.level = 1;
    reattached.manifest_part_uuid = r12_v1.part_uuid;
    state.applyGroup(24, attach_hdr, std::array{reattached});
    EXPECT_EQ(state.findDetachedPart(r12_v1.part_uuid), nullptr);
    EXPECT_EQ(state.pendingRemovals().at(r12_v1.part_uuid).removal_position, 25ULL);
    ASSERT_NE(state.findActivePart(reattached.part_uuid), nullptr);
    EXPECT_EQ(state.findActivePart(reattached.part_uuid)->min_block, 50ULL);
    EXPECT_EQ(state.findActivePart(reattached.part_uuid)->level, 1U);
    EXPECT_EQ(state.findActivePart(reattached.part_uuid)->manifestPartUUID(), r12_v1.part_uuid);

    /// 26: REPLACE_PARTS (DropPart) drops reattached without bumping fences.
    auto drop_part_hdr = makeHeader(CatalogLogGroupType::ReplaceParts, "c16");
    drop_part_hdr.part_count = 0;
    drop_part_hdr.replace_kind = CatalogReplaceKind::DropPart;
    drop_part_hdr.source_parts = {reattached.part_uuid};
    state.applyGroup(26, drop_part_hdr);
    EXPECT_TRUE(state.activeParts().empty());
    EXPECT_EQ(state.rangeFenceVersion("202612"), 1ULL);

    const auto basis = state.commitBasis();
    EXPECT_EQ(basis.position, 26ULL);
    EXPECT_EQ(basis.metadata_version, 2ULL);
    EXPECT_EQ(basis.layout_version, 1ULL);
    EXPECT_EQ(basis.mutation_fence_version, 3ULL);
    EXPECT_EQ(basis.table_fence_version, 1ULL);
    EXPECT_EQ(basis.rangeFenceVersion("202612"), 1ULL);
    EXPECT_EQ(basis.rangeFenceVersion("never-dropped"), std::nullopt);
}

TEST(CatalogState, PreservesNonZeroLevelWithoutExplicitRange)
{
    CatalogState state;

    auto create_hdr = makeHeader(CatalogLogGroupType::CreateTable, "c0");
    create_hdr.metadata = "CREATE TABLE t (x UInt64) ENGINE = SharedCatalogMergeTree ORDER BY x";
    state.applyGroup(0, create_hdr);

    /// `ADD_PARTS` with `has_explicit_range = false` and `level = 1` (e.g. `optimize_on_insert = 1`),
    /// round-tripped through serialization just as a tailer reads it from Keeper.
    auto add_hdr = makeHeader(CatalogLogGroupType::AddParts, "c1");
    add_hdr.part_count = 1;
    add_hdr.committing_blobset = makeUUID("bs-add");
    auto added = makePart("p-add", "202612");
    added.has_explicit_range = false;
    added.level = 1;
    const auto added_parsed = CatalogPartRecord::parse(added.serialize());
    ASSERT_FALSE(added_parsed.has_explicit_range);
    ASSERT_EQ(added_parsed.level, 1U);
    state.applyGroup(1, add_hdr, std::array{added_parsed});

    const auto * active_added = state.findActivePart(added.part_uuid);
    ASSERT_NE(active_added, nullptr);
    EXPECT_EQ(active_added->min_block, 4ULL);
    EXPECT_EQ(active_added->max_block, 4ULL);
    EXPECT_EQ(active_added->data_version, 4ULL);
    EXPECT_EQ(active_added->level, 1U);

    /// `DROP_RANGE` replacement part with `has_explicit_range = false` and `level = 2`.
    auto drop_hdr = makeHeader(CatalogLogGroupType::DropRange, "c2");
    drop_hdr.part_count = 1;
    drop_hdr.fence_versions = {{"202612", 1}};
    auto repl = makePart("p-repl", "202612");
    repl.has_explicit_range = false;
    repl.level = 2;
    const auto repl_parsed = CatalogPartRecord::parse(repl.serialize());
    ASSERT_FALSE(repl_parsed.has_explicit_range);
    ASSERT_EQ(repl_parsed.level, 2U);
    state.applyGroup(3, drop_hdr, std::array{repl_parsed});

    EXPECT_EQ(state.findActivePart(added.part_uuid), nullptr);
    const auto * active_repl = state.findActivePart(repl.part_uuid);
    ASSERT_NE(active_repl, nullptr);
    EXPECT_EQ(active_repl->min_block, 8ULL);
    EXPECT_EQ(active_repl->max_block, 8ULL);
    EXPECT_EQ(active_repl->data_version, 8ULL);
    EXPECT_EQ(active_repl->level, 2U);
}

TEST(CatalogState, SnapshotRoundTripAndSequenceBeyondTenDigits)
{
    /// Initialize from a snapshot past 10^10 (where string order of entry names diverges from numeric order).
    const UInt64 base_pos = 10000000005ULL;
    CatalogSnapshotData snap;
    snap.position = base_pos;
    snap.metadata = "CREATE TABLE t (x UInt64) ENGINE = SharedCatalogMergeTree ORDER BY x";
    snap.metadata_version = 3;
    snap.layout_version = 2;
    snap.mutation_fence_version = 4;
    snap.table_fence_version = 1;
    snap.last_conversion_layout = 2;
    snap.range_fences["202612"] = 5;

    auto existing = makePart("existing", "202612", 2);
    existing.deriveFromSequence(base_pos, 0);
    existing.has_explicit_range = true;
    snap.active_parts.emplace(existing.part_uuid, existing);
    snap.pending_removals.emplace(
        makeUUID("old-removed"),
        CatalogRemovedPart{makeUUID("old-removed"), "202612", base_pos - 1, false, {makeUUID("bs-old")}});

    CatalogState node_a = CatalogState::fromSnapshot(snap);
    CatalogState node_b = CatalogState::fromSnapshot(snap);

    /// GC collection of pending_removals on node_a must not change the shared state checksum (protocol section 5.4).
    node_a.markPartCollected(makeUUID("old-removed"));
    EXPECT_EQ(node_a.checksum(), node_b.checksum());
    EXPECT_TRUE(node_a.sharedStateEquals(node_b));

    auto add_hdr = makeHeader(CatalogLogGroupType::AddParts, "c-big");
    add_hdr.part_count = 1;
    auto big_part = makePart("big-part", "202612", 2);
    node_a.applyGroup(base_pos + 1, add_hdr, std::array{big_part});
    node_b.applyGroup(base_pos + 1, add_hdr, std::array{big_part});

    EXPECT_EQ(node_a.position(), base_pos + 2);
    EXPECT_EQ(node_a.findActivePart(big_part.part_uuid)->min_block, 2 * (base_pos + 2));
    EXPECT_EQ(node_a.checksum(), node_b.checksum());
}

TEST(CatalogState, FinishedMutationsSurviveSnapshot)
{
    CatalogState state;
    auto create_hdr = makeHeader(CatalogLogGroupType::CreateTable, "c0");
    create_hdr.metadata = "CREATE TABLE t (x UInt64) ENGINE = SharedCatalogMergeTree ORDER BY x";
    state.applyGroup(0, create_hdr);

    /// No part to mutate: the mutation is done at once.
    auto mutation = makeHeader(CatalogLogGroupType::Mutation, "c1");
    mutation.mutation_commands = "DELETE WHERE x = 0";
    mutation.new_mutation_fence_version = 1;
    state.applyGroup(1, mutation);
    ASSERT_EQ(state.mutationStatus(2), CatalogMutationStatus::Done);

    const auto restored = CatalogState::fromSnapshot(state.toSnapshotData());
    EXPECT_EQ(restored.mutationStatus(2), CatalogMutationStatus::Done);
    EXPECT_EQ(restored.finishedMutations(), state.finishedMutations());
    EXPECT_EQ(restored.finishedMutations().size(), 1UL);

    /// The history is not part of the shared state (protocol section 5.4).
    auto data = state.toSnapshotData();
    data.finished_mutations.clear();
    const auto without_history = CatalogState::fromSnapshot(data);
    EXPECT_TRUE(without_history.sharedStateEquals(state));
    EXPECT_EQ(without_history.checksum(), state.checksum());
}

#ifndef DEBUG_OR_SANITIZER_BUILD
/// `LOGICAL_ERROR` aborts in debug/sanitizer builds (`Exception.cpp`); in release builds it throws `Exception`
/// while `CatalogState` skips the violating group identically on all nodes (design section 5.5, protocol section 5.3).
TEST(CatalogState, DefenseInDepthOnReplacePartsAndConvergentSkip)
{
    CatalogState node_1;
    CatalogState node_2;

    auto create_hdr = makeHeader(CatalogLogGroupType::CreateTable, "c0");
    create_hdr.metadata = "CREATE TABLE t (x UInt64) ENGINE = SharedCatalogMergeTree ORDER BY x";
    node_1.applyGroup(0, create_hdr);
    node_2.applyGroup(0, create_hdr);

    auto add_hdr = makeHeader(CatalogLogGroupType::AddParts, "c1");
    add_hdr.part_count = 2;
    auto p_active = makePart("p_active", "202612");
    auto p_to_detach = makePart("p_to_detach", "202612");
    node_1.applyGroup(1, add_hdr, std::array{p_active, p_to_detach});
    node_2.applyGroup(1, add_hdr, std::array{p_active, p_to_detach});

    /// Detach `p_to_detach` at seq 4.
    auto detach_hdr = makeHeader(CatalogLogGroupType::Detach, "c2");
    detach_hdr.part_uuids = {p_to_detach.part_uuid};
    detach_hdr.fence_versions = {{"202612", 1}};
    node_1.applyGroup(4, detach_hdr);
    node_2.applyGroup(4, detach_hdr);

    /// 1) REPLACE_PARTS referencing an unknown source UUID -> LOGICAL_ERROR, group 5..6 skipped identically,
    /// `p_active` remains active and `bogus_res` is not added.
    auto bad_unknown = makeHeader(CatalogLogGroupType::ReplaceParts, "bad1");
    bad_unknown.part_count = 1;
    bad_unknown.replace_kind = CatalogReplaceKind::Merge;
    bad_unknown.source_parts = {p_active.part_uuid, makeUUID("missing-part")};
    auto bogus_res = makePart("bogus_res", "202612");
    bogus_res.has_explicit_range = true;
    bogus_res.min_block = 4;
    bogus_res.max_block = 6;
    bogus_res.level = 1;
    bogus_res.data_version = 6;

    EXPECT_EQ(errorCodeOf([&] { node_1.applyGroup(5, bad_unknown, std::array{bogus_res}); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(errorCodeOf([&] { node_2.applyGroup(5, bad_unknown, std::array{bogus_res}); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(node_1.position(), 6ULL);
    EXPECT_EQ(node_1.skippedGroupsCount(), 1ULL);
    EXPECT_NE(node_1.findActivePart(p_active.part_uuid), nullptr);
    EXPECT_EQ(node_1.findActivePart(bogus_res.part_uuid), nullptr);
    EXPECT_FALSE(node_1.isPartKnown(bogus_res.part_uuid));

    /// 2) REPLACE_PARTS referencing a detached source part (`p_to_detach`) -> LOGICAL_ERROR, group 7..8 skipped.
    auto bad_detached = makeHeader(CatalogLogGroupType::ReplaceParts, "bad2");
    bad_detached.part_count = 1;
    bad_detached.replace_kind = CatalogReplaceKind::Merge;
    bad_detached.source_parts = {p_active.part_uuid, p_to_detach.part_uuid};
    EXPECT_EQ(errorCodeOf([&] { node_1.applyGroup(7, bad_detached, std::array{bogus_res}); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(errorCodeOf([&] { node_2.applyGroup(7, bad_detached, std::array{bogus_res}); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(node_1.position(), 8ULL);
    EXPECT_EQ(node_1.skippedGroupsCount(), 2ULL);

    /// 3) Valid DROP_RANGE at seq 9 covers `p_active`, then REPLACE_PARTS at 10 referencing covered `p_active` -> LOGICAL_ERROR, skipped.
    auto drop_hdr = makeHeader(CatalogLogGroupType::DropRange, "c3");
    drop_hdr.fence_versions = {{"202612", 1}};
    node_1.applyGroup(9, drop_hdr);
    node_2.applyGroup(9, drop_hdr);

    auto bad_covered = makeHeader(CatalogLogGroupType::ReplaceParts, "bad3");
    bad_covered.part_count = 0;
    bad_covered.replace_kind = CatalogReplaceKind::DropPart;
    bad_covered.source_parts = {p_active.part_uuid};
    EXPECT_EQ(errorCodeOf([&] { node_1.applyGroup(10, bad_covered); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(errorCodeOf([&] { node_2.applyGroup(10, bad_covered); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(node_1.position(), 10ULL);

    /// 4) Known UUID re-added in ADD_PARTS (11..12), wrong DROP_RANGE fence version (13), PATCH with P >= s (14..15).
    auto dup_add = makeHeader(CatalogLogGroupType::AddParts, "bad4");
    dup_add.part_count = 1;
    EXPECT_EQ(errorCodeOf([&] { node_1.applyGroup(11, dup_add, std::array{p_active}); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(errorCodeOf([&] { node_2.applyGroup(11, dup_add, std::array{p_active}); }), ErrorCodes::LOGICAL_ERROR);

    auto bad_fence = makeHeader(CatalogLogGroupType::DropRange, "bad5");
    bad_fence.fence_versions = {{"202612", 99}};
    EXPECT_EQ(errorCodeOf([&] { node_1.applyGroup(13, bad_fence); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(errorCodeOf([&] { node_2.applyGroup(13, bad_fence); }), ErrorCodes::LOGICAL_ERROR);

    auto bad_patch = makeHeader(CatalogLogGroupType::Patch, "bad6");
    bad_patch.part_count = 1;
    bad_patch.patch_position = 14; /// P >= s (14 >= 14) violates P < s
    bad_patch.fence_versions = {{"202612", 2}};
    auto patch_p = makePart("patch_p", "patch-0123456789abcdef0123456789abcdef-202612");
    patch_p.kind = CatalogPartKind::Patch;
    EXPECT_EQ(errorCodeOf([&] { node_1.applyGroup(14, bad_patch, std::array{patch_p}); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(errorCodeOf([&] { node_2.applyGroup(14, bad_patch, std::array{patch_p}); }), ErrorCodes::LOGICAL_ERROR);

    /// 5) Subsequent valid ADD_PARTS at 16..17 applies cleanly, and both nodes have identical state and checksum.
    auto good_add = makeHeader(CatalogLogGroupType::AddParts, "c4");
    good_add.part_count = 1;
    auto fresh_part = makePart("fresh_part", "202612");
    node_1.applyGroup(16, good_add, std::array{fresh_part});
    node_2.applyGroup(16, good_add, std::array{fresh_part});

    EXPECT_EQ(node_1.position(), 17ULL);
    EXPECT_EQ(node_1.skippedGroupsCount(), 6ULL);
    EXPECT_NE(node_1.findActivePart(fresh_part.part_uuid), nullptr);
    EXPECT_TRUE(node_1.sharedStateEquals(node_2));
    EXPECT_EQ(node_1.checksum(), node_2.checksum());
    EXPECT_EQ(node_1.skippedGroups(), node_2.skippedGroups());
}

/// The result of a mutation stands in the place of exactly one part (protocol section 7.2, work item `P2.6`); anything else is
/// skipped by every node. The mutation is done once no part has a lower data version.
TEST(CatalogState, MutationScope)
{
    CatalogState state;
    auto create_hdr = makeHeader(CatalogLogGroupType::CreateTable, "c0");
    create_hdr.metadata = "CREATE TABLE t (x UInt64) ENGINE = SharedCatalogMergeTree ORDER BY x";
    state.applyGroup(0, create_hdr);

    size_t commits = 0;
    const auto add_part = [&](const String & name, const String & partition_id)
    {
        auto header = makeHeader(CatalogLogGroupType::AddParts, fmt::format("add{}", ++commits));
        header.part_count = 1;
        state.applyGroup(state.nextExpectedSequence(), header, std::array{makePart(name, partition_id)});
    };
    const auto mutate = [&](CatalogMutationScope scope, UInt64 basis)
    {
        auto header = makeHeader(CatalogLogGroupType::Mutation, fmt::format("mutation{}", ++commits));
        header.mutation_commands = "DELETE WHERE x = 0";
        header.mutation_scope = std::move(scope);
        header.basis = basis;
        header.new_mutation_fence_version = state.mutationFenceVersion() + 1;
        const UInt64 version = 2 * state.nextExpectedSequence();
        state.applyGroup(state.nextExpectedSequence(), header);
        return version;
    };
    const auto partitions_of = [&](UInt64 version) { return state.pendingMutations().at(version).partition_ids; };
    using Partitions = VectorWithMemoryTracking<String>;

    add_part("p1", "1");
    add_part("p2", "2");
    const UInt64 basis = *state.position();
    /// Committed after the basis: another part of a partition that the committer saw, and a partition that it did not see.
    add_part("p1_new", "1");
    add_part("p3_new", "3");

    EXPECT_EQ(partitions_of(mutate({}, basis)), (Partitions{"1", "2", "3"}));
    EXPECT_EQ(partitions_of(mutate({.kind = CatalogMutationScopeKind::Partitions, .partition_ids = {"2", "4"}}, basis)), (Partitions{"2"}));
    EXPECT_EQ(partitions_of(mutate({.kind = CatalogMutationScopeKind::PartitionsAtBasis, .partition_ids = {"2"}}, basis)), (Partitions{"2", "3"}));
    /// With the current state as the basis there is no such partition, and a mutation of nothing is done at once.
    EXPECT_EQ(partitions_of(mutate({.kind = CatalogMutationScopeKind::PartitionsAtBasis, .partition_ids = {"2"}}, *state.position())), (Partitions{"2"}));
    const UInt64 of_nothing = mutate({.kind = CatalogMutationScopeKind::PartitionsAtBasis, .partition_ids = {}}, *state.position());
    EXPECT_EQ(state.mutationStatus(of_nothing), CatalogMutationStatus::Done);
    EXPECT_FALSE(state.finishedMutations().at(of_nothing).is_hidden);

    const auto restored = CatalogState::fromSnapshot(state.toSnapshotData());
    EXPECT_TRUE(restored.sharedStateEquals(state));
    EXPECT_EQ(restored.checksum(), state.checksum());

    /// `TRUNCATE` ends every mutation and hides the history, and a query that waits for one still learns that it is done.
    auto truncate = makeHeader(CatalogLogGroupType::DropRange, "truncate");
    truncate.table_wide_drop = true;
    truncate.new_table_fence_version = 1;
    state.applyGroup(state.nextExpectedSequence(), truncate);
    EXPECT_TRUE(state.pendingMutations().empty());
    EXPECT_EQ(state.finishedMutations().size(), 5UL);
    for (const auto & [version, finished] : state.finishedMutations())
    {
        EXPECT_TRUE(finished.is_hidden);
        EXPECT_EQ(state.mutationStatus(version), CatalogMutationStatus::Done);
    }
}

TEST(CatalogState, MutationResults)
{
    CatalogState state;
    auto create_hdr = makeHeader(CatalogLogGroupType::CreateTable, "c0");
    create_hdr.metadata = "CREATE TABLE t (x UInt64) ENGINE = SharedCatalogMergeTree ORDER BY x";
    state.applyGroup(0, create_hdr);

    auto add_hdr = makeHeader(CatalogLogGroupType::AddParts, "c1");
    add_hdr.part_count = 2;
    const auto p1 = makePart("p1", "1");
    const auto p2 = makePart("p2", "2");
    state.applyGroup(1, add_hdr, std::array{p1, p2});

    auto mutation = makeHeader(CatalogLogGroupType::Mutation, "c2");
    mutation.mutation_commands = "DELETE WHERE x = 0";
    mutation.mutation_scope = {.kind = CatalogMutationScopeKind::Partitions, .partition_ids = {"1"}};
    mutation.new_mutation_fence_version = 1;
    state.applyGroup(4, mutation);
    EXPECT_EQ(state.mutationStatus(8), CatalogMutationStatus::Pending);
    EXPECT_EQ(state.mutationStatus(6), CatalogMutationStatus::Unknown);

    auto replace = makeHeader(CatalogLogGroupType::ReplaceParts, "c3");
    replace.part_count = 1;
    replace.replace_kind = CatalogReplaceKind::Mutate;
    replace.source_parts = {p1.part_uuid};
    /// The counts of a mutation that is not pending are ignored.
    replace.affected_rows = {{.mutation_version = 8, .command_index = 1, .rows = 5}, {.mutation_version = 2, .command_index = 0, .rows = 7}};
    const auto & source = *state.findActivePart(p1.part_uuid);
    auto good = makePart("p1_mut", "1");
    good.has_explicit_range = true;
    good.min_block = source.min_block;
    good.max_block = source.max_block;
    good.level = source.level;
    good.data_version = 8;

    UInt64 sequence = 5;
    const auto rejected = [&](const CatalogLogHeader & header, const CatalogPartRecord & result)
    {
        const int code = errorCodeOf([&] { state.applyGroup(sequence, header, std::array{result}); });
        sequence += 2;
        return code == ErrorCodes::LOGICAL_ERROR && state.findActivePart(p1.part_uuid) && !state.findActivePart(result.part_uuid);
    };

    auto bad = good;
    bad.level += 1;
    EXPECT_TRUE(rejected(replace, bad));
    bad = good;
    bad.max_block += 2;
    EXPECT_TRUE(rejected(replace, bad));
    bad = good;
    bad.partition_id = "2";
    EXPECT_TRUE(rejected(replace, bad));
    bad = good;
    bad.data_version = source.data_version;
    EXPECT_TRUE(rejected(replace, bad));
    auto two_sources = replace;
    two_sources.source_parts = {p1.part_uuid, p2.part_uuid};
    EXPECT_TRUE(rejected(two_sources, good));
    EXPECT_EQ(state.mutationStatus(8), CatalogMutationStatus::Pending);

    /// Partition 2 is not in the filter: the mutation is done although `p2` is older.
    state.applyGroup(sequence, replace, std::array{good});
    EXPECT_NE(state.findActivePart(good.part_uuid), nullptr);
    EXPECT_EQ(state.mutationStatus(8), CatalogMutationStatus::Done);
    /// The rejected groups before counted nothing.
    EXPECT_EQ(state.finishedMutations().at(8).mutation.affected_rows, (MapWithMemoryTracking<UInt64, UInt64>{{1, 5}}));

    /// The history is bounded: the oldest mutations are forgotten.
    sequence += 2;
    for (size_t i = 0; i < CatalogState::MAX_FINISHED_MUTATIONS; ++i)
    {
        mutation.mutation_scope = {.kind = CatalogMutationScopeKind::Partitions, .partition_ids = {"none"}};
        mutation.new_mutation_fence_version += 1;
        state.applyGroup(sequence + i, mutation);
    }
    EXPECT_EQ(state.finishedMutations().size(), CatalogState::MAX_FINISHED_MUTATIONS);
    EXPECT_EQ(state.mutationStatus(8), CatalogMutationStatus::Unknown);
}

#endif

TEST(CatalogLogTailer, TailsWithExistsWatchOnNextNodeNeverListOnLog)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();

    auto [tailer_zk, tailer_spy] = harness.newSession();
    /// Set `watch_fallback_poll_ms_ = 0` so wakeups come strictly from Keeper watches with zero fallback polling.
    CatalogLogTailer tailer(
        harness.table_paths,
        [zk = tailer_zk]() { return zk; },
        {},
        /*retry_backoff_ms_=*/50,
        {},
        /*watch_fallback_poll_ms_=*/0);
    tailer.start();

    ASSERT_EQ(tailer.waitForPosition(0, 5000), CatalogWaitResult::Reached);

    /// Commit a 3-part ADD_PARTS group (header at 1, parts at 2, 3, 4 -> end_seq = 4).
    auto p1 = makePart("w1", "202612");
    auto p2 = makePart("w2", "202612");
    auto p3 = makePart("w3", "202612");
    auto [h1, e1] = harness.commitGroup(
        makeHeader(CatalogLogGroupType::AddParts, "cw1"),
        VectorWithMemoryTracking<CatalogPartRecord>{p1, p2, p3});
    EXPECT_EQ(h1, 1ULL);
    EXPECT_EQ(e1, 4ULL);
    ASSERT_EQ(tailer.waitForPosition(4, 5000), CatalogWaitResult::Reached);

    /// Commit a REPLACE_PARTS merge group (header at 5, result part at 6 -> end_seq = 6).
    auto merge_hdr = makeHeader(CatalogLogGroupType::ReplaceParts, "cw2");
    merge_hdr.replace_kind = CatalogReplaceKind::Merge;
    merge_hdr.source_parts = {p1.part_uuid, p2.part_uuid};
    auto m12 = makePart("wm12", "202612");
    m12.has_explicit_range = true;
    m12.min_block = 4;
    m12.max_block = 6;
    m12.level = 1;
    m12.data_version = 6;
    auto [h2, e2] = harness.commitGroup(merge_hdr, VectorWithMemoryTracking<CatalogPartRecord>{m12});
    EXPECT_EQ(h2, 5ULL);
    EXPECT_EQ(e2, 6ULL);
    ASSERT_EQ(tailer.waitForPosition(6, 5000), CatalogWaitResult::Reached);

    /// Commit a 0-part DROP_RANGE group at 7.
    auto drop_hdr = makeHeader(CatalogLogGroupType::DropRange, "cw3");
    drop_hdr.fence_versions = {{"202612", 1}};
    auto [h3, e3] = harness.commitGroup(drop_hdr);
    EXPECT_EQ(h3, 7ULL);
    EXPECT_EQ(e3, 7ULL);
    ASSERT_EQ(tailer.waitForPosition(7, 5000), CatalogWaitResult::Reached);
    /// The applier may find every group above without waiting, so stop it only after it waits for the next one.
    ASSERT_TRUE(tailer_spy->waitForExistsWatch(harness.table_paths.logEntry(8), std::chrono::seconds(5)));

    tailer.stop();

    const CatalogState final_state = tailer.stateSnapshot();
    EXPECT_TRUE(final_state.activeParts().empty());
    EXPECT_EQ(final_state.rangeFenceVersion("202612"), 1ULL);

    /// Verify watch discipline: ZERO `list` / `getChildren` calls, and `exists` watches on `T/log/entry-*`
    /// were placed only on group boundaries (never on interior part nodes 2, 3, 4, or 6).
    std::lock_guard lock(tailer_spy->mutex);
    EXPECT_TRUE(tailer_spy->list_paths.empty());

    bool saw_entry_watch = false;
    for (const auto & watched : tailer_spy->exists_watched_paths)
    {
        if (watched.starts_with(harness.table_paths.log() + "/"))
        {
            saw_entry_watch = true;
            const UInt64 seq = CatalogPaths::parseLogEntrySequence(watched.substr(harness.table_paths.log().size() + 1));
            EXPECT_TRUE(seq == 1 || seq == 5 || seq == 7 || seq == 8) << "Unexpected exists watch on interior sequence " << seq;
        }
    }
    EXPECT_TRUE(saw_entry_watch);
    EXPECT_FALSE(tailer_spy->get_watched_paths.empty());
}

TEST(CatalogLogTailer, WholeGroupApplicationRejectsPartialGroupsAndDetectsMidGroupTruncation)
{
    /// Case A: a partial group (header declares 2 part nodes, only 1 part node exists, no truncation) fails closed
    /// without applying any part of the incomplete group.
    {
        SharedKeeperHarness harness;
        harness.bootstrapTable();

        CatalogLogHeader partial_hdr = makeHeader(CatalogLogGroupType::AddParts, "partial");
        partial_hdr.part_count = 2;
        auto p1 = makePart("part_only_1", "202612");
        harness.writer_zk->create(
            harness.table_paths.logEntryPrefix(), partial_hdr.serialize(), zkutil::CreateMode::PersistentSequential);
        harness.writer_zk->create(
            harness.table_paths.logEntryPrefix(), p1.serialize(), zkutil::CreateMode::PersistentSequential);

        auto [tailer_zk, _] = harness.newSession();
        CatalogLogTailer tailer(harness.table_paths, [zk = tailer_zk]() { return zk; });
        EXPECT_EQ(errorCodeOf([&] { tailer.pollOnce(); }), ErrorCodes::CORRUPTED_DATA);
        EXPECT_EQ(tailer.status(), CatalogTailerStatus::FailedClosed);
        EXPECT_EQ(tailer.appliedPosition(), 0ULL);
        EXPECT_TRUE(tailer.stateSnapshot().activeParts().empty());
    }

    /// Case B: header exists at seq 1 (part_count = 2), part node seq 2 was removed by concurrent truncation
    /// (`truncated_below = 4` in `T/snapshot`). State stays untouched at 0 and status becomes `Truncated`.
    {
        SharedKeeperHarness harness;
        harness.bootstrapTable();

        auto p1 = makePart("trunc_p1", "202612");
        auto p2 = makePart("trunc_p2", "202612");
        harness.commitGroup(
            makeHeader(CatalogLogGroupType::AddParts, "trunc_g1"),
            VectorWithMemoryTracking<CatalogPartRecord>{p1, p2});

        auto [tailer_zk, _] = harness.newSession();
        CatalogLogTailer tailer(harness.table_paths, [zk = tailer_zk]() { return zk; });

        /// Apply only entry-0 first by removing entry-2 after updating `T/snapshot.truncated_below = 4`.
        /// First start from an already-initialized state at position 0.
        CatalogState state_at_0;
        auto create_hdr = makeHeader(CatalogLogGroupType::CreateTable, "c0");
        create_hdr.metadata = "CREATE TABLE t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k";
        state_at_0.applyGroup(0, create_hdr);
        tailer.resetFromState(state_at_0);

        CatalogSnapshotPointer truncated_ptr;
        truncated_ptr.position = 3;
        truncated_ptr.root = "snapshots/t/3/root";
        truncated_ptr.truncated_below = 4;
        harness.writer_zk->set(harness.table_paths.snapshot(), truncated_ptr.serialize());
        harness.writer_zk->remove(harness.table_paths.logEntry(2));

        EXPECT_EQ(tailer.pollOnce(), CatalogTailerStatus::Truncated);
        EXPECT_EQ(tailer.appliedPosition(), 0ULL);
        EXPECT_TRUE(tailer.stateSnapshot().activeParts().empty());
    }
}

TEST(CatalogLogTailer, LostWatchRecoveryViaFailPointAndWatchDrop)
{
    struct FailPointGuard
    {
        ~FailPointGuard() { FailPointInjection::disableFailPoint("scmt_catalog_tailer_drop_watch"); }
    } fp_guard;

    /// 1) Inject lost watches through `FailPoint.cpp` (`scmt_catalog_tailer_drop_watch`): neither `T/log/entry-<next_seq>`
    /// nor `T/snapshot` registers a Keeper watch, yet bounded fallback re-checks and `syncAndApplyToTip` catch up
    /// atomically and detect truncation without stalling or losing groups.
    {
        SharedKeeperHarness harness;
        harness.bootstrapTable();
        FailPointInjection::enableFailPoint("scmt_catalog_tailer_drop_watch");

        auto [tailer_zk, tailer_spy] = harness.newSession();
        CatalogLogTailer tailer(
            harness.table_paths,
            [zk = tailer_zk]() { return zk; },
            {},
            /*retry_backoff_ms_=*/5,
            {},
            /*watch_fallback_poll_ms_=*/25);
        tailer.start();
        ASSERT_EQ(tailer.waitForPosition(0, 5000), CatalogWaitResult::Reached);

        auto p1 = makePart("lw_fp_1", "202612");
        auto p2 = makePart("lw_fp_2", "202612");
        harness.commitGroup(
            makeHeader(CatalogLogGroupType::AddParts, "lw_fp_c1"),
            VectorWithMemoryTracking<CatalogPartRecord>{p1, p2});
        ASSERT_EQ(tailer.waitForPosition(3, 5000), CatalogWaitResult::Reached);
        EXPECT_EQ(tailer.stateSnapshot().activeParts().size(), 2UL);

        /// Confirm the failpoint genuinely dropped every watch registration, and still zero `list` calls were made.
        {
            std::lock_guard lock(tailer_spy->mutex);
            EXPECT_TRUE(tailer_spy->exists_watched_paths.empty());
            EXPECT_TRUE(tailer_spy->get_watched_paths.empty());
            EXPECT_TRUE(tailer_spy->list_paths.empty());
        }

        /// Advance `T/snapshot.truncated_below` past `applied + 1` (4 < 6) while watches are still dropped:
        /// truncation is still detected through `T/snapshot`.
        CatalogSnapshotPointer snap_ptr;
        snap_ptr.position = 6;
        snap_ptr.root = "snapshots/t/6/root";
        snap_ptr.truncated_below = 6;
        harness.writer_zk->set(harness.table_paths.snapshot(), snap_ptr.serialize());
        ASSERT_TRUE(tailer.waitForStatus(CatalogTailerStatus::Truncated, 5000));
        tailer.stop();
        FailPointInjection::disableFailPoint("scmt_catalog_tailer_drop_watch");
    }

    /// 2) Inject a Keeper-side dropped watch (`SpySessionControl::drop_watches = true`) and verify both
    /// `syncAndApplyToTip` and background recovery apply multi-part groups cleanly.
    {
        SharedKeeperHarness harness;
        harness.bootstrapTable();

        auto [tailer_zk, tailer_spy] = harness.newSession();
        {
            std::lock_guard lock(tailer_spy->mutex);
            tailer_spy->drop_watches = true;
        }
        CatalogLogTailer tailer(
            harness.table_paths,
            [zk = tailer_zk]() { return zk; },
            {},
            /*retry_backoff_ms_=*/5,
            {},
            /*watch_fallback_poll_ms_=*/25);
        tailer.start();
        ASSERT_EQ(tailer.waitForPosition(0, 5000), CatalogWaitResult::Reached);

        auto p1 = makePart("lw_spy_1", "202612");
        auto p2 = makePart("lw_spy_2", "202612");
        harness.commitGroup(
            makeHeader(CatalogLogGroupType::AddParts, "lw_spy_c1"),
            VectorWithMemoryTracking<CatalogPartRecord>{p1, p2});
        ASSERT_EQ(tailer.waitForPosition(3, 5000), CatalogWaitResult::Reached);

        auto p3 = makePart("lw_spy_3", "202612");
        harness.commitGroup(
            makeHeader(CatalogLogGroupType::AddParts, "lw_spy_c2"),
            VectorWithMemoryTracking<CatalogPartRecord>{p3});
        EXPECT_EQ(tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);
        EXPECT_EQ(tailer.appliedPosition(), 5ULL);
        EXPECT_EQ(tailer.stateSnapshot().activeParts().size(), 3UL);
        tailer.stop();
    }
}

/// An applier at the tip of a log without new entries sends one multi-read per fallback interval, and nothing else. The
/// multi-read finds a change of each watched node whose watch was lost.
TEST(CatalogLogTailer, FallbackCheckOfAnIdleApplier)
{
    constexpr UInt64 interval_ms = 20;
    const auto start = [interval_ms](SharedKeeperHarness & harness)
    {
        harness.bootstrapTable();
        auto [zk, control] = harness.newSession();
        auto tailer = std::make_unique<CatalogLogTailer>(
            harness.table_paths, [session = zk]() { return session; }, CatalogState{}, /*retry_backoff_ms_=*/ 5,
            CatalogLogTailer::StatusCallback{}, interval_ms);
        return std::pair(std::move(tailer), control);
    };
    const auto wait_for_checks = [](const SpySessionControl & control, size_t checks)
    {
        const auto count = [&]
        {
            std::lock_guard lock(control.mutex);
            return control.multi_requests;
        };
        const size_t before = count();
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (count() < before + checks && std::chrono::steady_clock::now() < deadline)
            std::this_thread::yield();
        return count() >= before + checks;
    };

    /// Nothing changes: only the checks.
    {
        SharedKeeperHarness harness;
        auto [tailer, control] = start(harness);
        tailer->start();
        ASSERT_EQ(tailer->waitForPosition(0, 5000), CatalogWaitResult::Reached);
        ASSERT_TRUE(wait_for_checks(*control, 1));
        size_t other_requests = 0;
        {
            std::lock_guard lock(control->mutex);
            other_requests = control->requests - control->multi_requests;
        }
        ASSERT_TRUE(wait_for_checks(*control, 5));
        tailer->stop();
        std::lock_guard lock(control->mutex);
        EXPECT_EQ(control->requests - control->multi_requests, other_requests);
    }

    /// Without watches: a new entry, a truncation, and a drop.
    {
        SharedKeeperHarness harness;
        auto [tailer, control] = start(harness);
        control->setDropWatches(true);
        tailer->start();
        ASSERT_EQ(tailer->waitForPosition(0, 5000), CatalogWaitResult::Reached);
        ASSERT_TRUE(wait_for_checks(*control, 2));
        harness.commitGroup(makeHeader(CatalogLogGroupType::AddParts, "idle_c1"), VectorWithMemoryTracking<CatalogPartRecord>{makePart("idle_1", "1")});
        ASSERT_EQ(tailer->waitForPosition(2, 5000), CatalogWaitResult::Reached);

        ASSERT_TRUE(wait_for_checks(*control, 2));
        CatalogSnapshotPointer pointer;
        pointer.position = 6;
        pointer.root = "snapshots/t/6/root";
        pointer.truncated_below = 6;
        harness.writer_zk->set(harness.table_paths.snapshot(), pointer.serialize());
        EXPECT_TRUE(tailer->waitForStatus(CatalogTailerStatus::Truncated, 5000));
        tailer->stop();
    }
    {
        SharedKeeperHarness harness;
        auto [tailer, control] = start(harness);
        control->setDropWatches(true);
        tailer->start();
        ASSERT_EQ(tailer->waitForPosition(0, 5000), CatalogWaitResult::Reached);
        ASSERT_TRUE(wait_for_checks(*control, 2));
        CatalogDroppedRecord dropped;
        dropped.state = CatalogTableDropState::Purging;
        dropped.entry = "query-0000000001";
        harness.writer_zk->create(harness.table_paths.dropped(), dropped.serialize(), zkutil::CreateMode::Persistent);
        EXPECT_TRUE(tailer->waitForStatus(CatalogTailerStatus::Purging, 5000));
        tailer->stop();
    }
}

TEST(CatalogLogTailer, SessionExpiryMidGroupViaFailPointAndInjectedKeeperExpiry)
{
    struct FailPointGuard
    {
        ~FailPointGuard() { FailPointInjection::disableFailPoint("scmt_catalog_tailer_expire_mid_group"); }
    } fp_guard;

    /// 1) Failpoint `scmt_catalog_tailer_expire_mid_group` expires the Keeper session right after reading the header
    /// of a 3-part `ADD_PARTS` group (`1..4`) and before reading/applying its part nodes.
    {
        SharedKeeperHarness harness;
        harness.bootstrapTable();

        std::atomic<UInt64> sessions_created{0};
        CatalogLogTailer tailer(
            harness.table_paths,
            [&]()
            {
                sessions_created.fetch_add(1, std::memory_order_relaxed);
                return harness.newSession().first;
            },
            {},
            /*retry_backoff_ms_=*/5,
            {},
            /*watch_fallback_poll_ms_=*/0);

        EXPECT_EQ(tailer.pollOnce(), CatalogTailerStatus::Running);
        ASSERT_EQ(tailer.appliedPosition(), 0ULL);

        auto p1 = makePart("exp_fp_1", "202612");
        auto p2 = makePart("exp_fp_2", "202612");
        auto p3 = makePart("exp_fp_3", "202612");
        harness.commitGroup(
            makeHeader(CatalogLogGroupType::AddParts, "exp_fp_c1"),
            VectorWithMemoryTracking<CatalogPartRecord>{p1, p2, p3});

        FailPointInjection::enableFailPoint("scmt_catalog_tailer_expire_mid_group");
        EXPECT_THROW(tailer.pollOnce(), Coordination::Exception);

        /// Whole-group invariant: zero parts of group `1..4` were applied when the session expired mid-group.
        EXPECT_EQ(tailer.appliedPosition(), 0ULL);
        EXPECT_TRUE(tailer.stateSnapshot().activeParts().empty());

        /// Next pass re-establishes a new session, re-reads `T/snapshot`, and applies all 3 parts atomically.
        EXPECT_EQ(tailer.pollOnce(), CatalogTailerStatus::Running);
        EXPECT_EQ(tailer.sessionReestablishments(), 1ULL);
        EXPECT_EQ(tailer.appliedPosition(), 4ULL);
        EXPECT_EQ(tailer.stateSnapshot().activeParts().size(), 3UL);
    }

    /// 2) Injected `ZSESSIONEXPIRED` on the interior part-node read `entry-0000000003` of group `1..4` while the
    /// background tailer is running: partial group is discarded, new session checks `T/snapshot` and applies `1..4`.
    {
        SharedKeeperHarness harness;
        harness.bootstrapTable();

        auto p1 = makePart("exp_spy_1", "202612");
        auto p2 = makePart("exp_spy_2", "202612");
        auto p3 = makePart("exp_spy_3", "202612");
        harness.commitGroup(
            makeHeader(CatalogLogGroupType::AddParts, "exp_spy_c1"),
            VectorWithMemoryTracking<CatalogPartRecord>{p1, p2, p3});

        std::atomic<UInt64> sessions_created{0};
        CatalogLogTailer tailer(
            harness.table_paths,
            [&]()
            {
                const UInt64 idx = sessions_created.fetch_add(1, std::memory_order_relaxed);
                auto [zk, spy] = harness.newSession();
                if (idx == 0)
                {
                    std::lock_guard lock(spy->mutex);
                    spy->expire_next_get_or_multi = true;
                    spy->fail_on_path_substring = "entry-0000000003";
                }
                return zk;
            },
            {},
            /*retry_backoff_ms_=*/5,
            {},
            /*watch_fallback_poll_ms_=*/0);

        tailer.start();
        ASSERT_EQ(tailer.waitForPosition(4, 5000), CatalogWaitResult::Reached);
        tailer.stop();

        EXPECT_EQ(sessions_created.load(), 2ULL);
        EXPECT_EQ(tailer.sessionReestablishments(), 1ULL);
        EXPECT_EQ(tailer.stateSnapshot().activeParts().size(), 3UL);
    }
}

TEST(CatalogLogTailer, TruncationDetectionViaWatchAndSessionReestablishment)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();

    auto p1 = makePart("tp1", "202612");
    harness.commitGroup(makeHeader(CatalogLogGroupType::AddParts, "tc1"), VectorWithMemoryTracking<CatalogPartRecord>{p1});

    std::mutex session_mutex;
    auto [initial_zk, initial_spy] = harness.newSession();
    zkutil::ZooKeeperPtr current_zk = initial_zk;

    CatalogLogTailer tailer(
        harness.table_paths,
        [&]()
        {
            std::lock_guard lock(session_mutex);
            return current_zk;
        },
        {},
        /*retry_backoff_ms_=*/5);
    tailer.start();
    ASSERT_EQ(tailer.waitForPosition(2, 5000), CatalogWaitResult::Reached);

    /// Commit two more groups (`3..4` and `5..6`), then simulate the tailer losing its session BEFORE reading them,
    /// while GC publishes a snapshot at 6 and truncates below 5 (`applied + 1 = 3 < 5`).
    initial_spy->expireSession();

    auto p2 = makePart("tp2", "202612");
    auto p3 = makePart("tp3", "202612");
    harness.commitGroup(makeHeader(CatalogLogGroupType::AddParts, "tc2"), VectorWithMemoryTracking<CatalogPartRecord>{p2});
    harness.commitGroup(makeHeader(CatalogLogGroupType::AddParts, "tc3"), VectorWithMemoryTracking<CatalogPartRecord>{p3});

    CatalogSnapshotPointer snap_ptr;
    snap_ptr.position = 6;
    snap_ptr.root = "snapshots/t/6/root";
    snap_ptr.truncated_below = 5;
    harness.writer_zk->set(harness.table_paths.snapshot(), snap_ptr.serialize());
    harness.writer_zk->remove(harness.table_paths.logEntry(3));
    harness.writer_zk->remove(harness.table_paths.logEntry(4));

    /// Provide a re-established Keeper session; protocol section 10.6 requires reading `T/snapshot` upon session
    /// re-establishment and transitioning to `Truncated`.
    auto [reconnected_zk, _] = harness.newSession();
    {
        std::lock_guard lock(session_mutex);
        current_zk = reconnected_zk;
    }
    tailer.notify();

    ASSERT_TRUE(tailer.waitForSessionReestablishments(1, 5000));
    ASSERT_TRUE(tailer.waitForStatus(CatalogTailerStatus::Truncated, 5000));
    ASSERT_TRUE(tailer.latestSnapshot().has_value());
    EXPECT_EQ(tailer.latestSnapshot()->truncated_below, 5ULL);

    /// Simulate reloading snapshot at position 6 (`resetFromState`), then committing group `7..8` and verifying
    /// the tailer resumes tailing from sequence 7.
    CatalogSnapshotData reloaded_snap;
    reloaded_snap.position = 6;
    reloaded_snap.metadata = "CREATE TABLE t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k";
    p1.deriveFromSequence(2);
    p1.has_explicit_range = true;
    p2.deriveFromSequence(4);
    p2.has_explicit_range = true;
    p3.deriveFromSequence(6);
    p3.has_explicit_range = true;
    reloaded_snap.active_parts.emplace(p1.part_uuid, p1);
    reloaded_snap.active_parts.emplace(p2.part_uuid, p2);
    reloaded_snap.active_parts.emplace(p3.part_uuid, p3);

    tailer.resetFromState(CatalogState::fromSnapshot(reloaded_snap));
    auto p4 = makePart("tp4", "202612");
    harness.commitGroup(makeHeader(CatalogLogGroupType::AddParts, "tc4"), VectorWithMemoryTracking<CatalogPartRecord>{p4});
    ASSERT_EQ(tailer.waitForPosition(8, 5000), CatalogWaitResult::Reached);
    EXPECT_EQ(tailer.status(), CatalogTailerStatus::Running);
    EXPECT_EQ(tailer.stateSnapshot().activeParts().size(), 4UL);

    /// Now trigger truncation purely through the live `T/snapshot` watch while the session stays connected
    /// (`applied = 8`, `truncated_below = 10` -> `8 + 1 < 10`).
    snap_ptr.position = 10;
    snap_ptr.truncated_below = 10;
    harness.writer_zk->set(harness.table_paths.snapshot(), snap_ptr.serialize());
    ASSERT_TRUE(tailer.waitForStatus(CatalogTailerStatus::Truncated, 5000));

    tailer.stop();
}

TEST(CatalogLogTailer, PurgeDetectionViaDroppedWatchAndMissingNodes)
{
    /// 1) `T/dropped` transitions: absent -> `Dropped` (stays `Running`, upgrades watch to data watch) -> `Purging` (`Purging`).
    {
        SharedKeeperHarness harness;
        harness.bootstrapTable();

        auto [tailer_zk, _] = harness.newSession();
        CatalogLogTailer tailer(harness.table_paths, [zk = tailer_zk]() { return zk; });
        tailer.start();
        ASSERT_EQ(tailer.waitForPosition(0, 5000), CatalogWaitResult::Reached);

        CatalogDroppedRecord dropped{CatalogTableDropState::Dropped, "entry-0000000001"};
        harness.writer_zk->create(harness.table_paths.dropped(), dropped.serialize(), zkutil::CreateMode::Persistent);

        /// Commit an insert while table is `Dropped` (not yet `Purging`): tailer continues applying.
        auto p1 = makePart("dp1", "202612");
        harness.commitGroup(makeHeader(CatalogLogGroupType::AddParts, "dc1"), VectorWithMemoryTracking<CatalogPartRecord>{p1});
        ASSERT_EQ(tailer.waitForPosition(2, 5000), CatalogWaitResult::Reached);
        EXPECT_EQ(tailer.status(), CatalogTailerStatus::Running);

        /// Point of no return (`M-TABLE-PURGE` step 1): `T/dropped` becomes `Purging`.
        CatalogDroppedRecord purging{CatalogTableDropState::Purging, "entry-0000000001"};
        harness.writer_zk->set(harness.table_paths.dropped(), purging.serialize());
        ASSERT_TRUE(tailer.waitForStatus(CatalogTailerStatus::Purging, 5000));
        tailer.stop();
    }

    /// 2) Missing `T/log` (`M-TABLE-PURGE` step 2) stops the tailer with `Purging`.
    {
        SharedKeeperHarness harness;
        harness.bootstrapTable();
        harness.writer_zk->remove(harness.table_paths.logEntry(0));
        harness.writer_zk->remove(harness.table_paths.log());

        auto [tailer_zk, _] = harness.newSession();
        CatalogLogTailer tailer(harness.table_paths, [zk = tailer_zk]() { return zk; });
        EXPECT_EQ(tailer.pollOnce(), CatalogTailerStatus::Purging);
    }
}

#ifndef DEBUG_OR_SANITIZER_BUILD
TEST(CatalogLogTailer, RegisteredCommitIdResolutionAndDefenseInDepthSkip)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();

    auto [zk_a, _1] = harness.newSession();
    auto [zk_b, _2] = harness.newSession();
    CatalogLogTailer tailer_a(harness.table_paths, [zk = zk_a]() { return zk; });
    CatalogLogTailer tailer_b(harness.table_paths, [zk = zk_b]() { return zk; });

    const UUID bad_commit_id = makeUUID("commit-bad-replace");
    const UUID good_commit_id = makeUUID("commit-good-add");
    tailer_a.registerCommitId(bad_commit_id);
    tailer_a.registerCommitId(good_commit_id);

    /// Commit a violating `REPLACE_PARTS` (source part does not exist) followed by a valid `ADD_PARTS`.
    CatalogLogHeader bad_replace = makeHeader(CatalogLogGroupType::ReplaceParts, "unused");
    bad_replace.commit_id = bad_commit_id;
    bad_replace.replace_kind = CatalogReplaceKind::DropPart;
    bad_replace.source_parts = {makeUUID("nonexistent-part")};
    harness.commitGroup(bad_replace);

    CatalogLogHeader good_add = makeHeader(CatalogLogGroupType::AddParts, "unused");
    good_add.commit_id = good_commit_id;
    auto p1 = makePart("res_p1", "202612");
    auto [_, good_end] = harness.commitGroup(good_add, VectorWithMemoryTracking<CatalogPartRecord>{p1});

    EXPECT_EQ(tailer_a.syncAndApplyToTip(), CatalogTailerStatus::Running);
    EXPECT_EQ(tailer_b.syncAndApplyToTip(), CatalogTailerStatus::Running);

    /// Violating commit was skipped (not reported as applied), valid commit was applied and reported.
    EXPECT_EQ(tailer_a.lookupRegisteredCommit(bad_commit_id), std::nullopt);
    EXPECT_EQ(tailer_a.lookupRegisteredCommit(good_commit_id), good_end);

    const auto state_a = tailer_a.stateSnapshot();
    const auto state_b = tailer_b.stateSnapshot();
    EXPECT_EQ(state_a.skippedGroupsCount(), 1ULL);
    EXPECT_TRUE(state_a.sharedStateEquals(state_b));
    EXPECT_EQ(state_a.checksum(), state_b.checksum());
}
/// The conversion of an `ALTER` without parts to convert is done at once, and the query that waits for it must see that (`P2.11`).
TEST(CatalogLogTailer, RecordsRemovedParts)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    auto [zk, _] = harness.newSession();
    CatalogLogTailer tailer(harness.table_paths, [zk_ = zk]() { return zk_; });

    const auto p1 = makePart("r1", "1");
    const auto p2 = makePart("r2", "1");
    const auto p3 = makePart("r3", "2");
    harness.commitGroup(makeHeader(CatalogLogGroupType::AddParts, "a1"), VectorWithMemoryTracking<CatalogPartRecord>{p1, p2, p3});

    const auto uuids = [](const VectorWithMemoryTracking<CatalogPartRecord> & parts)
    {
        SetWithMemoryTracking<UUID> result;
        for (const auto & part : parts)
            result.insert(part.part_uuid);
        return result;
    };
    const auto commit = [&](CatalogLogHeader header)
    {
        tailer.recordRemovedParts(header.commit_id);
        harness.commitGroup(header);
        EXPECT_EQ(tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);
        return uuids(tailer.takeRemovedParts(header.commit_id));
    };

    auto drop_part = makeHeader(CatalogLogGroupType::ReplaceParts, "d1");
    drop_part.replace_kind = CatalogReplaceKind::DropPart;
    drop_part.source_parts = {p1.part_uuid};
    EXPECT_EQ(commit(drop_part), (SetWithMemoryTracking<UUID>{p1.part_uuid}));
    /// Taken once.
    EXPECT_TRUE(tailer.takeRemovedParts(drop_part.commit_id).empty());

    /// `p2` is there, but the group is skipped because of the other source: nothing was removed.
    auto skipped = makeHeader(CatalogLogGroupType::ReplaceParts, "d2");
    skipped.replace_kind = CatalogReplaceKind::DropPart;
    skipped.source_parts = {p2.part_uuid, makeUUID("nonexistent-part")};
#ifndef DEBUG_OR_SANITIZER_BUILD
    EXPECT_TRUE(commit(skipped).empty());
#endif

    /// The parts that another node adds before the drop are removed by it too; those of another partition are not.
    const auto p4 = makePart("r4", "1");
    harness.commitGroup(makeHeader(CatalogLogGroupType::AddParts, "a2"), VectorWithMemoryTracking<CatalogPartRecord>{p4});
    auto drop_partition = makeHeader(CatalogLogGroupType::DropRange, "d3");
    drop_partition.fence_versions = {{"1", 1}};
    EXPECT_EQ(commit(drop_partition), (SetWithMemoryTracking<UUID>{p2.part_uuid, p4.part_uuid}));

    /// The commit of another node is not recorded.
    auto other = makeHeader(CatalogLogGroupType::ReplaceParts, "d4");
    other.replace_kind = CatalogReplaceKind::DropPart;
    other.source_parts = {p3.part_uuid};
    harness.commitGroup(other);
    EXPECT_EQ(tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);
    EXPECT_TRUE(tailer.takeRemovedParts(other.commit_id).empty());
    EXPECT_TRUE(tailer.stateSnapshot().activeParts().empty());
}

TEST(CatalogState, ConversionWithoutParts)
{
    CatalogState state;
    auto create_hdr = makeHeader(CatalogLogGroupType::CreateTable, "c0");
    create_hdr.metadata = "CREATE TABLE t (x UInt64) ENGINE = SharedCatalogMergeTree ORDER BY x";
    state.applyGroup(0, create_hdr);

    auto alter = makeHeader(CatalogLogGroupType::AlterMetadata, "c1");
    alter.alter_metadata = "CREATE TABLE t (x UInt64, y UInt8) ENGINE = SharedCatalogMergeTree ORDER BY x";
    alter.new_metadata_version = 1;
    alter.new_layout_version = 1;
    alter.alter_mutation_fence_version = 1;
    alter.conversion_commands = "MATERIALIZE TTL";
    state.applyGroup(1, alter);

    EXPECT_EQ(state.lastConversionLayout(), 1ULL);
    EXPECT_TRUE(state.pendingMutations().empty());
    EXPECT_EQ(state.mutationStatus(2), CatalogMutationStatus::Done);
}

#endif

TEST(CatalogLogTailer, StateSnapshotAndLastAppliedEntryComeFromOneState)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    const auto p1 = makePart("atomic-state-1", "1");
    const auto p2 = makePart("atomic-state-2", "1");
    const auto [_, end] = harness.commitGroup(
        makeHeader(CatalogLogGroupType::AddParts, "atomic-state"), VectorWithMemoryTracking<CatalogPartRecord>{p1, p2});
    auto [zk, control] = harness.newSession();
    CatalogLogTailer tailer(harness.table_paths, [session = zk]() { return session; });
    ASSERT_EQ(tailer.pollOnce(), CatalogTailerStatus::Running);
    ASSERT_EQ(tailer.appliedPosition(), end);

    const size_t requests_before = control->requestCount();
    const auto [state, entry] = tailer.stateSnapshotAndLastAppliedEntry();
    ASSERT_TRUE(entry);
    EXPECT_EQ(state.position(), entry->position);
    EXPECT_EQ(state.position(), end);
    EXPECT_EQ(state.activeParts().size(), 2u);
    EXPECT_EQ(control->requestCount(), requests_before);
    Coordination::Stat current;
    harness.writer_zk->get(harness.table_paths.logEntry(end), &current);
    EXPECT_EQ(entry->czxid, current.czxid);
    EXPECT_EQ(entry->ctime, current.ctime);
}

TEST(CatalogLogTailer, RegisteredCommitCapturesAddedPartsBeforeLaterRemoval)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    auto [zk, _] = harness.newSession();
    CatalogLogTailer tailer(harness.table_paths, [zk_ = zk]() { return zk_; });

    const UUID add_for_merge_id = makeUUID("commit-add-for-merge");
    const UUID add_for_detach_id = makeUUID("commit-add-for-detach");
    tailer.registerCommitId(add_for_merge_id);
    tailer.registerCommitId(add_for_detach_id);

    /// Header at seq 1, `p1` at seq 2 (block 4), `p2` at seq 3 (block 6).
    const auto p1 = makePart("rc_p1", "1");
    const auto p2 = makePart("rc_p2", "1");
    auto add_for_merge = makeHeader(CatalogLogGroupType::AddParts, "unused");
    add_for_merge.commit_id = add_for_merge_id;
    auto [merge_add_hdr_seq, merge_add_end_seq] = harness.commitGroup(add_for_merge, VectorWithMemoryTracking<CatalogPartRecord>{p1, p2});
    ASSERT_EQ(merge_add_hdr_seq, 1ULL);
    ASSERT_EQ(merge_add_end_seq, 3ULL);

    /// Merge replaces `p1` and `p2` (header at seq 4, result at seq 5).
    auto merged = makePart("rc_merged", "1");
    merged.has_explicit_range = true;
    merged.min_block = 4;
    merged.max_block = 6;
    merged.level = 1;
    merged.data_version = 6;
    auto merge_hdr = makeHeader(CatalogLogGroupType::ReplaceParts, "commit-merge-rc");
    merge_hdr.replace_kind = CatalogReplaceKind::Merge;
    merge_hdr.source_parts = {p1.part_uuid, p2.part_uuid};
    harness.commitGroup(merge_hdr, VectorWithMemoryTracking<CatalogPartRecord>{merged});

    /// Header at seq 6, `p3` at seq 7 (block 14).
    const auto p3 = makePart("rc_p3", "2");
    auto add_for_detach = makeHeader(CatalogLogGroupType::AddParts, "unused");
    add_for_detach.commit_id = add_for_detach_id;
    auto [detach_add_hdr_seq, detach_add_end_seq] = harness.commitGroup(add_for_detach, VectorWithMemoryTracking<CatalogPartRecord>{p3});
    ASSERT_EQ(detach_add_hdr_seq, 6ULL);
    ASSERT_EQ(detach_add_end_seq, 7ULL);

    /// `DETACH` removes `p3` from active parts (header at seq 8).
    auto detach_hdr = makeHeader(CatalogLogGroupType::Detach, "commit-detach-rc");
    detach_hdr.part_uuids = {p3.part_uuid};
    detach_hdr.fence_versions = {{"2", 1}};
    harness.commitGroup(detach_hdr);

    /// All four groups apply in one catch-up pass.
    ASSERT_EQ(tailer.syncAndApplyToTip(), CatalogTailerStatus::Running);

    const auto state = tailer.stateSnapshot();
    EXPECT_EQ(state.findActivePart(p1.part_uuid), nullptr);
    EXPECT_EQ(state.findActivePart(p2.part_uuid), nullptr);
    EXPECT_EQ(state.findActivePart(p3.part_uuid), nullptr);
    EXPECT_NE(state.findActivePart(merged.part_uuid), nullptr);
    EXPECT_NE(state.findDetachedPart(p3.part_uuid), nullptr);

    const auto merge_commit = tailer.findRegisteredCommit(add_for_merge_id);
    ASSERT_TRUE(merge_commit.has_value());
    EXPECT_EQ(merge_commit->position, 3ULL);
    EXPECT_EQ(merge_commit->added_parts, (MapWithMemoryTracking<UUID, UInt64>{{p1.part_uuid, 4ULL}, {p2.part_uuid, 6ULL}}));

    const auto detach_commit = tailer.findRegisteredCommit(add_for_detach_id);
    ASSERT_TRUE(detach_commit.has_value());
    EXPECT_EQ(detach_commit->position, 7ULL);
    EXPECT_EQ(detach_commit->added_parts, (MapWithMemoryTracking<UUID, UInt64>{{p3.part_uuid, 14ULL}}));
}

/// A `MOVE` group (protocol sections 5.3 and 9.9) takes its parts out of the state, and one that contradicts the state is a violation.
TEST(CatalogState, MoveGroup)
{
    CatalogState state;
    auto create = makeHeader(CatalogLogGroupType::CreateTable, "create");
    create.metadata = "CREATE TABLE t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k";
    state.applyGroup(0, create);
    const auto p1 = makePart("move_p1", "1");
    const auto p2 = makePart("move_p2", "1");
    auto add = makeHeader(CatalogLogGroupType::AddParts, "add");
    add.part_count = 2;
    state.applyGroup(1, add, std::array{p1, p2});

    auto move = makeHeader(CatalogLogGroupType::Move, "move");
    move.part_uuids = {p1.part_uuid};
    move.fence_versions = {{"1", 1}};
    move.attach_table = makeUUID("target");
    move.attach_operation = "op-1";

    UInt64 sequence = 4;
#ifndef DEBUG_OR_SANITIZER_BUILD
    /// `LOGICAL_ERROR` aborts in debug and sanitizer builds.
    /// Every violation skips the group: the state stays, and the position moves on.
    const auto violation = [&](auto && change)
    {
        auto wrong = move;
        change(wrong);
        EXPECT_EQ(errorCodeOf([&] { state.applyGroup(sequence, wrong); }), ErrorCodes::LOGICAL_ERROR);
        EXPECT_EQ(state.position(), std::optional<UInt64>(sequence));
        EXPECT_EQ(state.activeParts().size(), 2ULL);
        ++sequence;
        return state.skippedGroups().back().reason;
    };
    EXPECT_EQ(violation([](auto & h) { h.attach_table = UUIDHelpers::Nil; }), "MOVE group names no target table or no operation");
    EXPECT_EQ(violation([](auto & h) { h.attach_operation.clear(); }), "MOVE group names no target table or no operation");
    EXPECT_EQ(violation([](auto & h) { h.part_uuids.clear(); }), "MOVE group lists no parts");
    EXPECT_TRUE(violation([](auto & h) { h.part_uuids = {makeUUID("unknown")}; }).ends_with("is not active"));
    EXPECT_TRUE(violation([&](auto & h) { h.part_uuids = {p1.part_uuid, p1.part_uuid}; }).ends_with("more than once"));
    EXPECT_TRUE(violation([](auto & h) { h.fence_versions = {{"1", 2}}; }).ends_with("is 2, expected 1"));
    EXPECT_TRUE(violation([](auto & h) { h.fence_versions.clear(); }).starts_with("MOVE patch fence partitions do not match"));
#endif

    const auto removed = state.activePartsRemovedBy(sequence, move);
    ASSERT_EQ(removed.size(), 1ULL);
    EXPECT_EQ(removed.front().part_uuid, p1.part_uuid);
    state.applyGroup(sequence, move);
    EXPECT_EQ(state.findActivePart(p1.part_uuid), nullptr);
    EXPECT_NE(state.findActivePart(p2.part_uuid), nullptr);
    EXPECT_EQ(state.findDetachedPart(p1.part_uuid), nullptr);
    EXPECT_EQ(state.pendingRemovals().at(p1.part_uuid).removal_position, sequence);
    EXPECT_FALSE(state.pendingRemovals().at(p1.part_uuid).covered_by_range_drop);
    EXPECT_EQ(state.patchFenceVersion("1"), 1ULL);
    EXPECT_EQ(state.position(), std::optional<UInt64>(sequence));
}

TEST(CatalogLogTailer, FaultInjectionUnderKeeperErrorsAndMidGroupDisconnects)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();

    CatalogState reference_state;
    {
        CatalogLogHeader create_hdr = makeHeader(CatalogLogGroupType::CreateTable, "commit-create");
        create_hdr.metadata = "CREATE TABLE t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k";
        reference_state.applyGroup(0, create_hdr);
    }

    /// Commit 20 mixed multi-part groups (`ADD_PARTS`, `REPLACE_PARTS`, `DROP_RANGE`, `MUTATION`, `ALTER_METADATA`, `PATCH`).
    VectorWithMemoryTracking<UUID> active_in_p0;
    UInt64 last_end_seq = 0;
    for (int step = 0; step < 12; ++step)
    {
        auto a = makePart("fi_a_" + std::to_string(step), "202612", reference_state.layoutVersion());
        auto b = makePart("fi_b_" + std::to_string(step), "202612", reference_state.layoutVersion());
        auto c = makePart("fi_c_" + std::to_string(step), "202611", reference_state.layoutVersion());
        auto add_hdr = makeHeader(CatalogLogGroupType::AddParts, "fi_add_" + std::to_string(step));
        auto [h_seq, e_seq] = harness.commitGroup(add_hdr, VectorWithMemoryTracking<CatalogPartRecord>{a, b, c});
        add_hdr.part_count = 3;
        reference_state.applyGroup(h_seq, add_hdr, std::array{a, b, c});
        active_in_p0.push_back(a.part_uuid);
        active_in_p0.push_back(b.part_uuid);
        last_end_seq = e_seq;

        if (step % 3 == 1 && active_in_p0.size() >= 2)
        {
            UUID s1 = active_in_p0[active_in_p0.size() - 2];
            UUID s2 = active_in_p0[active_in_p0.size() - 1];
            active_in_p0.resize(active_in_p0.size() - 2);

            const auto * r1 = reference_state.findActivePart(s1);
            const auto * r2 = reference_state.findActivePart(s2);
            auto merged = makePart("fi_m_" + std::to_string(step), "202612", reference_state.layoutVersion());
            merged.has_explicit_range = true;
            merged.min_block = std::min(r1->min_block, r2->min_block);
            merged.max_block = std::max(r1->max_block, r2->max_block);
            merged.level = std::max(r1->level, r2->level) + 1;
            merged.data_version = std::max(r1->data_version, r2->data_version);

            auto merge_hdr = makeHeader(CatalogLogGroupType::ReplaceParts, "fi_merge_" + std::to_string(step));
            merge_hdr.replace_kind = CatalogReplaceKind::Merge;
            merge_hdr.source_parts = {s1, s2};
            auto [mh_seq, me_seq] = harness.commitGroup(merge_hdr, VectorWithMemoryTracking<CatalogPartRecord>{merged});
            merge_hdr.part_count = 1;
            reference_state.applyGroup(mh_seq, merge_hdr, std::array{merged});
            active_in_p0.push_back(merged.part_uuid);
            last_end_seq = me_seq;
        }

        if (step == 5)
        {
            auto drop_hdr = makeHeader(CatalogLogGroupType::DropRange, "fi_drop");
            drop_hdr.fence_versions = {{"202611", 1}};
            auto [dh_seq, de_seq] = harness.commitGroup(drop_hdr);
            reference_state.applyGroup(dh_seq, drop_hdr);
            last_end_seq = de_seq;
        }

        if (step == 8)
        {
            auto alter_hdr = makeHeader(CatalogLogGroupType::AlterMetadata, "fi_alter");
            alter_hdr.alter_metadata = "CREATE TABLE t (k UInt64, v UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k";
            alter_hdr.new_metadata_version = reference_state.metadataVersion() + 1;
            alter_hdr.new_layout_version = reference_state.layoutVersion() + 1;
            alter_hdr.alter_mutation_fence_version = reference_state.mutationFenceVersion() + 1;
            auto [ah_seq, ae_seq] = harness.commitGroup(alter_hdr);
            reference_state.applyGroup(ah_seq, alter_hdr);
            last_end_seq = ae_seq;
        }
    }

    /// Run `CatalogLogTailer` over `ZooKeeperWithFaultInjection` with 20% fault probability across multiple seeds,
    /// plus an explicit mid-group connection loss injected on the part-node read of `entry-0000000003`.
    for (UInt64 seed : {101ULL, 2026ULL, 99991ULL})
    {
        std::atomic<UInt64> sessions_created{0};
        CatalogLogTailer tailer(
            harness.table_paths,
            [&, seed]() -> ZooKeeperWithFaultInjectionPtr
            {
                const UInt64 idx = sessions_created.fetch_add(1, std::memory_order_relaxed);
                auto [raw_zk, spy_ctrl] = harness.newSession();
                if (idx == 0)
                {
                    /// Force a mid-group `ZCONNECTIONLOSS` while reading interior part node `entry-0000000003`.
                    std::lock_guard lock(spy_ctrl->mutex);
                    spy_ctrl->fail_next_get_or_multi = true;
                    spy_ctrl->fail_on_path_substring = "entry-0000000003";
                }
                return ZooKeeperWithFaultInjection::createInstance(
                    /*fault_injection_probability=*/0.20,
                    seed + idx * 7919ULL,
                    raw_zk,
                    "scmt_tailer_fi",
                    nullptr);
            },
            {},
            /*retry_backoff_ms_=*/1);

        FailPointInjection::enableFailPoint("scmt_catalog_tailer_fail_mid_group");
        tailer.start();
        ASSERT_EQ(tailer.waitForPosition(last_end_seq, 15000), CatalogWaitResult::Reached) << "Seed " << seed;
        tailer.stop();
        FailPointInjection::disableFailPoint("scmt_catalog_tailer_fail_mid_group");

        EXPECT_GT(sessions_created.load(), 1ULL);
        EXPECT_GT(tailer.sessionReestablishments(), 0ULL);
        const CatalogState actual = tailer.stateSnapshot();
        EXPECT_TRUE(actual.sharedStateEquals(reference_state)) << "Seed " << seed;
        EXPECT_EQ(actual.checksum(), reference_state.checksum()) << "Seed " << seed;
        EXPECT_EQ(actual.skippedGroupsCount(), 0ULL);
    }
}

/// Reading ahead: the tests below fill the log with groups, and look at what one pass of the applier reads and applies.
namespace
{

/// Adds one part to the partition `1`. Returns the position of the group.
UInt64 commitOnePart(const SharedKeeperHarness & harness, const String & seed)
{
    return harness.commitGroup(
        makeHeader(CatalogLogGroupType::AddParts, "commit-" + seed), VectorWithMemoryTracking<CatalogPartRecord>{makePart(seed, "1")}).second;
}

UInt64 commitParts(const SharedKeeperHarness & harness, const String & seed, size_t count)
{
    VectorWithMemoryTracking<CatalogPartRecord> parts;
    for (size_t i = 0; i < count; ++i)
        parts.push_back(makePart(seed + "-" + std::to_string(i), "1"));
    return harness.commitGroup(makeHeader(CatalogLogGroupType::AddParts, "commit-" + seed), parts).second;
}

/// Records how many nodes every multi-read of the session reads.
std::shared_ptr<VectorWithMemoryTracking<size_t>> recordReadSizes(SpySessionControl & control)
{
    auto sizes = std::make_shared<VectorWithMemoryTracking<size_t>>();
    control.on_multi = [sizes](std::span<const Coordination::RequestPtr> requests) -> std::optional<Coordination::Error>
    {
        sizes->push_back(requests.size());
        return std::nullopt;
    };
    return sizes;
}

/// Calls `callback` before every multi-read that contains `path` is sent. The last applied entry can be the first
/// request of the batch, before the new log entries.
void beforeReadOf(SpySessionControl & control, const String & path, std::function<void()> callback)
{
    control.on_multi = [path, callback](std::span<const Coordination::RequestPtr> requests) -> std::optional<Coordination::Error>
    {
        if (std::ranges::any_of(requests, [&](const auto & request) { return request->getPath() == path; }))
            callback();
        return std::nullopt;
    };
}

}

/// An applier that is behind reads many entries with one request, and wakes the waiting threads once for all of them.
TEST(CatalogLogTailer, ReadAheadCatchesUpWithFewRequests)
{
    constexpr size_t groups = 500;
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    UInt64 end = 0;
    for (size_t i = 0; i < groups; ++i)
        end = commitOnePart(harness, "ra" + std::to_string(i));
    ASSERT_EQ(end, 2 * groups);

    auto [zk, control] = harness.newSession();
    const auto read_sizes = recordReadSizes(*control);
    CatalogLogTailer tailer(harness.table_paths, [session = zk]() { return session; });
    size_t notifications = 0;
    tailer.setAppliedCallback([&] { ++notifications; });

    ASSERT_EQ(tailer.pollOnce(), CatalogTailerStatus::Running);
    EXPECT_EQ(tailer.appliedPosition(), end);
    EXPECT_EQ(tailer.activePartsCount(), groups);
    EXPECT_LT(control->requestCount(), groups / 20);
    EXPECT_LT(notifications, groups / 20);
    for (const size_t size : *read_sizes)
        EXPECT_LE(size, 513UL);

    /// At the tip the reads are small again.
    ASSERT_EQ(tailer.pollOnce(), CatalogTailerStatus::Running);
    read_sizes->clear();
    commitOnePart(harness, "ra-tip");
    ASSERT_EQ(tailer.pollOnce(), CatalogTailerStatus::Running);
    EXPECT_EQ(tailer.appliedPosition(), end + 2);
    ASSERT_FALSE(read_sizes->empty());
    for (const size_t size : *read_sizes)
        EXPECT_LE(size, 5UL);

    /// Without `MULTI_READ` the client sends the reads one by one.
    harness.features->disable(KeeperFeatureFlag::MULTI_READ);
    auto [plain_zk, plain_control] = harness.newSession();
    CatalogLogTailer plain_tailer(harness.table_paths, [session = plain_zk]() { return session; });
    ASSERT_EQ(plain_tailer.pollOnce(), CatalogTailerStatus::Running);
    EXPECT_EQ(plain_control->multi_requests, 0UL);
    EXPECT_TRUE(plain_tailer.stateSnapshot().sharedStateEquals(tailer.stateSnapshot()));
}

/// The numbers are those of an applier that reads the header, then the parts, then finds that no entry follows.
TEST(CatalogLogTailer, ReadAheadCostsNoMoreRequestsAtTheTip)
{
    /// `T/snapshot`, `T/dropped` and `T/log`, before the entries are read and after a missing one.
    constexpr size_t checks = 6;
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    {
        auto [zk, control] = harness.newSession();
        CatalogLogTailer tailer(harness.table_paths, [session = zk]() { return session; });
        const auto requests_of_a_pass = [&]
        {
            const size_t before = control->requestCount();
            EXPECT_EQ(tailer.pollOnce(), CatalogTailerStatus::Running);
            return control->requestCount() - before;
        };
        requests_of_a_pass();

        EXPECT_LE(requests_of_a_pass(), checks + 1);

        UInt64 end = commitOnePart(harness, "tip-one");
        EXPECT_LE(requests_of_a_pass(), checks + 3);
        EXPECT_EQ(tailer.appliedPosition(), end);

        auto drop = makeHeader(CatalogLogGroupType::DropRange, "tip-drop");
        drop.fence_versions = {{"1", 1}};
        end = harness.commitGroup(drop).second;
        EXPECT_LE(requests_of_a_pass(), checks + 2);
        EXPECT_EQ(tailer.appliedPosition(), end);

        end = commitParts(harness, "tip-many", 1000);
        EXPECT_LE(requests_of_a_pass(), checks + 3);
        EXPECT_EQ(tailer.appliedPosition(), end);
        EXPECT_EQ(tailer.activePartsCount(), 1000UL);
    }

    /// The background thread also sets a watch on the next entry.
    auto [zk, control] = harness.newSession();
    CatalogLogTailer tailer(
        harness.table_paths, [session = zk]() { return session; }, CatalogState{}, /*retry_backoff_ms_=*/ 5,
        CatalogLogTailer::StatusCallback{}, /*watch_fallback_poll_ms_=*/ 0);
    ASSERT_EQ(tailer.pollOnce(), CatalogTailerStatus::Running);
    const UInt64 next = tailer.nextExpectedSequence();
    const size_t before = control->requestCount();
    tailer.start();
    ASSERT_TRUE(control->waitForExistsWatch(harness.table_paths.logEntry(next), std::chrono::seconds(30)));
    const UInt64 end = commitOnePart(harness, "tip-background");
    ASSERT_EQ(tailer.waitForPosition(end, 30000), CatalogWaitResult::Reached);
    ASSERT_TRUE(control->waitForExistsWatch(harness.table_paths.logEntry(end + 1), std::chrono::seconds(30)));
    tailer.stop();
    EXPECT_LE(control->requestCount() - before, (checks + 2) + (checks + 4));
}

/// The size of the entries limits a read too.
TEST(CatalogLogTailer, ReadAheadIsLimitedByBytes)
{
    constexpr size_t entry_bytes = 200 * 1024;
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    UInt64 end = 0;
    for (size_t i = 1; i <= 40; ++i)
    {
        auto alter = makeHeader(CatalogLogGroupType::AlterMetadata, "bytes-" + std::to_string(i));
        alter.alter_metadata = String(entry_bytes, 'x');
        alter.new_metadata_version = i;
        end = harness.commitGroup(alter).second;
    }

    auto [zk, control] = harness.newSession();
    const auto read_sizes = recordReadSizes(*control);
    CatalogLogTailer tailer(harness.table_paths, [session = zk]() { return session; });
    ASSERT_EQ(tailer.pollOnce(), CatalogTailerStatus::Running);
    EXPECT_EQ(tailer.appliedPosition(), end);
    EXPECT_EQ(tailer.metadataVersion(), 40ULL);
    ASSERT_GT(read_sizes->size(), 2UL);
    /// The first read knows no size yet. The second knows that of a small entry and three large ones.
    for (size_t i = 0; i < read_sizes->size(); ++i)
    {
        const size_t identity_reads = i == 0 ? 0 : 1;
        EXPECT_LE((*read_sizes)[i], (i < 2 ? 8UL : 1024 * 1024 / entry_bytes) + identity_reads) << "read " << i;
    }
}

/// A read that finds an entry after a missing one applies the groups before the gap and nothing after it.
TEST(CatalogLogTailer, ReadAheadStopsAtAMissingEntry)
{
    /// Entries: 0 `CREATE`, 1..2, 3..4, 5..6, 7..8. The first read has 0..3, the second starts at 4.
    const auto fill = [](SharedKeeperHarness & harness)
    {
        harness.bootstrapTable();
        for (size_t i = 0; i < 4; ++i)
            commitOnePart(harness, "gap" + std::to_string(i));
    };

    /// A group or only its header is missing, and the log is neither truncated nor purged: this is the tip.
    for (const bool only_header : {false, true})
    {
        SCOPED_TRACE(only_header);
        SharedKeeperHarness harness;
        fill(harness);
        harness.writer_zk->remove(harness.table_paths.logEntry(5));
        if (!only_header)
            harness.writer_zk->remove(harness.table_paths.logEntry(6));
        auto [zk, _] = harness.newSession();
        CatalogLogTailer tailer(harness.table_paths, [session = zk]() { return session; });
        for (size_t pass = 0; pass < 2; ++pass)
        {
            EXPECT_EQ(tailer.pollOnce(), CatalogTailerStatus::Running);
            EXPECT_EQ(tailer.appliedPosition(), 4ULL);
            EXPECT_EQ(tailer.activePartsCount(), 2UL);
        }
    }

    /// A part is missing: the applier fails closed before the group.
    {
        SharedKeeperHarness harness;
        fill(harness);
        harness.writer_zk->remove(harness.table_paths.logEntry(6));
        auto [zk, _] = harness.newSession();
        CatalogLogTailer tailer(harness.table_paths, [session = zk]() { return session; });
        EXPECT_EQ(errorCodeOf([&] { tailer.pollOnce(); }), ErrorCodes::CORRUPTED_DATA);
        EXPECT_EQ(tailer.status(), CatalogTailerStatus::FailedClosed);
        EXPECT_EQ(tailer.appliedPosition(), 4ULL);
        EXPECT_EQ(tailer.activePartsCount(), 2UL);
    }
}

/// The log is truncated or the table is purged after the check of `T/snapshot` and `T/dropped` at the start of a pass, before the
/// second read of entries. A deletion in batches leaves entries after the deleted ones.
TEST(CatalogLogTailer, ReadAheadDetectsTruncationAndPurge)
{
    enum class Event { Truncation, Purge, PurgedLog };
    for (const Event event : {Event::Truncation, Event::Purge, Event::PurgedLog})
    {
        /// The first entry that is deleted: the header at 5, or the part at 6 of the group that the second read starts with.
        for (const UInt64 first_deleted : {5ULL, 6ULL})
        {
            SCOPED_TRACE(testing::Message() << "event " << static_cast<int>(event) << ", first deleted entry " << first_deleted);
            SharedKeeperHarness harness;
            harness.bootstrapTable();
            /// 1..2, 3..4, 5..7, 8..9, 10..11. The first pass applies up to 4, the next pass reads from 5.
            commitOnePart(harness, "tp0");
            commitOnePart(harness, "tp1");
            auto [zk, control] = harness.newSession();
            CatalogLogTailer tailer(harness.table_paths, [session = zk]() { return session; });
            ASSERT_EQ(tailer.pollOnce(), CatalogTailerStatus::Running);
            ASSERT_EQ(tailer.appliedPosition(), 4ULL);
            commitParts(harness, "tp2", 2);
            commitOnePart(harness, "tp3");
            const UInt64 end = commitOnePart(harness, "tp4");
            ASSERT_EQ(end, 11ULL);

            bool done = false;
            beforeReadOf(*control, harness.table_paths.logEntry(5), [&]
            {
                if (std::exchange(done, true))
                    return;
                if (event == Event::Truncation)
                {
                    CatalogSnapshotPointer pointer;
                    pointer.position = 11;
                    pointer.root = "snapshots/t/11/root";
                    pointer.truncated_below = 10;
                    harness.writer_zk->set(harness.table_paths.snapshot(), pointer.serialize());
                }
                else
                {
                    CatalogDroppedRecord dropped{CatalogTableDropState::Purging, "entry-0000000001"};
                    harness.writer_zk->create(harness.table_paths.dropped(), dropped.serialize(), zkutil::CreateMode::Persistent);
                }
                if (event == Event::PurgedLog)
                    harness.writer_zk->removeRecursive(harness.table_paths.log());
                else
                    harness.writer_zk->remove(harness.table_paths.logEntry(first_deleted));
            });

            EXPECT_EQ(tailer.pollOnce(), event == Event::Truncation ? CatalogTailerStatus::Truncated : CatalogTailerStatus::Purging);
            EXPECT_TRUE(done);
            EXPECT_EQ(tailer.appliedPosition(), 4ULL);
            EXPECT_EQ(tailer.activePartsCount(), 2UL);
        }
    }
}

/// The session is lost after a read that ended inside a group: the groups before it stay applied, the entries that were read of
/// it are dropped, and the next session reads it from its header.
TEST(CatalogLogTailer, ReadAheadSurvivesSessionLoss)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    /// 1..2, 3..8, 9..10. The first read has 0..3, that is, the header at 3 without its parts.
    commitOnePart(harness, "sl0");
    commitParts(harness, "sl1", 5);
    const UInt64 end = commitOnePart(harness, "sl2");
    ASSERT_EQ(end, 10ULL);

    size_t sessions = 0;
    CatalogLogTailer tailer(harness.table_paths, [&]
    {
        auto [zk, control] = harness.newSession();
        if (sessions++ == 0)
        {
            std::lock_guard lock(control->mutex);
            control->expire_next_get_or_multi = true;
            control->fail_on_path_substring = "entry-0000000005";
        }
        return zk;
    });

    EXPECT_THROW(tailer.pollOnce(), Coordination::Exception);
    EXPECT_EQ(tailer.appliedPosition(), 2ULL);
    EXPECT_EQ(tailer.activePartsCount(), 1UL);
    EXPECT_EQ(tailer.status(), CatalogTailerStatus::Running);

    EXPECT_EQ(tailer.pollOnce(), CatalogTailerStatus::Running);
    EXPECT_EQ(sessions, 2UL);
    EXPECT_EQ(tailer.sessionReestablishments(), 1ULL);
    EXPECT_EQ(tailer.appliedPosition(), end);

    auto [zk, _] = harness.newSession();
    CatalogLogTailer reference(harness.table_paths, [session = zk]() { return session; });
    ASSERT_EQ(reference.pollOnce(), CatalogTailerStatus::Running);
    EXPECT_TRUE(tailer.stateSnapshot().sharedStateEquals(reference.stateSnapshot()));
    EXPECT_EQ(tailer.activePartsCount(), 7UL);
}
