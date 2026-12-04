# `MAX_BLOCK_NUMBER` and block number audit (P0.5)

Work item `P0.5` of [the plan](clickhouse-on-ceph-plan.md); background in sections 5.4 and 9.3 of
[the design](clickhouse-on-ceph.md). It answers two questions:

1. Which code limits block numbers and mutation versions to 32 bits?
2. Does shared code assume that block numbers are consecutive, or that every number belongs to an inserted block?
   `SharedCatalogMergeTree` uses `2 · seq` for blocks and mutations and `2P + 1` for patch versions (D10).

Audited at commit `bfb561c0b6a`, by reading the code. Function names are given instead of line numbers.

## 1. Uses of `MergeTreePartInfo::MAX_BLOCK_NUMBER`

Before this change: `UInt32`, equal to the `Int32` maximum. Now: `Int64`, equal to the `Int64` maximum.

| File, function | Use | Persisted | Now |
|---|---|---|---|
| `MergeTreePartInfo.h` | definition | — | `Int64` maximum |
| `MergeTreeData.cpp`, `clearPartsFromFilesystemImplMaybeInParallel` (`split_into_independent_ranges`) | `mutation` of a range that must cover every part in it | no | `MAX_BLOCK_NUMBER` |
| `MergeTreeData.cpp`, `removePartsInRangeFromWorkingSetAndGetPartsToRemoveFromZooKeeper` | initial value of `min_block` of the empty covering part, lowered with `std::min` | only through the resulting minimum | `MAX_BLOCK_NUMBER` |
| `ReplicatedMergeTreeQueue.cpp`, `getPartNamesToMutate` | `mutation` of the range of parts affected by a mutation | no | `MAX_BLOCK_NUMBER` |
| `Compaction/MergePredicates/DistributedMergePredicate.h`, `canMergeParts` | `mutation` of the gap between two merge candidates | no | `MAX_BLOCK_NUMBER` |
| `StorageReplicatedMergeTree.cpp`, `getFakePartCoveringAllPartsInPartition` | `mutation` of the `DROP_RANGE` / `REPLACE_RANGE` virtual part | **yes**: part name in the replication log | `REPLICATED_DROP_RANGE_MUTATION`, the old value |

With the old value, a covering range silently did not cover a part whose mutation version was above the `Int32`
maximum, because `MergeTreePartInfo::contains` requires `mutation >= rhs.mutation`.

The `ReplicatedMergeTree` log keeps the old value on purpose. Replicas of older versions parse the mutation of a part
name as `UInt32`, and `ReplicatedMergeTree` numbers come from per-partition Keeper counters, far below the limit.
`ReplicatedMergeTree` therefore keeps its 32-bit practical limit. `SharedCatalogMergeTree` has no such log: its
`DROP_RANGE` groups must use `MAX_BLOCK_NUMBER` as the mutation of a covering range, never
`REPLICATED_DROP_RANGE_MUTATION`.

## 2. Other places that limited the width

| File, function | Problem | Resolution |
|---|---|---|
| `MergeTreePartInfo.cpp`, `tryParsePartName` | `mutation` was read into `UInt32`: larger values wrapped silently, and the part was not usable under its name | fixed: `Int64`, negative values rejected |
| `MergeTreeData.cpp`, `split_into_independent_ranges` | a fake `level` computed as `static_cast<UInt32>(max_block - min_block)` truncates for wide ranges | fixed: `MAX_LEVEL`, containment by block range only |
| `StorageReplicatedMergeTree.cpp`, `checkPartsImpl` | block counts of missing parts accumulated in `int` (initial value `0`); log and exception text only | fixed: `UInt64{0}` |

Checked and already 64-bit: `min_block`, `max_block`, `mutation` and their binary serialization;
`SimpleIncrement`; `MergeTreeMutationEntry` file names; `EphemeralLockInZooKeeper` number parsing;
`block-` node parsing in `ReplicatedMergeTreeQueue` and `StorageReplicatedMergeTree`;
`ReplicatedMergeTreeMutationEntry::block_numbers`; the `_block_number` and `_data_version` columns;
`PatchPartIndex` data versions; the block and version columns of the `system` tables.

## 3. Consecutive numbers and "every number is an inserted block"

Existing tables already break both assumptions: mutations, lightweight updates and range drops take numbers from the
same counter as inserts (`insert_increment` in `StorageMergeTree`, `block_numbers/<partition_id>` in
`StorageReplicatedMergeTree`), and merges remove numbers. Shared code therefore cannot rely on them in general.
The places that look at adjacency, block counts or block numbers of one part:

| File, function | What it assumes | Effect with `2 · seq` and `2P + 1` |
|---|---|---|
| `MergeTreePartInfo::areAllBlockNumbersCovered`, used by `StorageReplicatedMergeTree::checkPartsImpl` | covering parts are adjacent: `previous.max_block + 1 == next.min_block` | **would always be false** for sparse numbers. Fail-closed: an unexpected part is not considered restorable. `ReplicatedMergeTree` only; the new engine takes its parts from the catalog and must not use this function |
| `DistributedMergePredicate::canMergeParts` | `left.max_block + 1 < right.min_block` means there is a gap to examine | correct: it then searches the gap for committing blocks and virtual parts. With sparse numbers the search happens for every pair; the new engine has no committing blocks |
| `enrichSubscription` (`Streaming/Subscription`) | `part.min_block <= cursor + 1` means no gap | correct: otherwise it asks `MergeTreeCursorPromoter::canPromote`. Streaming reads on the new engine must supply a promoter |
| `getPatchesToApplyOnMerge` | no patch fits if `min_source_data_version + 1 == next_mutation_version` | holds: versions are unique, and nothing lies strictly between adjacent integers |
| `ReplaceRangeEntry::isMovePartitionOrAttachFrom` | a range of one number (`getBlocksCount() == 1`) is `MOVE` / `ATTACH PARTITION FROM`, `REPLACE` spans at least two | `ReplicatedMergeTree` log only; the new engine records the operation type in the group header |
| `getFakePartCoveringAllPartsInPartition` | the allocated number minus one bounds the dropped range | `ReplicatedMergeTree` only |
| `grabActivePartsToRemoveForDropRange` | `min_block == 0` marks a partition drop rather than `DROP PART` | holds: a part node follows its group header, so its `seq` is at least 1 and its block number at least 2 |
| `MergeTreePartMinMaxIndex` (`load`, and filling the index inherited from a source part) | `min_block == max_block`, level 0, mutation 0 is an inserted block, so `_block_number` is that number | holds: patch parts are excluded explicitly (`isPatch`) |
| `StorageReplicatedMergeTree::executeFetch` (failed quorum) | a quorum part has one block number | holds for inserts; no quorum in the new engine |
| `ParallelReplicasReadingCoordinator` | `getBlocksCount()` orders parts by size | heuristic only |

No code branches on the parity of a number. Merge selectors do not look at block numbers.

**Patch parts** (`PatchParts/`). Data versions are compared only by order: `getPatchPartsByPartition`,
`findDataVersionInRange` (a merge of patch parts must not span the data version of a regular part),
`patchHasHigherDataVersion`, `PatchPartIndex::getPatchParts`, and the `_data_version` comparison in
`PatchJoinCache`. None requires a version to be an allocated block number, to be even, or to follow another by one.
`getMinUpdateBlockNumber` and the `committing_blocks` overload of `getPatchPartsByPartition` exist for in-flight
numbers, which the new engine does not have: its merge predicate passes none.

## 4. Conclusion for D10 and risk R11

No code found that `2 · seq` block numbers and `2P + 1` patch versions would break in the paths the new engine
reuses. The alternative numbering of R11 is not needed. Constraints on later items:

- The new engine uses `MergeTreePartInfo::MAX_BLOCK_NUMBER` for its covering ranges (`P1.9`, `P2`).
- The new engine does not use `areAllBlockNumbersCovered` and does not infer an operation type from a block count.
- Part names get longer: `min_block`, `max_block` and `mutation` may each take 19 digits. Limits derived from the
  file name length (long partition IDs, `patch-` partition IDs, `detached` prefixes) are reached somewhat earlier.
- Names of parts with a mutation version above the `UInt32` maximum are not readable by older server versions.

## 5. Tests

`tests/queries/0_stateless/05961_large_block_numbers.sh` loads parts with block numbers and a mutation version above
the 32-bit range, then inserts, mutates, updates, merges, detaches, attaches and drops them.

The `ReplicatedMergeTree` and merge-predicate uses of section 1 cannot be reached with large numbers from SQL,
because Keeper counters cannot be set. The existing tests cover their behaviour at ordinary numbers only.
