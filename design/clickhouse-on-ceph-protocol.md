# ClickHouse on Ceph: catalog protocol specification

Status: draft 1, 2026-12-01. Work item `P0.1` of `design/clickhouse-on-ceph-plan.md`. Written against
`design/clickhouse-on-ceph.md` revision 7, which carries the changes this specification makes to revision 6
(section 13 here, and "Changes from revision 6" in the design).

This document is normative for:

- the Keeper layout of the catalog (section 4), which it freezes;
- every Keeper write of `SharedCatalogMergeTree` and of the roles around it (GC leader, scheduler, merge workers):
  each write is an operation list with its checks, the source of every expected version, and the meaning of every
  failure (sections 7–11);
- the invariants these writes maintain (section 6), which the model of `P0.2`–`P0.4` checks.

"Design §5.5" refers to `design/clickhouse-on-ceph.md`; section numbers without a prefix refer to this document.

## 1. Scope

The deliverable of `P0.1` is "every `multi` of design §5.5–§5.9 and §9 as an operation list with checks; Keeper
layout of design §5.2 frozen". Those `multi`s depend on writes defined in other parts of the design: the blobset
intent, owner liveness, leader fencing, table creation and drop, merge assignments, the deduplication window. This
specification lists them as well, so that every write under the catalog root is in one place. The model
(`P0.2`–`P0.4`) and item 4 of the plan's definition of done ("every `multi` in the code maps to a model action") need
exactly that.

Every write has a stable identifier (`M-INSERT`, `M-GC-DELETE`, ...). Code comments, failpoint names (`P0.8`), and
model actions use these identifiers.

Not in this document:

- byte encodings of node data and log entries (`P1.3`); sections 4 and 5 define their logical fields;
- objects of the meta store (design §5.15), except where a Keeper write depends on them;
- the batching interval and exact format of `readers/*` position updates (`P0.7`, which extends section 10.4);
- the list of failpoints and fault-injection paths (`P0.8`, which extends this document per write);
- Keeper capacity numbers (`P0.9`; section 12.3 gives the operation counts it needs).

Where this specification and the design text differ, this specification is normative. The differences are listed in
section 13 and were applied to the design in the same change.

## 2. Keeper semantics relied upon

The catalog requires ClickHouse Keeper (design D9). It relies on the following properties, checked in this tree.

| ID | Property | Where |
|----|----------|-------|
| K1 | A `multi` is applied atomically. Its operations are preprocessed in order against the uncommitted state, so an operation sees the effects of earlier operations of the same `multi` (for example, a node created by operation 1 is the parent for operation 2). At the first failing operation the whole `multi` is rolled back; the response carries that operation's index and error, and `ZRUNTIMEINCONSISTENCY` for the later ones. | `preprocess` for `ZooKeeperMultiRequest` and `KeeperStorageImpl::preprocessRequest`, `src/Coordination/KeeperStorageImpl.cpp` |
| K2 | Every node has a 64-bit sequence counter (`KeeperNodeStats::ephemeral_or_seq_num_or_ttl`), incremented by **every** child `create`, sequential or not, and never decremented. A sequential child is named by its prefix and the counter, zero-padded to 10 digits; above 10^10 the name has more digits. | `preprocess` for `ZooKeeperCreateRequest`; `src/Coordination/KeeperCommon.h` |
| K3 | A failed `multi` changes nothing, including sequence counters: the staged deltas are rolled back. | K1 |
| K4 | Hence the sequential nodes created by one `multi` under a parent under which nothing else is created get consecutive numbers in operation order, and every `create` response carries its `path_created`. | K1, K2; `process` for `ZooKeeperCreateRequest` |
| K5 | `set` increments the data version by one, even if the data does not change, and sets `mtime`. A `set`, `check`, or `remove` with an expected version fails with `ZBADVERSION` on a mismatch; version −1 matches any version. Data versions are `int32`. | `preprocess` for `ZooKeeperSetRequest`, `ZooKeeperCheckRequest`, `ZooKeeperRemoveRequest`; `KeeperNodeStats::version` |
| K6 | `CheckNotExists` (feature flag `CHECK_NOT_EXISTS`) with version −1 fails with `ZNODEEXISTS` if the node exists. | `preprocess` for `ZooKeeperCheckRequest` |
| K7 | `CreateIfNotExists` (feature flag `CREATE_IF_NOT_EXISTS`) succeeds without a change if the node exists; otherwise it is a `create`, and fails with `ZNONODE` if the parent is missing. | `preprocess` for `ZooKeeperCreateRequest` |
| K8 | `remove` fails with `ZNONODE`, `ZBADVERSION`, or `ZNOTEMPTY` (the node has children). `create` fails with `ZNONODE` (parent missing), `ZNODEEXISTS`, or `ZNOCHILDRENFOREPHEMERALS`. | as above |
| K9 | Every `multi` and every `sync` goes through Raft (`isReadRequest` is false for `OpNum::Multi`, even with only `check` operations, and for `Sync`), and the reads of a session are executed after its earlier requests. After a `sync` or a write of a session returns, later reads of that session observe at least the state at that point. Reads without a preceding `sync` can be stale. | `src/Common/ZooKeeper/ZooKeeperCommon.h`; "Read request must be executed after all previous requests from the same session", `src/Coordination/KeeperRequestDispatcher.cpp` |
| K10 | `ctime` and `mtime` are the wall clock of the Keeper server that received the request, taken on receipt; not the leader's clock. | `KeeperRequestDispatcher::putRequest` |
| K11 | An ephemeral node is removed when its session closes or expires. A client can observe the loss of its session before the server expires it, so for a while its old ephemeral nodes still exist. | |
| K12 | A request sent before a connection loss can still be applied after requests of a new session of the same client: there is no order between sessions. | |
| K13 | The `czxid` of a node is the `zxid` of the request that created it; `zxid`s grow in Raft order within one Keeper history. Used only by `M-DEDUP-CLEAR`, for hygiene. | `preprocess` for `ZooKeeperCreateRequest` |

Not relied upon: `cversion` (an `int32` that wraps, section 14), `pzxid`, the order of `zxid`s across a Keeper restore,
the freshness of reads without `sync`, and that Keeper rejects late requests of an expired session. No container nodes
and no TTL nodes are used: Keeper removes an empty container by itself, which would remove a `refs` container outside
rule R1.

The feature flags `CHECK_NOT_EXISTS` and `CREATE_IF_NOT_EXISTS` are required. The engine refuses to start a table if
Keeper does not advertise them, and never uses the fallback of `zkutil::addCheckNotExistsRequest` (a `create` +
`remove` pair, which moves the parent's sequence counter). `TRY_REMOVE` and `REMOVE_RECURSIVE` are used where available
to make cleanup cheaper; nothing depends on them.

## 3. Conventions

### 3.1 Positions, groups, block numbers

- `seq(e)` is the integer parsed from the name `entry-<digits>` of the log entry `e`. Names are never compared as
  strings (K2).
- A **group** occupies consecutive sequence numbers `s .. s + k`: the header at `s` and its `k ≥ 0` part nodes at
  `s + 1 .. s + k` (K4). The **end** of the group is `s + k`.
- A **position** is the end of a group. `state(p)` is the result of applying, in log order, every group that ends at
  or before `p`. Every table's log starts with its `CREATE_TABLE` group at sequence number 0 (section 11.4), so 0 is
  the first position and every position is a group end.
- The **applied position** of a node is the end of the last group it applied.
- A part is **removed from the catalog** by a group that consumes it (`REPLACE_PARTS`), covers it (`DROP_RANGE`), drops
  it as a detached part (`DROP_DETACHED`), or attaches it from detached under a new UUID (`ATTACH`). The end of that
  group is the part's **removal position** `r`; the part is not in `state(p)` for any `p ≥ r`. `DETACH` moves a part
  from active to detached; it does not remove it from the catalog.
- **Block numbers.** A part added by `ADD_PARTS`, by `ATTACH`, or as a new part of a `DROP_RANGE` group (`REPLACE
  PARTITION`) has the block range `[2 · seq(n), 2 · seq(n)]`, where `n` is its part node. A merge result has the range
  of its sources and level + 1; a mutation result has the range and level of its source and the mutation version as its
  data version, as in `MergeTree`. A patch part of a `PATCH` group computed at position `P` has the range
  `[2P + 1, 2P + 1]`. The mutation version of a `MUTATION` group, and of an `ALTER_METADATA` group with conversion
  commands, is `2 · s` of its header. Even numbers are therefore blocks and mutation versions; odd numbers are patch
  versions (design §5.4, D10).

### 3.2 Basis of a commit

Every commit `C` takes all its inputs from one applied state, `state(p)`; `p` is the **basis position** of `C`:

- the parts it consumes, and that they are active (or detached) in `state(p)`;
- the state of the range fence of every partition it touches, *absent* or *present with version `v`*, and the version
  of `table_fence`;
- the state of the patch fence of every partition it touches (lightweight updates);
- the versions of `layout_version`, `mutation_fence`, and `metadata`.

These versions are **never read from Keeper** (design §5.5). The applied state tracks them from the group headers that
change them (section 5.4), so a committer that lags behind a conflicting commit fails its check. The basis of an
insert is the applied state when it started writing the parts of the commit; of a merge or a mutation, the scheduler's
applied state when it created the assignment, as recorded in the assignment; of a lightweight update, the state at
`P` (design §9.3).

### 3.3 Notation

Paths are relative to the catalog root `R = /clickhouse/scmt` of one Keeper cluster; `T` stands for
`R/tables/<table_uuid>`. Placeholders: `<b>` blobset UUID, `<u>` part UUID, `<q>` partition ID, `<o>` operation ID,
`<a>` assignment node name, `<n>` node ID, `<c>` the name of the caller's own leader candidate node.

| Notation | Keeper operation |
|----------|------------------|
| `create P {d}` | persistent `create` with data `d` |
| `create-seq P- {d}` | persistent sequential `create`; the response names the node |
| `create-eph P {d}`, `create-eph-seq P- {d}` | ephemeral, ephemeral sequential `create` |
| `create-if-absent P {d}` | `CreateIfNotExists` |
| `set P vN {d}` | `set` expecting version `N`; `set P {d}` accepts any version |
| `check P vN` | `check` expecting version `N`; `check P` only requires existence |
| `check-absent P` | `CheckNotExists` with version −1 |
| `remove P vN`, `remove P` | `remove` expecting version `N`, or any version |

A single request is treated as a `multi` of one operation. Data is written `{field: value}`; every node's data
starts with a format version, which the notation omits (section 4.3).

### 3.4 Fragments

Recurring sequences of operations, used by name in the operation lists:

- **`FENCE-CHECK(Q)`**: for each partition `q` in `Q` (for a patch partition `patch-<hash>-<q>`, its base
  partition `q`, design §9.3): `check-absent T/fences/<q>` if the basis says *absent*, otherwise
  `check T/fences/<q> v<v>`. Then `check T/table_fence v<t>`.
- **`FENCE-BUMP(Q)`**: for each `q` in `Q`: if *absent*, `create T/fences/<q> {}` and `set T/fences/<q> v0 {}` (the
  new version is 1); if *present with `v`*, `set T/fences/<q> v<v> {}` (new version `v + 1`). For a table-wide drop,
  instead: `set T/table_fence v<t> {}`.
- **`PATCH-FENCE-BUMP(Q)`**: the same on `T/patch_fences/<q>`.
- **`LAYOUT-CHECK`**: `check T/layout_version v<l>`, `l` from the basis.
- **`COMMIT-BLOBSET(b)`**: `set R/blobsets/<b> v0 {state: committed}` (all other fields unchanged), then
  `remove R/nodes/<n>/attempts/<b>`, where `<n>` is the owner.
- **`ADD-PART(u, B)`**: `create T/parts/<u> {state: active, blobsets: B}`, then for each `b` in `B`:
  `create R/blobsets/<b>/refs/<u> {}`. `B` lists every blobset the part reads from, including the one that holds its
  manifest (design §5.3).
- **`GROUP(h; n_1, ..., n_k)`**: `create-seq T/log/entry- {h}`, then `create-seq T/log/entry- {n_i}` for
  `i = 1 .. k`. No other operation of the `multi` creates anything under `T/log`.
- **`GC-FENCE`**: `check R/leaders/gc/<c>`, `check R/gc_generation v<w_gen>` (`w_gen` is the version written by the
  current round's `M-GC-GENERATION`), `check-absent R/gc/latch`.
- **`SCHED-FENCE`**: `check T/leaders/scheduler/<c>`.

### 3.5 Order of operations and reactions to failures

The operations of every `multi` are listed in the order in which they are issued: role guards (leader fence,
operation version), the committing attempt's own blobset, deduplication, version checks, version bumps, consumption of
parts, creation of records, references, and the log group last. Keeper reports only the first failing operation (K1),
so this order makes the reported failure the most specific one. For example, a retried insert whose first attempt did
commit fails on its own blobset, not on its deduplication node.

For every `multi`, "On failure" gives the meaning of each failure that can occur and the reaction. Three reactions
recur:

- **retry**: the conflict comes from a stale basis. Apply the log (after `sync`), recompute the commit on the new
  basis, and retry with random jitter, up to a bounded number of attempts.
- **definitive**: the commit can never succeed. The committer abandons its blobset (`M-ABANDON-OWN`) if it has one,
  and reports the failure.
- **violation**: a failure that the invariants of section 6 exclude. It raises a `LOGICAL_ERROR` exception, stops the
  operation, and is reported in `system.scmt_catalog`. It is never turned into a retry.

One failure is common to every write under `T` and is not repeated in the lists: `ZNONODE` on a node that the table
always has (`T/log`, `T/parts`, `T/layout_version`, ...) means that the table is being purged (section 11.4). It is
definitive.

### 3.6 Outcome resolution

A `multi` whose response was lost (connection loss, timeout, session expiry) has an **unknown outcome**, and may
even be applied later (K12). Every commit contains a **one-shot guard**: an operation that can succeed at most once in
the life of the table, because it expects a version that only grows or a record that is never recreated (the
committing blobset's `set ... v0`, a fence `set`, `remove T/parts/<u> v0`, `set T/metadata vN`,
`set T/ops/<o> vN`). The exception is `M-KILL-MUTATION`, which is idempotent and is simply issued again. Every group
header carries a random `commit_id`, the same for all retries of one commit.
Resolution, on a new session:

1. Call `sync`, then read the guard.
2. If the guard is unchanged, the `multi` has not been applied, but still can be. Issue the identical `multi` again.
   If it succeeds, the lost one can never apply. If it fails on the guard, go to step 1 (the lost one applied in
   between). If it fails on another operation, react as the write's "On failure" says. For a commit with a blobset
   every reaction ends in a successful commit of the blobset or in `M-ABANDON-OWN`, both of which change the guard, so
   the lost `multi` can no longer apply afterwards (if `M-ABANDON-OWN` fails on its guard, the lost `multi` applied in
   between: go to step 1). For a commit without a blobset nothing more is needed: every other check expects a version
   that only grows or a record that is never recreated, so the lost `multi` can no longer apply either. The only check
   without this property is a deduplication node, which the cleanup removes; it appears only in commits with a
   blobset.
3. If the guard is the committing blobset and it changed: `committed` (version 1) or `deleting` (version 2) means
   applied; `abandoned` (version 1) means not applied, definitively. If the blobset node no longer exists, continue
   with step 4.
4. If another guard changed, the lost `multi` can no longer apply. It was applied if and only if a header with its
   `commit_id` exists in the log after the committer's basis. The committer registers the `commit_id` with its node's
   log applier before sending the `multi`, and the applier reports every applied header with a registered `commit_id`;
   after a `sync`, the node applies the log to its tip, and the answer is known. (Reading the log from the applied
   position at resolution time would miss a group that the applier applied in the meantime.)
5. If neither can decide (the blobset is gone, and the log was truncated past the committer's applied position), the
   outcome stays unknown: an insert raises `UNKNOWN_STATUS_OF_INSERT`, as `ReplicatedMergeTree` does; other
   operations raise a retryable exception that says so.

A committer never reports success before resolution says "applied". An insert is acknowledged only after the node has
also applied its own group (design §5.10).

### 3.7 Sizes

A commit carries at most `max_parts_per_commit` parts (default 1000), and a reference batch of a multi-step operation
at most `max_parts_per_commit` blobsets. Each write says how larger operations are split. Operation counts per write
are in section 12.3.

## 4. Keeper layout (frozen)

### 4.1 Tree

```
/clickhouse/scmt/                          R, one per Keeper cluster
    cluster_id                             random ID of this catalog deployment
    gc_generation                          monotonic counter, mirrored to the meta store
    gc/
        clock                              set by GC to read Keeper time from its mtime
        latch                              exists while GC deletion is stopped (operator clears it)
    leaders/
        gc/
            candidate-<seq>                ephemeral sequential: GC leader election
    nodes/
        <node_id>                          incarnation; heartbeat = mtime
            attempts/
                <blobset_uuid>             blobsets of this node that are writing, or abandoned and not yet deleted
    blobsets/
        <blobset_uuid>                     owner, state; data version = state version
            refs                           reference container; exists iff the state is writing or committed
                <ref_id>                   <part_uuid> | op-<op_id> | backup-<backup_id>
    backups/
        <backup_id>                        in-place backup: state, owner
            batches/
                <k>                        blobsets referenced by the backup, per batch
    tables/
        <table_uuid>/                      T
            metadata                       full metadata at the latest ALTER_METADATA; data version = metadata version
            layout_version                 data version = layout version
            mutation_fence                 data version = mutation fence version
            table_fence                    data version = table fence version
            log/
                entry-<seq>                persistent sequential: group headers and part nodes
            snapshot                       snapshot position, root, checksum, truncated_below
            gc_horizon                     position H
            parts/
                <part_uuid>                data version 0 = active, 1 = detached; blobsets
            fences/
                <partition_id>             data version = range fence version; never removed
            patch_fences/
                <partition_id>             data version = patch fence version; never removed
            dedup/
                <partition_id>/
                    <hash>                 insert deduplication
            readers/
                <reader_id>                ephemeral: pinned, applied, bucket-map epoch
            ops/
                <op_id>                    multi-step operation; data version = operation version
                    batches/
                        <k>                blobsets referenced by the operation, per batch
            bucket_map                     epoch, bucket -> shard (formats of P4)
            merges/
                queue/
                    assignment-<seq>       persistent sequential: merge assignment; data version = lease version
            leaders/
                scheduler/
                    candidate-<seq>        ephemeral sequential: scheduler election
            dropped                        drop state: live, dropped, or purging; created by the first DROP TABLE
```

### 4.2 Nodes

"Version" names the meaning of the Keeper data version where the protocol uses it. Writers are the write
identifiers of sections 7–11; the fragments of section 3.4 are expanded into the writes that use them.

| Path | Kind | Data | Version | Created by | Changed by | Removed by |
|------|------|------|---------|------------|------------|------------|
| `R/cluster_id` | persistent | `cluster` (UUID) | — | `M-BOOTSTRAP` | never | never |
| `R/gc_generation` | persistent | `generation` | bumped once per GC round | `M-BOOTSTRAP` | `M-GC-GENERATION` | never |
| `R/gc/clock` | persistent | `leader` | — (`mtime` is Keeper time) | `M-BOOTSTRAP` | `M-GC-CLOCK` | never |
| `R/gc/latch` | persistent | `reason`, `details` | — | `M-GC-LATCH` | never | operator |
| `R/leaders/gc/candidate-<seq>` | ephemeral sequential | `node`, `incarnation` | — | `M-LEADER-CANDIDATE` | never | session end, resignation |
| `R/nodes/<n>` | persistent | `incarnation`, `host`, `role` | owner's guard against a second process with the same ID | `M-NODE-START` | `M-NODE-START`, `M-NODE-HEARTBEAT` | `M-NODE-REMOVE` |
| `R/nodes/<n>/attempts/<b>` | persistent | `table` | — | `M-INTENT`, `M-CLAIM` | never | `COMMIT-BLOBSET` (in commits), `M-GC-REMOVE-BLOBSET` (abandoned) |
| `R/blobsets/<b>` | persistent | `state`, `owner` (`node`, `incarnation`, `attempt`), `table`, `kind`, `storage`, `namespace` | 0 `writing`; 1 `committed` or `abandoned`; 2 `deleting` | `M-INTENT`, `M-CLAIM` | `COMMIT-BLOBSET`, `M-ABANDON-OWN`, `M-RELEASE`, `M-GC-ABANDON`, `M-GC-DELETE` | `M-GC-REMOVE-BLOBSET` |
| `R/blobsets/<b>/refs` | persistent | — | — | `M-INTENT`, `M-CLAIM` | never | `M-ABANDON-OWN`, `M-RELEASE`, `M-GC-ABANDON`, `M-GC-DELETE` |
| `R/blobsets/<b>/refs/<part_uuid>` | persistent | — | — | `ADD-PART` (in `M-INSERT`, `M-MERGE`, `M-PATCH`, `M-ATTACH-DETACHED`, `M-OP-COMMIT-*`, `M-ATTACH-COPY`, `M-RESTORE-ATTACH`) | never | `M-GC-COLLECT-PART` |
| `R/blobsets/<b>/refs/op-<o>` | persistent | — | — | `M-OP-REF` | never | `M-OP-RELEASE`, `M-OP-BACKUP-CONVERT`, `M-GC-OP-CLEANUP` |
| `R/blobsets/<b>/refs/backup-<id>` | persistent | — | — | `M-OP-BACKUP-CONVERT` | never | `M-BACKUP-RELEASE` |
| `R/backups/<id>` | persistent | `state` (`writing`, `active`, `deleting`), `owner`, `op`, `table`, `destination` | guard: every state change is a versioned `set` | `M-OP-PIN` (in-place backup) | `M-BACKUP-ACTIVATE`, `M-BACKUP-DELETE` | `M-BACKUP-FINISH` |
| `R/backups/<id>/batches/<k>` | persistent | `blobsets` | — | `M-OP-BACKUP-CONVERT` | never | `M-BACKUP-RELEASE` |
| `T` | persistent | `catalog_format` | — | `M-TABLE-CREATE` | never | `M-TABLE-PURGE` |
| `T/metadata` | persistent | full table metadata | metadata version | `M-TABLE-CREATE` | `M-ALTER` | `M-TABLE-PURGE` |
| `T/layout_version` | persistent | `version` | layout version | `M-TABLE-CREATE` | `M-ALTER` (layout-changing) | `M-TABLE-PURGE` |
| `T/mutation_fence` | persistent | `version` | mutation fence version | `M-TABLE-CREATE` | `M-MUTATION`, `M-ALTER` (layout-changing) | `M-TABLE-PURGE` |
| `T/table_fence` | persistent | `version` | table fence version | `M-TABLE-CREATE` | `M-DROP-RANGE` (table-wide) | `M-TABLE-PURGE` |
| `T/log` | persistent | — | — (its sequence counter numbers the log) | `M-TABLE-CREATE` | — | `M-TABLE-PURGE` only |
| `T/log/entry-<seq>` | persistent sequential | header or part node (section 5) | — | `GROUP` (in every commit), `M-TABLE-CREATE` | never | `M-LOG-DELETE`, `M-TABLE-PURGE` |
| `T/snapshot` | persistent | `position`, `root`, `checksum`, `truncated_below` | serializes registration with publication and truncation | `M-TABLE-CREATE` | `M-SNAPSHOT-PUBLISH`, `M-TRUNCATE`, `M-READER-REGISTER` (same value) | `M-TABLE-PURGE` |
| `T/gc_horizon` | persistent | `position` (`H`) | serializes registration with horizon advances | `M-TABLE-CREATE` | `M-HORIZON-ADVANCE`, `M-READER-REGISTER`, `M-OP-PIN` (same value) | `M-TABLE-PURGE` |
| `T/parts/<u>` | persistent | `state`, `blobsets` | 0 `active`, 1 `detached` | `ADD-PART` | `M-DETACH` | `M-MERGE`, `M-PART-DROP` (version 0); `M-DROP-DETACHED`, `M-ATTACH-DETACHED` (version 1); `M-GC-COLLECT-PART` (version 0, parts covered by a range drop) |
| `T/fences/<q>` | persistent | `version` | range fence version, ≥ 1 once it exists | `M-DROP-RANGE`, `M-OP-COMMIT-REPLACE`, `M-ATTACH-COPY` | the same | `M-TABLE-PURGE` only |
| `T/patch_fences/<q>` | persistent | `version` | patch fence version, ≥ 1 once it exists | `M-PATCH` | `M-PATCH` | `M-TABLE-PURGE` only |
| `T/dedup/<q>` | persistent | — | — | `M-INSERT` (`create-if-absent`) | never | `M-DEDUP-CLEANUP` (when empty) |
| `T/dedup/<q>/<hash>` | persistent | `blobset`, `part` | — | `M-INSERT` | never | `M-DEDUP-CLEANUP`, `M-DEDUP-CLEAR` |
| `T/readers/<r>` | ephemeral | `node`, `incarnation`, `pinned`, `applied`, `bucket_map_epoch` | — | `M-READER-REGISTER` | `M-READER-UPDATE` | session end, the owner, `M-TABLE-PURGE` |
| `T/ops/<o>` | persistent | `kind`, `state`, `owner` (`node`, `incarnation`), `pinned`, `target`, `backup` | operation version | `M-OP-PIN` | `M-OP-COMMIT-*`, `M-OP-DONE`, `M-BACKUP-ACTIVATE`, `M-GC-OP-ABANDON` | `M-OP-FINISH`, `M-GC-OP-CLEANUP` |
| `T/ops/<o>/batches/<k>` | persistent | `blobsets` | — | `M-OP-REF` | never | `M-OP-RELEASE`, `M-OP-BACKUP-CONVERT`, `M-GC-OP-CLEANUP` |
| `T/bucket_map` | persistent | `epoch`, `map` | serializes map changes | `M-TABLE-CREATE` | `M-BUCKET-MAP` | `M-TABLE-PURGE` |
| `T/merges/queue/assignment-<seq>` | persistent sequential | section 11.5 | lease version | `M-ASSIGN` | `M-CLAIM`, `M-RELEASE`, `M-REASSIGN` | `M-MERGE`, `M-PART-DROP` (commit), `M-CANCEL`, `M-TABLE-PURGE` |
| `T/leaders/scheduler/candidate-<seq>` | ephemeral sequential | `node`, `incarnation` | — | `M-LEADER-CANDIDATE` | never | session end, resignation |
| `T/dropped` | persistent | `state` (`live`, `dropped`, `purging`), `entry` (the `Replicated` database log entry that set it) | guard: every state change is a versioned `set` | `M-TABLE-DROP` | `M-TABLE-DROP`, `M-TABLE-UNDROP`, `M-TABLE-PURGE` | `M-TABLE-PURGE` |

Parent nodes without data (`R/nodes`, `R/blobsets`, `T/parts`, `T/ops/<o>/batches`, ...) are created by the write
that creates their parent (`M-BOOTSTRAP`, `M-NODE-START`, `M-TABLE-CREATE`, `M-OP-PIN`) and removed with it.

### 4.3 Rules

1. Nothing else is created under `R`. A new node needs a new revision of this specification and of `catalog_format`
   (section 5.1).
2. `T/log` has only sequential `entry-` children (K2, K4), and is never removed while the table exists: only the
   purge of a dropped table removes it, after its point of no return (section 11.4).
3. All nodes are persistent unless marked ephemeral. No container nodes, no TTL nodes (section 2).
4. Every node's data starts with a format version. A reader that finds a format version higher than it supports stops
   working with the table (fail closed). Byte encodings are defined by `P1.3`.
5. Versions with a meaning (section 4.2) are Keeper data versions (`int32`, K5). The fastest-growing are
   `R/nodes/<n>` (one per heartbeat) and `T/gc_horizon` and `T/snapshot` (one per registration, horizon advance,
   publication, truncation). At one write per second they last 68 years.
6. Reserved for `P4`, which defines their formats: `R/bucket_maps/` (bucket maps shared by tables, design §7.3) and
   `T/rebalance/` (readiness of rebalance preparation, design §7.5).
7. Partition IDs in paths are the IDs computed by `MergeTreePartition`, including the bucket (design §7.1). They
   consist of digits, letters, and `-`, so they are valid node names.

### 4.4 Changes from design §5.2 (revision 6)

New: `gc/clock`, `gc/latch`; the candidate nodes of design §5.16 (named there, missing from §5.2);
`nodes/<n>/attempts/<b>`; `backups/<id>` with `batches/<k>`; `ops/<o>/batches/<k>`; `dropped`; `dedup/<q>` as a node of
its own. Defined: the data of every node; that the versions of `metadata`, `layout_version`, `mutation_fence`,
`table_fence`, `fences/<q>`, and `patch_fences/<q>` are their Keeper data versions; that a part record's version
encodes active or detached; the initial state of every node (sections 11.3, 11.4). Reasons are in section 13.

## 5. Log entries

### 5.1 Header

Fields of every header: `type`; `part_count` (`k`); `commit_id` (random UUID, the same for every retry of one commit,
section 3.6); `issuer` (node ID and incarnation); `basis` (basis position); wall-clock time (informational only, never
used by the protocol). Type-specific fields:

| Type | Written by | Part nodes | Fields | Effect on the applied state |
|------|------------|------------|--------|-----------------------------|
| `CREATE_TABLE` | `M-TABLE-CREATE` | 0 | full metadata, `catalog_format` | metadata at version 0; layout version, mutation fence, table fence 0; no parts, no fences |
| `ADD_PARTS` | `M-INSERT` | `k ≥ 1` | committing blobset | parts added |
| `REPLACE_PARTS` | `M-MERGE`, `M-PART-DROP` | 1 or 0 | source part UUIDs, assignment, committing blobset, `kind` (`merge`, `mutate`, `ttl`, `drop_part`) | sources removed; result added |
| `DROP_RANGE` | `M-DROP-RANGE`, `M-OP-COMMIT-REPLACE`, `M-ATTACH-COPY` | 0, or `k` new parts | partitions (or table-wide), new fence versions; for `REPLACE PARTITION`: source table and operation | covered parts removed; fences set; new parts added |
| `MUTATION` | `M-MUTATION` | 0 | commands, partition filter, metadata version checked, new mutation fence version | mutation pending at version `2 · s` |
| `KILL_MUTATION` | `M-KILL-MUTATION` | 0 | mutation version | the mutation is no longer pending |
| `ALTER_METADATA` | `M-ALTER` | 0 | full metadata, new metadata version, layout version, mutation fence version, optional conversion commands | metadata and versions replaced; with commands, a mutation pending at `2 · s` |
| `PATCH` | `M-PATCH` | `k ≥ 1` | `P`, new patch fence versions, committing blobset | patch parts added with version `2P + 1` |
| `DETACH` | `M-DETACH` | 0 | part UUIDs | parts move from active to detached |
| `DROP_DETACHED` | `M-DROP-DETACHED` | 0 | part UUIDs | detached parts removed |
| `ATTACH` | `M-ATTACH-DETACHED`, `M-OP-COMMIT-ATTACH`, `M-ATTACH-COPY`, `M-RESTORE-ATTACH` | `k ≥ 1` | source: detached parts (old → new UUID), source table and operation, a copy, or a backup | parts added; detached sources removed |

`catalog_format` is fixed per table at creation; nodes that do not support it do not load the table.

### 5.2 Part node

The catalog record of a part (design §5.3), about 400–500 bytes: part UUID, partition ID, bucket, kind (regular or
patch), block range and level (for `REPLACE_PARTS` results and patch parts; for the others the range follows from
the node's sequence number), data version, metadata version, layout version, rows, bytes, TTL infos, projection
names, part storage type, creation time, manifest key (`manifests/<b>/<u>`) and checksum, and `blobsets`, the same
list as in `T/parts/<u>`.

### 5.3 Applying groups

A node applies whole groups, in log order, from the log entries alone. Before applying a group it verifies, as defense
in depth (design §5.5):

- `REPLACE_PARTS`, `DETACH`: every source part is active;
- `DROP_DETACHED`, and `ATTACH` from detached: every source part is detached;
- `ADD_PARTS`, `ATTACH`, `PATCH`, new parts of `DROP_RANGE`: no part UUID is already known;
- every version a header records matches the applied state: an unchanged version equals the applied one, a bumped
  version is the applied one plus one (1 for a newly created fence); and `P < s` for `PATCH`.

A violation is a `LOGICAL_ERROR` exception; the group is skipped identically on all nodes and reported in
`system.scmt_catalog`. By the invariants of section 6 this does not happen.

`DROP_RANGE` removes every active part of its partitions (all partitions, for a table-wide drop), and of the patch
partitions of those partitions, whose block range lies below `2 · s` of its header; at that position that is all of
them (design §5.5, §9.3).

### 5.4 Applied state

The applied state at a position, which is also the content of a snapshot (design §5.8): active and detached parts with
their records; parts removed but not yet collected (the pending-removal list) with their removal positions; for every
partition the range fence state and the patch fence state; the versions of `table_fence`, `layout_version`,
`mutation_fence`, and `metadata`, and the full metadata; pending mutations (version, commands, partition filter);
the position itself.

## 6. Invariants

The model (`P0.2`–`P0.4`) checks these, together with the invariants of design §10.

- **I-LOG.** Every group is created by one `multi` and occupies consecutive sequence numbers; nothing else is created
  under `T/log`; `T/log` is removed only by the purge of a dropped table. All nodes apply the same groups in the same
  order, so applied states at the same position are equal.
- **I-PART.** `T/parts/<u>` at version 0: the part was added and not consumed (it may be covered by a range drop that
  GC has not collected yet). At version 1: the part is detached. A part is consumed or detached only by a `multi` that
  removes or sets its record with expected version 0; so at most one such `multi` succeeds per part, and a detached
  part can never be consumed by a merge. A record never returns to version 0.
- **I-FENCE.** Every `multi` that consumes or detaches active parts, or adds patch parts, checks the range fence state
  of every partition it touches and `table_fence`, with the versions of its basis (`FENCE-CHECK`). Every range drop
  bumps the fences of its partitions or `table_fence`. Detached parts are not covered by range drops, so writes that
  consume only detached parts do not check fences.
- **I-BASIS.** Every version that a commit checks or expects comes from its basis (section 3.2), never from a read of
  the node.
- **I-LAYOUT.** Every `multi` that adds parts checks `layout_version` against the layout under which they were
  written (for attached parts: the target's layout version at the basis, after validation).
- **I-MUT.** Every `MUTATION` group and every layout-changing `ALTER_METADATA` group bumps `mutation_fence`; every
  `PATCH` commit checks it.
- **R1.** `R/blobsets/<b>/refs` exists if and only if `b` is `writing` or `committed`. A `multi` that moves a blobset
  out of these states removes `refs` in the same `multi`, which fails with `ZNOTEMPTY` while a reference exists; after
  it, creating a reference fails with `ZNONODE` (design §5.6).
- **R2.** If `T/parts/<u>` exists, `R/blobsets/<b>/refs/<u>` exists for every `b` in its `blobsets`. `ADD-PART`
  creates them together; only `M-GC-COLLECT-PART` removes part references, together with the record if it still
  exists.
- **R3.** A `multi` creates `R/blobsets/<b>/refs/<id>` only if it also contains one of: the `set` that commits `b`;
  `remove`, `set`, or `check` with an expected version of a part record that lists `b`; `check` or `set` with an
  expected version of an operation record whose `op-` reference to `b` exists; `check` with an expected version of an
  active backup record whose `backup-` reference to `b` exists. Each guarantees that a reference to `b` exists at that
  point, so by R1 the creation succeeds.
- **I-BS1.** A blobset leaves `writing` by exactly one `multi`: its commit (`COMMIT-BLOBSET`), its owner's abandonment
  (`M-ABANDON-OWN`, `M-RELEASE`), or GC's (`M-GC-ABANDON`); all expect version 0.
- **I-BS2.** An object of a blobset is deleted only after the blobset reached `deleting` or `abandoned`, or by the
  orphan scan after `check-absent` of its blobset.
- **I-H1.** After `M-HORIZON-ADVANCE` sets `H`, every registered reader and every running operation of the table has
  a pin of at least `H`, and every later registration pins at least `H`.
- **I-H2.** GC removes the references of a part only if its removal position is at most `H` (and at most GC's applied
  position), or the table is being purged.
- **I-T1.** `truncated_below` is at most the applied position of every registered reader, and at most the position
  of the latest validated snapshot.
- **I-OP.** Every `multi` of a multi-step operation checks or sets its record at the version its owner last wrote;
  GC changes that version before it touches the operation's references.
- **I-GC.** Every `multi` of the GC leader, except `M-GC-LATCH` and `M-GC-GENERATION` (which check what they can),
  includes `GC-FENCE`.

## 7. Commits (design §5.5, §9)

### 7.1 `M-INSERT`: insert (`ADD_PARTS`)

Issuer: the node executing the insert. Basis: its applied state when it started writing the parts of this commit;
only the layout version `l` is used.

Inputs: blobset `b` (`writing`, version 0, created by this process with `M-INTENT`); parts `u_1 .. u_k`
(`k ≤ max_parts_per_commit`) with partition IDs `q_i` and manifests in `b`; for each part its deduplication hashes:
one per part, one per sub-insert for asynchronous inserts (design §5.11), none with `insert_deduplicate = 0`.

Operations:

1. `COMMIT-BLOBSET(b)`.
2. For each distinct `q_i` that has hashes: `create-if-absent T/dedup/<q_i> {}`; for each hash `h`:
   `create T/dedup/<q_i>/<h> {blobset: b, part: u_i}`.
3. `LAYOUT-CHECK`.
4. For each part: `ADD-PART(u_i, {b})`.
5. `GROUP(ADD_PARTS {blobset: b}; u_1, ..., u_k)`.

Result: part `u_i` gets the block number `2 · seq` of its part node, from `path_created`. The group end is the
insert's position, returned to the client (`scmt_min_catalog_version`, design §5.10).

On failure:

- 1, `ZBADVERSION`: a retry after an unknown outcome whose first attempt committed, or GC abandoned the attempt; section
  3.6, step 3. If abandoned: retryable exception to the client.
- 2, `ZNODEEXISTS`: a duplicate. Call `sync`, read which of the commit's hashes exist, and drop from the commit every
  part whose hashes all exist; for an asynchronous insert, filter out the duplicated sub-inserts and rewrite the part
  (into `b`, which is still `writing`, or a new blobset). Retry with the rest. If nothing remains, `M-ABANDON-OWN(b)`
  and report the block as deduplicated, as today.
- 3, `ZBADVERSION`: a layout-changing `ALTER` committed after the basis. Definitive; retryable exception to the
  client (asynchronous inserts rewrite from their buffer, design §5.5).
- 4: `ZNODEEXISTS` on `T/parts/<u_i>` (UUID collision) or `ZNONODE` on a reference (`b` is committed by operation 1
  of the same `multi`, so `refs` exists): violation.
- 5, `ZNONODE`: `T/log` is gone, the table was purged. Definitive.
- Unknown outcome: section 3.6; the guard is operation 1.

Splitting. Each commit uses its own blobset, so a blobset is committed at most once (I-BS1). An insert block with more
than `max_parts_per_commit` parts is committed in several `M-INSERT`s, each with its own blobset; the split is made
between user partitions where possible (all bucket parts of one user partition in the same commit). A block is
therefore atomic up to `max_parts_per_commit` parts; `ReplicatedMergeTree` commits one part at a time today.

### 7.2 `M-MERGE`: merge, mutation, or TTL-merge result (`REPLACE_PARTS`)

Issuer: the worker that claimed assignment `<a>` (`M-CLAIM`), or, in P1, the executor of the interim merge path
(design §8.1), which has no assignment. Basis: the scheduler's applied state at the assignment's basis position: the
fence states, the `table_fence` version, and the layout version recorded in the assignment (design §8.2).

Inputs: sources `s_1 .. s_k`, active at the basis, all in partition `q` (or all in patch partitions of base partition
`q`); result `r`, written into blobset `b`; for a mutation, the set `R` of source blobsets whose files `r` reuses
(each listed in the record of some source).

Operations:

1. `COMMIT-BLOBSET(b)`.
2. `FENCE-CHECK({q})`.
3. `LAYOUT-CHECK`.
4. For each source: `remove T/parts/<s_i> v0`.
5. With an assignment: `remove T/merges/queue/<a>`.
6. `ADD-PART(r, {b} ∪ R)`.
7. `GROUP(REPLACE_PARTS {sources, assignment, blobset: b, kind}; r)`.

On failure:

- 1, `ZBADVERSION`: section 3.6, or GC abandoned the attempt (its owner was declared dead). Definitive.
- 2: a range drop or `TRUNCATE` after the basis. Definitive; the scheduler cancels the assignment.
- 3: a layout-changing `ALTER` after the basis. Definitive.
- 4, `ZNONODE`: a source was consumed by another commit, or collected after a range drop; `ZBADVERSION`: a source was
  detached. Definitive.
- 5, `ZNONODE`: the assignment was cancelled. Definitive.
- 6: violation (R3 holds through operations 1 and 4).
- Unknown outcome: section 3.6; the guard is operation 1.

Notes. R3 for the references in `R`: operation 4 removes, at version 0, the record of a source that lists the
blobset; by R2 that source's reference exists, so `refs` exists (R1). Operation 5 accepts any version, so the old owner
of a reassigned assignment can still commit, after which the new owner fails at operation 4 (design §8.3). Inserts
change nothing that is checked here, so they never abort merges. Merges do not check `mutation_fence`: a merge planned
before a mutation committed keeps a lower data version and is mutated afterwards.

### 7.3 `M-PART-DROP`: part-level drop (`REPLACE_PARTS` without a result)

Issuer: `ALTER TABLE ... DROP PART` on any node; a worker executing a `TTL` assignment that drops whole parts; the
scheduler's removal of obsolete patch parts through an assignment. Basis: the issuer's applied state, or the
assignment's.

Inputs: parts `s_1 .. s_k` active at the basis, in partitions `Q`.

Operations:

1. `FENCE-CHECK(Q)`.
2. For each part: `remove T/parts/<s_i> v0`.
3. With an assignment: `remove T/merges/queue/<a>`.
4. `GROUP(REPLACE_PARTS {sources, assignment, kind: drop_part or ttl};)`.

On failure:

- 1: a range drop after the basis. Retry; if the part is no longer active, `DROP PART` raises the "no such part"
  exception.
- 2, `ZNONODE` or `ZBADVERSION`: the part was merged, dropped, or detached meanwhile. `DROP PART` raises an
  exception; it never drops the merged part instead, which would drop rows that were not asked for (section 13). TTL
  drops are recomputed by the scheduler.
- 3, `ZNONODE`: the assignment was cancelled. Definitive.
- Unknown outcome: the guard is operation 2.

Notes. Fences are checked, not bumped, so merges of other parts of the partition are not aborted (design §5.5). The
references of the dropped parts are removed by `M-GC-COLLECT-PART`.

### 7.4 `M-DETACH`: `DETACH PART`, `DETACH PARTITION` (`DETACH`)

Inputs: parts `s_1 .. s_k` active at the basis, in partitions `Q`.

Operations:

1. `FENCE-CHECK(Q)`.
2. For each part: `set T/parts/<s_i> v0 {state: detached, blobsets: B_i}` (new version 1).
3. `GROUP(DETACH {parts};)`.

On failure: as `M-PART-DROP`. Unknown outcome: the guard is operation 2.

Notes. `DETACH PARTITION` with more than `max_parts_per_commit` parts commits in several `multi`s, each atomic. A
detached part keeps its record and references (R2), and GC never collects it.

### 7.5 `M-DROP-DETACHED`: `DROP DETACHED PART`, `DROP DETACHED PARTITION` (`DROP_DETACHED`)

Operations:

1. For each part: `remove T/parts/<d_i> v1`.
2. `GROUP(DROP_DETACHED {parts};)`.

On failure: 1, `ZNONODE` or `ZBADVERSION`: already dropped or attached; recompute, or raise the "no such part"
exception. Unknown outcome: the guard is operation 1.

Notes. No fence check: range drops do not cover detached parts. References are removed by `M-GC-COLLECT-PART`
(the removal position is this group's end).

### 7.6 `M-ATTACH-DETACHED`: `ATTACH PART`, `ATTACH PARTITION` from detached (`ATTACH`)

Inputs: detached parts `d_i` (records at version 1, blobsets `B_i`), validated against the metadata of the basis; new
part UUIDs `u_i`.

Operations:

1. `LAYOUT-CHECK`.
2. For each part: `remove T/parts/<d_i> v1`.
3. For each part: `ADD-PART(u_i, B_i)`.
4. `GROUP(ATTACH {source: detached, parts: d_i → u_i}; u_1, ..., u_k)`.

On failure: 1: retry with re-validation. 2: recompute. 3: violation (R3 holds through operation 2, which removes a
record that lists `B_i`). Unknown outcome: the guard is operation 2.

Notes. An attached part gets a new UUID and a new block number; a detached record never returns to version 0
(I-PART). The references `refs/<d_i>` are removed by `M-GC-COLLECT-PART`.

### 7.7 `M-DROP-RANGE`: `DROP PARTITION`, `TRUNCATE`, `DROP PARTITION ALL` (`DROP_RANGE`)

Inputs: target partitions `Q` (a user partition value expands to all its bucket partitions, design §7.1), or the whole
table.

Operations:

1. `FENCE-BUMP(Q)`, or the table-wide `set T/table_fence v<t> {}`.
2. `GROUP(DROP_RANGE {partitions, new fence versions};)`.

On failure: 1, `ZNODEEXISTS` on a fence `create` or `ZBADVERSION` on a `set`: a concurrent range drop of the same
partitions. Retry. Nothing else can fail: a range drop checks nothing that inserts or merges change, so it is never
starved by them. Unknown outcome: the guard is operation 1.

Notes. The records and references of the covered parts are removed by `M-GC-COLLECT-PART`, not here: a table-wide drop
would otherwise be a huge request (design §5.5). After the commit, the issuer removes the deduplication nodes of the
dropped partitions (`M-DEDUP-CLEAR`), so that the same data can be inserted again, as with `ReplicatedMergeTree`.
`REPLACE PARTITION ... FROM` is `M-OP-COMMIT-REPLACE`.

### 7.8 `M-MUTATION`: `ALTER ... UPDATE`, `ALTER ... DELETE`, `MATERIALIZE ...`, lightweight `DELETE` (`MUTATION`)

Basis: the applied state against which the commands were validated: metadata version `m`, mutation fence version `f`.

Operations:

1. `check T/metadata v<m>`.
2. `set T/mutation_fence v<f> {}` (new version `f + 1`).
3. `GROUP(MUTATION {commands, partition filter, metadata version: m, mutation fence: f + 1};)`.

The mutation version is `2 · s`. It applies to the parts of the filtered partitions whose data version is lower.

On failure: 1: an `ALTER` after the basis; re-validate and retry. 2: a concurrent mutation or layout-changing `ALTER`;
retry. Unknown outcome: the guard is operation 2.

Notes. Operation 1 is new in this specification (section 13): the commands are valid for exactly the metadata in
effect at their position.

### 7.9 `M-KILL-MUTATION`: `KILL MUTATION` (`KILL_MUTATION`)

Operations:

1. `GROUP(KILL_MUTATION {mutation version};)`.

No check. Applying it removes the mutation from the pending ones if it is pending and does nothing otherwise, so a
repeated group is harmless and an unknown outcome is resolved by issuing it again. The scheduler cancels the
mutation's assignments (`M-CANCEL`); a `MUTATE` result committed concurrently stays, as in `MergeTree`.

### 7.10 `M-ALTER`: `ALTER` of table metadata (`ALTER_METADATA`)

Basis: metadata version `m`, layout version `l`, mutation fence version `f`. The `ALTER` is validated against the
metadata of the basis and classified by the fail-closed allow-list (design §9.2).

Operations, metadata-only `ALTER`:

1. `set T/metadata v<m> {full new metadata}`.
2. `GROUP(ALTER_METADATA {metadata, metadata version: m + 1, layout version: l};)`.

Operations, layout-changing `ALTER`:

1. `set T/metadata v<m> {full new metadata}`.
2. `set T/layout_version v<l> {}`.
3. `set T/mutation_fence v<f> {}`.
4. `GROUP(ALTER_METADATA {metadata, metadata version: m + 1, layout version: l + 1, mutation fence: f + 1,
   conversion commands};)`.

If the `ALTER` needs data conversion, the conversion commands are part of the same header, and the group is also a
mutation with version `2 · s`. It is one group, not an `ALTER_METADATA` group followed by a `MUTATION` group: a node
must never apply the new layout without its conversion (section 13).

On failure: `ZBADVERSION` on any operation: a concurrent `ALTER` or mutation. Re-apply, re-validate (the `ALTER` may
no longer be valid), retry. Unknown outcome: the guard is operation 1.

`alter_sync = 2` then waits until `applied` in every `T/readers/*` node is at least the group end (reads only).

### 7.11 `M-PATCH`: lightweight `UPDATE` (`PATCH`)

Basis: the state at `P`, after `sync` and applying the log to its tip (design §9.3): range fence states, `table_fence`,
patch fence states, mutation fence version `f`, layout version `l`.

Inputs: touched base partitions `Q`; one patch part `u_q` per partition of `Q`, written into blobset `b`, with block
range `[2P + 1, 2P + 1]`.

Operations:

1. `COMMIT-BLOBSET(b)`.
2. `check T/mutation_fence v<f>`.
3. `LAYOUT-CHECK` (implied by operation 2, since every layout-changing `ALTER` bumps `mutation_fence`; kept for
   I-LAYOUT).
4. `FENCE-CHECK(Q)`.
5. `PATCH-FENCE-BUMP(Q)`.
6. For each `q`: `ADD-PART(u_q, {b})`.
7. `GROUP(PATCH {P, new patch fence versions, blobset: b}; u_q, ...)`.

On failure: 1: section 3.6. 2–5: a mutation, layout-changing `ALTER`, range drop, or another lightweight update of
the same partition after `P`. Definitive for this attempt; the update is recomputed at a new `P` with a new blobset.
6: violation. Unknown outcome: the guard is operation 1.

Derived property, for `P0.2` and `P2.8`. Within one base partition, committed patch versions increase in commit order:
a patch committed after another one in the same partition passes operation 5 only if its `P` is at least the other's
commit position. So a merge that applied all patches visible at its basis can take the highest applied patch version
as its patch data version without masking a patch committed later.

## 8. Blobsets and garbage collection (design §5.6)

### 8.1 Blobset states

```
              M-INTENT, M-CLAIM                 COMMIT-BLOBSET (inside a commit)
   (none) ────────────────────────► writing@0 ─────────────────────────────────► committed@1
                                      │    │                                        │
            M-ABANDON-OWN, M-RELEASE  │    │  M-GC-ABANDON (owner dead)             │ M-GC-DELETE (no references)
                                      ▼    ▼                                        ▼
                                   abandoned@1                                  deleting@2
                                      │                                             │
                                      │  objects deleted, M-GC-REMOVE-BLOBSET       │  objects deleted, M-GC-REMOVE-BLOBSET
                                      ▼                                             ▼
                                   (none)                                        (none)
```

`@N` is the Keeper data version of `R/blobsets/<b>`. Every transition is a `set` from the version shown, so exactly one
transition out of `writing` succeeds (I-BS1); the transitions to `abandoned` and `deleting` remove `refs` in the same
`multi` (R1). The owner's abandonment is new in this specification (section 13).

`R/nodes/<n>/attempts/<b>` exists from the intent until the commit (removed by `COMMIT-BLOBSET`) or, after
abandonment, until the blobset node is removed (`M-GC-REMOVE-BLOBSET`). GC finds unfinished and abandoned attempts by
listing the attempts of every node, never by listing `R/blobsets` (section 13).

### 8.2 `M-INTENT`: blobset intent

Issuer: every writer, before writing any object of the attempt: an insert commit, a merge of the P1 interim path, a
lightweight update, a copying multi-step operation. A worker with an assignment uses `M-CLAIM`, which contains the
same operations.

Operations:

1. `create R/blobsets/<b> {state: writing, owner: (n, incarnation, attempt), table, kind, storage, namespace}`.
2. `create R/blobsets/<b>/refs {}`.
3. `create R/nodes/<n>/attempts/<b> {table}`.

On failure: 1, `ZNODEEXISTS`: after an unknown outcome, the earlier intent of this process (the owner fields match):
continue; otherwise a UUID collision: violation. 3, `ZNONODE`: the node is not registered: violation.

Then every object of the attempt (blobs `<b>/<random>`, manifests `manifests/<b>/<u>`) is recorded in the journal
`journals/<b>` of the meta store before it is written (design §5.6). `storage` and `namespace` tell GC where the
journal and the objects are.

### 8.3 `M-ABANDON-OWN`: abandonment by the owner

Issuer: the owner of `b`, when its commit failed definitively (section 3.5) or to make an unknown outcome definitive
(section 3.6). `M-RELEASE` contains the same operations.

Operations:

1. `set R/blobsets/<b> v0 {state: abandoned, reason}`.
2. `remove R/blobsets/<b>/refs`.

On failure: 1, `ZBADVERSION`: the commit applied (section 3.6, step 3), or GC abandoned `b` already. 2, `ZNOTEMPTY`:
violation (nothing references a `writing` blobset).

The attempt entry stays; GC deletes the objects and then the node (section 8.8).

### 8.4 Owner liveness

The owner `(n, i)` of a blobset or an operation is **dead** if `R/nodes/<n>` does not exist, its incarnation is not
`i`, or its `mtime` is older than `blobset_owner_timeout` relative to the Keeper time of the current GC round
(`M-GC-CLOCK`). A wrong verdict only costs work: the owner's commit and its operation's `multi`s fail on their versions
(I-BS1, I-OP). Keeper time comes from the clock of the receiving Keeper server (K10), so `blobset_owner_timeout` must
exceed the clock offset between Keeper servers by a wide margin. It is hygiene, not safety (design §5.6).

### 8.5 GC rounds

A GC round runs on the GC leader (`M-LEADER-CANDIDATE`, design §5.16). Before any write that can lead to a deletion:

1. Regression checks, after `sync` (design §5.6, step 4): the value of `R/cluster_id` equals `cluster_id` of
   `gc_state` in the meta store; the value of `R/gc_generation` is not below the meta store's; for every table, the
   position of the latest snapshot in the meta store is not above the sequence number of the last entry of `T/log`. On
   the first round of a deployment, `gc_state` does not exist yet and GC creates it from Keeper's values. `gc_state` is
   one object per catalog root, named by configuration, not by `cluster_id`: a replaced Keeper with a new `cluster_id`
   must find the old state and fail the check.
2. If a check fails: `M-GC-LATCH` with the reason; no deletion until an operator decides.
3. `M-GC-GENERATION`, then `raiseMonotonic(gc_state, g + 1)` in the meta store. If the meta store already holds a
   higher value: `M-GC-LATCH`.
4. `M-GC-CLOCK`, and again whenever a fresher Keeper time is needed.
5. The writes of sections 8.6–8.9, 9.6, 9.7 (for abandoned backups), 10.1, 10.2, 10.5, 11.4, 11.6, and
   `M-NODE-REMOVE`. Every one of them includes `GC-FENCE`.

`M-GC-LATCH`:

1. `check R/leaders/gc/<c>`.
2. `create R/gc/latch {reason, details}`.

`ZNODEEXISTS`: already latched. Only an operator removes the latch (`remove R/gc/latch`). While it exists, every
`GC-FENCE` fails, so no deletion-enabling write of GC succeeds, including those of a round in progress (section 13).

`M-GC-GENERATION`, with the value `g` and version `v` of `R/gc_generation` read in step 1:

1. `check R/leaders/gc/<c>`.
2. `check-absent R/gc/latch`.
3. `set R/gc_generation v<v> {generation: g + 1}`.

The new version `v + 1` is `w_gen` of `GC-FENCE` for this round, so a Keeper restored to an earlier generation fails
every remaining write of the round.

`M-GC-CLOCK`:

1. `GC-FENCE`.
2. `set R/gc/clock {leader: n}`.

The `mtime` in the response is the round's Keeper time, compared with the `mtime` of heartbeats (section 8.4) and of
`T/dropped` (section 11.4), and with the `ctime` of log entries (`old_parts_lifetime`) and of deduplication nodes
(section 11.6).

### 8.6 `M-GC-COLLECT-PART`: step 1, removed parts

Candidates: parts removed from the catalog (section 3.1), from GC's applied state or a snapshot's pending-removal
list, whose removal position `r` is at most `H`, and whose removing group is older than `old_parts_lifetime` in Keeper
time (hygiene). `H` is the value of `T/gc_horizon` that GC set (section 10.5) or read after `sync`; any value it holds
is safe (I-H1).

Operations, one part per `multi`, many `multi`s in parallel:

1. `GC-FENCE`.
2. If `T/parts/<u>` exists: `remove T/parts/<u> v0` (a part covered by a range drop), or `remove T/parts/<u> v1` (a
   detached part of a table being purged, section 11.4).
3. For each `b` in the part's `blobsets` whose `refs/<u>` exists: `remove R/blobsets/<b>/refs/<u>`.

On failure: 1: stop the round. 2, `ZBADVERSION`: violation (a covered part cannot be detached, because `M-DETACH`
checks fences). 2 or 3, `ZNONODE`: an earlier attempt removed it; re-read and retry (with `TRY_REMOVE` the references
need no existence read).

Then the part's blobsets are candidates for `M-GC-DELETE` (section 8.10).

### 8.7 `M-GC-DELETE`, `M-GC-REMOVE-BLOBSET`: step 2, unreferenced blobsets

Candidates: blobsets of collected parts (section 8.6) and of released operation and backup references (sections 9.5,
9.7), read as `committed`.

`M-GC-DELETE`:

1. `GC-FENCE`.
2. `set R/blobsets/<b> v1 {state: deleting}`.
3. `remove R/blobsets/<b>/refs`.

On failure: 3, `ZNOTEMPTY`: still referenced; not a candidate any more. 2, `ZBADVERSION`: an earlier attempt applied
(the state is `deleting`); continue below.

Then GC deletes every object listed in `journals/<b>` (blobs and manifests), then the journal, then:

`M-GC-REMOVE-BLOBSET` (also for `abandoned` blobsets, section 8.8):

1. `GC-FENCE`.
2. `remove R/blobsets/<b> v2` for `deleting`, `remove R/blobsets/<b> v1` for `abandoned`.
3. For `abandoned`: `remove R/nodes/<owner>/attempts/<b>`.

Deleting an object twice, or after a zombie leader did, is harmless (design §5.16).

### 8.8 `M-GC-ABANDON`: step 3, attempts of dead owners

Every round, GC lists `R/nodes/*/attempts/*`. For each entry `b` it reads `R/blobsets/<b>`:

- `writing` and the owner is dead (section 8.4): `M-GC-ABANDON`, then as `abandoned`;
- `abandoned`: delete the objects listed in the journal, the journal, then `M-GC-REMOVE-BLOBSET`;
- `committed`, `deleting`, or no node: violation (`COMMIT-BLOBSET` removes the entry in the same `multi`, and the
  entry of an abandoned blobset is removed together with the node).

`M-GC-ABANDON`:

1. `GC-FENCE`.
2. `set R/blobsets/<b> v0 {state: abandoned, reason: owner dead}`.
3. `remove R/blobsets/<b>/refs`.

On failure: 2, `ZBADVERSION`: the owner committed or abandoned meanwhile; re-read. 3, `ZNOTEMPTY`: violation.

### 8.9 `M-GC-ORPHAN-RECHECK`: step 4, orphan scan

The orphan scan lists objects (design §4.6), calls `sync` after listing each batch, and records as candidates (meta
store `orphans/<scan_id>`) the objects whose blobset node does not exist; too many candidates trip `M-GC-LATCH`
(design §5.6). After `orphan_grace`, per batch of candidates:

1. `GC-FENCE`.
2. For each blobset `b` of the batch: `check-absent R/blobsets/<b>`.

After success, GC deletes the batch's objects. `ZNODEEXISTS` at operation 2 means that a blobset node exists for an
object found without one, which the protocol excludes (the node is created before the first object, and UUIDs are
never reused): violation, and `M-GC-LATCH`.

### 8.10 Candidate bookkeeping

Liveness rules; safety does not depend on them. A part leaves the pending-removal list of the next snapshot only after
`M-GC-COLLECT-PART` succeeded and `M-GC-DELETE` was attempted for each of its blobsets (and succeeded or failed with
`ZNOTEMPTY`). An operation or backup record is removed only after its references were removed and `M-GC-DELETE` was
attempted for their blobsets. Therefore a crash of the GC leader never leaves an unreferenced `committed` blobset that
no later round looks at. An optional, infrequent full listing of `R/blobsets` that looks for `committed` blobsets with
an empty `refs` is a backstop against bugs.

## 9. Multi-step operations (design §5.7, §5.14)

### 9.1 Records

`T_s/ops/<o>` lives in the **source** table `T_s`, whose horizon the pin protects: `kind` (`attach`, `replace`,
`backup`), `state` (`running`, `committed`, `abandoned`), `owner` (node ID, incarnation), `pinned` (`P`), the target
table and partitions, the backup ID. Its data version is the operation version `w`. `T_s/ops/<o>/batches/<k>` lists the
blobsets referenced by batch `k`, so that GC can remove the references of an abandoned operation (section 13). Only
`running` operations pin. Every `multi` of the operation checks or sets `w` (I-OP).

### 9.2 `M-OP-PIN`

Inputs: `H` and version `u` read from `T_s/gc_horizon`; `A`, the issuer's applied position of `T_s`;
`P = max(A, H)`.

Operations:

1. `create T_s/ops/<o> {kind, state: running, owner, pinned: P, target, backup}`.
2. `create T_s/ops/<o>/batches {}`.
3. For an in-place backup: `create R/backups/<id> {state: writing, owner, op: o, table}` and
   `create R/backups/<id>/batches {}`.
4. `set T_s/gc_horizon v<u> {position: H}` (same value).

On failure: 4, `ZBADVERSION`: re-read `H`, retry with random jitter (design §5.9). Unknown outcome: the guard is
operation 1 (the operation ID is new).

Then the issuer applies the log of `T_s` up to `P` if needed, and takes the source parts and their blobsets from
`state(P)` exactly, holding its applier at `P` while it does.

### 9.3 `M-OP-REF`: reference batch

Inputs: batch number `k`; `B_k`, at most `max_parts_per_commit` blobsets of source parts that the operation has not
referenced yet.

Operations:

1. `check T_s/ops/<o> v<w>`.
2. `create T_s/ops/<o>/batches/<k> {blobsets: B_k}`.
3. For each `b` in `B_k`: `create R/blobsets/<b>/refs/op-<o> {}`.

After an unknown outcome the retry uses `create-if-absent` for operations 2 and 3 (design §5.7).

On failure: 1: the operation was abandoned; stop. 3, `ZNONODE` while operation 1 passed: violation of R3 for
operations, and the operation aborts with an exception (fail closed). By design §5.7 it cannot happen: a source part is
visible at `P`, so its removal position is above `P ≥ H`; the pin keeps the horizon at most `P`, so the part is not
collected; by R2 its references exist; by R1 `refs` exists. 3, `ZNODEEXISTS` on a plain `create`: the operation
referenced `b` twice: violation.

### 9.4 `M-OP-COMMIT-ATTACH`, `M-OP-COMMIT-REPLACE`: final commit

Basis of the target table `T_t`: its layout version, the fence states of the target partitions `Q_t`, and the
metadata the parts were validated against.

`M-OP-COMMIT-ATTACH` (`ATTACH PARTITION ... FROM`):

1. `set T_s/ops/<o> v<w> {state: committed}`.
2. `LAYOUT-CHECK` on `T_t`.
3. `FENCE-CHECK(Q_t)` on `T_t`.
4. For each new part `u` made from source part `s`: `ADD-PART(u, B_s)` in `T_t`.
5. `GROUP(ATTACH {source table, op: o, parts: s → u}; u, ...)` in `T_t`.

`M-OP-COMMIT-REPLACE` (`REPLACE PARTITION ... FROM`):

1. `set T_s/ops/<o> v<w> {state: committed}`.
2. `LAYOUT-CHECK` on `T_t`.
3. `FENCE-BUMP(Q_t)` on `T_t`.
4. For each new part: `ADD-PART(u, B_s)` in `T_t`.
5. `GROUP(DROP_RANGE {partitions: Q_t, new fence versions, source table, op: o}; u, ...)` in `T_t`. The dropped range
   is below `2 · s` of the header; the new parts are numbered above it (design §5.5).

A copy across tenants of one Keeper cluster writes the data into a new blobset `b'` (`M-INTENT` by the operation's
owner) and adds `COMMIT-BLOBSET(b')` after operation 1; the new parts then reference `b'` only.

On failure (both): 1, `ZBADVERSION`: the operation was abandoned; stop (GC cleans up). 2–3: a conflict on the target;
re-validate and retry the final commit on a new basis (the references stay). 4: violation (R3 holds through the
operation's references, guarded by operation 1). Unknown outcome: the guard is operation 1.

The final commit is one `multi` for all parts, so that `REPLACE PARTITION` is atomic (design §5.7). Its size is about
three operations per part; section 14 asks `P0.9` to measure it.

`M-ATTACH-COPY`: when the source and the target are on different Keeper clusters (design §5.6, "Sharing scope"), one
`multi` cannot span both. The operation holds the source on its own cluster; the owner copies the data into a new
blobset `b'` on the target's cluster and commits there, without the operation's guard:

1. `COMMIT-BLOBSET(b')`.
2. `LAYOUT-CHECK` on `T_t`.
3. `FENCE-CHECK(Q_t)` (`ATTACH`) or `FENCE-BUMP(Q_t)` (`REPLACE`) on `T_t`.
4. For each new part: `ADD-PART(u, {b'})` in `T_t`.
5. `GROUP(ATTACH {source: copy}; u, ...)`, or `GROUP(DROP_RANGE {partitions: Q_t, new fence versions}; u, ...)`, in
   `T_t`.

The copy is complete and self-contained when it commits: the commit depends only on `b'`, so committing after the
operation was abandoned on the source's cluster is harmless. On the target's cluster the owner's liveness is judged by
that cluster's GC, which abandons `b'` if the owner is dead there. Afterwards the owner ends its operation on the
source's cluster with `M-OP-DONE` and releases it (section 9.5). The same write restores a copying backup into a new
table. Failures and the guard are those of `M-MERGE` operations 1–3.

### 9.5 `M-OP-RELEASE`, `M-OP-FINISH`

After the final commit, with `w'` the version it wrote. `M-OP-RELEASE`, per batch `k`:

1. `check T_s/ops/<o> v<w'>`.
2. For each `b` in `B_k`: `remove R/blobsets/<b>/refs/op-<o>`.
3. `remove T_s/ops/<o>/batches/<k>`.

`M-OP-FINISH`:

1. `remove T_s/ops/<o>/batches`.
2. `remove T_s/ops/<o> v<w'>`.

On failure: 1, `ZBADVERSION`: GC took over the cleanup (section 9.6); stop. The released blobsets are candidates for
`M-GC-DELETE` (section 8.10).

`M-OP-DONE` ends an operation whose result was committed elsewhere: a copying backup, once the blobs and manifests were
copied while the references held them, and an operation whose copy was committed by `M-ATTACH-COPY` on another
Keeper cluster:

1. `set T_s/ops/<o> v<w> {state: committed}`.

On failure: `ZBADVERSION`: GC abandoned the operation (for `M-ATTACH-COPY`, after the copy committed, which is
harmless); stop, GC cleans up. Otherwise `M-OP-RELEASE` and `M-OP-FINISH` follow, with `w'` the version written here.

### 9.6 Abandonment by GC

When the owner of an operation in state `running` or `committed` is dead (section 8.4).

`M-GC-OP-ABANDON`:

1. `GC-FENCE`.
2. `set T_s/ops/<o> v<w> {state: abandoned}`.

`M-GC-OP-CLEANUP`, per batch, and then for the record:

1. `GC-FENCE`.
2. `check T_s/ops/<o> v<w_a>` (the version written by `M-GC-OP-ABANDON`).
3. For each `b` of the batch whose `op-<o>` reference exists: `remove R/blobsets/<b>/refs/op-<o>`.
4. `remove T_s/ops/<o>/batches/<k>`.

and finally `GC-FENCE`, `remove T_s/ops/<o>/batches`, `remove T_s/ops/<o> v<w_a>`. For an in-place backup still in
state `writing`, GC also deletes the backup: `M-BACKUP-DELETE`, `M-BACKUP-RELEASE`, `M-BACKUP-FINISH` (section 9.7),
with `GC-FENCE` in each `multi`. A zombie owner fails its
next `multi`, because every `multi` of the operation checks or sets `w` (design §5.7).

### 9.7 In-place backups and restores

`M-OP-BACKUP-CONVERT`, per batch `k`, instead of `M-OP-RELEASE`:

1. `check T_s/ops/<o> v<w>`.
2. `create R/backups/<id>/batches/<k> {blobsets: B_k}`.
3. For each `b` in `B_k`: `create R/blobsets/<b>/refs/backup-<id> {}`, then `remove R/blobsets/<b>/refs/op-<o>`.
4. `remove T_s/ops/<o>/batches/<k>`.

R3: the operation's own reference to `b` exists, guarded by operation 1.

`M-BACKUP-ACTIVATE`, after the backup's own metadata, including the catalog snapshot at `P` (design §5.14), was
written to the destination:

1. `set T_s/ops/<o> v<w> {state: committed}`.
2. `set R/backups/<id> v0 {state: active}`.

then `M-OP-FINISH`.

`M-RESTORE-ATTACH`, restoring in place into a new table `T_r` (created by `M-TABLE-CREATE`), in batches of parts; `y`
is the version of `R/backups/<id>` read together with `state: active`:

1. `check R/backups/<id> v<y>`.
2. `LAYOUT-CHECK` on `T_r`.
3. For each part: `ADD-PART(u, B)` in `T_r`.
4. `GROUP(ATTACH {source: backup <id>}; u, ...)` in `T_r`.

R3: the backup's references exist while it is `active`. They are removed only after `M-BACKUP-DELETE` changed its
version. A restore from a copying backup copies the data and uses `M-ATTACH-COPY` instead.

`M-BACKUP-DELETE`, when the backup is deleted, with `y` read together with the state (`active`; or `writing` when GC
deletes the backup of an abandoned operation):

1. `set R/backups/<id> v<y> {state: deleting}`.

then `M-BACKUP-RELEASE` per batch, with `y_d` the version written by the transition to `deleting`:

1. `check R/backups/<id> v<y_d>`.
2. For each `b` of the batch: `remove R/blobsets/<b>/refs/backup-<id>`.
3. `remove R/backups/<id>/batches/<k>`.

and `M-BACKUP-FINISH`: `remove R/backups/<id>/batches`, `remove R/backups/<id> v<y_d>`. The released blobsets are
candidates for `M-GC-DELETE`. Readers of a backup record go by its `state`; the version is only a guard.

## 10. Snapshots, truncation, readers, GC horizon (design §5.8, §5.9)

### 10.1 `M-SNAPSHOT-PUBLISH`

`T/snapshot` holds `position` (`S`), `root` (meta store key of the snapshot's root object, or none), `checksum` (of
the state at `S`), and `truncated_below` (`T`). `M-TABLE-CREATE` writes `{position: 0, root: none, truncated_below: 0}`:
`state(0)` is the `CREATE_TABLE` group, which is not truncated before a real snapshot exists (I-T1).

Precondition: the snapshot objects of position `S2` are written with `putIfAbsent` and validated by loading them back
(design §5.8); the pending-removal list follows section 8.10.

Operations:

1. `GC-FENCE`.
2. `set T/snapshot v<w> {position: S2, root, checksum, truncated_below: T}` (`T` unchanged).

On failure: 2, `ZBADVERSION`: a registration or truncation in between. Re-read, retry; the snapshot objects stay valid.
After success, snapshots older than the last `snapshot_retention` are deleted from the meta store.

### 10.2 `M-TRUNCATE`, `M-LOG-DELETE`

GC reads `T/snapshot` (version `w`), calls `sync`, lists `T/readers/*` and `T/ops/*` with their data, and computes
`T' = min(S, the minimum applied position over readers, the minimum pinned position over running operations)`. It
requires `T' ≥ T`; otherwise nothing is written.

`M-TRUNCATE`:

1. `GC-FENCE`.
2. `set T/snapshot v<w> {position: S, root, checksum, truncated_below: T'}`.

On failure: 2, `ZBADVERSION`: a registration or publication in between; recompute.

After success, `M-LOG-DELETE`, in batches:

1. `GC-FENCE`.
2. `remove T/log/entry-<seq>` for every `seq` of the batch, all below `T'`.

With `TRY_REMOVE` where available; otherwise, after a `ZNONODE`, the entries already removed are left out of the
batch. Query pins do not hold the log: removed parts are carried in the pending-removal list (design §5.8).

### 10.3 `M-READER-REGISTER`

Issuer: a query node, at the start of serving a table and after every loss of its Keeper session (design §5.8, §5.9).

Inputs, read after `sync`: `T/snapshot` (`S`, `T`, version `w`) and `T/gc_horizon` (`H`, version `u`). The applied
position `A` is the node's own if it has a state with `A + 1 ≥ T`; otherwise the node loads snapshot `S`, and `A = S`.

Operations:

1. `create-eph T/readers/<r> {node: n, incarnation, pinned: max(A, H), applied: A, bucket_map_epoch}`.
2. `set T/gc_horizon v<u> {position: H}` (same value).
3. `set T/snapshot v<w> {unchanged}` (same value).

`<r>` is unique per registration (the node ID and a random suffix), because the reader node of a lost session can
outlive the client's view of that session (K11).

On failure: 2 or 3, `ZBADVERSION`: GC advanced the horizon, truncated, or published, or another reader registered.
Re-read and retry with random jitter. Unknown outcome, session still alive (a timeout): `sync` and read
`T/readers/<r>`; if it exists the registration applied, otherwise retry with the same `<r>` (a late application of the
lost `multi` and the retry then exclude each other). Session lost: register in the new session with a new `<r>`; a
node created by the lost `multi` belongs to the lost session and disappears with it, holding the horizon back
meanwhile.

Serving gate: no query of the table is served, and no operation takes its source parts, until the applied position is
at least `pinned` (design §5.8).

### 10.4 `M-READER-UPDATE`

1. `set T/readers/<r> {pinned: P', applied: A', bucket_map_epoch: e'}`, with `P' ≥ pinned`, `A' ≥ applied`,
   `e' ≥ bucket_map_epoch`.

Only the owner writes its reader node, and no value ever decreases (design §5.9). `pinned` is at most the position of
every running query of the table on the node, and the applied position when none runs. Updates of several tables may
be one `multi`. The interval, the batching, and the final field list are decided by `P0.7`, which extends this section.
The node stays one ephemeral node per table and registration, because registration must serialize with that table's
`gc_horizon` and `snapshot`.

### 10.5 `M-HORIZON-ADVANCE`

GC reads `T/gc_horizon` (`H`, version `u`), applies the log of `T` at least to `H`, calls `sync`, lists `T/readers/*`
and `T/ops/*` with their data, and computes
`M = min({pinned of every reader} ∪ {pinned of every running operation} ∪ {GC's applied position})`. `M < H` is a
violation and stops GC (design §5.9).

Operations, if `M > H`:

1. `GC-FENCE`.
2. `set T/gc_horizon v<u> {position: M}`.

Only after the `set` succeeded does GC collect below `M` (section 8.6).

On failure: 2, `ZBADVERSION`: a registration in between; recompute. Unknown outcome: re-read after `sync`; the value
`M` means applied, because only GC writes new values. A late application is safe: it succeeds only if nothing
registered since version `u`, and pins only grow.

Including GC's applied position in `M` keeps `H` at or below what GC can evaluate, and applying the log up to `H` first
keeps a new GC leader from computing `M < H` after a failover (section 13).

### 10.6 Truncation detection

No write. Every node watches `T/snapshot` and reads it after every re-establishment of its session. If
`applied + 1 < truncated_below`, it stops serving the table, loads the snapshot, and registers again
(`M-READER-REGISTER`). By I-T1 this happens only to a node whose reader node disappeared (design §5.4).

## 11. Supporting writes

### 11.1 Node registry (design §5.6)

`M-NODE-START`, at every process start, on every Keeper cluster the process uses. If `R/nodes/<n>` does not exist:

1. `create R/nodes/<n> {incarnation: 1, host, role}`.
2. `create R/nodes/<n>/attempts {}`.

Otherwise, with incarnation `i` and version `v` read:

1. `set R/nodes/<n> v<v> {incarnation: i + 1, host, role}`.

On failure (`ZNODEEXISTS`, `ZBADVERSION`): another process with the same node ID started concurrently. The catalog
refuses to start (a configuration error). The process remembers the version it wrote.

`M-NODE-HEARTBEAT`, every few seconds:

1. `set R/nodes/<n> v<v> {unchanged}`.

`ZBADVERSION`: another process with the same node ID started (the incarnation changed); `ZNONODE`: the node was
removed. Either way this process is a zombie: it stops all catalog work. The `mtime` of `R/nodes/<n>` is the
heartbeat.

`M-NODE-REMOVE`, decommissioning a node, by an operator or by GC after a long absence (then with `GC-FENCE`); only
with no attempts left:

1. `remove R/nodes/<n>/attempts`.
2. `remove R/nodes/<n> v<v>`.

### 11.2 Leader election (design §5.16)

`M-LEADER-CANDIDATE`:

1. `create-eph-seq R/leaders/gc/candidate- {node: n, incarnation}`, or `T/leaders/scheduler/candidate-` for the
   scheduler.

The candidate with the lowest sequence number (parsed, K2) is the leader. Every other candidate watches its
predecessor with an `exists` watch. A leader acts only after it saw itself lowest, and every `multi` in the role
includes a `check` of its own candidate (`GC-FENCE`, `SCHED-FENCE`). A later candidate has a higher number, so a
leader stays leader while its node exists; after its session is lost the node disappears (K11), and its later
`multi`s fail. A request of the lost session that is applied late (K12) still finds the node only while the session
is not expired, and no new leader is elected before that, so leader terms never overlap. To resign, the leader removes
its candidate.

The P1 interim merge path (design §8.1) commits with `M-MERGE` without `SCHED-FENCE`: the merge commit is safe without
it, and a session blip must not abort a long merge.

### 11.3 `M-BOOTSTRAP`

Once per Keeper cluster, by any node, idempotent:

1. `create-if-absent /clickhouse {}`, `create-if-absent R {}`.
2. `create R/cluster_id {cluster: random UUID}`.
3. `create R/gc_generation {generation: 0}`.
4. `create R/gc {}`, `create R/gc/clock {}`, `create R/leaders {}`, `create R/leaders/gc {}`, `create R/nodes {}`,
   `create R/blobsets {}`, `create R/backups {}`, `create R/tables {}`.

`ZNODEEXISTS` at operation 2: already bootstrapped.

### 11.4 Table lifecycle (design §5.12)

`M-TABLE-CREATE`, by the first node that executes the `CREATE` entry of the `Replicated` database for UUID `<t>`:

1. `create T {catalog_format}`.
2. `create T/metadata {full metadata}` (metadata version 0).
3. `create T/layout_version {}`, `create T/mutation_fence {}`, `create T/table_fence {}`.
4. `create T/log {}`, then `create-seq T/log/entry- {CREATE_TABLE ...}`, which gets sequence number 0 (K2: a new
   parent, its first child).
5. `create T/snapshot {position: 0, root: none, truncated_below: 0}`, `create T/gc_horizon {position: 0}`.
6. `create T/parts {}`, `T/fences`, `T/patch_fences`, `T/dedup`, `T/readers`, `T/ops`, `T/merges`, `T/merges/queue`,
   `T/leaders`, `T/leaders/scheduler`.
7. `create T/bucket_map {epoch: 1, map}`.

On failure: 1, `ZNODEEXISTS`: another node (or an earlier attempt) initialized the catalog. Attach to it; never
initialize it again.

`T/dropped` is written by every node that executes a `DROP TABLE` or `UNDROP TABLE` entry of the `Replicated`
database, and nodes execute those entries at different times. Its `entry` field names the database log entry that set
the state, so that a node that lags behind does not undo a later entry. Entries are compared by their parsed sequence
number. With `x` the version read:

`M-TABLE-DROP`, executing `DROP TABLE` entry `e`:

1. If `T/dropped` does not exist: `create T/dropped {state: dropped, entry: e}`. If it exists with an `entry` below
   `e`: `set T/dropped v<x> {state: dropped, entry: e}`. Otherwise (this entry or a later one was applied): nothing.

`M-TABLE-UNDROP`, executing `UNDROP TABLE` entry `e`, with `state: dropped` and an `entry` below `e`:

1. `set T/dropped v<x> {state: live, entry: e}`.

On failure (`ZNODEEXISTS`, `ZBADVERSION`): another node wrote it meanwhile; re-read and re-evaluate. `UNDROP` fails if
the state is `purging`.

`M-TABLE-PURGE`, by GC, once `T/dropped` has `state: dropped` and its `mtime` is older than
`database_atomic_delay_before_drop_table_sec` in Keeper time. Every `multi` includes `GC-FENCE`.

1. Point of no return: `set T/dropped v<x> {state: purging, entry}`. `ZBADVERSION`: an `UNDROP` (or a later `DROP`)
   in between; re-read.
2. No more commits: apply `T/log` to its tip, remove its entries, then `remove T/log`. `ZNOTEMPTY`: a lagging node
   committed meanwhile; apply the new entries, remove them, retry. Once `T/log` is gone every commit fails, because each
   creates a log entry (`ZNONODE`).
3. Operations: `M-GC-OP-ABANDON` and `M-GC-OP-CLEANUP` for every `T/ops/*`; remove every `T/merges/queue/*`.
4. Parts: `M-GC-COLLECT-PART` for every part of the final state (active, detached, pending removal), without the
   horizon condition: the table is dropped.
5. `M-GC-DELETE` for their blobsets; blobsets shared with other tables stay referenced.
6. The rest of the subtree, including `T/readers/*` of lagging nodes, with `REMOVE_RECURSIVE` where available; the
   snapshots of the table in the meta store; finally `T`.

A replica that replays the `CREATE` entry after the purge initializes an empty catalog for the UUID, and the
following `DROP` entry purges it again. This is harmless.

### 11.5 Merge assignments (design §8.2–§8.4)

Data of `T/merges/queue/assignment-<seq>`: `type` (`MERGE`, `MUTATE`, `TTL`), source part UUIDs, basis position,
range fence state of the partition, `table_fence` version, layout version, mutation version (`MUTATE`), priority,
estimated size, `owner` (none, or node ID, incarnation, attempt), `blobset`, attempt count, last exception, not-before
time. Its data version is the lease version `x`.

`M-ASSIGN`, by the scheduler:

1. `SCHED-FENCE`.
2. `create-seq T/merges/queue/assignment- {...}`, possibly several.

`M-CLAIM`, by a worker:

1. `set T/merges/queue/<a> v<x> {owner: (n, incarnation, attempt), blobset: b}`.
2. The operations of `M-INTENT` for `b`; none for an assignment that writes no data (a whole-part TTL drop).

On failure: 1, `ZBADVERSION` or `ZNONODE`: claimed by another worker, reassigned, or cancelled; skip it.

`M-RELEASE`, by a worker that gives up after an exception:

1. `set T/merges/queue/<a> v<x'> {owner: none, attempts + 1, last exception, not before}`.
2. The operations of `M-ABANDON-OWN(b)`.

On failure: 1, `ZBADVERSION` or `ZNONODE`: reassigned or cancelled meanwhile; issue `M-ABANDON-OWN(b)` alone.

`M-REASSIGN`, by the scheduler, for an assignment whose owner is dead (section 8.4):

1. `SCHED-FENCE`.
2. `set T/merges/queue/<a> v<x> {owner: none, attempts + 1}`.

The old attempt's blobset is abandoned by GC; the old owner can still commit (section 7.2).

`M-CANCEL`, by the scheduler (sources no longer active, a killed mutation, an assignment that failed
`max_merge_attempts` times):

1. `SCHED-FENCE`.
2. `remove T/merges/queue/<a> v<x>`.

A commit removes its own assignment (`M-MERGE`, `M-PART-DROP`).

### 11.6 `M-DEDUP-CLEANUP` (design §5.11)

By GC, per partition: the last `replicated_deduplication_window` hashes by `ctime`, and the hashes younger than
`replicated_deduplication_window_seconds` in Keeper time, are kept.

1. `GC-FENCE`.
2. `remove T/dedup/<q>/<h>` for every other hash of the batch.

For an empty partition: `GC-FENCE`, `remove T/dedup/<q>`; `ZNOTEMPTY` means a new hash appeared, and the node stays.
Nothing else depends on deduplication nodes: outcome resolution uses the blobset (section 3.6).

`M-DEDUP-CLEAR`, by the issuer of `M-DROP-RANGE` (and of `M-OP-COMMIT-REPLACE`, `M-ATTACH-COPY` with a drop) right
after its commit, and by an `M-DETACH` of a whole partition: `ReplicatedMergeTree` clears the deduplication blocks of a
dropped partition (`StorageReplicatedMergeTree::clearBlocksInPartition`), so that the same data can be inserted
again. For each dropped partition `q`, the issuer lists `T/dedup/<q>` with stats and removes, in batches, every hash
whose `czxid` is below the `czxid` of the drop's header (the hashes of parts committed before the drop; `czxid` order is
Raft order within one Keeper history):

1. `remove T/dedup/<q>/<h>` for every such hash of the batch.

`ZNONODE`: removed meanwhile (by the window cleanup); retry without it. If the issuer dies first, GC does the same when
it collects the covered parts. Until the hashes are gone, an identical insert into the dropped partition is
deduplicated; `ReplicatedMergeTree`, which clears before committing the drop, has the symmetric window.

### 11.7 `M-BUCKET-MAP` (design §7.3, §7.5)

1. `set T/bucket_map v<x> {epoch: e + 1, map}`.

Issued by the coordinator of `SYSTEM REBALANCE` after the mandatory preparation. `ZBADVERSION`: a concurrent
rebalance; fail. Formats, readiness nodes (`T/rebalance/`), and shared maps (`R/bucket_maps/`) are defined by `P4.3` and
`P4.6`.

## 12. Cross-checks

### 12.1 Coverage of the design

Every Keeper write or check stated in design §5.4–§5.9 and §9, and where this specification defines it.

| Design | Statement | Here |
|--------|-----------|------|
| §5.4 | log nodes created in the commit's `multi`; groups; `path_created` | `GROUP` (3.4), K4, 5.1 |
| §5.4 | block numbers `2 · seq`, mutation versions, odd patch versions | 3.1 |
| §5.4 | nothing but sequential entries under `log/`; `log/` never deleted | 4.3 rules 1–2, I-LOG |
| §5.4 | truncation announced through `truncated_below` before deletion | `M-TRUNCATE`, `M-LOG-DELETE`, 10.6 |
| §5.5 | conflicts only through record removal, fences, layout version | I-PART, I-FENCE, I-LAYOUT |
| §5.5 | versions from the applied state, never from Keeper | 3.2, I-BASIS |
| §5.5 | fence lifecycle: `create` + `set v0`, `set vN`, `CHECK_NOT_EXISTS` or versioned `check`, never deleted | `FENCE-BUMP`, `FENCE-CHECK` (3.4), 4.2 |
| §5.5 | insert steps 1–5 | `M-INSERT` operations 2, 3, 4, 1 + 4, 5 |
| §5.5 | one blobset per insert block; `max_parts_per_commit` | `M-INSERT`, "Splitting" |
| §5.5 | merge or mutation result steps 1–6 | `M-MERGE` operations 4, 2, 3, 1 + 6, 5, 7 |
| §5.5 | range drops; `REPLACE PARTITION` as one group | `M-DROP-RANGE`, `M-OP-COMMIT-REPLACE` |
| §5.5 | part-level drops and detaches check fences without bumping | `M-PART-DROP`, `M-DETACH` |
| §5.5 | every commit that consumes parts checks fences | I-FENCE |
| §5.5 | defense in depth when applying | 5.3 |
| §5.6 | state machine | 8.1 |
| §5.6 | intent: blobset and `refs` in one `multi` | `M-INTENT`, `M-CLAIM` |
| §5.6 | owner liveness by node heartbeat and incarnation, in Keeper time | 8.4, `M-NODE-START`, `M-NODE-HEARTBEAT`, `M-GC-CLOCK` |
| §5.6 | R1, R2, R3 | section 6 |
| §5.6 | GC steps 1, 2, 3, 4 | `M-GC-COLLECT-PART`; `M-GC-DELETE`, `M-GC-REMOVE-BLOBSET`; `M-GC-ABANDON`; `M-GC-ORPHAN-RECHECK` |
| §5.6 | `sync` before orphan checks; two-phase deletion; latch | 8.9, `M-GC-LATCH` |
| §5.6 | `cluster_id`, `gc_generation`, snapshot-position check | 8.5, `M-GC-GENERATION` |
| §5.7 | pin through the horizon protocol | `M-OP-PIN` |
| §5.7 | references in batches, `CREATE_IF_NOT_EXISTS` on retry, no source check | `M-OP-REF` |
| §5.7 | final commit of `ATTACH` / `REPLACE PARTITION FROM`; references and record removed last | `M-OP-COMMIT-ATTACH`, `M-OP-COMMIT-REPLACE`, `M-OP-RELEASE`, `M-OP-FINISH` |
| §5.7 | `BACKUP`: in-place conversion to `backup-<id>`; copying | `M-OP-BACKUP-CONVERT`, `M-BACKUP-ACTIVATE`; `M-OP-DONE` |
| §5.7 | zombie owner | `M-GC-OP-ABANDON`, `M-GC-OP-CLEANUP`, I-OP |
| §5.8 | validated snapshot, pointer updated by versioned `set` | `M-SNAPSHOT-PUBLISH` |
| §5.8 | log retention `T = min(...)`, versioned `set`, then deletion | `M-TRUNCATE`, `M-LOG-DELETE` |
| §5.8 | starting node registers with `gc_horizon` and `snapshot` in one `multi` | `M-READER-REGISTER` |
| §5.8 | serving gate | 10.3 |
| §5.9 | reader node content | 4.2, `M-READER-UPDATE` |
| §5.9 | advancing the horizon | `M-HORIZON-ADVANCE` |
| §5.9 | registering a reader or an operation | `M-READER-REGISTER`, `M-OP-PIN` |
| §5.9 | pins only rise | `M-READER-UPDATE` |
| §5.9 | session loss: re-registration | `M-READER-REGISTER` |
| §9.1 | `MUTATION` group; `MUTATE` assignments; reuse of source blobsets | `M-MUTATION`, `M-KILL-MUTATION`, `M-ASSIGN`, `M-MERGE` |
| §9.2 | `ALTER_METADATA` with full metadata; versioned `set` of `metadata`; layout and mutation fence bumps | `M-ALTER` |
| §9.2 | `alter_sync = 2` | 7.10 |
| §9.2 | inserts and merges check `layout_version` | `M-INSERT`, `M-MERGE`, I-LAYOUT |
| §9.3 | patch fences, `mutation_fence`, range fences | `M-PATCH`, `PATCH-FENCE-BUMP` |
| §9.3 | range drops cover patch partitions | 5.3 |
| §9.3 | merges of patch parts check the base partition's fence | `FENCE-CHECK` (3.4) |

Writes defined elsewhere in the design: §5.11 (`M-INSERT`, `M-DEDUP-CLEANUP`, `M-DEDUP-CLEAR`), §5.12 (section 11.4),
§5.14 (section 9.7, `M-ATTACH-COPY`), §5.16 (section 11.2, `GC-FENCE`, `SCHED-FENCE`), §7.3 and §7.5
(`M-BUCKET-MAP`), §8.2–§8.4 (section 11.5).

### 12.2 Write matrix

Section 4.2 is the write matrix: for every node, the writes that create, change, and remove it. Every write of
sections 7–11 that changes a node appears there (`M-GC-ORPHAN-RECHECK` only checks), and every writer named there is
defined in sections 7–11.

### 12.3 Operation counts

For `P0.9`. `k`: parts; `|R|`: reused blobsets; `|Q|`: partitions.

| Write | Operations | Example |
|-------|-----------|---------|
| `M-INTENT` | 3 | 3 |
| `M-INSERT`, one hash per part, distinct partitions | `4 + 5k` | `k = 1`: 9 (12 with its intent); `k = 16`: 84 |
| `M-CLAIM` | 4 | 4 |
| `M-MERGE` | `10 + k + |R|` | merge of 5 parts: 15 (19 with its claim) |
| `M-PART-DROP` | `|Q| + k + 3` with an assignment, `|Q| + k + 2` without | one part: 4 or 5 |
| `M-DROP-RANGE` | `|Q| + 1` to `2|Q| + 1` | user partition with 16 buckets: 17, or 33 the first time |
| `M-MUTATION` | 3 | 3 |
| `M-ALTER` | 2 or 4 | |
| `M-PATCH`, one partition | 11 or 12 | 11 |
| `M-READER-REGISTER` | 3 | 3 |
| `M-READER-UPDATE` | 1 per table | batched by `P0.7` |
| `M-HORIZON-ADVANCE`, `M-TRUNCATE`, `M-SNAPSHOT-PUBLISH` | 4 each | |
| `M-GC-COLLECT-PART` | `4 + |blobsets|` at most | 5–6 |
| `M-GC-DELETE`, `M-GC-ABANDON` | 5 | |
| `M-GC-REMOVE-BLOBSET` | 4 or 5 | |
| `M-NODE-HEARTBEAT` | 1 | |

## 13. Changes to the design

Applied to `design/clickhouse-on-ceph.md` in the same change (revision 7, design §13).

1. **Part records are removed and set with expected version 0.** Design §5.5 had merges `remove parts/<uuid>` without
   a version. `DETACH` does not bump fences, so a merge could consume a part detached concurrently and bring its rows
   back. Active records are always at version 0 and detached ones at 1 (I-PART), so consumption is
   `remove ... v0` and detach is `set ... v0`.
2. **`DROP PART` of a part merged meanwhile raises an exception** instead of being "retried against the merged part",
   which would drop rows that were not asked for (design §5.5). TTL drops are recomputed by the scheduler, as before.
3. **Owner abandonment** (`M-ABANDON-OWN`): the owner moves its own `writing` blobset to `abandoned` with the same R1
   rule. Design §5.5 already said "the attempt's blobset is abandoned" on a duplicate without saying how; it is also
   how an unknown outcome becomes definitive (section 3.6).
4. **Attempt index `nodes/<node_id>/attempts/<blobset_uuid>`**, so that GC finds unfinished and abandoned attempts
   without listing every blobset of the Keeper cluster (design §5.6, step 3, did not say how they are found).
5. **Batch records `ops/<op_id>/batches/<k>` and backup records `backups/<backup_id>`**, created in the same `multi`
   as the references they list, so that GC can remove the references of an abandoned operation and a deleted backup
   (design §5.7 did not say how GC finds them).
6. **The final commit of an operation sets its record to `committed`** instead of only checking it: a one-shot guard
   for outcome resolution, and committed operations no longer pin.
7. **`GC-FENCE` includes the round's `gc_generation` version and the absence of the latch**, besides the leader's
   candidate: a latch set by an operator, or a Keeper restored to an older generation, stops even a round in progress.
8. **`MUTATION` checks the `metadata` version** of its basis: commands are validated against exactly that metadata.
9. **Conversion commands of a layout-changing `ALTER` are in its `ALTER_METADATA` group**, not in a separate `MUTATION`
   group: a node must never apply a new layout without its conversion.
10. **Log group types `CREATE_TABLE`, `KILL_MUTATION`, `DROP_DETACHED` added.** Every log starts with `CREATE_TABLE`
    at sequence number 0, so position 0 is defined without a snapshot object and the initial `snapshot` pointer needs
    no meta store write. `KILL MUTATION` and `DROP DETACHED` need log entries because the applied state contains
    pending mutations and detached parts.
11. **The GC horizon includes GC's own applied position, and GC applies the log up to `H` before advancing**: a new
    GC leader with a lower applied position would otherwise compute `M < H` and stop on the assertion of design §5.9.
12. **Re-registration after a session loss is the same `multi` as the start**, including the `snapshot` pointer, and
    reader IDs are unique per registration.
13. **Insert blocks larger than `max_parts_per_commit` are split** into commits with one blobset each; design §5.5
    capped the commit without saying what happens to a larger block, and the defaults (100 user partitions × 16
    buckets) exceed the cap.
14. **Deduplication nodes**: their partition node is created with `CREATE_IF_NOT_EXISTS` in the insert's `multi`;
    their data names the blobset and part.
15. **`DROP TABLE` and `UNDROP TABLE` write the state of `dropped`, tagged with their database log entry**, so that a
    node executing an older entry late does not undo a newer one; the purge has a point of no return
    (`state: purging`, after which `UNDROP` fails) and removes `log/` before the parts, so that a lagging node cannot
    commit into a table being purged (design §5.12 did not order these steps).
16. **Keeper time is the clock of the receiving Keeper server** (K10), not the leader's; liveness comparisons include
    the clock offset between Keeper servers. Only hygiene depends on it.
17. **`gc_state` in the meta store is named by configuration, one per catalog root**, not by `cluster_id`, so that a
    replaced Keeper finds the old state.
18. **Range drops clear the deduplication nodes of the dropped partitions** (`M-DEDUP-CLEAR`), as
    `ReplicatedMergeTree` does, so that the same data can be inserted again after `DROP PARTITION` (design §5.11 did not
    say).
19. **A copy across Keeper clusters commits on the target with `M-ATTACH-COPY`**, without the operation's guard, which
    lives on the other cluster; the commit depends only on its own blobset. An in-place restore checks the layout of the
    restored table (`M-RESTORE-ATTACH`).

## 14. Open items

For the model (`P0.2`–`P0.4`):

- Model every write of sections 7–11 as one action with the identifiers used here, and the invariants of section 6.
- Check that the `ops/*` pins in the truncation bound of `M-TRUNCATE` are needed: an operation takes its parts from
  `state(P)` while holding its applier at `P` (section 9.2), so it seems not to need the log, and long operations would
  then not hold the log back.
- Keeper restored to a point after the last `gc_generation` bump: only the snapshot-position check of section 8.5
  catches it, and only until new commits make the log longer than the newest snapshot position again. The orphan scan
  then sees the lost blobsets' objects as orphans, and deletes them after `orphan_grace` unless the fraction trips the
  latch. Model the adversary "Keeper restored from an older snapshot" with a restore point inside a GC round; candidate
  defences for `P1.16` are a stricter threshold for journal objects without a blobset node (normally only zombie
  writers produce them) and the runbook rule below.

For `P0.6` (Keeper semantics tests):

- Confirm the feature flags `CHECK_NOT_EXISTS`, `CREATE_IF_NOT_EXISTS` (required) and `TRY_REMOVE`,
  `REMOVE_RECURSIVE` (optional).
- `cversion` is `int32` and is incremented by every child `create` and `remove`, and in ClickHouse Keeper also by every
  `set` of a child (`preprocess` for `ZooKeeperSetRequest`). `T/log` reaches 2^31 after about 10^9 entries, and
  `R/blobsets` and `R/nodes` (heartbeats) much sooner on busy clusters; the "counter survives 10^10" test of `P0.6`
  will cross it. Confirm that the wrap is harmless (the protocol never reads `cversion`), and run that test under
  UBSan, where the signed overflow is reported.

For `P0.7`: the format and batching of `M-READER-UPDATE` (section 10.4).

For `P0.8`: failpoints before and after every write of sections 7–11 (after = the `multi` applied, response lost),
between the objects of an attempt and its commit, and between the steps of every multi-write sequence (GC deletion,
purge, operation release).

For `P0.9`: the operation counts of section 12.3, and the latency of a final commit of `ATTACH` / `REPLACE PARTITION
FROM` with 10^3 and 10^4 parts. If it is too slow, `ATTACH` (not `REPLACE`, which must stay atomic) can be split into
several `ATTACH` groups, each with a one-shot `set` of the operation record.

For `P6.3` (runbook): before restoring Keeper from a backup, stop all GC-eligible nodes, and create `R/gc/latch` in the
restored Keeper before starting them again.

## 15. Review record

Filled in by the review of `P0.1` (plan: "Verified by: review").
