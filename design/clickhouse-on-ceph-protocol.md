# ClickHouse on Ceph: catalog protocol specification

Status: draft 4, 2026-12-01 (revised after three review rounds, section 15). Work item `P0.1` of
`design/clickhouse-on-ceph-plan.md`. Written against `design/clickhouse-on-ceph.md` revision 7, which carries the
changes this specification makes to revision 6 (section 13 here, and "Changes from revision 6" in the design).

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
- the list of failpoints and fault-injection paths (`P0.8`, `design/fault-injection-test-plan.md`, which extends this document per write);
- Keeper capacity numbers (`P0.9`; section 12.3 gives the operation counts it needs).

Where this specification and the design text differ, this specification is normative. The differences are listed in
section 13 and were applied to the design in the same change.

## 2. Keeper semantics relied upon

The catalog requires ClickHouse Keeper (design D9). It relies on the following properties, checked in this tree.

| ID | Property | Where |
|----|----------|-------|
| K1 | A `multi` is applied atomically. Its operations are preprocessed in order against the uncommitted state, so an operation sees the effects of earlier operations of the same `multi` (for example, a node created by operation 1 is the parent for operation 2). At the first failing operation the whole `multi` is rolled back; the response carries that operation's index and error, and `ZRUNTIMEINCONSISTENCY` for the later ones. | `preprocess` for `ZooKeeperMultiRequest`, and the rollback in `KeeperStorageImpl::preprocessOneRequest` (called from `preprocessBatch`), `src/Coordination/KeeperStorageImpl.cpp` |
| K2 | Every node has a 64-bit sequence counter (`KeeperNodeStats::ephemeral_or_seq_num_or_ttl`), incremented by **every** child `create`, sequential or not, and never decremented. A sequential child is named by its prefix and the counter, zero-padded to 10 digits; above 10^10 the name has more digits. | `preprocess` for `ZooKeeperCreateRequest`; `src/Coordination/KeeperCommon.h` |
| K3 | A failed `multi` changes nothing, including sequence counters: the staged deltas are rolled back. | K1 |
| K4 | Hence the sequential nodes created by one `multi` under a parent under which nothing else is created get consecutive numbers in operation order, and every `create` response carries its `path_created`. | K1, K2; `process` for `ZooKeeperCreateRequest` |
| K5 | `set` increments the data version by one, even if the data does not change, and sets `mtime`. A `set`, `check`, or `remove` with an expected version fails with `ZBADVERSION` on a mismatch; version −1 matches any version. Data versions are `int32`. | `preprocess` for `ZooKeeperSetRequest`, `ZooKeeperCheckRequest`, `ZooKeeperRemoveRequest`; `KeeperNodeStats::version` |
| K6 | `CheckNotExists` (feature flag `CHECK_NOT_EXISTS`) with version −1 fails with `ZNODEEXISTS` if the node exists. | `preprocess` for `ZooKeeperCheckRequest` |
| K7 | `CreateIfNotExists` (feature flag `CREATE_IF_NOT_EXISTS`) succeeds without a change if the node exists; otherwise it is a `create`, and fails with `ZNONODE` if the parent is missing. | `preprocess` for `ZooKeeperCreateRequest` |
| K8 | `remove` fails with `ZNONODE`, `ZBADVERSION`, or `ZNOTEMPTY` (the node has children). `create` fails with `ZNONODE` (parent missing), `ZNODEEXISTS`, or `ZNOCHILDRENFOREPHEMERALS`. A `remove` with `try_remove` (feature flag `TRY_REMOVE`) returns `ZOK` **without removing anything** when the node is missing, when its version does not match, or when it has children. | as above |
| K9 | Every `multi` and every `sync` goes through Raft (`isReadRequest` is false for `OpNum::Multi`, even with only `check` operations, and for `Sync`), and the reads of a session are executed after its earlier requests. After a `sync` or a write of a session returns, later reads of that session observe at least the state at that point. Reads without a preceding `sync` can be stale. | `ZooKeeperMultiRequest::isReadRequest` in `src/Common/ZooKeeper/ZooKeeperCommon.cpp`; "Read request must be executed after all previous requests from the same session", `src/Coordination/KeeperRequestDispatcher.cpp` |
| K10 | `ctime` and `mtime` are the wall clock of the Keeper server that received the request, taken on receipt; not the leader's clock. | `KeeperRequestDispatcher::putRequest` |
| K11 | An ephemeral node is removed when its session closes or expires. A client can observe the loss of its session before the server expires it, so for a while its old ephemeral nodes still exist. Keeper does not reject a request of a closed session; an ephemeral node created by such a late request is removed only because applying a request registers its session again in the expiry queue with timeout 0, so the session expires again (`session_expiry_queue.addNewSessionOrUpdate` in `KeeperStorageImpl::processOneRequest`). `P0.6` tests this. | `KeeperStorageImpl::processOneRequest` |
| K12 | A request sent before a connection loss can still be applied after requests of a new session of the same client: there is no order between sessions. | |
| K13 | The `czxid` of a node is the `zxid` of the request that created it; `zxid`s grow in Raft order within one Keeper history. Together with `ctime`, it identifies a catalog log entry and its prefix (sections 8.5, 9.3 and 10.6). The order of `czxid` itself is used only by `M-DEDUP-CLEAR`, for hygiene. | `preprocess` for `ZooKeeperCreateRequest` |
| K14 | A multi-read (`OpNum::MultiRead`, feature flag `MULTI_READ`) is answered from **one committed state**: all its reads run under one shared hold of `storage_mutex`, and every committed request, also a whole `multi`, is applied under an exclusive one. Each read has its own result, so a missing node fails only its own read. Without the feature the client sends the reads one by one in the same session: each sees the state of the one before it or a later one, and another session's `multi` can apply between two of them. The tailing of the log relies only on this weaker property (section 10.6). | `KeeperStorageImpl::processLocalRequests`, `KeeperStorageImpl::processOneRequest`; `ZooKeeper::multiRead` in `src/Common/ZooKeeper/ZooKeeper.h` |

Not relied upon: `cversion` (an `int32` that wraps, section 14), `pzxid`, the order of `zxid`s across a Keeper restore,
the freshness of reads without `sync`, and that Keeper rejects late requests of an expired session. No container nodes
and no TTL nodes are used: Keeper removes an empty container by itself, which would remove a `refs` container outside
rule R1.

Three feature flags are required (`REQUIRED_KEEPER_FEATURES`), because the writes that need them have no other correct path:

| Feature flag | Needed by |
| --- | --- |
| `CREATE_IF_NOT_EXISTS` | `M-BOOTSTRAP`; `M-INSERT` with deduplication hashes (section 7.1); a re-issued `M-OP-REF` |
| `CHECK_NOT_EXISTS` | `check-absent`: `GC-FENCE`, `FENCE-CHECK`, `M-GC-ORPHAN-RECHECK`, the attachments |
| `CHECK_STAT` | `PURGE-CHECK`: every write of the purge of a dropped table after step 1 (section 11.4); `SOURCE-CHECK` (section 9.2) |

The engine refuses to start a table if Keeper does not advertise all of them, and names the missing ones. It never uses the fallback of
`zkutil::addCheckNotExistsRequest` (a `create` + `remove` pair, which moves the parent's sequence counter). A plain version check
does not replace `CHECK_STAT`: after a restore of Keeper another node can have the same version. The check is at the start of the catalog node
(`M-BOOTSTRAP`), which every table and `SYSTEM SCMT GC` need. Since the session can later move to a Keeper with other
flags, every `multi` is checked again before it is sent: a request that needs a missing feature fails with
`SUPPORT_IS_DISABLED`, which names the feature. Sent, it would make Keeper drop the session, an unknown outcome that no
retry resolves. Nothing depends on other features: without `MULTI_READ` the client sends single reads, and the engine does not send
`TRY_REMOVE` or `REMOVE_RECURSIVE`, which could make cleanup cheaper. Because of K8, `TRY_REMOVE` is allowed only for removing a leaf
with any version where "already gone" is the wanted outcome (a reference `refs/<id>`, a log entry, a deduplication
hash). It is never used for a `remove` with an expected version, nor for a `refs` container: there it would let a
transition to `deleting` apply while references remain, and GC would delete referenced data.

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

A write with one operation is sent as that single request; `check` and `check-absent` are used only inside a
`multi` (a stand-alone `check` is a read request, K9). Data is written `{field: value}`. A `create` writes exactly the
fields named. A `set` writes the full record: the fields named take the new values, and every other field keeps the
value the writer read together with the version it expects. Every node's data starts with a format version, which the
notation omits (section 4.3).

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
  `i = 1 .. k`. No other operation of the `multi` creates anything under `T/log`. `M-OP-COMMIT-MOVE` is the only `multi` with
  two groups: one in the log of each of its two tables, with the same `commit_id`.
- **`GC-FENCE`**: `check R/leaders/gc/<c>`, `check R/gc_generation v<w_gen>` (`w_gen` is the version written by the
  current round's `M-GC-GENERATION`), `check-absent R/gc/latch`.
- **`PASS-CHECK`**: `check T/readers v<x>`, and **`PASS-MOVE`**: `set T/readers v<x>`, which makes the version `x + 1`. `x` is the
  version that GC's current pass over the table `T` read first or wrote last (section 8.5). Only GC writes `T/readers`.
- **`PURGE-CHECK(E)`**: `CheckStat T/dropped {version: x, mzxid: z, mtime: t}`, with every other stat field unrestricted. `E` is
  the identity returned by step 1 of `M-TABLE-PURGE`, or read when a round resumes a table already in `purging` (section 11.4).
  The version alone is not the identity: after a restore to before step 1, `UNDROP` can produce the same version and `mzxid`.
- **`SCHED-FENCE`**: `check T/leaders/scheduler/<c>`.

An **owner** (of a blobset, an operation, an assignment) is the triple node ID, incarnation, and process ID: the
process ID is a random UUID chosen at every process start and written into `R/nodes/<n>` (section 11.1).

### 3.5 Order of operations and reactions to failures

The operations of every `multi` are listed in the order in which they are issued: role guards (leader fence,
operation version), then the **one-shot guard** of the write (section 3.6), then deduplication, version checks,
version bumps, the remaining consumption of parts, creation of records, references, and the log group last. Keeper
reports only the first failing operation (K1), so this order makes the reported failure the most specific one. The
guard comes first for a second reason: when a re-issued `multi` fails on a later operation, the guard passed, so the
lost copy of that `multi` had not been applied at that point (section 3.6, step 2). For example, a retried insert
whose first attempt did commit fails on its own blobset, not on its deduplication node.

For every `multi`, "On failure" gives the meaning of each failure that can occur and the reaction. Three reactions
recur:

- **retry**: the conflict comes from a stale basis. Apply the log (after `sync`), recompute the commit on the new
  basis, and retry with random jitter, up to a bounded number of attempts.
- **definitive**: the commit can never succeed. The committer abandons its blobset (`M-ABANDON-OWN`) if it has one,
  ends its multi-step operation (`M-OP-ABANDON-OWN`) if the commit belongs to one, and reports the failure.
- **violation**: a failure that the invariants of section 6 exclude. It raises a `LOGICAL_ERROR` exception, stops the
  operation, and is reported in `system.scmt_catalog`. It is never turned into a retry.

One failure is common to every write under `T` and is not repeated in the lists: `ZNONODE` on a node that the table
always has (`T/log`, `T/parts`, `T/layout_version`, ...) means that the table is being purged (section 11.4). It is
definitive.

An owner ends every attempt it starts: its blobset is committed, or the owner abandons it (`M-ABANDON-OWN`). It never
moves an attempt's work to another blobset while the first one is still `writing`.

### 3.6 Outcome resolution

A `multi` whose response was lost (connection loss, timeout, session expiry) has an **unknown outcome**, and may
even be applied later (K12). Every commit contains a **one-shot guard**: an operation that can succeed at most once in
the life of the table, because it expects a version that only grows or a record that is never recreated. The guards
are the committing blobset's `set ... v0`, a fence `set`, `remove T/parts/<u> v0`, `set T/parts/<u> v0`,
`remove T/parts/<u> v1`, `set T/metadata vN`, `set T/mutation_fence vN`, and `set .../ops/<o> vN`. The guard is the
first operation after the role guards (section 3.5). The exception is `M-KILL-MUTATION`, which has no guard: it is
idempotent and is simply issued again. Every group header carries a random `commit_id`, the same for all retries of
one commit. Resolution, on a new session:

1. Call `sync`, then read the guard.
2. If the guard is unchanged, the `multi` has not been applied, but still can be. Issue the identical `multi` again.
   If it succeeds, the lost one can never apply. If it fails on the guard, go to step 1 (the lost one applied in
   between). If it fails on a later operation, the guard passed, so the lost `multi` had not been applied when the
   re-issued one was; react as the write's "On failure" says. The operation that failed expects a version that only
   grows or a record that is never recreated, so the lost `multi`, which contains the same operation, can no longer
   apply either. The one exception is a deduplication node, which the cleanup removes; it appears only in commits with
   a blobset, and every reaction of such a commit ends in a commit of the same blobset or in `M-ABANDON-OWN`, both of
   which change the guard (if `M-ABANDON-OWN` fails on its guard, the lost `multi` applied in between: go to step 1).
   If it fails on a role guard that precedes the guard (`SCHED-FENCE` of the P1 interim path, section 11.2), the lost
   `multi` can no longer apply either, because a leader candidate never comes back; whether it applied is decided by
   step 3 (a commit with a blobset, which is still `writing` if it did not apply: not applied, definitively) or step 4
   (one without).
3. If the guard is the committing blobset and it changed: `committed` (version 1) or `deleting` (version 2) means
   applied; `abandoned` (version 1) means not applied, definitively. If the blobset node no longer exists, continue
   with step 4.
4. If another guard changed, the lost `multi` can no longer apply. It was applied if and only if a header with its
   `commit_id` exists in the log after the committer's basis. The committer registers the `commit_id` with its node's
   log applier before sending the `multi`, and the applier reports every applied header with a registered `commit_id`;
   after a `sync`, the node applies the log to its tip, and the answer is known. (Reading the log from the applied
   position at resolution time would miss a group that the applier applied in the meantime.)
5. If neither can decide (the blobset is gone or the guard is another one, and the log was truncated past the committer's
   applied position), the outcome stays unknown. This includes a node that loaded a snapshot after the `commit_id` was
   registered (section 10.6): the snapshot does not tell which groups it replaced, so the applier reports such a commit as unknown,
   never as not applied, unless its group follows the snapshot. An unknown outcome of an insert is `UNKNOWN_STATUS_OF_INSERT`,
   as in `ReplicatedMergeTree`; other operations raise a retryable exception that says so.

A committer never reports success before resolution says "applied". An insert is acknowledged only after the node has
also applied its own group (design §5.10).

### 3.7 Outcome resolution of the other writes

Writes that are not commits resolve an unknown outcome as follows; "read" always means after `sync`. A write named in
the "Guard" column applies at most once, and the re-issued identical write either succeeds or fails on that guard.
During resolution the "On failure" reactions of a write apply only once the resolution has ruled out that the lost
copy applied, and an issuer never gives up a write while a lost copy of it can still apply: it first makes that
copy impossible (by re-issuing the write, or by a change of the guarded node).

| Write | Guard, or why a repetition is harmless | Resolution |
|-------|-----------------------------------------|------------|
| `M-INTENT` | none | Do not retry with the same UUID: start the attempt again with a new blobset UUID. A lost intent that is applied later is an attempt the process does not track, and its self-cleanup abandons it (section 8.3). |
| `M-CLAIM` | the assignment's version | Read the assignment: our owner and blobset in it means applied (even if the re-issue failed: section 11.5's "skip it" applies only once this is ruled out); the version unchanged means not applied, re-issue; otherwise not applied, and it never will be. |
| `M-RELEASE`, `M-ABANDON-OWN` | the blobset's `v0` | Read the blobset: `abandoned` means applied (or GC abandoned it: done either way); `committed` means the commit applied (section 3.6). |
| `M-OP-PIN` | `create` of a new operation ID; the same-value `set` of `T_s/gc_horizon` | Read the record: it exists means applied. Otherwise re-issue the identical write until its outcome is known: it succeeds; or it fails on the `create` because the lost one applied; or it fails on a same-value `set` whose version moved, or on the check of `T_s/log`. In the last two cases the lost one cannot apply any more, but it may have applied before, and GC may have abandoned the operation and removed its records. So the issuer never uses the operation ID again: it starts with a new one, and an in-place backup, whose record is named after the `BACKUP` query, fails. An issuer that no longer wants the operation ends a record that exists with `M-OP-ABANDON-OWN`. |
| `M-OP-START` | none: GC can remove the record, and then the `create` succeeds again | Do not retry with the same operation ID: start again with a new one, as for `M-INTENT`. A lost record that is created later is an operation the process does not track, and its self-cleanup abandons it (section 8.3). |
| `M-OP-REF`, `M-OP-BACKUP-CONVERT` | the operation's version; creates and removes are repeated as `create-if-absent` and as removals of what still exists | Re-issue in that form. While the operation's version is unchanged, the batch of the backup tells whether `M-OP-BACKUP-CONVERT` applied: it exists means applied, even if a late `M-OP-REF` created the operation's batch again (section 9.7). |
| `M-BACKUP-ACTIVATE` | the operation's version | Read the operation's record: `committed` at `w + 1` means applied; unchanged means re-issue. Otherwise GC abandoned the operation, before the write or after it (section 9.6 also abandons a `committed` operation), and the operation's record cannot tell which: read `R/backups/<id>`. `active` means applied, and the `BACKUP` succeeds; anything else means not applied, and it never will be. |
| `M-OP-DONE`, `M-OP-ABANDON-OWN`, `M-BACKUP-DELETE` | the record's version | Read the record: the new state with the version we would have written means applied; a different state means someone else (GC) changed it. A `ZBADVERSION` on re-issue is resolved the same way, never by assuming that GC abandoned the operation. |
| `M-OP-RELEASE`, `M-OP-FINISH`, `M-BACKUP-RELEASE`, `M-BACKUP-FINISH`, `M-GC-OP-CLEANUP` | removals; the release record (section 8.7) is created only once | Read what still exists and re-issue for that. |
| `M-READER-REGISTER` | see section 10.3 | |
| `M-READER-UPDATE`, `M-READER-UNREGISTER` | values only grow; a removal | Re-issue. |
| `M-GC-PASS`, `M-HORIZON-ADVANCE`, `M-TRUNCATE` | the version of `T/readers` (`PASS-MOVE`) | Read it after `sync`: `x + 1` means applied, `x` means not applied. Any other value ends the round. |
| `M-SNAPSHOT-PUBLISH` | `snapshot`'s version | Read the pointer: our values mean applied; otherwise recompute. |
| GC transitions (`M-GC-ABANDON`, `M-GC-DELETE`, `M-GC-OP-ABANDON`) | the version of the blobset or record | Read the state: the target state means applied. |
| GC removals (`M-GC-COLLECT-PART`, `M-GC-REMOVE-BLOBSET`, `M-GC-RELEASED`, `M-LOG-DELETE`, `M-DEDUP-CLEANUP`, `M-DEDUP-CLEAR`, `M-GC-ORPHAN-RECHECK`) | removals and checks | Read what still exists and re-issue for that. |
| `M-GC-GENERATION` | `gc_generation`'s version | Read it: value `g + 1` means applied, and its version is `w_gen` (only the GC leader writes it). |
| `M-GC-LATCH`, `M-GC-CLOCK` | `create`; a `set` with any version | Read; re-issue. |
| `M-NODE-START`, `M-NODE-HEARTBEAT` | the node's version | Read the node: our process ID in it means applied (adopt its version); another process ID means another process took over (section 11.1). |
| `M-NODE-REMOVE` | removals | Read; re-issue. |
| `M-LEADER-CANDIDATE` | none | In the same session, list the candidates and find ours by node, incarnation, and process ID; remove extra ones. A candidate created by a lost session disappears with it (K11). |
| `M-ASSIGN` | none | List the queue. A duplicate assignment is harmless (at most one of the commits that consume the same sources succeeds), and the scheduler cancels it (`M-CANCEL`). |
| `M-REASSIGN`, `M-CANCEL` | the assignment's version | Read the assignment and decide again. |
| `M-BOOTSTRAP`, `M-TABLE-CREATE` | `create` of `R/cluster_id`, of `T`; attachment registration also has the versions of `T/attachments` and `T/dropped`, and the `create` of its owner | Read: the root exists means initialized (by us or by another node); after an attachment write, the owner and `T/dropped` decide the outcome as section 11.4 describes. |
| `M-TABLE-DROP`, `M-TABLE-UNDROP`, `M-TABLE-PURGE` step 1 | `T/dropped`'s version, and its `entry`; an attachment-removing drop also has `T/attachments`'s version | Read: the state and `entry` we would have written means applied; after an attachment write, read the remaining owners too and decide again. |
| `M-BUCKET-MAP` | the map node's version | `sync` and read: our `change_id` in the node means applied; anything else means not applied (fail; never re-issue the same `set`). |
| `M-BUCKET-MAP-SHARED-CREATE` | `create` | Issue it again: `ZNODEEXISTS` means done. |

### 3.8 Sizes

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
        released/
            <release_id>                   blobsets whose references an owner released, for GC to revisit
    leaders/
        gc/
            candidate-<seq>                ephemeral sequential: GC leader election
    nodes/
        <node_id>                          incarnation, process ID; heartbeat = mtime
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
    bucket_maps/
        <name>                             bucket map shared by tables (P4.3); data version = map version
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
            attachments/
                <owner>                    persistent: logical database that has this table attached
            ops/
                <op_id>                    multi-step operation; data version = operation version
                    batches/
                        <k>                blobsets referenced by the operation, per batch
            bucket_map                     the table's map (epoch, shards, bucket -> shard), or a reference to
                                           R/bucket_maps/<name> (P4.3)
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
| `R/gc/released/<release_id>` | persistent | `blobsets` | — | `M-OP-RELEASE`, `M-BACKUP-RELEASE`, `M-GC-OP-CLEANUP` | never | `M-GC-RELEASED` |
| `R/leaders/gc/candidate-<seq>` | ephemeral sequential | `node`, `incarnation`, `process` | — | `M-LEADER-CANDIDATE` | never | session end, resignation |
| `R/nodes/<n>` | persistent | `incarnation`, `process` (random UUID per process start), `host`, `role` | guard of the process that last wrote it | `M-NODE-START` | `M-NODE-START`, `M-NODE-HEARTBEAT` | `M-NODE-REMOVE` |
| `R/nodes/<n>/attempts/<b>` | persistent | `table` | — | `M-INTENT`, `M-CLAIM` | never | `COMMIT-BLOBSET` (in commits), `M-GC-REMOVE-BLOBSET` (abandoned) |
| `R/blobsets/<b>` | persistent | `state`, `owner` (`node`, `incarnation`, `process`, `attempt`), `table`, `kind`, `storage`, `namespace`, `reason` (of an abandonment) | 0 `writing`; 1 `committed` or `abandoned`; 2 `deleting` | `M-INTENT`, `M-CLAIM` | `COMMIT-BLOBSET`, `M-ABANDON-OWN`, `M-RELEASE`, `M-GC-ABANDON`, `M-GC-DELETE` | `M-GC-REMOVE-BLOBSET` |
| `R/blobsets/<b>/refs` | persistent | — | — | `M-INTENT`, `M-CLAIM` | never | `M-ABANDON-OWN`, `M-RELEASE`, `M-GC-ABANDON`, `M-GC-DELETE` |
| `R/blobsets/<b>/refs/<part_uuid>` | persistent | — | — | `ADD-PART` (in `M-INSERT`, `M-MERGE`, `M-PATCH`, `M-ATTACH-DETACHED`, `M-OP-COMMIT-*`, `M-ATTACH-COPY`, `M-RESTORE-ATTACH`) | never | `M-GC-COLLECT-PART` |
| `R/blobsets/<b>/refs/op-<o>` | persistent | — | — | `M-OP-REF` | never | `M-OP-RELEASE`, `M-OP-BACKUP-CONVERT`, `M-GC-OP-CLEANUP` |
| `R/blobsets/<b>/refs/backup-<id>` | persistent | — | — | `M-OP-BACKUP-CONVERT` | never | `M-BACKUP-RELEASE` |
| `R/backups/<id>` | persistent | `state` (`writing`, `active`, `deleting`), `owner`, `op`, `table`, the UUID and the ID of the `BACKUP` query, creation time (written by `M-OP-PIN`) | guard: every state change is a versioned `set` | `M-OP-PIN` (in-place backup) | `M-BACKUP-ACTIVATE`, `M-BACKUP-DELETE` | `M-BACKUP-FINISH` |
| `R/backups/<id>/batches/<k>` | persistent | `blobsets` | — | `M-OP-BACKUP-CONVERT` | never | `M-BACKUP-RELEASE` |
| `T` | persistent | `catalog_format` | — | `M-TABLE-CREATE` | never | `M-TABLE-PURGE` |
| `T/metadata` | persistent | full table metadata | metadata version | `M-TABLE-CREATE` | `M-ALTER` | `M-TABLE-PURGE` |
| `T/layout_version` | persistent | — | layout version | `M-TABLE-CREATE` | `M-ALTER` (layout-changing) | `M-TABLE-PURGE` |
| `T/mutation_fence` | persistent | — | mutation fence version | `M-TABLE-CREATE` | `M-MUTATION`, `M-ALTER` (layout-changing) | `M-TABLE-PURGE` |
| `T/table_fence` | persistent | — | table fence version | `M-TABLE-CREATE` | `M-DROP-RANGE` (table-wide) | `M-TABLE-PURGE` |
| `T/log` | persistent | — | — (its sequence counter numbers the log; `M-OP-PIN` checks that it exists) | `M-TABLE-CREATE` | — | `M-TABLE-PURGE` only |
| `T/log/entry-<seq>` | persistent sequential | header or part node (section 5) | — | `GROUP` (in every commit), `M-TABLE-CREATE` | never | `M-LOG-DELETE`, `M-TABLE-PURGE` |
| `T/snapshot` | persistent | `position`, `root`, `checksum`, `truncated_below` | serializes registration with publication and truncation | `M-TABLE-CREATE` | `M-SNAPSHOT-PUBLISH`, `M-TRUNCATE`, `M-READER-REGISTER` and `M-OP-PIN` (same value) | `M-TABLE-PURGE` |
| `T/gc_horizon` | persistent | `position` (`H`) | serializes registration with horizon advances | `M-TABLE-CREATE` | `M-HORIZON-ADVANCE`, `M-READER-REGISTER` and `M-OP-PIN` (same value) | `M-TABLE-PURGE` |
| `T/parts/<u>` | persistent | `state`, `blobsets` | 0 `active`, 1 `detached` | `ADD-PART` | `M-DETACH` | `M-MERGE`, `M-PART-DROP`, `M-OP-COMMIT-MOVE` (version 0); `M-DROP-DETACHED`, `M-ATTACH-DETACHED` (version 1); `M-GC-COLLECT-PART` (version 0 for parts covered by a range drop; version 0 or 1 in `M-TABLE-PURGE`) |
| `T/fences/<q>` | persistent | — | range fence version, ≥ 1 once it exists | `M-DROP-RANGE`, `M-OP-COMMIT-REPLACE`, `M-ATTACH-COPY` | the same | `M-TABLE-PURGE` only |
| `T/patch_fences/<q>` | persistent | — | patch fence version, ≥ 1 once it exists | `M-PATCH`, `M-DETACH`, `M-OP-COMMIT-MOVE` | the same | `M-TABLE-PURGE` only |
| `T/dedup/<q>` | persistent | — | — | `M-INSERT` (`create-if-absent`) | never | `M-DEDUP-CLEANUP` (when empty), `M-TABLE-PURGE` |
| `T/dedup/<q>/<hash>` | persistent | `blobset`, `part` | — | `M-INSERT` | never | `M-DEDUP-CLEANUP`, `M-DEDUP-CLEAR`, `M-TABLE-PURGE` |
| `T/readers` | persistent | — | marks the passes of GC over the table (section 8.5) | `M-TABLE-CREATE` | `M-GC-PASS`, `M-HORIZON-ADVANCE`, `M-TRUNCATE` | `M-TABLE-PURGE` |
| `T/readers/<r>` | ephemeral | `node`, `incarnation`, `pinned`, `applied`, `bucket_map_epoch` | — | `M-READER-REGISTER` | `M-READER-UPDATE` | session end, `M-READER-UNREGISTER`, `M-TABLE-PURGE` |
| `T/attachments` | persistent | — | serializes attachment registration and removal with the last-user drop | `M-TABLE-CREATE` | `M-TABLE-CREATE`, `M-TABLE-DROP` (same value) | `M-TABLE-PURGE` |
| `T/attachments/<owner>` | persistent | `catalog_format` | — | `M-TABLE-CREATE` (attach) | never | `M-TABLE-DROP`, `M-TABLE-PURGE` |
| `T/ops/<o>` | persistent | `kind`, `state`, `owner` (`node`, `incarnation`, `process`), `pinned`, `target`, `backup`, `batch` (restore progress) | operation version | `M-OP-PIN`, `M-OP-START` | `M-OP-COMMIT-*`, `M-OP-DONE`, `M-OP-ABANDON-OWN`, `M-BACKUP-ACTIVATE`, `M-RESTORE-ATTACH`, `M-ATTACH-COPY`, `M-GC-OP-ABANDON` | `M-OP-FINISH`, `M-GC-OP-CLEANUP` |
| `T/ops/<o>/batches/<k>` | persistent | `blobsets` | — | `M-OP-REF` | never | `M-OP-RELEASE`, `M-OP-BACKUP-CONVERT`, `M-GC-OP-CLEANUP` |
| `T/bucket_map` | persistent | own map: `epoch`, `change_id`, `shards` (name, replica node IDs), `assignment` (bucket → shard); or a reference: `shared` (name), `bucket_count` | own map: serializes map changes; a reference never changes | `M-TABLE-CREATE` | `M-BUCKET-MAP` (own map only) | `M-TABLE-PURGE` |
| `R/bucket_maps/<name>` | persistent | `epoch`, `change_id`, `shards`, `assignment` | serializes map changes of all tables that use it | `M-BUCKET-MAP-SHARED-CREATE` | `M-BUCKET-MAP` | never (a few hundred bytes; a later table may use the name again) |
| `T/merges/queue` | persistent | — | counts the `M-ASSIGN`s (`P2.8`) | `M-TABLE-CREATE` | `M-ASSIGN` | `M-TABLE-PURGE` |
| `T/merges/queue/assignment-<seq>` | persistent sequential | section 11.5 | lease version | `M-ASSIGN` | `M-CLAIM`, `M-RELEASE`, `M-REASSIGN` | `M-MERGE`, `M-PART-DROP` (commit), `M-CANCEL`, `M-TABLE-PURGE` |
| `T/leaders/scheduler/candidate-<seq>` | ephemeral sequential | `node`, `incarnation`, `process` | — | `M-LEADER-CANDIDATE` | never | session end, resignation |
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
   working with the table (fail closed). Byte encodings are defined by `P1.3` (appendix A).
5. Versions with a meaning (section 4.2) are Keeper data versions (`int32`, K5). The fastest-growing are
   `R/nodes/<n>` (one per heartbeat), `R/gc/clock` (one per `M-GC-CLOCK`), and `T/gc_horizon` and `T/snapshot` (one
   per registration, horizon advance, publication, truncation). At one write per second they last 68 years.
6. `R/bucket_maps/` (bucket maps shared by tables, design §7.3) is defined by `P4.3` (section 11.8, Appendix A). A rebalance has no
   nodes of its own: nothing is prepared before the map changes (design §7.5).
7. Partition IDs in paths are the IDs computed by `MergeTreePartition` for the user's partition key. A bucket is a range of
   the hash of the sharding key and not a part of the partition (design §7.1). The IDs consist of digits, letters, and `-`, so they are
   valid node names.

### 4.4 Changes from design §5.2 (revision 6)

New: `gc/clock`, `gc/latch`, `gc/released/<release_id>`; the candidate nodes of design §5.16 (named there, missing
from §5.2); `nodes/<n>/attempts/<b>`; `backups/<id>` with `batches/<k>`; `ops/<o>/batches/<k>`; `dropped`;
`attachments/<owner>`; `dedup/<q>` as a node of its own. Defined: the data of every node; that the versions of `metadata`,
`layout_version`, `mutation_fence`, `table_fence`, `fences/<q>`, and `patch_fences/<q>` are their Keeper data
versions; that a part record's version encodes active or detached; the initial state of every node (sections 11.3,
11.4). Reasons are in section 13.

## 5. Log entries

### 5.1 Header

Fields of every header: `type`; `part_count` (`k`); `commit_id` (random UUID, the same for every retry of one commit,
section 3.6); `issuer` (node ID and incarnation); `basis` (basis position); wall-clock time (informational only, never
used by the protocol). Type-specific fields:

| Type | Written by | Part nodes | Fields | Effect on the applied state |
|------|------------|------------|--------|-----------------------------|
| `CREATE_TABLE` | `M-TABLE-CREATE` | 0 | full metadata, `catalog_format` | metadata at version 0; layout version, mutation fence, table fence 0; no parts, no fences |
| `ADD_PARTS` | `M-INSERT` | `k ≥ 1` | committing blobset | parts added |
| `REPLACE_PARTS` | `M-MERGE`, `M-PART-DROP` | 1 or 0 | source part UUIDs, assignment, committing blobset, `kind` (`merge`, `mutate`, `ttl`, `drop_part`); for `mutate`, the counted affected rows (mutation version, number of the command, rows) | sources removed; result added; affected rows added to the pending mutations |
| `DROP_RANGE` | `M-DROP-RANGE`, `M-OP-COMMIT-REPLACE`, `M-ATTACH-COPY` | 0, or `k` new parts | partitions (or table-wide), new fence versions; for `REPLACE PARTITION`: source table and operation | covered parts removed; fences set; new parts added |
| `MUTATION` | `M-MUTATION` | 0 | commands, partition scope (section 5.3), metadata version checked, new mutation fence version | mutation pending at version `2 · s` |
| `KILL_MUTATION` | `M-KILL-MUTATION` | 0 | mutation version | the mutation is no longer pending |
| `ALTER_METADATA` | `M-ALTER` | 0 | full metadata, new metadata version, layout version, mutation fence version, optional conversion commands | metadata and versions replaced; with commands, a mutation pending at `2 · s`, and the last conversion layout set to the new layout version |
| `PATCH` | `M-PATCH` | `k ≥ 1` | `P`, new patch fence versions, committing blobset | patch parts added with version `2P + 1` |
| `DETACH` | `M-DETACH` | 0 | part UUIDs, new patch fence versions | parts move from active to detached; patch fences set |
| `DROP_DETACHED` | `M-DROP-DETACHED` | 0 | part UUIDs | detached parts removed |
| `MOVE` | `M-OP-COMMIT-MOVE`, in the source table | 0 | part UUIDs, new patch fence versions, target table and operation | parts removed; patch fences set |
| `ATTACH` | `M-ATTACH-DETACHED`, `M-OP-COMMIT-ATTACH`, `M-OP-COMMIT-MOVE` (in the target table), `M-ATTACH-COPY`, `M-RESTORE-ATTACH` | `k ≥ 1` | source: detached parts (old → new UUID), source table and operation, a copy, or a backup | parts added; detached sources removed |

`catalog_format` is fixed per table at creation; nodes that do not support it do not load the table.

A part added by an `ATTACH` group or as a new part of a `DROP_RANGE` group (attached from detached, from another
table, from a copy, or restored) gets the block range `[2 · seq(n), 2 · seq(n)]` of its part node, and has no mutation
version, so its data version is `2 · seq(n)`: mutations pending in the target table with a lower version do not apply
to it, as for an inserted part. Patch parts are never added this way (sections 7.4, 9.2).

The **level** of such a part is the level of its source part only if the target table merges parts with the same
semantics as the table that merged the source part; otherwise it is 0. `FINAL` treats a part with a non-zero level as
already collapsed, so a level from a merge with another sorting key or merging mode would give wrong results. The
committing node decides and writes the level to the part node (section 5.2); a node that applies the group takes it from
there. By source:

- **a backup** (sections 9.4, 9.7), as upstream `MergeTreeData::restorePartsFromBackup`: the level is kept if the target is
  an ordinary `SharedCatalogMergeTree`, which collapses nothing, or if `RESTORE` checked that its definition is the same
  as in the backup. It is 0 if that was not checked (for example with `allow_different_table_def`), and always 0 for
  `Graphite`, whose rollup rules come from the server config;
- **another table or a copy of it** (section 9.4): the rule of upstream `MergeTreeData::getLevelForAdoptedPart`, which
  compares the merging parameters of both tables (their sorting keys have to be equal);
- **detached parts** (section 7.6): the level is kept if the table is an ordinary `SharedCatalogMergeTree`, and is 0 for
  every other merging mode, because the part may have been merged under other semantics (upstream resets it always). The
  rule about the sorting key below does not replace the reset: the rollup rules of `Graphite` come from the server config
  and can change while a part is detached.

The level of an **active** part never changes, so no `ALTER` may make it wrong. An `ALTER ... MODIFY ORDER BY` that removes a
column from the sorting key would: rows that differ only in that column get equal keys, also inside a part that was
already merged. The node that plans the `ALTER` therefore refuses it before `M-ALTER`, on each basis it plans on, for every
merging mode except `Ordinary`, which collapses nothing. Adding columns is allowed: rows with equal new keys had equal old
keys.

### 5.2 Part node

The catalog record of a part (design §5.3), about 400–500 bytes: part UUID, partition ID, a reserved number (always 0; it was the bucket, before D3 decided
that a part has rows of every bucket; a node refuses another value), kind (regular or
patch), block range (for `REPLACE_PARTS` results and patch parts; for the others the range follows from the node's
sequence number), level (stored on every part node, including sequence-derived `ADD_PARTS` with `optimize_on_insert = 1`,
`ATTACH`, and `DROP_RANGE` new parts), data version (when the block range is explicit), metadata version, layout version
(the layout under which its data was written), rows, bytes, TTL bounds, optional `ttl.txt` infos, optional default codec, optional number of existing rows (without the rows that lightweight deletes removed; stored only when it is counted and differs from the rows), projection names, part storage type, creation
time, manifest key (`manifests/<b>/<u>`) and checksum, and `blobsets`, the same list as in `T/parts/<u>`. A part attached
from detached keeps its manifest under a new part UUID, so its record also has the UUID in the manifest key: the UUID the
part was written with, however often it was detached and attached.

### 5.3 Applying groups

A node applies whole groups, in log order, from the log entries alone. Before applying a group it verifies, as defense
in depth (design §5.5):

- `REPLACE_PARTS`, `DETACH`, `MOVE`: every source part is active;
- `DROP_DETACHED`, and `ATTACH` from detached: every source part is detached;
- `ADD_PARTS`, `ATTACH`, `PATCH`, new parts of `DROP_RANGE`: no part UUID is already known;
- every version a header records matches the applied state: an unchanged version equals the applied one, a bumped
  version is the applied one plus one (1 for a newly created fence); and `P < s` for `PATCH`.

A violation is a `LOGICAL_ERROR` exception; the group is skipped identically on all nodes and reported in
`system.scmt_catalog`. By the invariants of section 6 this does not happen.

`DROP_RANGE` removes every active part of its partitions (all partitions, for a table-wide drop), and of the patch
partitions of those partitions, whose block range lies below `2 · s` of its header; at that position that is all of
them (design §5.5, §9.3).

A mutation (a `MUTATION` group, or an `ALTER_METADATA` group with conversion commands) is pending from its group on,
until a `KILL_MUTATION` group names it, or until no active part of its partitions has a data version below its
version; both are decided from the applied state, so every node agrees.

The **partitions of a mutation** (`P5.7`) are fixed when its group is applied. The scope in the header is one of:

- *whole table*: a command has no partition and no predicate that can be compared with the partitions;
- *partitions*: the commands name them (`IN PARTITION`);
- *partitions at the basis*: the committer compared the predicates of the commands with the partitions of the basis, and lists those that
  can have matching rows. It decides by the value of the partition key, which is the same for every part of a partition, never by the
  bounds of a part. So a part that is added to a partition after the basis changes nothing for a partition that the committer saw.

The applying node takes, of the partitions that have an active part with a data version below the mutation version: all of them, those of
the list, or, for the third kind, those of the list **and every partition without a part from the basis or before it**
(`min_block ≤ 2 · basis`), which the committer may not have seen. The result depends on the applied state and the header only. Later parts
of any partition have a higher data version, so the list never grows. A mutation without a partition is finished at once.

A table-wide `DROP_RANGE` marks the finished mutations as hidden: `system.mutations` has no history from before a `TRUNCATE`, as in
`MergeTree`.

Loading the snapshot of position 0, which has
no snapshot object (`root: none`, section 10.1), means applying the entry at sequence number 0 to the empty state.

### 5.4 Applied state

The applied state at a position, a function of the log alone and therefore equal on all nodes (I-LOG): active and
detached parts with their records; for every partition the range fence state and the patch fence state; the versions of
`table_fence`, `layout_version`, `mutation_fence`, and `metadata`, and the full metadata; the **last conversion
layout**, the layout version set by the latest `ALTER_METADATA` group with conversion commands (0 if none); pending
mutations (version, commands, partitions, affected rows so far); the position itself. The state checksum of a snapshot (design §5.8)
covers this shared state.

A snapshot also carries the **pending-removal list**: parts removed from the catalog and not yet collected, with their
removal positions and blobsets. It is GC's bookkeeping: it depends on how far GC has collected, not only on the log, so
it is not part of the shared state or of its checksum, and only GC reads it. A new GC leader starts from the latest
snapshot's list plus the removals of the log after it; collecting a part twice is harmless (section 8.6).

It also carries the last finished and killed mutations, for `system.mutations` only. They are no part of the shared state
or of its checksum, and no commit reads them.

## 6. Invariants

The model (`P0.2`–`P0.4`) checks these, together with the invariants of design §10. Section 9.8 lists what the model of
the restore commit and of in-place backups checks.

- **I-LOG.** Every group is created by one `multi`, which creates at most one group per table, and occupies consecutive sequence numbers; nothing else is created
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
  written (for attached parts: the target's layout version at the basis, after validation). No part is added whose
  layout predates a conversion it would then miss: parts are written and committed under one layout, and the layout of
  a part attached from detached is not below the last conversion layout (section 7.6).
- **I-MUT.** Every `MUTATION` group and every layout-changing `ALTER_METADATA` group bumps `mutation_fence`; every
  `PATCH` commit checks it.
- **I-PATCH.** A part is detached, or taken by `ATTACH` / `REPLACE PARTITION FROM`, `MOVE PARTITION TO TABLE` or a backup, only if no patch part
  of its partition has a version above the part's data version (the rule of upstream
  `MergeTreeData::assertNoPatchesForParts`). `M-DETACH` and `M-OP-COMMIT-MOVE` bump the patch fences of their source
  partitions, so a lightweight update computed before the detach or the move cannot commit after it. Patch parts are never attached as new parts.
- **I-MOVE.** The `multi` that adds the moved parts to the target table removes the records of all their source parts at version 0, and no
  other `multi` of the operation does either. So at every position in the order of Keeper the moved rows are in exactly one of the two tables.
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
  (`M-ABANDON-OWN`, `M-RELEASE`), or GC's (`M-GC-ABANDON`); all expect version 0. Every attempt leaves `writing`
  eventually: the owner commits or abandons it (section 3.5), an untracked one is abandoned by the owner's self-cleanup
  (section 8.3), and GC abandons the attempts of dead owners.
- **I-BS2.** An object of a blobset is deleted only after the blobset reached `deleting` or `abandoned`, or by the
  orphan scan after `check-absent` of its blobset.
- **I-H1.** After `M-HORIZON-ADVANCE` sets `H`, every registered reader and every pinning operation (section 9.1) of
  the table has a pin of at least `H`, and every later registration pins at least `H`.
- **I-H2.** GC removes the references of a part only if its removal position `r` is at or before `H` (`r ≤ H`; it is
  also at most GC's applied position). Every reader and pinning operation is pinned at or above `H` (I-H1) and reads
  only states at positions `≥ H ≥ r`, in which the part is already removed (section 3.1). The one exception is the
  purge of a dropped table (section 11.4), which ignores the readers of nodes that have not executed the `DROP TABLE`
  entry yet; such a node stops serving the table when it sees the purge.
- **I-T1.** `truncated_below` is at most `applied + 1` for every registered reader, at most `pinned + 1` for every
  pinning operation, and at most the position of the latest validated snapshot.
- **I-OP.** Every `multi` of a multi-step operation, including the final commit and the commits of a restore or a copy
  on another Keeper cluster, checks or sets its record at the version its owner last wrote; GC changes that version
  before it touches the operation's references. So no commit of an operation applies after its abandonment.
- **I-TS.** If the node of a blobset that existed is gone, the meta store has a tombstone of the blobset (section 8.7),
  unless Keeper was restored to an older state or replaced, or the tombstone expired (section 8.9).
- **I-CR.** After a restore of Keeper, GC deletes no object that acknowledged data needs. Without a restore, no `abandoned` blobset has a commit
  record (section 8.11).
- **I-GC.** Every `multi` of the GC leader, except `M-GC-LATCH` and `M-GC-GENERATION` (which check what they can),
  includes `GC-FENCE`.
- **I-PASS.** Every `multi` that GC sends because of something it read of a live table before (the horizon, the readers and operations,
  `truncated_below`, the log it applied) includes `PASS-CHECK` or `PASS-MOVE`. So Keeper applies it only in the history in which GC
  read it, also after a restore of Keeper that `GC-FENCE` does not notice.
- **I-PURGE.** Every `multi` after step 1 of `M-TABLE-PURGE` includes `PURGE-CHECK`. A purge that continues after Keeper was restored
  to before step 1 cannot remove anything of a table that `UNDROP` made live again, even if `UNDROP` reproduced the data version.
- **I-LIVE.** A reader starts no `SELECT`, and an operation owner selects no sources and sends no write that uses them,
  from an applied state whose last log entry is absent or has another `czxid` or `ctime` in Keeper. The reader reloads
  the published snapshot and registers again; the operation stops and can be retried (`InvNoLostState` in the model).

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
insert's position, returned to the client (`scmt_min_catalog_version`, design §5.10). Before that, the writer records the commit (section 8.11).

On failure:

- 1, `ZBADVERSION`: a retry after an unknown outcome whose first attempt committed, or GC abandoned the attempt; section
  3.6, step 3. If abandoned: retryable exception to the client.
- 2, `ZNODEEXISTS`: a duplicate. Call `sync`, read which of the commit's hashes exist, and drop from the commit every
  part whose hashes all exist; for an asynchronous insert, filter out the duplicated sub-inserts and rewrite the part
  into `b`, which is still `writing`, with a new part UUID. Its previous objects stay in `b`: if the outcome of an earlier copy of the
  `multi` was unknown and the hash is removed meanwhile (section 11.6), that copy can still apply, and then the previous version of
  the part is the committed one (section 3.6, step 4 finds it by `commit_id`). Retry with the rest, with the same blobset `b`. If nothing remains,
  `M-ABANDON-OWN(b)` and report the block as deduplicated, as today, after the commit records of the duplicates (section 8.11). Never move the rest to a new blobset while `b`
  is `writing` (section 3.5): the deduplication node is the one check that does not only grow, and a lost copy of the
  first `multi` could apply later and bring the dropped rows back.
- 3, `ZBADVERSION`: a layout-changing `ALTER` committed after the basis. Definitive; retryable exception to the
  client. A flush of asynchronous inserts is repeated by the server, which still has the rows (design §5.11). The repetition is a new
  insert, not a retry of this commit: `M-ABANDON-OWN(b)` comes first and must succeed, so no copy of the first `multi` can apply any
  more; then the log is applied to its tip, and the rows are written with the new structure into a new blobset `b'`, with a new basis,
  a new `commit_id`, and the same deduplication hashes. If `M-ABANDON-OWN(b)` finds `b` `committed`, the insert succeeded, and nothing is repeated; if
  its own outcome stays unknown, the flush fails with `UNKNOWN_STATUS_OF_INSERT`. The server makes at most 5 attempts, and none if
  another commit of the same flush succeeded.
- 4: `ZNODEEXISTS` on `T/parts/<u_i>` (UUID collision) or `ZNONODE` on a reference (`b` is committed by operation 1
  of the same `multi`, so `refs` exists): violation.
- 5, `ZNONODE`: `T/log` is gone, the table was purged. Definitive.
- Unknown outcome: section 3.6; the guard is operation 1.

Size limits. Before the first `multi` the node checks `max_table_size_*` (design §5.5). If there is no room for all parts, it reads the
hashes and drops the duplicates as for operation 2, and then checks the rest. A refusal, or nothing left, ends in `M-ABANDON-OWN(b)`; no
`multi` was sent, so there is no unknown outcome. The check is not a part of the `multi` and guards no invariant.

Splitting. Each commit uses its own blobset, so a blobset is committed at most once (I-BS1). An insert block with more
than `max_parts_per_commit` parts, one per user partition, is committed in several `M-INSERT`s, each with its own blobset. A block is
therefore atomic up to `max_parts_per_commit` parts; `ReplicatedMergeTree` commits one part at a time today.

### 7.2 `M-MERGE`: merge, mutation, or TTL-merge result (`REPLACE_PARTS`)

Issuer: the worker that claimed assignment `<a>` (`M-CLAIM`), or, in P1, the scheduler leader executing the interim
merge path (design §8.1), which has no assignment. Basis: the scheduler's applied state at the assignment's basis
position: the fence states, the `table_fence` version, and the layout version recorded in the assignment (design
§8.2).

Inputs: sources `s_1 .. s_k`, active at the basis, all in partition `q` (or all in patch partitions of base partition
`q`); result `r`, written into blobset `b`; for a mutation, the set `R` of source blobsets whose files `r` reuses
(each listed in the record of some source); for a merge of regular parts, the patch parts `x_1 .. x_m` that it applies
(`P2.8`), recorded in the assignment.

Operations:

0. In the P1 interim path, and for the local executor of `merges_executor = 'local'` (`P2.2`): `SCHED-FENCE` (the
   commit is issued in the scheduler's leader role, design §5.16).
1. `COMMIT-BLOBSET(b)`.
2. `FENCE-CHECK({q})`.
3. `LAYOUT-CHECK`.
4. For each source: `remove T/parts/<s_i> v0`. For each applied patch part: `check T/parts/<x_j> v0`.
5. With an assignment: `remove T/merges/queue/<a>`.
6. `ADD-PART(r, {b} ∪ R)`.
7. `GROUP(REPLACE_PARTS {sources, assignment, blobset: b, kind}; r)`.

On failure:

- 0: the executor lost the scheduler leadership. Definitive (`M-ABANDON-OWN(b)`, or `M-RELEASE` with an assignment);
  the new leader selects again.
- 1, `ZBADVERSION`: section 3.6, or GC abandoned the attempt (its owner was declared dead). Definitive.
- 2: a range drop or `TRUNCATE` after the basis. Definitive; the scheduler cancels the assignment.
- 3: a layout-changing `ALTER` after the basis. Definitive.
- 4, `ZNONODE`: a source was consumed by another commit, or collected after a range drop; `ZBADVERSION`: a source was
  detached. The same for an applied patch part: it was merged or dropped. Definitive.
- 5, `ZNONODE`: the assignment was cancelled. Definitive.
- 6: violation (R3 holds through operations 1 and 4).
- Unknown outcome: section 3.6; the guard is operation 1.

Notes. R3 for the references in `R`: operation 4 removes, at version 0, the record of a source that lists the
blobset; by R2 that source's reference exists, so `refs` exists (R1). Operation 5 accepts any version, so the old owner
of a reassigned assignment can still commit, after which the new owner fails at operation 4 (design §8.3). Inserts
change nothing that is checked here, so they never abort merges. Merges do not check `mutation_fence`: a merge planned
before a mutation committed keeps a lower data version and is mutated afterwards.

A merge of patch parts must not produce a patch whose range of data versions spans the data version of a regular part
of the base partition (upstream `findDataVersionInRange`, `MergeTreeMergePredicate`): such a patch could be neither
applied to that part nor skipped. The scheduler's predicate checks the data versions of the active parts at the basis
**and the versions of the mutations pending at the basis**, because a `MUTATE` result committed after the basis gets
such a version as its data version. Versions committed after the basis are above every patch version visible at it.

One more kind of version can fall inside the range (`P2.8`): that of a merge which applies patch parts. Its result gets the
highest version it applied as its data version. If such a merge applied `x_1` alone and commits after the basis of a merge of
`x_1` and `x_2`, its result has `x_1` and not `x_2`, and the merged patch spans its version. A `MUTATE` result never does,
because the versions of the pending mutations are counted above. The commits protect from it as follows:

- the check of the applied patch parts in operation 4 refuses the merge of regular parts if the merge of patch parts
  committed first;
- in the other order no operation of either commit fails, so the scheduler must not assign both. An assignment records the
  patch parts it applies and the data version of its result. The scheduler does not merge a patch part that a queued
  assignment applies, does not merge patch parts across the data version a queued assignment is going to create, and does not
  apply a patch part that a queued assignment merges;
- two planners (a round and an `OPTIMIZE`) that list the queue at the same time would not see each other's assignment, so
  `M-ASSIGN` requires the version of the queue as of the listing (section 11.5);
- an assignment that is not in the listed queue may have committed after the state the planner holds. With patch parts in
  the table, a planner applies the log to its tip **after** it listed the queue, and plans on that state.

A worker verifies the planned data version when it claims the assignment.

The model of `P2.9` checks these rules (`patch_merge`, `patch_mutate`, `patch_sides`; invariant `InvPatchSpan`). Each rule of
the scheduler is needed. With all of them, nothing removes a patch part that a queued assignment applies, so the check of the
applied patch parts in operation 4 cannot fail (`patch_no_applied_check`). It stays: it holds also if a planner has a bug.

### 7.3 `M-PART-DROP`: part-level drop (`REPLACE_PARTS` without a result)

Issuer: `ALTER TABLE ... DROP PART` on any node; a worker executing a `TTL` assignment that drops whole parts; the
scheduler's removal of obsolete patch parts through an assignment; in P1, the scheduler leader itself for TTL drops and
obsolete patch parts. Basis: the issuer's applied state, or the assignment's.

Inputs: parts `s_1 .. s_k` active at the basis, in partitions `Q`. A patch part may be dropped (an explicit
`DROP PART`, or an obsolete patch); it is never detached (section 7.4).

Operations:

0. In the P1 interim path, and for the local executor of `merges_executor = 'local'` executing a `TTL` assignment
   (`P5.2`, as for `M-MERGE` in section 7.2) or a `DROP_EXPIRED_PARTS`, `DROP_PATCHES` (`P2.8`) or `DROP_EMPTY_PARTS` (`P5.7`)
   assignment: `SCHED-FENCE`.
1. For each part: `remove T/parts/<s_i> v0`.
2. `FENCE-CHECK(Q)`.
3. With an assignment: `remove T/merges/queue/<a>`.
4. `GROUP(REPLACE_PARTS {sources, assignment, kind: drop_part or ttl};)`.

On failure:

- 1, `ZNONODE` or `ZBADVERSION`: the part was merged, collected after a range drop, or detached meanwhile. `DROP PART`
  raises an exception; it never drops the merged part instead, which would drop rows that were not asked for (section
  13). TTL drops are recomputed by the scheduler.
- 2: a range drop after the basis. `DROP PART`: retry on a new basis; if the part is no longer active, it raises the "no
  such part" exception. With an assignment: definitive, the basis is the assignment's; the scheduler cancels it.
- 3, `ZNONODE`: the assignment was cancelled. Definitive.
- 0: the scheduler leadership was lost. Definitive; the new leader decides again.
- Unknown outcome: the guard is operation 1.

Notes. Fences are checked, not bumped, so merges of other parts of the partition are not aborted (design §5.5). The
references of the dropped parts are removed by `M-GC-COLLECT-PART`.

Whole-part TTL drops (`P5.2`). The scheduler writes a `DROP_EXPIRED_PARTS` assignment (a `TTL` one of merge type `TTLDrop` before `P5.7`)
when every source's rows TTL has expired and the table has only an unconditional rows TTL (`MergeTask` would drop every row without reading
it); its claim has no blobset (`M-CLAIM` without `M-INTENT`, section 11.5), and the worker commits this operation with
the assignment's basis and kind `ttl`. A TTL merge whose result has no rows commits this operation too instead of
`M-MERGE`, then issues `M-ABANDON-OWN(b)` for its blobset, which no part references. Implemented by `DropCommit`
(`DropCommitRequest::assignment_name`) and `MergeSharedCatalogTask::commitPartsDrop`.

Obsolete patch parts (`P2.8`). A patch part is obsolete when the data version of every active part of its base partition is
at least its own: each of them has the update. This does not change later: new parts get a version above every committed
patch, and a result has at least the lowest data version of its sources. The scheduler writes a `DROP_PATCHES` assignment for the
obsolete patch parts of one patch partition that no queued assignment applies or merges. Its claim has no blobset, and the
commit is this operation with kind `drop_part`.

Empty parts (`P5.7`). A mutation or a merge with `CLEANUP` may leave a part without rows. The scheduler writes a `DROP_EMPTY_PARTS`
assignment for the active regular parts of one partition that have no rows in their catalog record, are older than `empty_parts_lifetime`,
and are in no queued assignment, unless `remove_empty_parts` is off. Its claim has no blobset, and the commit is this operation with kind
`drop_part`. Removing such a part loses nothing: no row, and no block number that a later part could get again, because block numbers come
from the log.

### 7.4 `M-DETACH`: `DETACH PART`, `DETACH PARTITION` (`DETACH`)

Inputs: parts `s_1 .. s_k` active at the basis, in partitions `Q`. Validation on the basis: no patch part of a
partition of `Q` has a version above the lowest data version of the parts of that partition being detached; otherwise
the command raises the exception of upstream `MergeTreeData::assertNoPatchesForParts` (apply the patches first). A
re-attached part gets a block number above every patch version, so a patch that was not yet applied to it would no
longer apply (I-PATCH). A patch part itself is never detached (the command raises an exception): it could never be
attached again, so its update would be lost; it can be dropped (section 7.3).

Operations:

1. For each part: `set T/parts/<s_i> v0 {state: detached}` (new version 1).
2. `FENCE-CHECK(Q)`.
3. `PATCH-FENCE-BUMP(Q)`.
4. `GROUP(DETACH {parts, new patch fence versions};)`.

On failure: 1, 2: a merge, a mutation, a range drop, or another detach after the basis; choose the parts again on a new
basis. `DETACH PART` raises the "no such part" exception if its part is gone, `DETACH PARTITION` takes the results of the
merges instead (see the notes). 3: a lightweight update of the partition committed after the
basis; retry on a new basis, where the validation sees its patch part. Unknown outcome: the guard is operation 1.

Notes. Operation 3 orders the detach with lightweight updates: an update computed before the detach fails its patch
fence check and is recomputed on a state in which the part is detached. `DETACH PARTITION` with more than
`max_parts_per_commit` parts commits in several `multi`s, each atomic; the issuer then clears the deduplication hashes
of the partition (`M-DEDUP-CLEAR`). A detached part keeps its record and references (R2), and GC never collects it.

`DETACH PARTITION` detaches the rows that were in the partition at its first basis `P0`. On every basis it chooses the
active regular parts of the partition with a lowest block number of at most `2 · P0`: the parts of `P0`, and what they
were merged or mutated into. An insert after `P0` stays active, and does not make the command retry forever; the result of a
merge of old parts with a newer one is detached whole. The validation of patch parts covers all chosen parts before the
first `multi`, so a refused command detaches nothing.

### 7.5 `M-DROP-DETACHED`: `DROP DETACHED PART`, `DROP DETACHED PARTITION` (`DROP_DETACHED`)

Operations:

1. For each part: `remove T/parts/<d_i> v1`.
2. `GROUP(DROP_DETACHED {parts};)`.

On failure: 1, `ZNONODE` or `ZBADVERSION`: already dropped or attached; recompute, or raise the "no such part"
exception. Unknown outcome: the guard is operation 1.

Notes. No fence check: range drops do not cover detached parts. References are removed by `M-GC-COLLECT-PART`
(the removal position is this group's end). `DROP DETACHED PARTITION` and `ATTACH PARTITION` (section 7.6) act on the parts
that were detached at their first basis, in several `multi`s above `max_parts_per_commit`; a part that another command
took meanwhile is skipped.

### 7.6 `M-ATTACH-DETACHED`: `ATTACH PART`, `ATTACH PARTITION` from detached (`ATTACH`)

Inputs: detached parts `d_i` (records at version 1, blobsets `B_i`), validated against the metadata of the basis; new
part UUIDs `u_i`. A detached part whose layout version (in its catalog record) is below the last conversion layout
of the basis (section 5.4) is refused with an exception: it would get a block number above that conversion mutation
and would never be converted (I-LAYOUT); the user re-inserts its data instead. A part written before layout changes
that carry no conversion (for example `ADD COLUMN`) is attached and read as today, with missing columns filled with
defaults. Patch parts are not attached (I-PATCH).

Operations:

1. For each part: `remove T/parts/<d_i> v1`.
2. `LAYOUT-CHECK`.
3. For each part: `ADD-PART(u_i, B_i)`.
4. `GROUP(ATTACH {source: detached, parts: d_i → u_i}; u_1, ..., u_k)`.

On failure: 1: already attached or dropped; recompute. 2: a layout-changing `ALTER` after the basis; re-validate on
a new basis. 3: violation (R3 holds through operation 1, which removes a record that lists `B_i`). Unknown outcome:
the guard is operation 1.

Notes. An attached part gets a new UUID and a new block number; a detached record never returns to version 0
(I-PART). The references `refs/<d_i>` are removed by `M-GC-COLLECT-PART`. The manifest is not rewritten: the new record names
the key of the old one (section 5.2), whose blobset is in `B_i`. The issuer loads the parts from their manifests before the
commit, so a part that cannot be read stays detached.

### 7.7 `M-DROP-RANGE`: `DROP PARTITION`, `TRUNCATE`, `DROP PARTITION ALL` (`DROP_RANGE`)

Inputs: target partitions `Q` (user partitions: buckets are not partitions, design §7.1), or the whole table.

Operations:

1. `FENCE-BUMP(Q)`, or the table-wide `set T/table_fence v<t> {}`.
2. `GROUP(DROP_RANGE {partitions, new fence versions};)`.

On failure: 1, `ZNODEEXISTS` on a fence `create` or `ZBADVERSION` on a `set`: a concurrent range drop of the same
partitions. Retry. Nothing else can fail: a range drop checks nothing that inserts or merges change, so it is never
starved by them. Unknown outcome: the guard is operation 1.

Notes. The records and references of the covered parts are removed by `M-GC-COLLECT-PART`, not here: a table-wide drop
would otherwise be a huge request (design §5.5). After the commit, the issuer removes the deduplication nodes of the
dropped partitions (`M-DEDUP-CLEAR`), so that the same data can be inserted again, as with `ReplicatedMergeTree`.
`REPLACE PARTITION ... FROM` is `M-OP-COMMIT-REPLACE`, and `MOVE PARTITION ... TO TABLE` is `M-OP-COMMIT-MOVE` (section 9.9).

### 7.8 `M-MUTATION`: `ALTER ... UPDATE`, `ALTER ... DELETE`, `MATERIALIZE ...`, lightweight `DELETE` (`MUTATION`)

Basis: the applied state against which the commands were validated: metadata version `m`, mutation fence version `f`.

Operations:

1. `set T/mutation_fence v<f> {}` (new version `f + 1`).
2. `check T/metadata v<m>`.
3. `GROUP(MUTATION {commands, partition scope, metadata version: m, mutation fence: f + 1};)`.

The mutation version is `2 · s`. It applies to the parts of the partitions in its scope (section 5.3) whose data version is lower. The
scope is computed again for every basis, together with the validation of the commands.

On failure: 1: a concurrent mutation or layout-changing `ALTER`; retry. 2: an `ALTER` after the basis; re-validate and
retry. Unknown outcome: the guard is operation 1.

Notes. Operation 2 is new in this specification (section 13): the commands are valid for exactly the metadata in
effect at their position.

### 7.9 `M-KILL-MUTATION`: `KILL MUTATION` (`KILL_MUTATION`)

Operations:

1. `GROUP(KILL_MUTATION {mutation version};)`.

No check. Applying it removes the mutation from the pending ones if it is pending and does nothing otherwise, so a
repeated group is harmless and an unknown outcome is resolved by issuing it again, with a new commit ID (I-LOG: no
commit ID is in the log twice). The scheduler cancels the
mutation's assignments (`M-CANCEL`); a `MUTATE` result committed concurrently stays, as in `MergeTree`. The conversion
mutation of a layout-changing `ALTER` cannot be killed (the command raises an exception): the new layout is already in
effect, and parts left unconverted could not be read with it. A kill does not bump `mutation_fence`: a lightweight
update computed while the mutation was pending read data with the mutation applied (section 7.11), so the values it wrote
stay as if the mutation had been executed for these rows before the kill, as a part that was mutated before the kill does.

### 7.10 `M-ALTER`: `ALTER` of table metadata (`ALTER_METADATA`)

Basis: metadata version `m`, layout version `l`, mutation fence version `f`. The `ALTER` is validated against the
metadata of the basis and classified by the fail-closed allow-list (design §9.2).

Operations, metadata-only `ALTER`:

1. `set T/metadata v<m> {full new metadata}`.
2. `check T/mutation_fence v<f>`.
3. `GROUP(ALTER_METADATA {metadata, metadata version: m + 1, layout version: l, mutation fence: f};)`.

The header records `f`, and the applier skips a metadata-only group whose fence version is not that of its state, so the
`check` is needed: without it, a mutation committed after the basis leaves an `ALTER` that is in `T/metadata` and never
applied (`P2.7`).

Operations, layout-changing `ALTER`:

1. `set T/metadata v<m> {full new metadata}`.
2. `set T/layout_version v<l> {}`.
3. `set T/mutation_fence v<f> {}`.
4. `GROUP(ALTER_METADATA {metadata, metadata version: m + 1, layout version: l + 1, mutation fence: f + 1,
   conversion commands};)`.

If the `ALTER` needs data conversion, the conversion commands are part of the same header, and the group is also a
mutation with version `2 · s`. It is one group, not an `ALTER_METADATA` group followed by a `MUTATION` group: a node
must never apply the new layout without its conversion (section 13).

On failure: `ZBADVERSION` on any operation: a concurrent `ALTER` or mutation (also for a metadata-only `ALTER`). Re-apply, re-validate (the `ALTER` may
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

The update is computed from values that have every change visible at `P`: the patch parts and the pending mutations are
applied by its `SELECT`, whatever the settings of the query say. The patch hides all of them on the rows it updates, because
its version is above theirs. It is refused while a pending mutation clears `_block_number` or `_block_offset`, by which a
patch finds its rows.

Implemented by `PatchCommit` (`src/Storages/MergeTree/SharedCatalog/PatchCommit.cpp`, `P2.8`) and
`StorageSharedCatalogMergeTree::updateLightweight`, which computes the update again after a conflict.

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

1. `create R/blobsets/<b> {state: writing, owner: (n, incarnation, process, attempt), table, kind, storage,
   namespace}`.
2. `create R/blobsets/<b>/refs {}`.
3. `create R/nodes/<n>/attempts/<b> {table}`.

On failure: 1, `ZNODEEXISTS`: a UUID collision: violation. 3, `ZNONODE`: the node record was removed
(`M-NODE-REMOVE`), so this process is a zombie: it stops all catalog work (section 11.1). Unknown outcome: never retry
with the same UUID; start the attempt again with a new one (section 3.7). Each blobset UUID is therefore created at
most once, and a lost intent that applies later is removed by the self-cleanup of section 8.3.

Then every object of the attempt (blobs `<b>/<random>`, manifests `manifests/<b>/<u>`) is recorded in the journal
`journals/<b>` of the meta store before it is written (design §5.6). `storage` and `namespace` tell GC where the
journal and the objects are. Keys are recorded in blocks, before it is known how many the attempt needs, so the journal may also list
objects that are never written.

### 8.3 `M-ABANDON-OWN`: abandonment by the owner

Issuer: the owner of `b`, when its commit failed definitively (section 3.5) or to make an unknown outcome definitive
(section 3.6). `M-RELEASE` contains the same operations.

Operations:

1. `set R/blobsets/<b> v0 {state: abandoned, reason}`.
2. `remove R/blobsets/<b>/refs`.

On failure: 1, `ZBADVERSION`: the commit applied (section 3.6, step 3), or GC abandoned `b` already. 2, `ZNOTEMPTY`:
violation (nothing references a `writing` blobset).

The attempt entry stays; GC deletes the objects and then the node (section 8.8).

**Self-cleanup.** Periodically, and after every unknown outcome of `M-INTENT`, a process lists
`R/nodes/<n>/attempts/` and issues `M-ABANDON-OWN` for every `writing` blobset whose owner is this process (same
incarnation and process ID) and that it does not track as a running attempt. It does the same for the operation
records (`T/ops/*`, `M-OP-ABANDON-OWN`) and the claimed assignments (`T/merges/queue/*`, `M-RELEASE`, which also
abandons the claim's blobset) of every table in which the process created such records, whose owner is this process
and that it does not track. This ends lost writes that were applied after the
process gave up on them; nothing else would, because their owner is alive. A process counts an attempt, operation, or
claim as tracked from before it sends the write that creates it, so the self-cleanup never abandons one that is being
created.

### 8.4 Owner liveness

The owner `(n, i, p)` of a blobset, an operation, or an assignment is **dead** if `R/nodes/<n>` does not exist, its
incarnation is not `i` or its process ID is not `p`, or its `mtime` is older than `blobset_owner_timeout` relative to
the Keeper time of the current GC round (`M-GC-CLOCK`). The process ID makes an owner of an earlier process dead even
if a node record was removed and created again with the same incarnation (section 11.1). A wrong verdict only costs
work: the owner's commit and its operation's `multi`s fail on their versions (I-BS1, I-OP). Keeper time comes from the
clock of the receiving Keeper server (K10), so `blobset_owner_timeout` must exceed the clock offset between Keeper
servers by a wide margin. It is hygiene, not safety (design §5.6).

### 8.5 GC rounds

A GC round runs on the GC leader (`M-LEADER-CANDIDATE`, design §5.16). Before any write that can lead to a deletion:

1. Regression checks, after `sync` (design §5.6, step 4), for every meta store that the round uses: the value of
   `R/cluster_id` equals `cluster_id` of `gc_state` in the meta store; the value of `R/gc_generation` is not below the
   meta store's; for every table, neither the position of the latest snapshot in the meta store nor the position that GC
   itself applied is above the end of the log (the last entry of `T/log`, or `position` of `T/snapshot` if the entries were deleted); tables whose `T/dropped` is `purging` are
   skipped, because the purge removes their log before their snapshots (section 11.4). On the first round of a
   deployment, `gc_state` does not exist yet and GC creates it from Keeper's values. `gc_state` is one object per catalog
   root, named by configuration, not by `cluster_id`: a replaced Keeper with a new `cluster_id` must find the old state
   and fail the check. The round does nothing with the tables and the blobsets of a meta store that it could not check. The
   round then raises `R/gc_generation` all the same, so a later round of this leader compares such a meta store with the
   generation before the first of these rounds. The checks of a table that GC has applied before start with one multi-read for
   many tables: if `T/dropped` does not exist and `T/log` has the last entry that GC applied, the table passes.
2. If a check fails: `M-GC-LATCH` with the reason; no deletion until an operator decides. The round also ends if `M-GC-LATCH`
   itself fails: a round that went on would raise `R/gc_generation` and hide the finding from the next one.
3. `M-GC-GENERATION`, then `raiseMonotonic(gc_state, g + 1)` in the meta store. If the meta store already holds a
   higher value: `M-GC-LATCH`. A meta store that cannot be written is treated as one that could not be checked in step 1: the
   round does nothing with its tables and blobsets, and goes on with the others.
4. `M-GC-CLOCK`, and again whenever a fresher Keeper time is needed.
5. The writes of sections 8.6–8.9, 9.6, 9.7 (for abandoned backups), 10.1, 10.2, 10.5, 11.4, 11.6 (including
   `M-DEDUP-CLEAR` when GC issues it), and `M-NODE-REMOVE`. Every one of them includes `GC-FENCE`, those of the pass over a
   live table also `PASS-CHECK` or `PASS-MOVE` (below), and those of `M-TABLE-PURGE` after its step 1 also `PURGE-CHECK`.

A background round leaves out step 5 for a table without changes: the last pass of the same leader left `gc_horizon` at the
position it applied, no removed part, and the log truncated up to the latest snapshot; and the multi-read of step 1 found no further
log entry, no child of `T/ops` and no `T/dropped`. Then the pass would write nothing. Leaving a table out deletes nothing and
moves neither `gc_horizon` nor `truncated_below`, so it can only delay a collection. A round still checks every table in step 1. After
20 to 60 such rounds, after a change of the leader, and in every round of `SYSTEM SCMT GC` the table gets the complete pass.

**The pass over a table.** `GC-FENCE` does not notice a restore of Keeper to a point inside the round, after its `M-GC-GENERATION`. What the
round read of a table before the restore may then be wrong: `T/gc_horizon` can be lower again, a reader can register below the
horizon that the round remembers, and the log can lack entries that GC applied. So the round marks its pass over every table, with
the version `x` of `T/readers`:

1. GC reads `T/readers` before anything else of the table. Then it reads `T/dropped`, and applies the log.
2. `M-GC-PASS` before GC lists the readers and the operations (sections 10.2 and 10.5).
3. With the readers, GC reads the last log entry that it applied. Its `czxid` and `ctime` must be those of the entry that it applied: then the whole log up
   to it is the same. If not, or if the entry does not exist, the log was replaced: `M-GC-LATCH` with the reason `log_entry`, and GC forgets what
   it applied. This also finds a restore before the round, after which new commits made the log as long as before, so that step 1 of the round finds
   nothing. GC collects, publishes and truncates nothing of the table before this check succeeded in the pass.
4. `M-HORIZON-ADVANCE` and `M-TRUNCATE` have `PASS-MOVE`. Every other `multi` until the end of the pass has `PASS-CHECK` after `GC-FENCE`.

A restore to a point before the last `PASS-MOVE` of the pass gives `T/readers` a lower version, which only GC raises, so the next `multi`
of the pass fails, and the round ends like after a failed `GC-FENCE`. After a restore to a later point, Keeper has what the pass wrote and found out until then.

The version of `T/gc_horizon` cannot take this role: registrations and operation pins raise it too, and in the restored
Keeper they can raise it to the very version that the round knows (`mut_collect_checks_horizon` in the model). A mark for the whole
round, such as another write of `R/gc_generation`, would make batches over several tables depend on each other. `PASS-CHECK` can be repeated for every
table in one `multi`, and passes over different tables can run at the same time.

Independent parts and blobsets can be collected by bounded worker pools. Each worker captures the version of the table's pass by
value after the last `PASS-MOVE` before its pool starts; workers only check it, and the leader joins the pool before another
`M-HORIZON-ADVANCE` or `M-TRUNCATE`. A batch that spans tables includes one `PASS-CHECK` per table in the same `multi`. A failed
check ends the whole round like a failed `GC-FENCE`, and is not isolated as a bad item. Global attempt and release processing uses the
same table versions, with one check per distinct live table of a release record. A table being purged has no horizon condition and
keeps the exception of section 11.4. These are extra operations inside existing `multi` requests, not extra Keeper requests per part.

`M-GC-PASS`, with the version `u` of `T/gc_horizon`, or `w` of `T/snapshot`:

1. `GC-FENCE`.
2. `PASS-MOVE`.
3. `check T/gc_horizon v<u>`, or `check T/snapshot v<w>`.

On failure: 1, 2: stop the round. 3, `ZBADVERSION`: a registration, a pin or a publication in between; read the node again. It takes the place of the
`sync` before the list, because it is a write of the same session. Operation 3 is why a registration after the restore cannot go unnoticed: a restored
Keeper that has this `multi` has at least the version `u`, and one that does not have it fails the next `PASS-MOVE`.

`M-GC-LATCH`:

1. `check R/leaders/gc/<c>`.
2. `create R/gc/latch {reason, details}`.

It is written by a failed regression check, by a pass that finds that the log was replaced, by a scan with too many candidates, by a scan that finds a blobset that
Keeper forgot (section 8.9), and by step 3 when it finds the commit record of an `abandoned` blobset (section 8.11). The round ends with it.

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

Candidates: parts removed from the catalog (section 3.1), from GC's applied state or a snapshot's pending-removal list,
whose removal position `r` is at or before `H` (`r ≤ H`, I-H2), and whose removing group is older than
`old_parts_lifetime` in Keeper time (hygiene) and older than `M-GC-GENERATION` of the round (safety, section 8.11: the `czxid` of the group's header
is not above the `mzxid` of that write; a header that was truncated is older). `H` is the value of `T/gc_horizon` that GC set (section 10.5) or read
in its pass over the table; any value it holds is safe (I-H1), as long as it holds it: `PASS-CHECK`. Selection reads the distinct removing entries
of each bounded candidate chunk in one multi-read and applies both the `czxid` and `ctime` checks to every candidate.

"Removed below `H`" in design §5.9 means exactly this: removed by a group that ends at or before `H`. The strict
reading `r < H` protects no reader (none reads a state before `H`), and it would never collect the parts removed by
the last group of a table that gets no further commit, such as a `TRUNCATE` of an idle table: `H` never exceeds GC's
applied position, which is then `r` itself.

Operations, up to `shared_catalog.gc.remove_batch` independent parts per `multi` (default 100), many batches in parallel:

1. `GC-FENCE`, and `PASS-CHECK`; in `M-TABLE-PURGE`, `PURGE-CHECK` instead of `PASS-CHECK`, because the purge has no horizon condition.
2. For each part `u` in the batch: if `T/parts/<u>` exists, `remove T/parts/<u> v0` (a part covered by a range drop), or
   `remove T/parts/<u> v1` (a detached part of a table being purged, section 11.4).
3. For each part `u` in the batch and each `b` in its `blobsets` whose `refs/<u>` exists: `remove R/blobsets/<b>/refs/<u>`.

Existence is read after one `sync` of the catalog root **on the session of each batch worker**. Only GC removes these records (a range drop
makes every other consumer of a covered part fail its fence check) and these references (R2), and it removes each part's
record and all its references in one `multi`, so after that session's `sync` the multi-reads are exact. A `sync` by the leader's
session would not provide K9 freshness to a worker connected to another Keeper node. The record is never removed with
`TRY_REMOVE` (K8); the references may be, which saves the existence reads.

On failure: 1: stop the round. 2, `ZBADVERSION`: violation (a covered part cannot be detached, because `M-DETACH`
checks fences), recorded for that part while the other parts continue. 2 or 3, `ZNONODE`: an earlier attempt of GC applied;
re-read and retry. A part is counted as collected only after every one of its blobsets also finished or was found still referenced.

Then the part's blobsets are candidates for `M-GC-DELETE` (section 8.10).

**Concurrent collection.** One round uses at most `shared_catalog.gc.collection_threads` workers (default 16), each with
its own Keeper session. These sessions belong to the round, are shared by its three phases, and close when the round ends,
including on resignation and shutdown; global-pool threads own none of them. Collection has three phases:
`M-GC-COLLECT-PART` for bounded batches of parts; `M-GC-DELETE` and the object, journal and commit-record removals and
tombstones for the union of their blobsets, each once; and `M-GC-REMOVE-BLOBSET` for those blobsets. Workers join between
phases, and every batch calls `sync` on its own reading session before its multi-reads, so K9 applies to every session that
reads. Deduplication matters because several parts can share one blobset. For every part, its step 1 precedes step 2 of each
of its blobsets; the order of `M-GC-DELETE`, the object, journal and commit-record removals, the tombstone, and
`M-GC-REMOVE-BLOBSET` within one blobset does not change. Every `multi` still leads with `GC-FENCE`.

A shared stop flag is set by a latch, a lost fence or session, or a round-ending error. Queued jobs check it before starting,
and every worker checks it before each blobset's object and metadata removal. An ordinary item failure is recorded against
that item alone: other parts and blobsets finish their fenced batches and final node removals. At most
`shared_catalog.gc.max_parts_per_table` parts (default 10,000) are selected in one pass over a table, including a purge.
Selection rotates after the last selected UUID, so a permanent failure cannot starve later candidates. The other tables still
get their turns, then the next background round starts immediately if a pass reached its limit. The model's existential
choices of `GCCollect`, `GCDelete` and `GCDestroy` already allow every interleaving of the individual actions. An atomic
batch is one such sequence with no other action in between, so grouping independent writes does not add a dependency or
weaken a check.

### 8.7 `M-GC-DELETE`, `M-GC-REMOVE-BLOBSET`: step 2, unreferenced blobsets

Candidates: blobsets of collected parts (section 8.6) and blobsets listed in `R/gc/released/*` (released operation
and backup references, sections 9.5–9.7), read as `committed`.

`M-GC-DELETE`, for each blobset `b` in a batch of at most `shared_catalog.gc.remove_batch`:

1. `GC-FENCE`.
2. `set R/blobsets/<b> v1 {state: deleting}`.
3. `remove R/blobsets/<b>/refs`.

Operation 3 is a plain `remove`: with `TRY_REMOVE` it would succeed while references exist, and the blobset would be
deleted while referenced (K8, R1).

On failure: 3, `ZNOTEMPTY`: that blobset is still referenced; not a candidate any more. Since the whole batch rolled back,
remove it from the batch and retry the rest. 2, `ZBADVERSION` or `ZNONODE`: an earlier attempt or another GC action
changed the state; handle that blobset separately, then retry the rest. Every version check and every plain `remove`
stays in the batch.

Then GC deletes every object listed in `journals/<b>` (blobs and manifests), then the journal and the commit record `commits/<b>` (section 8.11). Then it writes the
**tombstone** of `b` to the meta store: a durable record that GC ended this blobset, which a restore of Keeper does not
undo (`tombstones/<root>/blobsets/<b>`). Only then:

`M-GC-REMOVE-BLOBSET` (also for `abandoned` blobsets, section 8.8), for every blobset `b` in the batch after all its
object and journal removals and its tombstone finished:

1. `GC-FENCE`.
2. `remove R/blobsets/<b> v2` for `deleting`, `remove R/blobsets/<b> v1` for `abandoned`.
3. For `abandoned`: `remove R/nodes/<owner>/attempts/<b>`.

This is the only write that removes a blobset node, so a blobset without a node has a tombstone (I-TS). The order of
the objects and the tombstone does not matter: the blobset is `deleting` or `abandoned`, which no write undoes. The purge of a table writes the tombstone of the table in the same
way before it removes the table's snapshots (section 11.4, step 6). Tombstones cost the commit path nothing.

Deleting an object twice, or after a zombie leader did, or one that the journal lists and that was never written, is harmless (design §5.16).

`M-GC-RELEASED`, once every blobset listed in `R/gc/released/<id>` is still referenced (`M-GC-DELETE` failed with
`ZNOTEMPTY`) or deleted completely (`M-GC-REMOVE-BLOBSET` done, or its node is gone), as for parts (section 8.10):

1. `GC-FENCE`, and one `PASS-CHECK` per distinct live table of the listed blobsets (section 8.5).
2. `remove R/gc/released/<id>`.

### 8.8 `M-GC-ABANDON`: step 3, attempts of dead owners

Every round, GC lists `R/nodes/*/attempts/*`. For each entry `b` it reads `R/blobsets/<b>`:

- `writing` and the owner is dead (section 8.4): `M-GC-ABANDON`, then as `abandoned`;
- `abandoned`: look for the commit record `commits/<b>` first; if it exists, Keeper was restored to a point before the commit of `b`: `M-GC-LATCH`
  (section 8.11). Otherwise delete the objects listed in the journal, the journal, then `M-GC-REMOVE-BLOBSET`;
- `committed`, `deleting`, or no node: the listing and the read are not one snapshot, so a commit or a removal may
  have happened in between. GC reads the entry again after `sync`; if it no longer exists, there is nothing to do. Only
  an entry that still exists next to such a blobset is a violation (`COMMIT-BLOBSET` removes the entry in the same
  `multi`, and the entry of an abandoned blobset is removed together with the node).

`M-GC-ABANDON`:

1. `GC-FENCE`, and `PASS-CHECK` of the blobset's table when it is live (section 8.5).
2. `set R/blobsets/<b> v0 {state: abandoned, reason: owner dead}`.
3. `remove R/blobsets/<b>/refs`.

On failure: 2, `ZBADVERSION`: the owner committed or abandoned meanwhile; re-read. 3, `ZNOTEMPTY`: violation.

### 8.9 `M-GC-ORPHAN-RECHECK`: step 4, orphan scan

The orphan scan lists objects (design §4.6; on a `rados` disk the RADOS objects of both pools, so also stripes without a head, and only in
the namespaces that this catalog uses), calls `sync` after listing each batch, and reads which of their blobsets
have no node; then it looks for the tombstones of those (section 8.7). The absence of a node alone proves nothing,
because a restored Keeper has forgotten blobsets that are committed, and no comparison of Keeper with the meta store
shows it once the restore point lies after the meta store's last write (section 14). So an object is deleted only if GC
recorded that it ended the blobset:

| Node | Tombstone | Meaning | Action |
|------|-----------|---------|--------|
| exists | any | in use, or steps 2 and 3 delete it | none |
| none | exists | a zombie wrote it after GC deleted the blobset, or GC stopped in between | candidate |
| none | none, and the blobset's journal names this catalog root | GC never ended this blobset: Keeper was restored or replaced | `M-GC-LATCH` |
| none | none otherwise | the blobset of another catalog root in the same object storage, or no journal to tell | counted, never deleted |

Every entry of a journal names the catalog root of its writer, so that several roots can share an object storage. Snapshot
objects are treated the same way with the node `T` and the tombstone of the table, but a table without either is only counted.
An object `probes/<uuid>` of the S3 meta store (design §5.15) has no node and holds no data: it is always a candidate, and operation 2
below has nothing to check for it. The RADOS meta store writes none, so the scan does not list them there.

Candidates are recorded in the meta store (`orphans/<root>/<scan_id>`). More of them than `orphan_max_fraction` of the
objects (once they are more than `orphan_fraction_min_count`: in a small storage one zombie exceeds any fraction) or than `orphan_max_count` trip `M-GC-LATCH` (design §5.6). After `orphan_grace`, per batch of candidates:

1. `GC-FENCE`.
2. For each blobset `b` of the batch: `check-absent R/blobsets/<b>` (`check-absent T` for the snapshots of a table).

After success, GC deletes the batch's objects. `ZNODEEXISTS` at operation 2 means that a blobset node exists for an
object found without one, which the protocol excludes (the node is created before the first object, and UUIDs are
never reused), unless Keeper was restored in between: `M-GC-LATCH`. The write only checks, so its unknown outcome is resolved by
issuing it again, and a late copy of it changes nothing.

GC removes a tombstone once it is older than `tombstone_lifetime` and a scan that started after it has completed. A zombie
that writes even later leaves objects without a node and without a tombstone; the scan then latches although nothing is lost, which is the safe
side.

### 8.10 Candidate bookkeeping

Liveness rules; safety does not depend on them. A part leaves the pending-removal list of the next snapshot only after
`M-GC-COLLECT-PART` succeeded and, for each of its blobsets, `M-GC-DELETE` failed with `ZNOTEMPTY` or the blobset was
deleted completely (`M-GC-REMOVE-BLOBSET`). When the two phases run concurrently, an error for one blobset keeps every
part collected in this pass that names it on the list; a shared blobset is still attempted only once. References released by an owner are handed to GC in the same `multi` that
removes them, through `R/gc/released/<id>` (sections 9.5–9.7), and GC removes that record only once each of its blobsets
is still referenced or deleted completely (`M-GC-RELEASED`). So a crash of the GC leader never leaves an unreferenced
`committed` or a `deleting` blobset that no later round looks at. An optional, infrequent full listing of `R/blobsets`
that looks for `committed` blobsets with an empty `refs`, and for `deleting` ones, is a backstop against bugs.

### 8.11 Commit records

A restore of Keeper to a point at which a blobset `b` was `writing` undoes the commit of `b`, and leaves a blobset that looks like a
failed attempt. The **commit record** `commits/<b>` in the meta store, which a restore does not undo, tells them apart.

**The writer.** A statement that a user waits for and that adds data (`M-INSERT`, `M-PATCH`, `M-OP-COMMIT-ATTACH`, `M-OP-COMMIT-REPLACE`, `M-OP-COMMIT-MOVE`,
`M-ATTACH-COPY`, `M-RESTORE-ATTACH`) does the following between its commit and its acknowledgement:

1. The commit is known to have applied: its answer, or the resolution of section 3.6.
2. `putIfAbsent(commits/<b>)` in the meta store of `b`, where GC looks for it. For `M-OP-COMMIT-MOVE` this is the one of the target table, which can be on
   another disk than the source. If it fails, the statement ends with an exception that says that the outcome is unknown.
3. Confirmation: `sync`, then read `R/blobsets/<b>`. `committed` and `deleting` are as expected. Anything else (`writing`, `abandoned`, or no
   node) means that Keeper was restored since step 1, or that `b` was merged and collected meanwhile, which cannot be told from it: the outcome is
   unknown. Without this step, GC of the restored Keeper could look for the record before step 2, and delete the objects after it. The step is left
   out if less than 1 s passed since before the commit was sent, measured with a clock that also runs while the machine is suspended.

The rule of 1 s is an assumption about time: all Keeper servers cannot be stopped, given an older state, started again, and elect a leader
within it (the lower bound of the election timeout alone is 1 s by default). It saves two requests to Keeper in every fast commit.

The record is never written before the commit is known to have applied. Otherwise a writer that dies in between would leave a record of a
failed attempt, and GC would latch without a restore.

**Duplicates.** A deduplicated insert acknowledges the data of another commit, whose writer may have died between its commit and its record. So for
every dropped part or sub-insert, `M-INSERT` reads the blobset `b'` from the deduplication node, and `R/blobsets/<b'>`. If `b'` is `committed`, it writes
and confirms `commits/<b'>` as its own. If `b'` is `deleting` or gone, nothing is needed: its parts were removed before a GC round began (section 8.6), so a
restore to a point before its commit is older than a `gc_generation` bump, and the regression checks find it.

**GC.** Before the first object of an `abandoned` blobset is deleted (section 8.8), GC looks for `commits/<b>`. If it exists: `M-GC-LATCH` with the reason
`lost_commit`, and nothing is deleted. For a `deleting` blobset (section 8.7) GC deletes the record together with the journal. The orphan scan lists
`commits/` like the other objects of blobsets (section 8.9), for records that were written after that.

A round that was in progress at the restore and goes on is stopped at the table it is working on (`PASS-CHECK`, section 8.5).

**Merges and mutations** write no record. After a restore their blobset may be abandoned and deleted, and the restored catalog has the sources. Their
objects still exist, because a round collects only what was removed before it began (section 8.6), and the next round finds the restore.

**What is not kept**: a commit that was never acknowledged. Its statement ended with an exception or with the death of the client or the server.

Invariant (**I-CR**): after a restore of Keeper, GC deletes no object that acknowledged data needs, unless the operator gave it up
(`InvAckedKept` in the model). Without a restore, no `abandoned` blobset has a record (`InvLostCommitOnlyAfterRestore`).

Cost: one `PUT` per commit and one small object per blobset with an acknowledged commit; one read per abandoned attempt; one more deletion per
deleted blobset; one more directory in the orphan scan, which on RADOS is one more walk over the meta pool. Keeper: nothing for a fast commit,
one read per deduplicated part and per original blobset.

## 9. Multi-step operations (design §5.7, §5.14)

### 9.1 Records

`T_s/ops/<o>` lives in the **source** table `T_s`, whose horizon the pin protects: `kind` (`attach`, `replace`,
`move`, `backup`), `state` (`running`, `committed`, `abandoned`), `owner` (node ID, incarnation, process ID), `pinned` (`P`),
the target table and partitions, the backup ID. Its data version is the operation version `w`.
`T_s/ops/<o>/batches/<k>` lists the blobsets referenced by batch `k`, so that GC can remove the references of an
abandoned operation (section 13). These **pinning operations** pin `T_s` from `M-OP-PIN` until their record is
removed (`M-OP-FINISH`) or abandoned, as in design §5.7. Every `multi` of the operation checks or sets `w` (I-OP).

Two kinds of operation record live in the **target** table instead and do not pin: `restore` (an in-place restore,
section 9.7) and `copy` (the target side of a copy across Keeper clusters, section 9.4). They exist only to guard the
target's commits: their owner and version make a commit after abandonment impossible, and a re-issued batch
detectable (I-OP).

### 9.2 `M-OP-PIN`

Inputs, read after `sync`: `H` and version `u` from `T_s/gc_horizon`; `truncated_below` (`T`) and version `w_s` from
`T_s/snapshot`; `A`, the issuer's applied position of `T_s`. The issuer uses its own state only if its last applied log
entry has the same `czxid` and `ctime` in Keeper (section 10.6). If `A + 1 < T`, the entry differs or is absent, or the
state has no identity after a session re-establishment, the issuer first loads the snapshot of `T_s` (so `A ≥ T`). `P = max(A, H)`.

Operations:

1. `create T_s/ops/<o> {kind, state: running, owner, pinned: P, target, backup}`.
2. `create T_s/ops/<o>/batches {}`.
3. For an in-place backup: `create R/backups/<id> {state: writing, owner, op: o, table, UUID and ID of the query, time}`
   and `create R/backups/<id>/batches {}`.
4. `set T_s/gc_horizon v<u> {position: H}` (same value).
5. `set T_s/snapshot v<w_s> {unchanged}` (same value), so that the pin is serialized with truncation like a reader's
   registration (I-T1).
6. `check T_s/log` (any version), so that no operation pins a table whose log `M-TABLE-PURGE` removed (section 11.4,
   step 2): the list of operations in step 3 of the purge is then complete.

On failure: 4 or 5, `ZBADVERSION`: re-read, retry with random jitter (design §5.9). 6, `ZNONODE`: the source table is
being purged; the command fails with the exception of a dropped table. Unknown outcome: section 3.7. A retry after an
unknown outcome never writes new values under the same operation ID.

Then the issuer applies the log of `T_s` up to `P` if needed, and takes the source parts and their blobsets from its
applied state at any position `p ≥ P`: a part visible at `p` is removed after `p ≥ P ≥ H`, so the pin keeps it from
being collected. Validation on that state (I-PATCH): no patch part of a source partition has a version above the data
version of a source part of that partition; otherwise the command raises the exception of upstream
`MergeTreeData::assertNoPatchesForParts`, and the operation ends with `M-OP-ABANDON-OWN`. Patch parts themselves are
not taken.

The owner remembers the identity `E = (p, czxid, ctime)` of the last entry of the log whose state supplied the sources.
Every later `multi` that references, converts or commits those sources has **`SOURCE-CHECK(E)`** immediately after its
operation-record guard: `CheckStat T_s/log/entry-<p> {czxid, ctime}`, with every other stat field unrestricted. `ZNONODE`
or `ZBADVERSION` means Keeper was restored and the operation stops with a retryable `ABORTED`; it does not create a
reference or commit. The check adds one operation to the existing `multi`, no round trip. `M-OP-RELEASE`, `M-OP-FINISH`
and `M-OP-ABANDON-OWN` do not have it, so cleanup can finish. A source state loaded from a snapshot carries the identity
of the entry at the snapshot position when it is available; if reconnect finds no identity, the owner reloads instead of
selecting sources.

A merge or mutation that already chose its sources is protected by its own commit checks: consuming each source part at
version 0 fails if the restored catalog does not have that active part, and fence, metadata and layout checks reject a
changed basis. If those checks pass, the sources are still active in the restored history and the commit is safe. These
checks are not weakened. A multi-step attach, replace or backup does not consume its source parts, and a restored operation record
can coincidentally have the version the owner remembers; that is why it needs `SOURCE-CHECK`.

### 9.3 `M-OP-REF`: reference batch

Inputs: batch number `k`; `B_k`, at most `max_parts_per_commit` blobsets of source parts that the operation has not
referenced yet.

Operations:

1. `check T_s/ops/<o> v<w>`.
2. `SOURCE-CHECK(E)`.
3. `create T_s/ops/<o>/batches/<k> {blobsets: B_k}`.
4. For each `b` in `B_k`: `create R/blobsets/<b>/refs/op-<o> {}`.

After an unknown outcome the retry uses `create-if-absent` for operations 3 and 4 (design §5.7).

On failure: 1: the operation was abandoned; stop. 2: Keeper was restored; stop with `ABORTED`. 4, `ZNONODE` while operations
1 and 2 passed: violation of R3 for
operations, and the operation aborts with an exception (fail closed). By design §5.7 it cannot happen: a source part is
visible at `P`, so its removal position is above `P ≥ H`; the pin keeps the horizon at most `P`, so the part is not
collected; by R2 its references exist; by R1 `refs` exists. 4, `ZNODEEXISTS` on a plain `create`: the operation
referenced `b` twice: violation.

### 9.4 `M-OP-COMMIT-ATTACH`, `M-OP-COMMIT-REPLACE`: final commit

Basis of the target table `T_t`: its layout version, the fence states of the target partitions `Q_t`, and the
metadata the parts were validated against.

`M-OP-START`, for the record of a `restore` or `copy` operation in the target table `T_t`:

1. `create T_t/ops/<o> {kind: restore or copy, state: running, owner, backup}`.

Unknown outcome: start again with a new operation ID (section 3.7). The `create` is no guard: a late copy of it would
create the record again after GC abandoned and removed it, at the version its owner knows, and the owner could commit
after the abandonment (I-OP).

After the references (section 9.3) the owner creates a blobset `b'` in the target's cluster (`M-INTENT`) and writes a
manifest of its own for every new part into it: a new part has a new UUID, and some of its files differ from those of the
source part (`metadata_version.txt`, the files of the invalidated columns, and `partition.dat` if the target has a less
granular partition key). If both tables use the same disk and object namespace, the manifest refers to the objects of the
source part; `B_s` below are the blobsets it refers to. Otherwise (a copy across tenants or disks) the owner copies the
files into `b'`, and `B_s` is empty.

`M-OP-COMMIT-ATTACH` (`ATTACH PARTITION ... FROM`):

1. `set T_s/ops/<o> v<w> {state: committed}`.
2. `SOURCE-CHECK(E)`.
3. `COMMIT-BLOBSET(b')`.
4. `LAYOUT-CHECK` on `T_t`.
5. `FENCE-CHECK(Q_t)` on `T_t`.
6. For each new part `u` made from source part `s`: `ADD-PART(u, {b'} ∪ B_s)` in `T_t`.
7. `GROUP(ATTACH {source table, op: o}; u, ...)` in `T_t`.

`M-OP-COMMIT-REPLACE` (`REPLACE PARTITION ... FROM`):

1. `set T_s/ops/<o> v<w> {state: committed}`.
2. `SOURCE-CHECK(E)`.
3. `COMMIT-BLOBSET(b')`.
4. `LAYOUT-CHECK` on `T_t`.
5. `FENCE-BUMP(Q_t)` on `T_t`.
6. For each new part: `ADD-PART(u, {b'} ∪ B_s)` in `T_t`.
7. `GROUP(DROP_RANGE {partitions: Q_t, new fence versions, source table, op: o}; u, ...)` in `T_t`. The dropped range
   is below `2 · s` of the header; the new parts are numbered above it (design §5.5).

On failure (both): 1, `ZBADVERSION`: resolve the outcome by the guard. 2: Keeper was restored; stop with `ABORTED`.
3: the attempt was abandoned; stop. 4: the new
parts were written for the old layout; the owner abandons `b'` and the operation, and the statement fails. 5: a conflict
on the target; retry the final commit on a new basis of the same layout (the references and `b'` stay). 6: violation (R3
holds through the operation's references, guarded by operations 1 and 2). Unknown outcome: the guard is operation 1. If GC
abandoned the operation before the owner resolved the outcome, the record does not tell whether the commit applied
before, because GC abandons committed operations too (section 9.6). No copy of the commit applies any more, so the owner
applies the target's log to its tip, and the `commit_id` decides: found means applied, and GC does the release;
otherwise the statement fails with `SCMT_OPERATION_ABANDONED`.

The final commit is one `multi` for all parts, so that `REPLACE PARTITION` is atomic (design §5.7). Its size is about
three operations per part and one more for each reused blobset; section 14 asks `P0.9` to measure it.

A server serves the tables of one Keeper cluster (design §6), so no statement names tables on two of them. The copy
below is implemented and tested, but SQL reaches it only with the failpoint `scmt_attach_from_another_cluster`.

`M-ATTACH-COPY`: when the source and the target are on different Keeper clusters (design §5.6, "Sharing scope"), one
`multi` cannot span both. The pinning operation holds the source on its own cluster. On the target's cluster the owner
creates a `copy` operation record `T_t/ops/<o'>` (`M-OP-START`), copies the data into a new blobset `b'` there, and
commits:

1. `set T_t/ops/<o'> v<w'> {state: committed}` for a copy, or `set T_t/ops/<o'> v<w'> {batch: j}` for batch `j` of a
   restore (the guard; it fails once GC of the target's cluster abandoned the operation).
2. `COMMIT-BLOBSET(b')`.
3. `LAYOUT-CHECK` on `T_t`.
4. `FENCE-CHECK(Q_t)` (`ATTACH`) or `FENCE-BUMP(Q_t)` (`REPLACE`) on `T_t`.
5. For each new part: `ADD-PART(u, {b'})` in `T_t`.
6. `GROUP(ATTACH {source: copy}; u, ...)`, or `GROUP(DROP_RANGE {partitions: Q_t, new fence versions}; u, ...)`, in
   `T_t`.

The commit depends only on `b'`, which the copy completed while the source's references held the source data.
Afterwards the owner ends the source operation with `M-OP-DONE` and releases it (section 9.5), and removes the `copy`
record with `M-OP-FINISH` on the target's cluster. A restore from a copying backup uses the same write with a
`restore` record. On failure and after an unknown outcome: as `M-OP-COMMIT-*` above, with the record `o'`; a restore
does not retry a fence conflict, but fails.

### 9.5 `M-OP-RELEASE`, `M-OP-FINISH`

After the final commit, with `w'` the version it wrote. `M-OP-RELEASE`, per batch `k`:

1. `check T_s/ops/<o> v<w'>`.
2. For each `b` in `B_k`: `remove R/blobsets/<b>/refs/op-<o>`.
3. `remove T_s/ops/<o>/batches/<k>`.
4. `create R/gc/released/<o>-<k> {blobsets: B_k}`: hands the released blobsets to GC, which attempts `M-GC-DELETE` for
   each and then removes the record (`M-GC-RELEASED`, section 8.7).

On failure: 1, `ZBADVERSION`: read the record (section 3.7); if GC abandoned the operation, GC took over the cleanup
(section 9.6); stop.

`M-OP-FINISH`:

1. `remove T_s/ops/<o>/batches`.
2. `remove T_s/ops/<o> v<w'>`.

For a `restore` or `copy` record, which has no batches, only operation 2. The removal of the record releases the
pin.

On failure: 1, `ZNONODE`, or 2, `ZBADVERSION` or `ZNONODE`: read the record (section 3.7). If it is gone or no longer
at `v<w'>`, GC abandoned the committed operation (its owner was declared dead after the final commit, section 9.6) and
took over the cleanup, which may already have removed the batches and the record; stop. Otherwise: violation (only
the owner and GC remove these nodes).

`M-OP-DONE` ends an operation whose result was committed elsewhere: a copying backup, once the blobs and manifests were
copied while the references held them, and an operation whose copy was committed by `M-ATTACH-COPY` on another
Keeper cluster:

1. `set T_s/ops/<o> v<w> {state: committed}`.

On failure: `ZBADVERSION`: read the record (section 3.7). If GC abandoned the operation, stop: GC cleans up (for a
copy across Keeper clusters, after the target's commit, which is harmless: it depends only on `b'`). Otherwise
`M-OP-RELEASE` and `M-OP-FINISH` follow, with `w'` the version written here.

`M-OP-ABANDON-OWN` ends an operation that failed or was cancelled while its owner is alive (a final commit that
failed definitively, a refused validation, `KILL QUERY`). Without it a live owner's operation would pin its table, and
hold its log back, forever:

1. `set .../ops/<o> v<w> {state: abandoned}`.

GC then cleans the operation up as one it abandoned itself (section 9.6), whether or not its owner is alive. On failure:
`ZBADVERSION`: read the record (section 3.7). For an in-place backup still `writing`, GC also deletes the backup.

### 9.6 Abandonment by GC

When the owner of an operation in state `running` or `committed` is dead (section 8.4), and for every operation in
state `abandoned` (abandoned by its owner, `M-OP-ABANDON-OWN`).

`M-GC-OP-ABANDON`:

1. `GC-FENCE`.
2. `set .../ops/<o> v<w> {state: abandoned}`.

`M-GC-OP-CLEANUP`, per batch, and then for the record (`w_a` is the version of the `abandoned` record):

1. `GC-FENCE`.
2. `check T_s/ops/<o> v<w_a>`.
3. For each `b` of the batch whose `op-<o>` reference exists (read after `sync`): `remove R/blobsets/<b>/refs/op-<o>`.
4. `remove T_s/ops/<o>/batches/<k>`.
5. `create R/gc/released/<o>-<k> {blobsets}` for the references removed.

and finally `GC-FENCE`, `remove T_s/ops/<o>/batches`, `remove T_s/ops/<o> v<w_a>` (the same for a `restore` or `copy`
record in a target table, which has no batches). For an in-place backup still in state `writing`, GC also deletes the
backup: `M-BACKUP-DELETE`, `M-BACKUP-RELEASE`, `M-BACKUP-FINISH` (section 9.7), with `GC-FENCE` in each `multi`. It does
so completely before it removes the operation's record, which is the only thing that leads GC to a `writing` backup. A
zombie owner fails its next `multi`, because every `multi` of the operation checks or sets `w` (design §5.7). A backup
that is `active` is not deleted: its operation is only what `M-OP-FINISH` did not remove. Every GC round also continues
the deletion of each backup in state `deleting`, whose deleter may have died.

### 9.7 In-place backups and restores

Backups follow the rule I-PATCH: a backup of partitions with unapplied patch parts is refused (section 9.2), patch parts
are not backed up, and a restore refuses a backup of another engine that has patch parts: a restored part gets a new
block number, which the versions of the patch parts would not match (`P5.5`).

`<id>` is the UUID of the `BACKUP` query, `-`, and the UUID of the table. A `BACKUP` of several tables makes one record per
table, each with its own operation.

`M-OP-BACKUP-CONVERT`, per batch `k`, instead of `M-OP-RELEASE`:

1. `check T_s/ops/<o> v<w>`.
2. `SOURCE-CHECK(E)`.
3. `create R/backups/<id>/batches/<k> {blobsets: B_k}`.
4. For each `b` in `B_k`: `create R/blobsets/<b>/refs/backup-<id> {}`, then `remove R/blobsets/<b>/refs/op-<o>`.
5. `remove T_s/ops/<o>/batches/<k>`.

R3: the operation's own reference to `b` exists, guarded by operations 1 and 2. A failed operation 2 stops the backup with
`ABORTED`, as in `M-OP-REF`.

`M-OP-BACKUP-CONVERT` runs when the files of the backup are written, and `M-BACKUP-ACTIVATE` when the backup's own metadata,
including the list of the parts (Appendix A), was written to the destination:

1. `set T_s/ops/<o> v<w> {state: committed}`.
2. `SOURCE-CHECK(E)`.
3. `set R/backups/<id> v0 {state: active}`.

then `M-OP-RELEASE` for every batch that the operation still has, and `M-OP-FINISH`. There can be one: neither
`M-OP-REF` nor `M-OP-BACKUP-CONVERT` changes the operation's version, so a lost `M-OP-REF` that was re-issued can apply
again after its batch was converted, and `M-OP-FINISH` alone would fail with `ZNOTEMPTY`. After the activation the version
has changed, and no such copy can apply any more. Unknown outcome of `M-BACKUP-ACTIVATE`: section 3.7.

`M-RESTORE-ATTACH`, restoring in place into a table `T_r` (a new one, created by `M-TABLE-CREATE`, or one that exists), in
batches of parts. The restore first creates its `restore` record `T_r/ops/<o>` (`M-OP-START`); `w` is that record's
current version, `j` the batch number, and `y` the version of `R/backups/<id>` read together with `state: active`. A
restored part has a new UUID and its own metadata files (`metadata_version.txt`, `checksums.txt`), so the restore writes
a new manifest for it into a new blobset `b'` of the batch (`M-INTENT`); the manifest refers to the objects of the source
part, and the record lists `b'` and the blobsets `B` of the source part:

1. `set T_r/ops/<o> v<w> {batch: j}` (the guard of the batch).
2. `COMMIT-BLOBSET(b')`.
3. `check R/backups/<id> v<y>`.
4. `LAYOUT-CHECK` on `T_r`.
5. `FENCE-CHECK(Q_r)` on `T_r`, for the partitions of the batch.
6. For each part: `ADD-PART(u, {b'} ∪ B)` in `T_r`.
7. `GROUP(ATTACH {source: backup <id>, batch: j}; u, ...)` in `T_r`.

The basis of operations 4 and 5 is the state at the start of the restore, the same for all batches: a `DROP PARTITION` or
`TRUNCATE` in between must not see parts of the restore appear after it.

On failure: 1, `ZBADVERSION`: the restore was abandoned; stop. 2: as `M-INSERT`. 3: the backup is being deleted; the
restore fails (`M-OP-ABANDON-OWN`). 4, 5: a layout-changing `ALTER`, or a drop of a restored partition, during the
restore; the restore fails. 6: violation. Unknown outcome: the guard is operation 1; a batch is never re-issued with new
part UUIDs. The batches committed before a failure stay in the table. After the last batch,
`M-OP-FINISH` removes the record.

R3: the backup's references exist while it is `active`. They are removed only after `M-BACKUP-DELETE` changed its
version. A restore from a copying backup copies the data and uses `M-ATTACH-COPY` with a `restore` record instead,
with the same basis for all batches.

`M-BACKUP-DELETE`, when the backup is deleted, with `y` read together with the state (`active`; or `writing` when GC
deletes the backup of an abandoned operation):

1. `set R/backups/<id> v<y> {state: deleting}`.

then `M-BACKUP-RELEASE` per batch, with `y_d` the version written by the transition to `deleting`:

1. `check R/backups/<id> v<y_d>`.
2. For each `b` of the batch: `remove R/blobsets/<b>/refs/backup-<id>`.
3. `remove R/backups/<id>/batches/<k>`.
4. `create R/gc/released/backup-<id>-<k> {blobsets}`.

and `M-BACKUP-FINISH`: `remove R/backups/<id>/batches`, `remove R/backups/<id> v<y_d>`. The released blobsets are
candidates for `M-GC-DELETE`. Readers of a backup record go by its `state`; the version is only a guard. The user deletes a
backup with `SYSTEM DROP SCMT BACKUP` (design §5.14), which refuses a backup in state `writing`.

### 9.8 Model of the restore commit and of in-place backups

`utils/scmt-model/SCMTBackup.tla` models the writes of section 9.7, and the writes of sections 8 and 9 that act on the same
records. Each action builds the operation list of its write. Every write, also of GC and of the user, can lose its answer
and be applied later or never; every actor can stop for good at every step; GC can abandon every operation at every step
and loses its fence to a newer leader; and the source table can be dropped and purged at any time. TLC checks the
configurations `bk_*` completely; `utils/scmt-model/README.md` has their bounds and results.

| Write | Action in `SCMTBackup.tla` | Mutant that shows why a part of it is needed |
|-------|----------------------------|----------------------------------------------|
| `M-OP-PIN` with the backup record (9.2) | `OwPin` | `f_bk_pin`: the operation ID is used again |
| `M-OP-REF` (9.3) | `OwRef` | |
| `M-OP-BACKUP-CONVERT` | `OwConvert` | `mut_bk_no_backup_ref`, `mut_bk_convert_no_batch`, `mut_bk_convert_no_check` |
| `M-BACKUP-ACTIVATE` | `OwActivate` | `mut_bk_activate_any_version`; `f_bk_activate`: resolved by the operation's record alone |
| `M-OP-RELEASE`, `M-OP-FINISH` of the backup (9.5) | `OwFinish` | `f_bk_finish`: without the release of leftover batches |
| `M-OP-ABANDON-OWN` (9.5) | `OwGiveUp`, `RsAbort` | |
| `M-OP-START` of a `restore` record (9.4) | `RsStart` | `f_bk_start`: the operation ID is used again |
| `M-INTENT`, `M-ABANDON-OWN` of `b'` (8.2, 8.3) | `RsIntent`, `RsUndo` | |
| `M-RESTORE-ATTACH` | `RsCommit` | `mut_bk_no_batch_guard`, `mut_bk_restore_any_version`, `mut_bk_no_backup_check`, `mut_bk_no_fence_check`, `mut_bk_no_layout_check`, `mut_bk_no_source_ref`, `mut_bk_no_resolve` |
| `M-OP-FINISH` of a `restore` record | `RsFinish` | |
| `M-BACKUP-DELETE` | `BkDelete`: by the user in term 0, by GC in its term | `mut_bk_gc_deletes_active` |
| `M-BACKUP-RELEASE`, `M-BACKUP-FINISH` | `BkRelease`: by the user or by GC | `mut_bk_release_no_record`, `mut_bk_live_no_record`, `mut_bk_no_completion` |
| `M-GC-OP-ABANDON`, `M-GC-OP-CLEANUP` (9.6) | `GCOpAbandon`, `GCOpCleanup` | `mut_bk_cleanup_record_first` |
| `M-HORIZON-ADVANCE`, `M-GC-COLLECT-PART`, `M-GC-RELEASED` | `GCHorizon`, `GCCollect`, `GCReleased` | `mut_bk_released_too_early` |
| `M-GC-DELETE`, `M-GC-ABANDON`, `M-GC-REMOVE-BLOBSET` | `GCDelete`, `GCAbandon`, `GCDestroy` | |
| `M-TABLE-PURGE` of the source | `GCPurge` | |
| `GC-FENCE` of every write of GC | `Fence`, `GCTakeover` | `mut_bk_no_gc_fence` |

It checks these properties of the design:

- no blobset is deleted that a part, an `active` backup, or a running backup refers to (`InvBkNoDeleteReachable`);
- a batch of a restore is committed at most once (`InvBkBatchOnce`), never after the abandonment of its operation (I-OP,
  `InvBkNoCommitAfterAbandon`), and never after a drop or a layout change that was committed during the restore
  (`InvBkRestoreBasis`);
- a `BACKUP` that reports success made its backup `active`, and one that reports a failure leaves no `active` backup; a
  `RESTORE` that reports success committed every batch (`InvBkOutcome`); only its user deletes an `active` backup
  (`InvBkActiveKept`);
- GC can find everything that has to be released (`InvBkTracked`); after the deletion of a backup started, its references
  and records go away, and in the end no blobset is left that nothing refers to (`LBkReleased`, which needs only a GC
  leader that goes on);
- no write of a GC leader applies after one of a newer leader (`InvBkLeaderTerms`), and nobody meets a failure that this
  document calls a violation (`InvBkNoViolation`).

### 9.9 `M-OP-COMMIT-MOVE`: `MOVE PARTITION ... TO TABLE`

The rows leave the source table `T_s` and appear in the target table `T_t` in one `multi`. That needs both tables on one Keeper
cluster, which is so for every statement (a server serves the tables of one cluster, design §6). Two commits on two clusters
would have a moment with the rows in both tables or in neither, so a move between clusters is refused with `SUPPORT_IS_DISABLED`
before anything is written; there is no `M-ATTACH-COPY` for a move. A move of a partition to the same table does nothing, as in every
`MergeTree` engine: it writes nothing to Keeper.

**Preparation.** `M-OP-PIN` on `T_s` with kind `move`, the choice of the source parts, `M-OP-REF`, `M-INTENT` of `b'` and the new
manifests are those of an attach (sections 9.2 to 9.4). If the tables have different disks or object namespaces, the files are
copied into `b'` and `B_s` is empty.

**Choice of the parts.** `P0` is the position of the first state of `T_s` that the owner chose parts from. On every state it
chooses the active regular parts of the partition with a lowest block number of at most `2 · P0`, as `DETACH PARTITION` does (section
7.4): the parts of `P0`, and what they were merged or mutated into. An insert after `P0` stays in the source; the result of a merge of
old parts with a newer one is moved whole. If there is none, the statement ends without a commit. Every choice is validated:

- no patch part of the partition has a version above the data version of a chosen part (I-PATCH), otherwise the statement fails as
  `DETACH PARTITION` does. A moved part gets a new block number, above the versions of all patch parts, so the update would be lost;
- the layout version of the state is the one under which the statement compared the structures of the tables, otherwise it fails with `ABORTED`: a part
  that was converted meanwhile does not have the columns of `T_t`;
- no conversion mutation of an `ALTER` is pending for a chosen part, otherwise the statement fails (upstream
  `assertNoUnappliedMetadataMutationsForParts`): the files do not have the columns that the metadata of `T_s` says.

Another mutation that is pending for a chosen part does not follow it: the part moves as it is, and the mutation applies to what is
left in `T_s`. `MergeTree` and `ATTACH PARTITION FROM` do the same. If a worker finishes the mutation of a part before the
commit, the commit fails on operation 6 and takes the result.

Bases: `T_s` at the state that the parts were chosen from, with the identity `E` of its last entry (section 9.2); `T_t` as in
section 9.4. `q` is the partition in `T_s`, `Q_t` the partitions of the new parts in `T_t`.

Operations:

1. `set T_s/ops/<o> v<w> {state: committed}`.
2. `SOURCE-CHECK(E)`.
3. `COMMIT-BLOBSET(b')`.
4. `LAYOUT-CHECK` on `T_t`.
5. `FENCE-CHECK(Q_t)` on `T_t`.
6. For each source part `s`: `remove T_s/parts/<s> v0`.
7. `FENCE-CHECK({q})` on `T_s`.
8. `PATCH-FENCE-BUMP({q})` on `T_s`.
9. For each new part `u` made from source part `s`: `ADD-PART(u, {b'} ∪ B_s)` in `T_t`.
10. `GROUP(MOVE {parts, new patch fence versions, target table, op: o};)` in `T_s`.
11. `GROUP(ATTACH {source table, op: o}; u, ...)` in `T_t`, with the `commit_id` of operation 10.

What happens to other writes of the source between the choice and the commit:

| Write in `T_s` | Effect on the move |
|----------------|--------------------|
| insert | none; the rows stay in `T_s` |
| merge or mutation of a chosen part, `DROP PART`, `DETACH`, another move | the record of the part is gone or at version 1: operation 6 fails. Without operation 6 the rows would be in both tables, or come back |
| `DROP PARTITION`, `TRUNCATE`, `REPLACE PARTITION` of `T_s` | the records of the covered parts stay at version 0 until GC collects them, so operation 6 passes; operation 7 fails. Without it dropped rows would come back in `T_t` |
| lightweight update of the partition | operation 8 fails, and the validation of the next choice sees the patch part. Without it an acknowledged update would be lost |
| `ALTER`, new mutation | none by itself: the parts move as they were chosen, under the structure that was compared with that of `T_t`. If the change was already written to a chosen part, operation 6 fails |

In the other direction, a merge, mutation, detach or attach-by-move of the same part that is still running when the move commits fails on
its own removal of the record at version 0, and a lightweight update that was computed before the move fails on the patch fence.

On failure: 1, `ZBADVERSION`: resolve the outcome by the guard. 2: Keeper was restored; stop with `ABORTED`. 3: the attempt was
abandoned; stop. 4: a new layout of the target; the owner abandons `b'` and the operation, and the statement fails with `ABORTED`. 5: a conflict on
the target; retry on a new basis of `T_t` with the same layout. 6, 7, 8: a conflict on the source. The operation goes on: the owner
applies the log of `T_s`, chooses the parts again by the rule above, references the blobsets of parts it did not have before
(`M-OP-REF`, next batch numbers), writes their manifests into the same `b'`, and sends a new commit on new bases of both tables. The manifests of parts that are not chosen any more
stay unused in `b'` until GC deletes it. After 100 new bases the statement fails with `ABORTED`. If no part is left, the owner abandons `b'` and the operation, and the statement succeeds, as for an
empty partition. 9: violation (R3 holds through the operation's references and through operation 6).

A `multi` of an earlier choice whose answer was lost cannot apply after a new choice was made: the resolution re-issues
it, and it fails on a record that is never created again or on a fence that only grows (section 3.6, step 2). All of them have the same guard, so at most
one applies.

Unknown outcome: the guard is operation 1, as for an attach (section 9.4). If GC abandoned the operation meanwhile, the `commit_id` in the log
of `T_t` decides. The log of `T_s` has the same answer, because both groups were created by one `multi`.

**After the commit.** The owner applies both logs up to the group of the move before it acknowledges, so that the next query on the same server sees the rows
in `T_t` only. Then the deduplication hashes of the partition in `T_s` are cleared (`M-DEDUP-CLEAR`, with the bound of a detach, section 11.6), so
that the moved data can be inserted into `T_s` again. The hashes are not moved to `T_t`: an insert into `T_t` of the same block adds it again, as in `ReplicatedMergeTree`.
The references of the source parts are removed by `M-GC-COLLECT-PART`, after the horizon passed the group of operation 10; a query
that reads an older state of `T_s` still finds the files. The new parts have references of their own to the same blobsets.

Atomicity is that of the catalog. A query that reads both tables takes the state of each table on its own, and another node may have
applied one log further than the other, so such a query can see the rows twice or not at all, as with `ReplicatedMergeTree`.

## 10. Snapshots, truncation, readers, GC horizon (design §5.8, §5.9)

### 10.1 `M-SNAPSHOT-PUBLISH`

`T/snapshot` holds `position` (`S`), `root` (meta store key of the snapshot's root object, or none), `checksum` (of
the state at `S`), and `truncated_below` (`T`). `M-TABLE-CREATE` writes
`{position: 0, root: none, checksum: none, truncated_below: 0}`: `state(0)` is the `CREATE_TABLE` group, which is not
truncated before a real snapshot exists (I-T1), and loading it means applying that entry (section 5.3).

Precondition: the snapshot objects of position `S2`, GC's applied position, are written with `putIfAbsent` and validated by
loading them back (design §5.8); the pending-removal list follows section 8.10. `S2 > S`. The objects of an attempt are in a
directory named by `S2` and the generation of the GC round, so no two attempts write the same object.

Operations:

1. `GC-FENCE`, `PASS-CHECK` (the purge of section 11.4 publishes with `PURGE-CHECK` instead).
2. `set T/snapshot v<w> {position: S2, root, checksum, truncated_below: T}` (`T` unchanged).

On failure: 2, `ZBADVERSION`: a registration or truncation in between. Re-read, retry; the snapshot objects stay valid.
If another root was published since GC read the pointer, the round is that of a former leader, and `GC-FENCE` fails.
After success, the objects at or below `S2` that none of the last `snapshot_retention` snapshots uses are deleted from the meta
store. These deletions are not fenced. A leader that lost its leadership after the publication can only delete objects at
or below its own `S2` that its own snapshot and those kept before it do not use, and no later snapshot can refer to such an
object: a snapshot refers only to its own objects and to those that the snapshot before it refers to.

### 10.2 `M-TRUNCATE`, `M-LOG-DELETE`

GC reads `T/snapshot` (version `w`) after `sync`, sends `M-GC-PASS` with `w` if `S > T`, lists `T/readers/*` and `T/ops/*` with their data, and computes
`T' = min(S, the minimum applied position over readers, the minimum pinned position over pinning operations that are
not abandoned)`. It requires `T' ≥ T`; otherwise nothing is written. Registration (`M-READER-REGISTER`) and pinning
(`M-OP-PIN`) do a same-value `set` of `T/snapshot`, so a reader or operation that registers after GC read version `w`
makes `M-TRUNCATE` fail and be recomputed. GC may use a lower `T'`: any value between `T` and the bound is safe. It keeps the
entries that removed parts which still wait for `old_parts_lifetime` (section 8.6).

`M-TRUNCATE`:

1. `GC-FENCE`, `PASS-MOVE`.
2. `set T/snapshot v<w> {position: S, root, checksum, truncated_below: T'}`.

On failure: 1: stop the round. 2, `ZBADVERSION`: a registration or publication in between; recompute.

After success, `M-LOG-DELETE`, in batches:

1. `GC-FENCE`, `PASS-CHECK` (`PURGE-CHECK` instead in `M-TABLE-PURGE`).
2. `remove T/log/entry-<seq>` for every `seq` of the batch, all below `T'`.

With `TRY_REMOVE` where available; otherwise, after a `ZNONODE`, the entries already removed are left out of the
batch. Query pins do not hold the log: removed parts are carried in the pending-removal list (design §5.8). Every entry below
the `truncated_below` that the pointer has may be deleted by any later leader, because the value never decreases. `T'` is the end of
a group, so the first entry left can be the last part node of a truncated group; no applier reads it.

### 10.3 `M-READER-REGISTER`

Issuer: a query node, at the start of serving a table and after every loss of its Keeper session (design §5.8, §5.9).

Inputs, read after `sync`: `T/snapshot` (`S`, `T`, version `w`) and `T/gc_horizon` (`H`, version `u`). The applied
position `A` is the node's own only if `A + 1 ≥ T` and the identity of its last applied entry is the one in Keeper
(section 10.6). If the entry is absent or different, or the tailer reports `log_lost`, the node loads snapshot `S` and
`A = S`; it never registers the position of a lost history. The snapshot loader also remembers the identity of the entry
at `S` when that entry is available.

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
be one `multi`. The node stays one ephemeral node per table and registration, because registration must serialize with
that table's `gc_horizon` and `snapshot`. The interval and batching are decided by `P0.7` (section 10.4.1); the field
list stays `pinned`, `applied`, `bucket_map_epoch`.

#### 10.4.1 Write rate of reader updates (`P0.7`)

**Decision: per-table nodes, per-node batching of the writes.** Each node keeps one `T/readers/<r>` per table (needed by
`M-READER-REGISTER`, which serializes with that table's `gc_horizon` and `snapshot`), but a single flusher thread per
node writes the updates of all its tables together. A per-node aggregate node (one node holding the positions of all
tables) is rejected: GC reads readers per table, so it would have to read and parse every node's whole map for every
table's round; a map of 10 thousand tables is ~160 KB and is rewritten for any change; and registration could no
longer serialize with one table's `gc_horizon`.

Rules:

1. **Staleness is safe.** A stored `pinned` or `applied` below the true value only delays horizon advance and log
   truncation (GC takes minima); only a stored value above the truth is unsafe. So updates may lag.
2. **Interval.** A flusher tick every `reader_position_update_interval` (default 60 s, jittered by ±20% per node so that
   nodes do not tick together). On a tick, for each table whose computed `(pinned, applied, bucket_map_epoch)` differs
   from the last written value, add one `set T/readers/<r>` to a `multi`; tables with no change write nothing (an idle
   table costs no writes). Chunks of at most 100 operations per `multi`.
3. **What is written.** `applied` is the node's applied position at the tick. `pinned` is the minimum pin of the
   running queries of the table at the tick, or `applied` if none. A query starting after the tick pins a position at
   least `applied` of that tick, so the stored `pinned` never exceeds a running query's pin (rule 1 holds).
4. **Urgent writes.** A waiter that depends on a reader value must not wait for an interval: when the node applies a
   log entry of `ALTER_METADATA`, or the bucket map reaches a new epoch (design §5.10 rebalancing), it writes that
   table's `applied` and `bucket_map_epoch` at once, as a single `set` (outside the tick). `alter_sync = 2` and the
   bucket-map wait of a rebalance therefore see the value within one Keeper round trip, not one interval.
   While the table does not use the metadata of an applied `ALTER_METADATA` yet, the written `applied` is at most the
   position of the metadata in use (rule 1: a lower value is safe), and never below `truncated_below - 1`.
5. **Shutdown and session loss.** Unregistration (`M-READER-UNREGISTER`) needs no final update. After re-registration
   the new reader node starts with the current values and a fresh "last written" state.

Cost model. Let `N` be the query nodes, `T` the tables, `a` the fraction of tables whose applied position changed in an
interval (tables receiving commits or running queries), and `Δ` the interval. The write rate is `N · T · a / Δ`
operations per second in `N / Δ · ⌈T · a / 100⌉` transactions; without batching or the change filter it would be
`N · T · c` with `c` the commit rate per table. Examples:

| `N` | `T` | `a` | `Δ` | operations/s | transactions/s |
|-----|-----|-----|-----|--------------|----------------|
| 20 | 1,000 | 0.1 | 30 s | 67 | 2 |
| 50 | 10,000 | 0.2 | 30 s | 3,333 | 17 |
| 50 | 10,000 | 0.2 | 60 s | 1,667 | 9 |
| 50 | 10,000 | 1.0 | 60 s | 8,333 | 42 |

Compared with the commit path (12 operations for a one-part insert, section 12.3), an update is one 200 B `set`; the
Keeper memory is unchanged (the nodes exist anyway). The provisional default `Δ` of `P0.7` was 30 s. `P0.9` measures the Keeper operations
capacity with the synthetic workload and sets the rule used to choose `Δ`: reader updates must stay below 10% of the
measured sustained write capacity at the target (`N`, `T`); if the 10,000-table row exceeds it, the default becomes
60 s, and beyond that the tables need separate installations, each with its own Keeper cluster (design §6, risk R3). The effect of `Δ` on
the system is bounded: log truncation and horizon advance lag by at most `Δ`, small against `old_parts_lifetime`.

**Numbers from `P0.9`** (2026-12-01, `design/keeper-capacity/report.md`). One Keeper server, `force_sync` on, 90 s of
load, operations per second:

| State | Commit mix | Mixed (10% reader updates) | Reader updates only |
|-------|------------|----------------------------|---------------------|
| 10,000 tables, 500,000 reader nodes | 8,300 | 5,700 | 25,700 |
| 100 tables, 500,000 parts | 5,400 | 7,100 | 36,000 |

The 10,000-table row at `Δ` = 30 s (3,333 operations per second) needs a capacity of 33,300, more than was sustained
at that state, so by the rule **the default `Δ` is 60 s**. At 60 s (1,667 operations per second, needing 16,700) the
row passes against the reader-only capacity and fails against the commit and mixed loads. The host was heavily shared,
so these are not capacity limits. A reader node takes about 0.57 KB of Keeper memory.

**Numbers from `P1.25`** (2026-12-24, `design/keeper-capacity/sizing.md`; dedicated machine, 500,000 parts, 10,000 tables and
500,000 reader nodes in one Keeper). The sustained write capacity with the real commit mix is 92,000 operations per second with one
server, and 68,000 with three servers on one host (measured at 100,000 parts). The 10,000-table row takes 1.8% and 2.4% of it at
`Δ` = 60 s, 3.6% and 4.9% at 30 s: **the rule passes, and the default stays 60 s**. With `a` = 1.0 at 60 s it takes 9.0% and 12.2%, so an
installation of this size where every table changes all the time needs a longer `Δ`. The writes of such a deployment fit one Keeper cluster, which is
all that an installation has (design §6).

`M-READER-UNREGISTER`, when the node stops serving the table (the table is dropped or detached on the node, or the
node shuts down):

1. `remove T/readers/<r>`.

### 10.5 `M-HORIZON-ADVANCE`

GC reads `T/gc_horizon` (`H`, version `u`), applies the log of `T` at least to `H`, sends `M-GC-PASS` with `u` (section 8.5), lists `T/readers/*`
and `T/ops/*` with their data, checks the last log entry it applied, and computes
`M = min({pinned of every reader} ∪ {pinned of every pinning operation that is not abandoned} ∪ {GC's applied
position})`. `M < H` is a violation and stops GC (design §5.9).

Operations, if `M > H`:

1. `GC-FENCE`, `PASS-MOVE`.
2. `set T/gc_horizon v<u> {position: M}`.

Only after the `set` succeeded does GC collect below `M` (section 8.6).

On failure: 1: stop the round. 2, `ZBADVERSION`: a registration in between; recompute. Unknown outcome: the version of
`T/readers`, read after `sync`, tells whether it applied (section 3.7). A late application is safe: it succeeds only if nothing
registered since version `u`, and pins only grow.

Including GC's applied position in `M` keeps `H` at or below what GC can evaluate, and applying the log up to `H` first
keeps a new GC leader from computing `M < H` after a failover (section 13).

### 10.6 Tailing and truncation detection

A node reads the log ahead: one request reads the entries `applied + 1 ... applied + w` (K14). The window `w` is 4 at the tip, doubles
while every entry is found, up to 512 entries and about 1 MB, and the rest of a group that a read ended in is read with one request.
The rules are those of an applier that reads one entry after another:

1. Entries are used only up to the first missing one. A later entry of the same answer is not used, even if it exists: after a
   truncation or a purge deleted a part of the log, or if the answer is not from one state, the entries between are unknown.
2. A group is applied as a whole, after its header and all its parts were read. The header can come from an earlier request than the
   parts, but only from the same session: entries never change, and a later read of the session sees the whole group (K1, K9) unless
   its entries were deleted. The loss of the session drops everything that was read and not applied.
3. A missing entry where a group should start means the tip, a truncation or a purge. The node sets the `exists` watch on this entry only, and then
   reads `T/snapshot`, `T/dropped` and `T/log` in the same session.
4. A missing entry inside a group means a truncation or a purge. The node makes the same check, also after a `sync`, and stops with an
   error if the log is neither truncated nor purged.
5. Every read-ahead request also reads the last entry that the node applied, when its identity is known, in the same multi-read.
   Before any new group is applied, its `czxid` and `ctime` must be unchanged. If the entry is missing or different, the whole applied
   state belongs to a lost history: the tailer enters `log_lost`, readers refuse new queries, operation owners cannot select sources,
   and waits for an applied position fail instead of succeeding on the stale position. A registration loads the published snapshot,
   removes the old reader node and registers again. On a session re-establishment, an applied state without an entry identity is
   rejected and reloaded in the same way.

As before, the check of `T/snapshot` and `T/dropped` is not repeated for every entry: an entry that was read exists in the history of the table, and
applying it is correct even if it was deleted since.

No write. Every node watches `T/snapshot` and reads it after every re-establishment of its session. If
`applied + 1 < truncated_below`, it stops serving the table, loads the snapshot, and registers again
(`M-READER-REGISTER`). By I-T1 this happens only to a node whose reader node disappeared (design §5.4). Every node
also watches `T/dropped` (an `exists` watch while it is absent, a data watch once it exists) and reads it on every
event of the `T/snapshot` watch. Against a lost watch, a node compares the `Stat` of `T/snapshot` and `T/dropped` with what it
read last, together with the existence of the next log entry and of `T/log` and the identity of the last applied entry, once per
`watch_fallback_interval_ms` (60 s), in the same multi-read. A node that finds `T/dropped` in state `purging`, or `T/snapshot` or `T/log`
missing, stops serving the table: it is being purged (section 11.4).

A lost session already makes `ReaderRegistration` refuse new queries and cancel old pins after `session_loss_query_grace`; the new
session must pass the identity check and the serving gate before `SELECT` resumes. If a test double or a lost watch hides the session
change, the next read-ahead or fallback pass still detects a changed last entry. An operation that starts after this detection reloads
or stops as section 9.2 says; one that already selected sources is stopped by `SOURCE-CHECK` or by its own source-part and fence
checks. There is no Keeper request per query or per part: the identity is one extra read in an existing tailer multi-read, or one
`CheckStat` in an operation's existing `multi`.

## 11. Supporting writes

### 11.1 Node registry (design §5.6)

`M-NODE-START`, at every process start, on every Keeper cluster the process uses; each start picks a random process
ID. If `R/nodes/<n>` does not exist:

1. `create R/nodes/<n> {incarnation: 1, process, host, role}`.
2. `create R/nodes/<n>/attempts {}`.

Otherwise, with incarnation `i` and version `v` read:

1. `set R/nodes/<n> v<v> {incarnation: i + 1, process, host, role}`.

On failure (`ZNODEEXISTS`, `ZBADVERSION`) or an unknown outcome: read the node after `sync`. Our process ID in it means
our write applied: remember its version. Another process ID with the incarnation `i` read before means that a late
heartbeat of the previous process moved the version (K12): retry with the new version. Another process ID with a
higher incarnation, or a node created meanwhile, means another process with the same node ID started concurrently:
the catalog refuses to start (a configuration error).

`M-NODE-HEARTBEAT`, every few seconds:

1. `set R/nodes/<n> v<v> {unchanged}`.

On `ZBADVERSION` or an unknown outcome: read the node after `sync`. Our process ID in it means that an earlier
heartbeat applied with its response lost: adopt the version and continue. Another process ID, or `ZNONODE` (the node
was removed), means this process is a zombie: it stops all catalog work. The `mtime` of `R/nodes/<n>` is the
heartbeat.

`M-NODE-REMOVE`, decommissioning a node, by an operator or by GC after a long absence (then with `GC-FENCE`); only
with no attempts left:

1. `remove R/nodes/<n>/attempts`.
2. `remove R/nodes/<n> v<v>`.

If the node ID is used again later, `M-NODE-START` creates the record with incarnation 1 again; operations and
assignments still owned by an earlier process are dead anyway, because their owner names another process ID
(section 8.4).

### 11.2 Leader election (design §5.16)

`M-LEADER-CANDIDATE`:

1. `create-eph-seq R/leaders/gc/candidate- {node: n, incarnation, process}`, or `T/leaders/scheduler/candidate-` for
   the scheduler.

The candidate with the lowest sequence number (parsed, K2) is the leader. Every other candidate watches its
predecessor with an `exists` watch. A leader acts only after it saw itself lowest, and every `multi` in the role
includes a `check` of its own candidate (`GC-FENCE`, `SCHED-FENCE`). A later candidate has a higher number, so a
leader stays leader while its node exists; after its session is lost the node disappears (K11), and its later
`multi`s fail. A request of the lost session that is applied late (K12) still finds the node only while the session
is not expired, and no new leader is elected before that, so leader terms never overlap. The check names the
candidate by its path: another candidate of the same process, one of its new session or one that a late candidate
create of a closed session left (K11), must not count (the model's mutants `mut_gc_fence_by_owner` and
`mut_sched_fence_by_owner`). To resign, the leader removes its candidate.

The background rounds of the scheduler do not repeat the election while nothing changed: the candidate also sets an `exists` watch on
its own node, and keeps the result until one of the two watches fires, the session changes, a `multi` of the role fails, or
the check against lost watches (section 10.6) finds that one of the two nodes is gone. An outdated result is the case of the paused
leader above: its `multi`s fail on the check of its candidate.

The P1 interim merge path (design §8.1) commits with `M-MERGE` and `M-PART-DROP` including `SCHED-FENCE`, as every
`multi` in a leader role (their operation 0): a session blip of the scheduler leader aborts its in-flight interim
merges. Workers of
the merge service (P2) are not leaders, so their commits carry no leader fence; their leases are assignments
(section 11.5).

### 11.3 `M-BOOTSTRAP`

Once per Keeper cluster, by any node, idempotent:

1. `create-if-absent /clickhouse {}`, `create-if-absent R {}`.
2. `create R/cluster_id {cluster: random UUID}`.
3. `create R/gc_generation {generation: 0}`.
4. `create R/gc {}`, `create R/gc/clock {}`, `create R/gc/released {}`, `create R/leaders {}`,
   `create R/leaders/gc {}`, `create R/nodes {}`, `create R/blobsets {}`, `create R/backups {}`, `create R/tables {}`.

`ZNODEEXISTS` at operation 2: already bootstrapped.

### 11.4 Table lifecycle (design §5.12)

`M-TABLE-CREATE`, by the first node that executes the `CREATE` entry of the `Replicated` database for UUID `<t>`:

1. `create T {catalog_format}`.
2. `create T/metadata {full metadata}` (metadata version 0): the table metadata, the columns, and the definition of the
   table, from which a node composes the stub of a `Replicated` database (design §5.12, `P1.19`; appendix A).
3. `create T/layout_version {}`, `create T/mutation_fence {}`, `create T/table_fence {}`.
4. `create T/log {}`, then `create-seq T/log/entry- {CREATE_TABLE ...}`, which gets sequence number 0 (K2: a new
   parent, its first child).
5. `create T/snapshot {position: 0, root: none, checksum: none, truncated_below: 0}`,
   `create T/gc_horizon {position: 0}`.
6. `create T/parts {}`, `T/fences`, `T/patch_fences`, `T/dedup`, `T/readers`, `T/attachments`, `T/ops`, `T/merges`,
   `T/merges/queue`, `T/leaders`, `T/leaders/scheduler`.
7. `create T/bucket_map {epoch: 1, map}`: the initial map, every bucket on the single shard `all` with no replica list
   (served by every query node until the first rebalance names shards). For a table with `shared_bucket_map = <name>`
   instead `check R/bucket_maps/<name>` (exists; created by `M-BUCKET-MAP-SHARED-CREATE` before this `multi`) and
   `create T/bucket_map {shared: <name>, bucket_count}`.

On failure: 1, `ZNODEEXISTS`: another node (or an earlier attempt) initialized the catalog. Attach to it; never
initialize it again.

**Attachment owners.** `<owner>` is the escaped identity of a logical database: the Keeper name and path of a
`Replicated` database, shared by all its replicas, or the UUID of another database. The owner persists while its server is
stopped. It is registered by the creation of a table, and, except in a `Replicated` database, by each activation of a table
that its database has. With `a` the data version of `T/attachments`, and `x` the version of `T/dropped` if it exists, the
attach part of `M-TABLE-CREATE` is:

1. If the owner already exists: nothing. If `T/attachments` does not exist, the catalog predates this registry: nothing
   is written, and automatic last-replica database-drop cleanup is forbidden for this catalog.
2. Read `T/attachments` and `T/dropped` after `sync`. A `dropped` or `purging` state refuses the attachment. Then, for a
   `Replicated` database, `sync` and check that this replica of the database exists; if not, refuse. A query also checks that
   no other replica has given up waiting for it (the node `try` of its DDL entry exists), after which later queries run.
3. `set T/attachments v<a> {unchanged}`; `create T/attachments/<owner> {catalog_format}`; and either
   `check T/dropped v<x>` when its state is `live`, or `check-not-exists T/dropped` when it is absent.

`ZNODEEXISTS` on the owner means another replica of the same logical database registered it and is success. A version
conflict is re-read and evaluated again. The same-value `set` serializes registration with the last-user drop below;
the check of `T/dropped` prevents registration after the drop won that race. An unknown outcome is resolved by reading
the owner and `T/dropped` after `sync`.

**Owners of a `Replicated` database.** Any node can remove the last replica of such a database while a server that has its
tables is stopped, and the cleanup below removes the owner. A server that registered it again would leave an owner that
nothing removes, and the catalog would never be dropped. Therefore only two operations register the owner:

- the initial `CREATE TABLE` or `ATTACH TABLE` query, before it commits the table to the database, and after it has recorded
  the catalog (below);
- `SYSTEM RESTORE DATABASE REPLICA`, after it has created the database and this replica in Keeper, for each table that the
  database has there, attached or detached `PERMANENTLY`. In step 2 it also refuses while another replica of the database has its `active` node: that replica can
  execute a `DROP TABLE`, which removes the owner before it commits to the database. A replica creates this node after its
  own restore, before it executes queries, so replicas that are restored at once all register.

Every other load of a table of the database (a server start, `ATTACH DATABASE`, the execution of a DDL entry on another
replica, the recovery of a lost replica) only reads `T/attachments/<owner>` and `T/dropped` after `sync`. If the owner is
missing, or the state is not `live`, the table is not activated.

The check in step 2 is not in the `multi`, because the database can be in another Keeper. It is made after the read of `a`,
and every `M-TABLE-DROP` for the owner changes `a`, also if the owner is absent. If the replica is removed after the check,
the cleanup runs later still: either it finds the owner, or it makes the `multi` of step 3 fail, and the next check refuses.

**Catalogs without a stub.** The cleanup below must find every catalog that can have the owner. The database has a stub
`<z>/metadata/<table>` only for a table that is committed and attached, `<z>` being its `<zookeeper_path>`. For every other
such catalog it has a record `<z>/catalogs_without_stub/<t>`. The value is the reason, one of:

- `uncommitted`: the initial `CREATE TABLE` or `ATTACH TABLE` query creates it before the catalog and the owner, in one `multi`
  with checks of this replica and of the node `try` of its DDL entry. The metadata transaction that creates the stub removes
  the record. If the query fails, or its outcome is unknown, the record stays, and the catalog lives until the database is
  dropped;
- `detached`: the metadata transaction of `DETACH TABLE PERMANENTLY` removes the stub and creates the record. The table can be
  attached again, so the database stays an owner. `SYSTEM RESTORE DATABASE REPLICA` creates these records again from the
  tables of its replica;
- `replaced`: the metadata transaction of `CREATE OR REPLACE TABLE` creates the record of the table that it replaces. The query
  removes it after the owner. If the outcome of the transaction is unknown, the query drops neither table.

All of these writes check a replica of the database, so none of them can follow the removal of the last one, and no `multi`
covers the database and the catalog. A record whose catalog does not have the owner does no harm: step 3 below finds nothing
to remove. If the last replica is removed after a query has recorded the catalog and before it creates it, an empty catalog
without an owner can stay. A table that was detached `PERMANENTLY` before these records existed has none.

**Databases without a DDL log.** The owner is the UUID of the database, and only the server that has the database writes it.
`DROP DATABASE` issues the drop below, with an empty `e`, for each loaded table as `DROP TABLE` does, and then for the catalogs
that the database can own without a loaded table:

- of every detached table, `PERMANENTLY` or not: its definition is still in the metadata directory of the database;
- of a `CREATE TABLE` or `ATTACH TABLE` that failed after it had registered the owner: the query writes a local record with the
  UUIDs of the database and the table before it creates the catalog, and removes the record once the database has the table.

It does so under the exclusive DDL lock of the database, after the last loaded table is dropped and before the metadata of the
database is removed. As in step 3 below, the owner is always removed, also from a catalog that stays `live` by the entry of an
`UNDROP TABLE`, and a legacy catalog without `T/attachments` stays `live`. If Keeper is not available, the statement fails, the
database stays with its detached tables, and the next `DROP DATABASE` goes on: a catalog that is dropped already is left as it
is. A database that has no such catalogs does not need Keeper to be dropped.

An attachment moves between logical databases in one `multi`: `set T/attachments v<a> {unchanged}`, create the
destination owner if it is absent, remove the source owner, and apply the same `T/dropped` check as registration.
Destination creation precedes source removal, so no interval has no owner. If the source is absent and the destination
exists, the move is already done; if neither exists, it fails with `UNKNOWN_TABLE`. A completed move is idempotent,
and a failed or unknown outcome is re-read before deciding again.

`T/dropped` is written by every node that executes a `DROP TABLE` or `UNDROP TABLE` entry of the `Replicated`
database, and nodes execute those entries at different times. Its `entry` field names the database log entry that set
the state, so that a node that lags behind does not undo a later entry. Entries are compared by their parsed sequence
number. A `DROP TABLE` or `UNDROP TABLE` in a database without a DDL log writes an empty `entry`, which an entry of a
log replaces and which never replaces one (fail closed); an `entry` that does not parse is never newer. A drop local
to one replica that is not the last, the recovery of a lost replica, or a shutdown never writes `T/dropped` and never
removes the attachment owner (`P1.19`). Recovery drops a shared table locally instead of moving it to the broken-tables
database, so the replicated database's shared owner remains. When the last replica is removed,
`DatabaseReplicated::drop` and `dropReplica` clean up the database:

1. In one `multi`: `set <z> v<read> DROPPED`, `remove <z>/replicas`, which fails while a replica is left, and
   `create <z>/tombstone-<random UUID>`. If `<z>` is `DROPPED` already, take the tombstone that is there. The root rejects a
   new database at the same Keeper path until step 4 has finished.
2. Collect the UUIDs of the `SharedCatalogMergeTree` stubs from `<z>/metadata`, and those of `<z>/catalogs_without_stub`.
3. Issue the drop below for each of these catalogs, with an empty `e`. Between its reads and its `multi`, `sync` and check
   that the tombstone exists; if not, stop.
4. Remove everything else below `<z>` in batches, each with `check <z>/tombstone-<UUID>`, then the tombstone and `<z>` in one
   `multi`. If the tombstone is gone, stop.

`SYSTEM DROP DATABASE REPLICA` repeats the cleanup when a previous attempt failed, even though the original replica node no
longer exists, and any number of cleanups may run at once. A cleanup that finds the tombstone gone was overtaken: another
one has finished, and `<z>` may belong to a new database, which has the same attachment owner. The removals of step 4 check
the tombstone themselves. Those of step 3 cannot, because `<z>` may be in another Keeper than the catalog, and need not:
a cleanup removes the tombstone only after no catalog of the database has its owner, so a new database that has the owner
registered it after the tombstone was seen, and changed the version `a` of `T/attachments` that was read before. For the
same reason step 3 also removes the owner from a catalog that stays `live` by the entry of an `UNDROP TABLE`, with
`set T/attachments v<a> {unchanged}` and `check T/dropped v<x>`, and writes these two also if the owner is absent.

The replica that is dropped can be overtaken in the same way before step 1. It removes `<z>/replicas/<replica>` only if the
`czxid` is that of the node it marked `DROPPED`, with the version of that node, and starts step 1 only if the `czxid` of `<z>`
is that of the database it read first. The `multi` that marks the replica checks the `czxid` too, as the one that removes the node
does. A `DROP DATABASE` that finds its replica gone, or the node of a replica of another database there, does not touch that node: it
repeats steps 2 to 4 if `<z>` is still `DROPPED` with a tombstone, and drops the local database.

With `x` the version read:

`M-TABLE-DROP`, executing `DROP TABLE` entry `e` for attachment owner `o`:

1. Read `T/attachments` after `sync`, with its data version `a` and children. If another owner remains after `o` is
   excluded: `set T/attachments v<a> {unchanged}` and `remove T/attachments/<o>` in one `multi`; do not write
   `T/dropped`. If `<o>` is already absent, only the `set`: it makes a registration of `<o>` that read `a` fail.
2. If `o` is the only owner: in the same `multi`, `set T/attachments v<a> {unchanged}`, `remove T/attachments/<o>`,
   and either `create T/dropped {state: dropped, entry: e}` if it does not exist, or `set T/dropped v<x>
   {state: dropped, entry: e}` if it exists with an `entry` below `e`. Otherwise (this entry or a later one was
   applied): nothing. The first operation is omitted if `<o>` was already absent, but its version guard still applies.
3. On `ZNODEEXISTS` or `ZBADVERSION`, another attachment or lifecycle write raced the decision: re-read and decide
   again. On an unknown outcome, read `T/attachments` and `T/dropped` after `sync` and decide again. The attachment
   version guard means that a registration which applies after the decision makes this write fail; if this write
   applies first, that registration fails its own version guard and then sees `T/dropped`.
4. For an explicit `DROP TABLE` of a legacy catalog without `T/attachments`, only the `T/dropped` operation above
   applies, as before this registry. Automatic cleanup by the last database replica leaves such a legacy catalog live:
   its complete owner set is unknown.

`M-TABLE-UNDROP`, executing `UNDROP TABLE` entry `e`, with `state: dropped` and an `entry` below `e`:

1. `set T/dropped v<x> {state: live, entry: e}`.
2. When the table is activated again, register its attachment owner as above before it serves.

On failure (`ZNODEEXISTS`, `ZBADVERSION`): another node wrote it meanwhile; re-read and re-evaluate. `UNDROP` fails if
the state is `purging`.

`M-TABLE-PURGE`, by GC, once `T/dropped` has `state: dropped` and its `mtime` is older than
`database_atomic_delay_before_drop_table_sec` in Keeper time. Every `multi` includes `GC-FENCE`. After step 1, every `multi`
also includes `PURGE-CHECK(E)` immediately after that fence, including the `M-SNAPSHOT-PUBLISH`, `M-LOG-DELETE`,
`M-GC-OP-ABANDON`, `M-GC-OP-CLEANUP`, backup-deletion, `M-GC-COLLECT-PART`, `M-GC-DELETE`, `M-GC-REMOVE-BLOBSET`, and
subtree-removal requests issued for the purge. A failed `PURGE-CHECK` ends the round like a failed `GC-FENCE`.

1. Point of no return: `set T/dropped v<x> {state: purging, entry}`. Its `SetResponse` supplies `E = (x + 1, mzxid, mtime)`.
   If the request's outcome is unknown, the read that resolves it supplies `E`. A round that finds the table already `purging`
   reads `E` before its first purge write. `ZBADVERSION`: an `UNDROP` (or a later `DROP`) in between; re-read.
2. No more commits: apply `T/log` to its tip and publish a snapshot at the tip (`M-SNAPSHOT-PUBLISH`), so that the
   snapshot and the records under `T/parts` describe every part even after the log is gone; then remove the entries
   (`M-LOG-DELETE`; `truncated_below` stays as it is, because no node may load a table that is purged) and
   `remove T/log`. `ZNOTEMPTY`: a lagging node committed meanwhile; apply the new entries, publish again, remove them,
   retry. Once `T/log` is gone every commit fails, because each creates a log entry (`ZNONODE`), and so does every
   `M-OP-PIN` (operation 6).
3. Operations: list `T/ops/*` after step 2, then `M-GC-OP-ABANDON` and `M-GC-OP-CLEANUP` for every operation listed;
   no operation can start afterwards (step 2). Remove every `T/merges/queue/*`.
4. Parts: `M-GC-COLLECT-PART` for every part of the final state (active, detached, pending removal), without the
   horizon condition: the table is dropped. This is the one exception to I-H2: a node that has not executed the
   `DROP TABLE` entry yet may still run queries on the table; it stops serving when it sees the purge (section 10.6),
   and a query that reads a collected blob gets a retryable exception.
5. `M-GC-DELETE` for their blobsets; blobsets shared with other tables stay referenced.
6. The rest of the subtree, including `T/readers/*` of lagging nodes, with `REMOVE_RECURSIVE` where available; check the fence and
   `PURGE-CHECK` before writing the tombstone of the table (section 8.7), then delete the snapshots of the table in the meta store;
   finally `T`. `T/dropped` and `T/metadata` go last, with `T` in one `multi`: a later
   round needs them to resume the purge and to find the disk of the snapshots. A round that finds no `T/snapshot` resumes here.

The modification identity matters because a backup taken after `DROP` and before step 1 can be restored after the lost step 1.
The restored `UNDROP` is then the same number of writes after the backup, so it can reproduce both the data version `x + 1` and the
`mzxid` of the lost purge write. Its `mtime` is different; `CheckStat` rejects the old purge atomically before any operation of that
`multi` applies. Checking only `v<x + 1>` is therefore insufficient (`mut_purge_checks_version_only`). The guard is one operation in
an existing request, not a Keeper round trip per part or per blobset.

A replica that replays the `CREATE` entry after the purge initializes an empty catalog for the UUID, and the
following `DROP` entry purges it again. This is harmless.

### 11.5 Merge assignments (design §8.2–§8.4)

Data of `T/merges/queue/assignment-<seq>`: `type` (`MERGE`, `MUTATE`, `TTL`, `DROP_PATCHES`, and since `P5.7`, format version 3, `DROP_EMPTY_PARTS` and `DROP_EXPIRED_PARTS`), source part UUIDs, the UUIDs of
the patch parts to apply and the data version of the result (`P2.8`, section 7.2), basis position,
range fence state of the partition, `table_fence` version, layout version, mutation version (`MUTATE`), priority,
estimated size, `owner` (none, or node ID, incarnation, process ID, attempt), `blobset`, attempt count, last
exception, not-before time. Its data version is the lease version `x`.

`M-ASSIGN`, by the scheduler (and in `merges_executor = 'service'`, by a query node executing `OPTIMIZE`, checking the
current `merge_worker` scheduler leader's candidate):

1. `SCHED-FENCE`.
2. `set T/merges/queue v<y> {}`, where `y` is the version of the node as of the listing of the queue that the assignments
   were planned against (`P2.8`). The children and the version are read by one request.
3. `create-seq T/merges/queue/assignment- {...}`, possibly several.

On failure: 2, `ZBADVERSION`: another planner assigned after the listing. Nothing is assigned; list the queue and plan again.

A listing that found the queue empty holds for later rounds while the version `y` is the same, because only `M-ASSIGN` adds children.
The scheduler and the workers therefore do not list an empty queue again until the children watch of `T/merges/queue` fires, the
session changes, or the check against lost watches finds another version. Operation 2 catches an outdated listing.

If overlapping sources are assigned twice nevertheless (a repeated `M-ASSIGN` after an unknown outcome), `MergeScheduler` cancels
the later unclaimed duplicate (`M-CANCEL`), and `M-MERGE`'s `remove T/parts/<uuid> v0` ensures at most one commits.

`M-CLAIM`, by a worker:

1. `set T/merges/queue/<a> v<x> {owner: (n, incarnation, process, attempt), blobset: b}`.
2. The operations of `M-INTENT` for `b`; none for an assignment that writes no data (`DROP_EXPIRED_PARTS`, `DROP_PATCHES`, `DROP_EMPTY_PARTS`).

On failure: 1, `ZBADVERSION` or `ZNONODE`: claimed by another worker, reassigned, or cancelled; skip it. During the
resolution of an unknown outcome this applies only after section 3.7 ruled out that the lost claim applied.

`M-RELEASE`, by a worker that gives up after an exception, and by the self-cleanup of section 8.3:

1. `set T/merges/queue/<a> v<x'> {owner: none, attempts + 1, last exception, not before}`.
2. The operations of `M-ABANDON-OWN(b)`, only while `b` is `writing` (read after `sync`; none for an assignment that
   writes no data).

On failure: 1, `ZBADVERSION` or `ZNONODE`: reassigned or cancelled meanwhile; issue `M-ABANDON-OWN(b)` alone. 2,
`ZBADVERSION`: `b` was abandoned meanwhile (by GC or by the self-cleanup); issue operation 1 alone.

`M-REASSIGN`, by the scheduler, for an assignment whose owner is dead (section 8.4):

1. `SCHED-FENCE`.
2. `set T/merges/queue/<a> v<x> {owner: none, attempts + 1}`.

The old attempt's blobset is abandoned by GC; the old owner can still commit (section 7.2).

`M-CANCEL`, by the scheduler (sources no longer active, a killed mutation, an assignment that failed
`max_merge_attempts` times):

1. `SCHED-FENCE`.
2. `remove T/merges/queue/<a> v<x>`.

A commit removes its own assignment (`M-MERGE`, `M-PART-DROP`).

Implemented by `assignMerges`, `claimMergeAssignment`, `releaseMergeClaim`, `reassignMergeAssignment`, and
`cancelMergeAssignment` (`src/Storages/MergeTree/SharedCatalog/MergeAssignment.cpp`, `P2.2`). An unknown outcome of
`M-CLAIM` is resolved by reading the assignment: this owner and blobset in it means applied, an unchanged version means
not applied. The self-cleanup of section 8.3 releases the claims of its node, incarnation, and process that the process
does not track (`OwnerSelfCleanup`).

`P2.3` (`MergeWorker`, `src/Storages/MergeTree/SharedCatalog/MergeWorker.cpp`): `M-REASSIGN` judges owners by the full
verdict of section 8.4, the heartbeat included: the scheduler reads the `mtime` of `R/gc/clock` (the Keeper time of the
last `M-GC-CLOCK`) once per round and uses `blobset_owner_timeout`, the timeout after which GC abandons the claim's
blobset (`M-GC-ABANDON`) anyway. A worker of the merge service (`merges_executor = 'service'`) commits `M-MERGE`
without operation 0, as section 11.2 says. While it executes, a worker reads its assignment every few seconds and stops
its merge once the assignment no longer names its owner and blobset; that read only saves work, the commit stays guarded
by operations 1 and 4 of section 7.2. No write is added or changed.

### 11.6 `M-DEDUP-CLEANUP` (design §5.11)

By GC, in the pass over a table, per partition: a hash is kept if it is one of the last `replicated_deduplication_window` hashes (in
the order of `czxid`) and it is younger than `replicated_deduplication_window_seconds` in Keeper time (`M-GC-CLOCK`). The windows are
those of `T/metadata`. GC may be late: it lists a partition again only when it has 1% more hashes than the window, or when its oldest
hash is older than the window by 1/60 of it, and a table without changes waits for its next complete pass.

1. `GC-FENCE`, `PASS-CHECK`.
2. `remove T/dedup/<q>/<h>` for every other hash of the batch.

`ZNONODE`: removed meanwhile, by an attempt whose response was lost or by `M-DEDUP-CLEAR`; retry without it. For an empty partition:
`GC-FENCE`, `PASS-CHECK`, `remove T/dedup/<q>`; `ZNOTEMPTY` means a new hash appeared, and the node stays. A late copy of a batch
can remove only the hashes it names. One of them exists again only if `M-DEDUP-CLEAR` (of a range drop, a detach, or a move) removed it and
the same data was inserted once more, all in one round of GC; that hash is then forgotten early, as if it had left the window.
Nothing else depends on deduplication nodes: outcome resolution uses the blobset (section 3.6).

`M-DEDUP-CLEAR`, by the issuer of `M-DROP-RANGE` (and of `M-OP-COMMIT-REPLACE`, `M-ATTACH-COPY` with a drop) right
after its commit, and by an `M-DETACH` of a whole partition and an `M-OP-COMMIT-MOVE`: `ReplicatedMergeTree` clears the deduplication blocks of a
dropped partition (`StorageReplicatedMergeTree::clearBlocksInPartition`), so that the same data can be inserted
again. For each dropped partition `q`, the issuer lists `T/dedup/<q>` with stats and removes, in batches, every hash
whose `czxid` is below the `czxid` of the drop's header (the hashes of parts committed before the drop; `czxid` order is
Raft order within one Keeper history). For `M-DETACH` and `M-OP-COMMIT-MOVE` the bound is lower: the highest `czxid` of the hashes listed before
the command's first basis `P0`. A range drop removes every row committed before its header, but a detach or a move leaves the inserts
between `P0` and its header active (section 7.4), and a retry of one of them must stay deduplicated:

1. `remove T/dedup/<q>/<h>` for every such hash of the batch.

`ZNONODE`: removed meanwhile (by the window cleanup); retry without it. If the issuer dies first, GC does the same when
it collects the covered parts, with `GC-FENCE` in each `multi`. If the header was truncated meanwhile (section 10.2), GC takes
as the bound of `q` the higher `mzxid` of `T/table_fence` and `T/fences/<q>`. The drop's `multi` set one of them, and only range
drops set them, so the bound is the `zxid` of this drop or of a later one of `q`, which removes the hashes created before it
too. Until the hashes are gone, an identical insert into
the dropped partition is deduplicated; `ReplicatedMergeTree`, which clears before committing the drop, has the
symmetric window.

### 11.7 `M-BUCKET-MAP` (design §7.3, §7.5)

1. `set M v<x> {epoch: e + 1, change_id, shards, assignment}`, where `M` is `T/bucket_map` for a table with its own map and
   `R/bucket_maps/<name>` for a shared map (one write changes the map of every table that uses it). The new map keeps
   `bucket_count`. `change_id` is a new random UUID per issue: it identifies the write, so that an unknown outcome is
   decided by the map it writes (section 3.7), even when a concurrent rebalance wrote the same assignment.

Issued by the coordinator of `SYSTEM REBALANCE` (`P4.6`). `ZBADVERSION`: a concurrent rebalance; fail. No preparation is needed before it: a bucket is
a range of the hash of the sharding key, a part can have rows of every bucket, and every registered reader has the metadata of all active parts, so
any reader can read any bucket (design §7.6). Implemented by `commitBucketMap` (`src/Storages/MergeTree/SharedCatalog/BucketMap.cpp`).

A node publishes in `T/readers/<r>` (`bucket_map_epoch`, section 10.4) the oldest epoch any of its running queries
on the table still uses, or the current epoch if none. It only grows: queries take the current map, and a node never
installs a lower epoch. An urgent `M-READER-UPDATE` (10.4.1, rule 4) follows when the published value changes because
the map reached a new epoch. A shard is stopped only when the minimum `bucket_map_epoch` over `readers/*` of every
table that uses the map is at least the epoch of the map without it; a reader with epoch 0 holds it back.

### 11.8 `M-BUCKET-MAP-SHARED-CREATE` (design §7.3, `P4.3`)

By the node that executes the `CREATE` of a table with `shared_bucket_map = <name>`, before `M-TABLE-CREATE`:

1. `create R/bucket_maps {}` if absent; `ZNODEEXISTS`: done.
2. `create R/bucket_maps/<name> {epoch: 1, initial map for bucket_count}`; `ZNODEEXISTS`: another table created it.

Then read `R/bucket_maps/<name>`: a `bucket_count` other than the table's refuses the `CREATE` (`BAD_ARGUMENTS`),
because tables that share a map must have the same buckets. Each step is idempotent, so an unknown outcome is
resolved by issuing it again. Implemented by `ensureSharedBucketMap`; the `check` of `M-TABLE-CREATE` step 7 makes
the reference fail if the map is absent, and since shared maps are never removed, a reference never dangles. A reader
of a reference whose `bucket_count` differs from the shared map fails closed (`CORRUPTED_DATA`).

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
| §5.3, §5.5 | detached parts keep their records and references; `DETACH PART` / `ATTACH PART` as catalog operations | `M-DETACH`, `M-DROP-DETACHED`, `M-ATTACH-DETACHED` |
| §5.5 | every commit that consumes parts checks fences | I-FENCE |
| §5.5 | defense in depth when applying | 5.3 |
| §5.6 | state machine | 8.1 |
| §5.6 | intent: blobset and `refs` in one `multi` | `M-INTENT`, `M-CLAIM` |
| §5.6 | owner liveness by node heartbeat and incarnation, in Keeper time | 8.4, `M-NODE-START`, `M-NODE-HEARTBEAT`, `M-GC-CLOCK` |
| §5.6 | R1, R2, R3 | section 6 |
| §5.6 | GC steps 1, 2, 3, 4 | `M-GC-COLLECT-PART`; `M-GC-DELETE`, `M-GC-REMOVE-BLOBSET`; `M-GC-ABANDON`; `M-GC-ORPHAN-RECHECK` |
| §5.6 | `sync` before orphan checks; tombstones; two-phase deletion; latch | 8.7, 8.9, `M-GC-LATCH` |
| §5.6 | `cluster_id`, `gc_generation`, snapshot-position check | 8.5, `M-GC-GENERATION` |
| §5.6 | a round that goes on in a restored Keeper | 8.5, `M-GC-PASS`, I-PASS |
| §5.7 | pin through the horizon protocol | `M-OP-PIN` |
| §5.7 | references in batches, `CREATE_IF_NOT_EXISTS` on retry, no source check | `M-OP-REF` |
| §5.7 | final commit of `ATTACH` / `REPLACE PARTITION FROM`; references and record removed last | `M-OP-COMMIT-ATTACH`, `M-OP-COMMIT-REPLACE`, `M-OP-RELEASE`, `M-OP-FINISH` |
| §5.7 | `MOVE PARTITION TO TABLE`: both tables change in one `multi` | `M-OP-COMMIT-MOVE`, I-MOVE |
| §5.7 | `BACKUP`: in-place conversion to `backup-<id>`; copying | `M-OP-BACKUP-CONVERT`, `M-BACKUP-ACTIVATE`; `M-OP-DONE` |
| §5.7 | zombie owner; an operation that fails | `M-GC-OP-ABANDON`, `M-GC-OP-CLEANUP`, `M-OP-ABANDON-OWN`, I-OP |
| §5.8 | validated snapshot, pointer updated by versioned `set` | `M-SNAPSHOT-PUBLISH` |
| §5.8 | log retention `T = min(...)`, versioned `set`, then deletion | `M-TRUNCATE`, `M-LOG-DELETE` |
| §5.8 | starting node registers with `gc_horizon` and `snapshot` in one `multi` | `M-READER-REGISTER` |
| §5.8 | serving gate | 10.3 |
| §5.9 | reader node content | 4.2, `M-READER-UPDATE` |
| §5.9 | advancing the horizon | `M-GC-PASS`, `M-HORIZON-ADVANCE` |
| §5.9 | registering a reader or an operation | `M-READER-REGISTER`, `M-OP-PIN` |
| §5.9 | pins only rise | `M-READER-UPDATE` |
| §5.9 | session loss: re-registration | `M-READER-REGISTER` |
| §9.1 | `MUTATION` group; `MUTATE` assignments; reuse of source blobsets | `M-MUTATION`, `M-KILL-MUTATION`, `M-ASSIGN`, `M-MERGE` |
| §9.2 | `ALTER_METADATA` with full metadata; versioned `set` of `metadata`; layout and mutation fence bumps | `M-ALTER` |
| §9.2 | `alter_sync = 2` | 7.10 |
| §9.2 | inserts and merges check `layout_version` | `M-INSERT`, `M-MERGE`, I-LAYOUT |
| §9.3 | patch fences, `mutation_fence`, range fences | `M-PATCH`, `PATCH-FENCE-BUMP`, I-PATCH |
| §9.3 | range drops cover patch partitions | 5.3 |
| §9.3 | merges of patch parts check the base partition's fence | `FENCE-CHECK` (3.4) |

Writes defined elsewhere in the design: §5.11 (`M-INSERT`, `M-DEDUP-CLEANUP`, `M-DEDUP-CLEAR`), §5.12 (section 11.4),
§5.14 (section 9.7, `M-OP-START`, `M-RESTORE-ATTACH`, `M-ATTACH-COPY`), §5.16 (section 11.2, `GC-FENCE`,
`SCHED-FENCE`), §7.3 and §7.5 (`M-BUCKET-MAP`), §8.2–§8.4 (section 11.5).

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
| `M-MERGE` | `10 + k + m + |R|`, `m`: applied patch parts (one more in the P1 interim path) | merge of 5 parts: 15 (19 with its claim) |
| `M-PART-DROP` | `|Q| + k + 3` with an assignment, `|Q| + k + 2` without | one part: 4 or 5 |
| `M-DROP-RANGE` | `|Q| + 1` to `2|Q| + 1` | one partition: 2, or 3 the first time |
| `M-MUTATION` | 3 | 3 |
| `M-ALTER` | 2 or 4 | |
| `M-PATCH`, one partition | 11 or 12 | 11 |
| `M-READER-REGISTER` | 3 | 3 |
| `M-OP-PIN` | 5, or 7 for an in-place backup | |
| `M-OP-REF` | `2 + |B_k|` | |
| `M-OP-BACKUP-CONVERT`, `M-BACKUP-RELEASE` | `3 + 2|B_k|`, `3 + |B_k|` | |
| `M-OP-COMMIT-ATTACH`, `M-OP-COMMIT-REPLACE` | `7 + |Q| + 3k + Σ|B_s|`, up to `|Q|` more | one part of one blobset: 12 |
| `M-OP-COMMIT-MOVE` | `11 + |Q_t| + 4k + Σ|B_s|`, one more for the first patch fence | one part of one blobset: 17 |
| `M-ATTACH-COPY`, `M-RESTORE-ATTACH` of a restore | as an insert of the same parts, plus the guard, the `check` of the backup, and one reference per source blobset | |
| `M-READER-UPDATE` | 1 per table | batched by `P0.7` |
| `M-GC-PASS`, `M-HORIZON-ADVANCE`, `M-TRUNCATE`, `M-SNAPSHOT-PUBLISH` | 5 each | |
| `M-GC-COLLECT-PART` | `5 + |blobsets|` at most | 6–7 |
| `M-GC-DELETE`, `M-GC-ABANDON` | 5 | |
| `M-GC-REMOVE-BLOBSET` | 4 or 5 | |
| `M-NODE-HEARTBEAT` | 1 | |

## 13. Changes to the design

Applied to `design/clickhouse-on-ceph.md` in the same change (revision 7, design §13). None of them removes or relaxes
a commit check, a fence, rule R1, or the GC horizon protocol of revision 6; items 1, 7, 8, 20, 21, and 24 add checks.

1. **Part records are removed and set with expected version 0.** Design §5.5 had merges `remove parts/<uuid>` without
   a version. `DETACH` does not bump range fences, so a merge could consume a part detached concurrently and bring its
   rows back. Active records are always at version 0 and detached ones at 1 (I-PART), so consumption is
   `remove ... v0` and detach is `set ... v0`.
2. **`DROP PART` of a part merged meanwhile raises an exception** instead of being "retried against the merged part",
   which would drop rows that were not asked for (design §5.5). TTL drops are recomputed by the scheduler, as before.
3. **Owner abandonment** (`M-ABANDON-OWN`): the owner moves its own `writing` blobset to `abandoned` with the same R1
   rule. Design §5.5 already said "the attempt's blobset is abandoned" on a duplicate without saying how; it is also
   how an unknown outcome becomes definitive (section 3.6), and how a process's self-cleanup ends lost intents (section
   8.3). An owner ends every attempt with a commit or this abandonment (section 3.5).
4. **Attempt index `nodes/<node_id>/attempts/<blobset_uuid>`**, so that GC finds unfinished and abandoned attempts
   without listing every blobset of the Keeper cluster (design §5.6, step 3, did not say how they are found).
5. **Batch records `ops/<op_id>/batches/<k>`, backup records `backups/<backup_id>`, and release records
   `gc/released/<release_id>`**, each created in the same `multi` as the references it lists or releases, so that GC
   can remove the references of an abandoned operation or a deleted backup, and revisits the blobsets whose references
   an owner released (design §5.7 did not say how GC finds them).
6. **The final commit of an operation sets its record to `committed`** instead of only checking it: a one-shot guard
   for outcome resolution. The operation still pins until its record is removed, as in revision 6.
7. **`GC-FENCE` includes the round's `gc_generation` version and the absence of the latch**, besides the leader's
   candidate: a latch set by an operator, or a Keeper restored to an older generation, stops even a round in progress.
8. **`MUTATION` checks the `metadata` version** of its basis: commands are validated against exactly that metadata.
9. **Conversion commands of a layout-changing `ALTER` are in its `ALTER_METADATA` group**, not in a separate `MUTATION`
   group: a node must never apply a new layout without its conversion. Such a conversion cannot be killed.
10. **Log group types `CREATE_TABLE`, `KILL_MUTATION`, `DROP_DETACHED` added**, and a `commit_id` in every header.
    Every log starts with `CREATE_TABLE` at sequence number 0, so position 0 is defined without a snapshot object and
    the initial `snapshot` pointer needs no meta store write. `KILL MUTATION` and `DROP DETACHED` need log entries
    because the applied state contains pending mutations and detached parts.
11. **The GC horizon includes GC's own applied position, and GC applies the log up to `H` before advancing**: a new
    GC leader with a lower applied position would otherwise compute `M < H` and stop on the assertion of design §5.9.
12. **Re-registration after a session loss is the same `multi` as the start**, including the `snapshot` pointer, and
    reader IDs are unique per registration.
13. **Insert blocks larger than `max_parts_per_commit` are split** into commits with one blobset each; design §5.5
    capped the commit without saying what happens to a larger block. `max_partitions_per_insert_block` can be raised above the cap.
14. **Deduplication nodes**: their partition node is created with `CREATE_IF_NOT_EXISTS` in the insert's `multi`;
    their data names the blobset and part.
15. **`DROP TABLE` and `UNDROP TABLE` write the state of `dropped`, tagged with their database log entry**, so that a
    node executing an older entry late does not undo a newer one; the purge has a point of no return
    (`state: purging`, after which `UNDROP` fails), publishes a final snapshot, and removes `log/` before the parts, so
    that a lagging node cannot commit into a table being purged (design §5.12 did not order these steps).
16. **Keeper time is the clock of the receiving Keeper server** (K10), not the leader's; liveness comparisons include
    the clock offset between Keeper servers. Only hygiene depends on it.
17. **An orphan needs a tombstone** (section 8.9, `P1.16`): the orphan scan deletes an object only if GC recorded in the
    meta store that it ended the blobset, not because the blobset node is absent. **`gc_state` in the meta store is named by configuration, one per catalog root**, not by `cluster_id`, so that a
    replaced Keeper finds the old state.
18. **Range drops clear the deduplication nodes of the dropped partitions** (`M-DEDUP-CLEAR`), as
    `ReplicatedMergeTree` does, so that the same data can be inserted again after `DROP PARTITION` (design §5.11 did not
    say).
19. **Restores and copies across Keeper clusters are guarded by an operation record in the target table** (`restore`,
    `copy`, created by `M-OP-START`): every batch of an in-place restore and the target commit of a copy set that
    record, so no commit applies after the operation was abandoned (I-OP), and a re-issued batch is detected. An
    in-place restore also checks the layout of the restored table.
20. **The one-shot guard is the first operation of every commit after the role guards, and every write has an outcome
    resolution** (sections 3.5–3.7). With a version check before the guard, a lost `multi` applied in between made a
    re-issued `MUTATION` look like a fresh conflict and commit twice.
21. **Lightweight updates and part relocation are ordered** (I-PATCH): `DETACH` bumps the patch fences of its
    partitions and, like `ATTACH` / `REPLACE PARTITION FROM` and backups, refuses parts with unapplied patches (the rule
    of upstream `MergeTreeData::assertNoPatchesForParts`); patch parts are never detached or attached as new parts, and
    a detached part whose layout predates the last `ALTER` with conversion commands is not attached. Otherwise a
    re-attached part would no longer get an acknowledged update, or a conversion.
22. **An owner is the node ID, incarnation, and a process ID chosen at every start** (of a blobset, an operation, an
    assignment, a leader candidate), so that a heartbeat or start whose response was lost is recognized as one's own,
    and an earlier process's operations and claims stay dead if a node record
    is removed and created again.
23. **A live owner ends a failed or cancelled operation itself** (`M-OP-ABANDON-OWN`); otherwise its pin would block
    the horizon and the log retention of the source table forever.
24. **`M-OP-PIN` also does a same-value `set` of the `snapshot` pointer**, so the operation pin is serialized with log
    truncation exactly like a reader registration, which the truncation bound of design §5.8 assumed.
25. **"Removed below `H`" is defined precisely**: a part is collectable when the group that removed it ends at or
    before `H`. Every reader is pinned at or above `H` and reads only states in which such a part is already removed,
    so this is the guarantee of design §5.9, not a relaxation of it; the strict reading would never free the last
    removal of an idle table (section 8.6).

## 14. Open items

For the model (`P0.2`–`P0.4`):

- Model every write of sections 7–11 as one action with the identifiers used here, the outcome resolution of sections
  3.6–3.7 (a lost `multi` that is applied later is an adversary of design §10), and the invariants of section 6.
- Answered by `P0.3`: the pins of operations do not need to hold the log back (`M-TRUNCATE`). An operation takes its
  parts from any state at or after its pin (section 9.2), which the horizon protects; an owner whose next entry was
  deleted loads the latest snapshot, which is at or after `truncated_below` (I-T1), as a lagging owner must even with
  the pin in the bound; after the selection the operation works from its record, batches, and references, and
  resolves outcomes by its record (I-OP). The model checks both forms (`utils/scmt-model`, configurations `op_trunc`
  and `op_trunc_free`, witness `w_trunc_past_op`). This specification keeps the operations in the bound, as design
  §5.8 does, which is safe; leaving them out, together with operation 5 of `M-OP-PIN`, is a permitted simplification
  that stops long operations from holding the log back.
- Found by `P0.3`: no invariant of the model depends on two checks, which stay as written. `FENCE-CHECK(Q_t)` of
  `M-OP-COMMIT-ATTACH`: the new parts are numbered above every range drop before their group (design §5.5), and the
  operation validates nothing that a fence version protects. Operation 1 of `M-OP-RELEASE`: removing the batch
  already makes the owner's release and GC's cleanup of a batch exclusive, so the check only stops the owner early.
- Answered by `P0.4` and `P1.16`: Keeper restored to a point after the last `gc_generation` bump. The regression checks of
  section 8.5 cannot see such a restore once new commits make the log longer than the newest snapshot position again; a
  round in progress passes `GC-FENCE`, and a new round passes the checks. The orphan scan then met the objects of blobsets
  that Keeper forgot. Since `P1.16` it deletes only what has a tombstone (section 8.9), so it latches instead: the model
  (`utils/scmt-model`) passes with the restore point inside a GC round and between rounds (`restore_b`, `restore_b_idle`,
  `restore_b_zombie`), and fails without the tombstone (`mut_orphan_no_tombstone`).
- Found by `P1.16`, answered by its follow-up: a blobset that was `writing` at the restore point and that the lost history committed is
  `writing` again in the restored Keeper. Its owner's self-cleanup, or GC once the owner is dead, abandons it (sections
  8.3, 8.8), and GC deleted its objects, although the commit was acknowledged. Only a restore point after the last
  `gc_generation` bump is affected; an older one latches GC in the first round. Nothing in Keeper
  or the meta store told such an attempt from one that failed, so a defence needs a durable record of the commit outside Keeper.
  The exposed commits are those between their `M-INTENT` and their commit at the restore point: tens of milliseconds for a small
  `INSERT`, the whole duration for a long one. In every option the restored catalog does not list what was committed after the restore
  point; the question was only whether its objects stay, so that an operator can recover them.

  **Decision: option B**, by the owner of the project on 2026-12-26. Section 8.11 specifies it. The model has it (`restore_b_open` and
  `restore_b_open_*` pass, `mut_record_*` and `mut_collect_same_round` fail). The options were:
  - **Option A, the runbook rule only**: the operator creates `R/gc/latch` in the restored Keeper before it serves requests
    (`restore_latched_zombie`). It costs nothing. If the operator forgets it, GC deletes the objects of these commits
    after `blobset_owner_timeout` without any sign.
  - **Option B, a commit record**: after its commit applied and before the acknowledgement, the writer creates the object
    `commits/<b>` in the meta store. Before GC deletes the objects of an `abandoned` blobset it looks for the record; if there is
    one, Keeper was restored: `M-GC-LATCH`, and nothing is deleted. GC deletes the record together with the objects of a `deleting`
    blobset. An attempt that crashed before the record was not acknowledged, and a record never exists for a failed attempt, so without a restore it never
    latches. The runbook rule stays, as a second protection. Cost: one more PUT per commit and one small object per live blobset,
    one read per abandoned attempt, one more deletion per ended blobset.
  - **Option C, the same record written after the acknowledgement**: no latency at all, but a node that dies in the milliseconds between the two
    leaves the commit unprotected, so `restore_b_open` would still fail. The measurement gives it no advantage over B.

  Measured latency of an `INSERT` of one row (`async_insert = 0`) on the benchmark machine, everything on one host
  (2026-12-26, [report](scmt-hot-paths/README.md#commit-record)):

  | Storage | Clients | p50 without a record, ms | Added by B, ms (quartiles) | The PUT itself, p50 / p99, ms |
  |---|---:|---:|---|---|
  | MinIO | 1 | 21.7 | +0.4 (-1.0..+2.0) | 2.5 / 24.5 |
  | MinIO | 16 | 123.5 | -0.3 (-2.2..+1.0) | 3.8 / 8.2 |
  | Ceph RGW | 1 | 96.0 | -0.1 (-0.2..+0.1) | 3.8 / 5.9 |
  | Ceph RGW | 4 | 118.8 | +1.2 (+0.8..+7.0) | 5.0 / 8.6 |
  | Ceph RGW | 16 | 213.1 | -0.1 (-5.0..+15.3) | 8.9 / 23.2 |

  The PUT overlaps with work that the insert waits for anyway: its node applies the log entry and loads the new part. So the upper bound of
  the cost is the PUT itself (about 1.4 ms for a write of 64 bytes to RADOS without RGW), and it would show if that wait became shorter.
- Found by the model of the commit records, closed on 2026-12-27: a GC round that is in progress when Keeper is restored to a point inside the same
  round goes on, because `GC-FENCE` passes, with what it remembers of the table. The pass over a table (section 8.5) stops it. The
  model had one case, `restore_b_stale_horizon`: the round deletes by the horizon it remembers, above the restored `T/gc_horizon`. The work on
  it found that the same cause has more effects, each with a configuration that passes and a mutant that fails:
  - Checking the version of `T/gc_horizon` in `M-GC-COLLECT-PART` is not enough, because registrations bring it back
    (`restore_b_horizon_op`, `mut_collect_checks_horizon`).
  - `M-HORIZON-ADVANCE` can use a list of readers from before the restore (`restore_b_horizon_reader`, `mut_horizon_no_pass`).
  - `M-TRUNCATE` and `M-LOG-DELETE` can do the same with `truncated_below` (`restore_b_trunc`, `mut_trunc_no_pass`, `mut_trunc_keeps_pass`,
    `mut_log_delete_no_pass_check`).
  - GC can delete a part that is active in the restored catalog, because it applied its removal in the lost history. This needs new commits
    after the restore that make the log as long as before, and GC processes that keep running (`restore_b_lost_removal`, `mut_pass_no_log_check`).
    Unlike the other cases it loses rows.

  Cost: one more operation in the `multi`s of a pass and no further request per part. Per pass over a table `M-GC-PASS` takes the place of the
  `sync` before a list. The last log entry is read in the request that reads the readers' data; only for a table without readers is it a request of its own.
- Found by the same restore analysis, closed on 2026-12-29: `M-TABLE-PURGE` could continue after a restore to before its step 1,
  and `UNDROP TABLE` could make the table live again. The model now retains the purge decision in the round. `restore_b_purge_undrop`
  restores after the lost step 1 and applies `UNDROP`; it passes because every later purge `multi` has `PURGE-CHECK` (section 11.4).
  `mut_purge_no_drop_check` violates `InvR1R2`, and `mut_purge_checks_version_only` shows that the same-version case needs the
  `CheckStat` modification identity rather than a numeric version check. The gtest `CatalogSnapshotGc.RestoreBeforePurgePointFollowedByUndrop`
  restores `TestKeeper` at the next purge write and checks that the live table, its records, and its objects remain. Cost: one operation
  in each existing `multi`; no additional Keeper request per purged part.
- Open, found with it: a server that keeps running while Keeper is restored has the entries of the lost history in its applied state.
  Only GC compares its last applied entry with the log. The model does not have a node that keeps serving such a state.
- Found by `P0.4`: `M-OP-PIN` of a lagging node could apply after step 2 of `M-TABLE-PURGE`, escape the list of
  operations in step 3, and take sources that step 5 deletes (the "cannot happen" case of `M-OP-REF`). `M-OP-PIN` now
  checks `T_s/log` (section 9.2, operation 6), so every operation of a purged table is listed or fails to pin.
- Found by `P0.4`: after a re-issued interim commit fails on `SCHED-FENCE`, a committing blobset that is still
  `writing` means "not applied" (section 3.6, step 2 now says so).
- Found by `P0.4`, harmless: when `M-NODE-REMOVE` removes a record while a heartbeat of a live process is in flight,
  and a new process creates the record again at version 0, the late heartbeat (`set v0`) can apply to the new record.
  The new process then finds another process ID and stops as a zombie, and the old one adopts the record: one live
  process per record, as before, and owners are judged by the record (section 8.4).

Found by the model of the restore commit and of in-place backups (`P5.5` follow-up, 2026-12-22, section 9.8). The rules
above are corrected, and the implementation follows them (`MultiStepOperation`, gtests `LostOperationAnswers.*`); none of the
corrections weakens a check. The configurations named here keep the earlier rules:

- `M-BACKUP-ACTIVATE` was resolved by the operation's record alone. If it applied, its answer was lost, and GC abandoned the
  `committed` operation of a dead or silent owner, the `BACKUP` query reported a failure, and an `active` backup stayed that
  held its blobsets and that nobody knew of (`f_bk_activate`). Section 3.7 now reads the backup's record too.
- `M-OP-START` was re-issued with the same operation ID. The first copy applied, GC abandoned the operation and removed its
  record, and the second copy created it again at version 0; the owner then committed batches after the abandonment, against
  I-OP (`f_bk_start`). No data was lost in the model, because the check of the backup, the fences, and the commit of `b'`
  still held. The operation ID is now used once. This holds for `copy` records too.
- `M-OP-PIN` had the same flaw one step later: when its re-issue failed on `gc_horizon`, the owner wrote a new pin with the
  same operation ID. A late `M-GC-OP-CLEANUP` for the first record then removed the second one, and a `writing` backup
  stayed that GC could not find (`f_bk_pin`).
- `M-OP-FINISH` followed `M-BACKUP-ACTIVATE` directly, and failed when a late copy of `M-OP-REF` had created a converted batch
  again (`f_bk_finish`). The backup is `active` and GC would clean the operation up, but section 9.5 calls the failure a
  violation. Section 9.7 now releases such batches first.
- Found by reading the implementation, not by the model: a lost answer of `M-OP-BACKUP-CONVERT` was resolved by the operation's
  batch, which a late copy of `M-OP-REF` can create again. The re-issues then failed on the batch of the backup until the
  retries were used up, and the `BACKUP` failed. Section 3.7 now goes by the batch of the backup.
- Section 9.6 did not say that GC deletes a `writing` backup before it removes the operation's record. The implementation
  does so; the other order leaves the backup behind (`mut_bk_cleanup_record_first`).

For `P0.6` (Keeper semantics tests):

- Confirm the feature flags `CHECK_NOT_EXISTS`, `CREATE_IF_NOT_EXISTS`, `CHECK_STAT` (required) and `TRY_REMOVE`,
  `REMOVE_RECURSIVE` (optional), and the `TRY_REMOVE` behaviour of K8.
- `cversion` is `int32` and is incremented by every child `create` and `remove`, and in ClickHouse Keeper also by every
  `set` of a child (`preprocess` for `ZooKeeperSetRequest`). `T/log` reaches 2^31 after about 10^9 entries, and
  `R/blobsets` and `R/nodes` (heartbeats) much sooner on busy clusters; the "counter survives 10^10" test of `P0.6`
  will cross it. Confirm that the wrap is harmless (the protocol never reads `cversion`), and run that test under
  UBSan, where the signed overflow is reported.
- Test K11's caveat: an ephemeral node created by a request applied after its session closed is removed again.

For `P0.7`: the format and batching of `M-READER-UPDATE` (section 10.4).

For `P0.8`: failpoints before and after every write of sections 7–11 (after = the `multi` applied, response lost),
between the objects of an attempt and its commit, and between the steps of every multi-write sequence (GC deletion,
purge, operation release). Section 3.7 gives the expected resolution of each.

For `P0.9`: the operation counts of section 12.3, and the latency of a final commit of `ATTACH` / `REPLACE PARTITION
FROM` with 10^3 and 10^4 parts. If it is too slow, `ATTACH` (not `REPLACE`, which must stay atomic) can be split into
several `ATTACH` groups, each with a one-shot `set` of the operation record.

For `P2.9`, answered (2026-12-22): the model covers the data versions of merges that apply patch parts (section 7.2). The
version check of `M-ASSIGN` and planning on the state at the tip after the queue was listed are both needed: without either
of them, a merge of patch parts can span the version of a part (`mut_assign_no_queue_version`, `mut_plan_state_first`).

Backups and restores of partitions with patch parts stay refused while patches are unapplied (I-PATCH, `P5.5`):
restoring patch parts would need their versions kept in order with the data versions of the restored parts.

For `P6.3` (runbook): before restoring Keeper from a backup, stop all GC-eligible nodes, and create `R/gc/latch` in the
restored Keeper before starting them again. The orphan scan and the regression checks latch GC without this rule
too, and the commit records protect acknowledged commits that were in flight at the restore point (section 8.11); the rule stays as a second
protection, and it also keeps commits that were never acknowledged. Before removing the latch, the operator resolves its cause, because the same check latches GC
again otherwise: raise `R/gc_generation` above the value in the meta store; for tables whose snapshots are newer than their log, and for
blobsets that Keeper forgot, recover or delete the objects; for a `lost_commit`, recover the data of the blobset that `details` names, for example
by a server with the Keeper data from before the restore, or give it up by deleting `commits/<b>`, after which GC deletes the blobset as a failed attempt.

Readers and operation owners may keep running during that procedure (sections 9.2 and 10.6): on reconnect or their next tailer pass
they stop using a lost log, reload the published snapshot or fail the operation, and only then serve or commit again. The operator may
still stop them to make the recovery window deterministic; the GC stop and latch remain mandatory because reader detection does not
replace the GC regression checks.

## 15. Review record

The plan verifies `P0.1` by review.

**Round 1**, 2026-12-01, of draft 1 (commit `109ca71e43e`): an independent read-only agent review against the design
(revisions 6 and 7), the plan, and the Keeper sources (Orbit delegate runs `356qwgjEOvP1Afvo9AmIf` and
`356rrZ5Z14Ch0plGQgcVh`). Verdict: approve with changes. It confirmed the version expectations, fragments, operation
counts, R1 and R3 for all reference-creating writes, the serialization of registration, horizon, and truncation, the
fencing of zombie leaders, and K1–K13 (K8 and K11 with the caveats now stated). It reported 24 findings; draft 2
resolves them:

| Finding | Severity | Resolution in draft 2 |
|---------|----------|-----------------------|
| F1 re-issued `multi` misread when a check precedes the guard (double `MUTATION`) | blocker | Guard first in every commit (3.5, 3.6, 7.3, 7.4, 7.6, 7.8); section 13 item 20 |
| F2 async insert rewritten into a new blobset leaves the old one `writing` | blocker | Rewrite only into the same blobset; every attempt ends committed or abandoned (3.5, 7.1) |
| F3 `DETACH` undoes an acknowledged lightweight update | blocker | I-PATCH: patch fence bump and validation in `M-DETACH`, validation in `M-OP-PIN`, no patch parts attached (7.4, 9.2, 9.7); item 21 |
| F4 no way for a live owner to end a failed operation | major | `M-OP-ABANDON-OWN` (9.5); item 23 |
| F5 references released by an owner never reach GC | major | `R/gc/released/<id>` and `M-GC-RELEASED` (4, 8.7, 8.10, 9.5–9.7); item 5 |
| F6 heartbeat or start with a lost response makes a node a zombie | major | Process ID in the node; resolution by reading it (11.1, 3.7); item 22 |
| F7 attempt listing races with commits | major | Re-read the entry after `sync` (8.8) |
| F8 regression check fires on a table being purged | major | Skip `purging` tables (8.5) |
| F9 outcome resolution missing for non-commit writes | major | Section 3.7 |
| F10 `M-RESTORE-ATTACH` has no guard | major | `restore` record with a per-batch guard (9.7); item 19 |
| F11 interim merge commits lost `SCHED-FENCE` | major | Restored: operation 0 of `M-MERGE` (7.2, 11.2); no weakening against revision 6 |
| F12 `TRY_REMOVE` semantics; existence reads | minor | K8 and its restriction (2); `sync` and one `multi` per part (8.6, 8.7) |
| F13 I-T1 bound | minor | `truncated_below ≤ applied + 1` (6) |
| F14 pending removal left too early | minor | Only after `M-GC-REMOVE-BLOBSET` or `ZNOTEMPTY` (8.10) |
| F15 lost intents | minor | New UUID on retry; self-cleanup (8.2, 8.3) |
| F16 late requests of a closed session | minor | K11 caveat; `P0.6` test (2, 14) |
| F17 `set` semantics | minor | Defined in 3.3 |
| F18 node table inconsistencies | minor | Section 4.2 corrected; `M-READER-UNREGISTER` |
| F19 design revision 7 consistency | minor | Design sections 5.2, 5.4, 5.6, 5.7, 5.8, 5.9, 5.14, 5.15, 5.16, 6, 13 and plan `P0.9` updated |
| F20 operation pin vs. truncation; "exactly at `P`" | minor | Same-value `set` of `snapshot` in `M-OP-PIN`; any state at or after `P` (9.2, 10.2); item 24 |
| F21 node ID reused after removal | minor | Process ID in the owner (8.4, 11.1) |
| F22 purge vs. readers; `GC-FENCE` on GC's dedup clearing | minor | Exception stated (6, 11.4), nodes stop serving (10.6), `GC-FENCE` (8.5, 11.6) |
| F23 semantics for the model and `P1.3` | minor | Pending mutations, attached parts, snapshot `root: none` (5.1, 5.3); pending-removal list is GC's (5.4); layout of detached parts (7.6); kill of conversions (7.9); patch-merge predicate (7.2) |
| F24 citations and small inconsistencies | nit | Fixed (2, 3.3, 3.6, 4.3) |

**Round 2**, 2026-12-01, of draft 2 (commit `3a3e0a8fed2`), by the same reviewer (runs `356sFskPbzZFkwpPYItZh` and
`356sVvzo5gRe1IxhzMWSY`). Verdict: approve with changes. All blockers and majors of round 1 resolved (F14, F19, F21
partly; their remainders are N1, N2, and the design items below); no weakening against revision 6 in the
specification. Draft 3 resolves the new findings:

| Finding | Severity | Resolution in draft 3 |
|---------|----------|-----------------------|
| N1 assignment owners and leader candidates lack the process ID | minor | Added (4.2, 11.2, 11.5) |
| N2 `M-GC-RELEASED` removes its record before the blobsets are deleted | minor | Same rule as for parts (8.7, 8.10) |
| N3 lost `M-OP-PIN` / `M-CLAIM` applied after the issuer gave up | minor | Never give up a write that can still apply; "On failure" defers to section 3.7 during resolution; self-cleanup covers operations and claims (3.7, 8.3, 11.5) |
| N4 a late heartbeat of the previous process makes a start refuse | minor | Retry while the incarnation is unchanged (11.1) |
| N5 `ATTACH` refuses parts detached before an `ADD COLUMN` | minor | Refused only below the last conversion layout (5.4, 7.6) |
| N6 nodes do not notice the purge | minor | Watch `T/dropped`, read it on every `T/snapshot` event (10.6) |
| N7 interim `M-PART-DROP` without `SCHED-FENCE`; patch parts in `DETACH` / `DROP PART` | nit | `SCHED-FENCE` added and step 2 of section 3.6 generalized; patch parts are never detached, may be dropped (3.6, 7.3, 7.4, 11.2) |
| N8 self-cleanup could abandon an attempt being created | nit | Tracked from before the creating write (8.3) |
| Item 3: design §5.9 says "running" operations | — | "Non-abandoned", as revision 6 (design 5.9) |
| Item 4: design leftovers | — | Design §5.2 (owner with process ID), §5.5, §5.7, §5.9, §5.12 updated |

Draft 3 also worded the collection rule as the strict `r < H`, to follow revision 6's "below `H`" literally; round
3 showed that this reading never frees the last removal of an idle table, and draft 4 states the meaning precisely
instead (I-H2, section 8.6).

**Round 3**, 2026-12-01, of draft 3 (commit `e37ac094a4a`), by the same reviewer (run `356sc3oqyCfdS164c7HT2`).
Verdict: **approve**. N1–N8 and items 3 and 4 resolved; no weakening against revision 6. Draft 4 resolves the three
small findings it raised:

| Finding | Severity | Resolution in draft 4 |
|---------|----------|-----------------------|
| X1 `M-RELEASE` fails at its abandonment when the blobset is already abandoned, leaving the claim | minor | Abandonment only while the blobset is `writing`; operation 1 alone otherwise (11.5) |
| X2 strict `r < H` never collects the parts removed by the last group of an idle table | minor | `r ≤ H` with its safety argument; "below `H`" in design §5.9 defined as "removed by a group that ends at or before `H`" (6, 8.6) |
| X3 self-cleanup scope for merge workers; I-LAYOUT wording | nit | "Every table in which the process created such records"; "a part attached from detached" (6, 8.3) |

**Round 4**, 2026-12-01, of draft 4 (commit `42eb05a1b7f`), by the same reviewer (run `356sh4HlfKhZIWYA78kpk`):
X1–X3 resolved; the collection rule of I-H2 and section 8.6 confirmed to give readers exactly the guarantee of design
revision 6 §5.9, so there is no weakening of the GC horizon protocol; no new problem. Verdict: **approve** as the
`P0.1` deliverable.

## Appendix A: byte encodings (P1.3)

Section 4.3, rule 4 requires every node's data to start with a format version and delegates the byte encodings to
`P1.3`. This appendix is the definition, implemented by `src/Storages/MergeTree/SharedCatalog/CatalogLogEntry.*` and
`CatalogPaths.*`; the encodings are compact (unsigned varints, length-prefixed strings, 16-byte UUIDs), to keep the
Keeper memory per part low (design section 6).

- **Format version.** Every serialized node starts with one byte holding the format version; it is
  `CATALOG_FORMAT_VERSION = 1`. A reader that finds a version it does not support fails closed
  (`UNKNOWN_FORMAT_VERSION`) and stops working with the table, as rule 4 requires. A reader of a version it does
  support never misreads unknown trailing data: every parser rejects trailing bytes and truncated payloads
  (`CORRUPTED_DATA`).
- **Integers.** All variable-length integers are unsigned varints (LEB128, the encoding of
  `writeVarUInt` / `readVarUInt` in `src/IO/VarInt.h`). Fixed-length little-endian encoding is used where a value
  is dense in its range (TTL seconds) or part of a fixed-size datum (UUIDs).
- **Strings** are a varint length followed by the bytes. **UUIDs** are 16 bytes: the high and low 8 bytes, each
  little-endian (`UUIDHelpers::getHighBytes`, `getLowBytes`); the order reproduces the canonical text form. Where a
  UUID is derivable from another field it is not stored: the manifest key of a part node is derived from
  `manifests/<manifest_blobset>/<part_uuid>`, so only the blobset UUID is stored, and the UUID in the key only for a part
  attached from detached.
- **Catalog log entry.** Byte 0 is the format version, byte 1 is the entry kind (`'H'` header, `'P'` part node),
  byte 2 of a header is the group type. Then the fields of section 5.1 / 5.2 in their documented order, with
  presence bytes for the optional fields (the explicit block range of a part, TTL, conversion commands, the source
  of a `REPLACE PARTITION`). When `has_explicit_range` is 0 (`ADD_PARTS`, `ATTACH`, and new parts of `DROP_RANGE`),
  `min_block`, `max_block`, and `data_version` follow from the node's sequence number and are omitted (section 3.1),
  while `level` is stored as a varint immediately after the `has_explicit_range` byte so `optimize_on_insert = 1`,
  `ATTACH` and `DROP_RANGE` replacement parts have the level that the committing node decided (section 5.1). The TTL of
  a part node starts with one flags byte (`P5.2`): bit 0, the table TTL bounds follow (two 4-byte little-endian seconds, min and max); bit 1, the part's TTL infos follow (a string,
  the text of its `ttl.txt`); bit 2, the part's default codec follows (a string, set only for tables with a
  `RECOMPRESS` TTL). Bit 3 of the byte is not about the TTL (`P5.3`): the UUID in the manifest key follows
  `manifest_blobset`; it must be neither nil nor the part's own UUID. Bit 4 (`P5.7`): the number of existing rows
  follows, a varint. Other bits are rejected (`CORRUPTED_DATA`), so a server
  older than `P5.3` refuses such a node instead of looking for a wrong manifest. A node written before `P5.2` has the byte 0 or 1, which
  reads the same; the infos and the codec are stored only for tables with a TTL, so tables without one pay nothing.
  The scope of a `MUTATION` header (`P5.7`) is one byte (0 whole table, 1 partitions, 2 partitions at the basis), then, unless it is 0, a
  varint count and the partition IDs as strings. A `REPLACE_PARTS` header of kind `mutate` ends with a varint count of affected rows and, for each,
  the mutation version, the number of the command and the rows as varints. A `MOVE` header (group type 12, follow-up of `P5.4`) has the parts and the
  patch fence versions as `DETACH`, then the UUID of the target table and the operation as a string. A server that does not know the group type or
  the operation kind refuses it (`CORRUPTED_DATA`). The format version stays 1: the engine was never released.
- **Part record of `T/parts/<u>`** (section 4.2): format version, one state byte (redundant with the Keeper data
  version, which a `set` always rewrites), then the blobset UUIDs. The state byte is repeated in the data because a
  `set` writes the full record, so a reader must not depend on the version alone.
- **`T/gc_horizon`** (`P1.12`): format version, then the position `H` as a varint. `M-TABLE-CREATE` writes position 0.
- **`T/readers/<r>`** (`P1.12`): format version, the node ID as a string, then the incarnation, `pinned`, `applied` and
  `bucket_map_epoch` as varints (section 4.2). `<r>` is the node ID, `-`, and 16 hexadecimal digits of a random
  64-bit number (section 10.3).
- **`T/attachments/<owner>`**: format version only. The container `T/attachments` has no data; its data version is the
  registration/removal serialization guard. `<owner>` is `replicated:<zookeeper_name>:<zookeeper_path>` for one logical
  `Replicated` database, or `database:<database_uuid>` for another database, escaped with `escapeForFileName`.
- **Bucket maps** (`P4.3`): `T/bucket_map` and `R/bucket_maps/<name>`. Byte 0 is the format version, byte 1 the kind.
  Kind `'M'` (a map): `epoch`, `change_id` (a UUID; nil in an initial map), the number of shards, per shard its name (string) and its replica node IDs (count, then
  strings), then `bucket_count` and per bucket the index of its shard, all integers varints. Kind `'S'` (only in
  `T/bucket_map`, a reference): the shared map name (string) and the table's `bucket_count`. A parser rejects: epoch 0;
  a `bucket_count` that is not a power of two up to 65536; no shards; empty, duplicate or non-node-name shard names
  (1 to 128 of `[A-Za-z0-9_-]`); a node that is a replica of two shards; a shard index out of range; a count larger
  than the remaining bytes (before it allocates). Bucket `b` of `N` is the range `[b · 2^64 / N, (b + 1) · 2^64 / N)` of `sipHash64(<sharding key>)`
  (`P4.2`); the bytes do not say so. Sizes (`system.scmt_catalog_format_check`): the initial map of 256
  buckets is 283 bytes, 4 shards of 2 replicas over 256 buckets 326 bytes, a reference 21 bytes.
- **Snapshot objects** in the meta store (`P1.17`), implemented by `CatalogSnapshot.*`:
  `snapshots/<table_uuid>/<position>-<gc_generation>/<name>`, where `<name>` is the partition ID as `escapeForFileName` writes it, or
  `root.bin` (an escaped partition ID has no dot). Both kinds start with the format version, the kind byte and the table UUID. A
  partition object (`'Q'`): the partition ID, the number of active parts and each as the string of its part node, the detached
  parts likewise, and the number of pending removals and each as the part UUID, the removal position, a byte for "covered by a
  range drop", and the blobset list. The root (`'S'`): the position, the catalog format, the metadata, the versions of `metadata`, `layout_version`,
  `mutation_fence` and `table_fence`, the last conversion layout, the range fences and the patch fences (partition ID, version),
  the pending mutations (with their partitions and affected rows) and the finished ones (with the finish time, a byte for "killed" and one for "hidden"), the partitions (ID, name of the
  directory that has the object, 16-byte `sipHash128` of the object), the directories of the snapshots before this one that are
  kept, newest first, and the 16-byte `sipHash128` of all bytes before it. A missing object, a wrong checksum, table, partition or
  position, and trailing bytes are errors: a node never loads a part of a snapshot.
- **RADOS layout of the meta store** (`P1R.14`): a key is one object of the meta pool, in the namespace of the disk. Objects of `putIfAbsent` have the
  bytes above as their payload. `journals/<b>` is an omap with an entry per object of the blobset (name: its key; value: `R`), instead of
  chunks. `gc_state/<root>/generation` is an omap with the entry `value`, 20 decimal digits. A partition object of a snapshot is an omap
  without payload: `h` (format version, `'Q'`, table UUID, partition ID), `a/<part_uuid>` and `d/<part_uuid>` (active and detached parts, as
  the string of the part node), `r/<part_uuid>` (the format version and a pending removal, encoded as above). The `sipHash128` in the root is that of the partition object as
  it is encoded above, which the reader makes from the entries; entries that are not exactly as the writer makes them are an error. `snapshots/<table_uuid>` is an omap whose entries, with empty values, are the
  names of the objects below it.
- **`R/blobsets/<b>`** (`P1.7`, `P1.9`): format version, one state byte (`'W'` writing, `'C'` committed, `'A'`
  abandoned, `'D'` deleting; redundant with the Keeper data version, as for part records), the owner's node ID as a
  string, its incarnation as a varint, its process ID as a string, the blobset UUID, the table UUID, then the kind, the
  storage (disk name) and the blob namespace as strings. A state change rewrites only the state byte; `abandoned`
  appends the reason as a string. **`R/nodes/<n>/attempts/<b>`**: format version, then the table UUID.
- **`T/ops/<o>`** (`P1.20`, section 9.1): format version, the kind byte (`'A'` attach, `'R'` replace, `'M'` move, `'B'` backup,
  `'S'` restore, `'C'` copy), the state byte (`'R'` running, `'C'` committed, `'A'` abandoned; redundant with the
  operation version, as for part records), the owner's node ID as a string, its incarnation as a varint, its process ID
  as a string, the pinned position `P` as a varint (only for the pinning kinds attach, replace, move and backup), the target
  table UUID (nil if none), the target partitions (a varint count, then strings), the backup ID as a string (empty if
  none), the restore progress `batch` as a varint, and for `abandoned` the reason as a string. Every change is a
  versioned `set` of the whole record. `<o>` is a random UUID in its text form.
- **`R/gc/latch`** (`P1.16`): text, so that an operator can read and create it with a Keeper client: the lines `format version: 1`,
  `reason: <word>`, `details: <text>`. Any data, also none, latches GC; only `system.scmt_gc` reads it.
- **GC state in the meta store** (`P1.16`), where `<root>` is the catalog root as `escapeForFileName` writes it:
  `gc_state/<root>/cluster_id` (the text of `R/cluster_id`, written once), `gc_state/<root>/generation` (`raiseMonotonic`),
  `tombstones/<root>/blobsets/<b>` and `tombstones/<root>/tables/<t>` (the UUID without dashes; only the existence counts), and
  `orphans/<root>/<scan_id>/<n>-<count>`, where `<scan_id>` is `<time>-<generation>` and `<time>` the end of the scan in Keeper time,
  milliseconds, 20 digits. A list of candidates is the format version, then per object one byte (`'B'` a blob in the object storage of
  the disk, `'M'` an object of the meta store) and its key as a string. The object `orphans/<root>/<scan_id>/done` is written last; without it
  the lists are not used. The value of every entry of `journals/<b>` is `R` (empty before `P1.16`).
- **Commit records in the meta store** (`P1.16` follow-up, section 8.11): `commits/<b>`, text: the lines `format version: 1` and `root: <R>`. Only the
  existence counts.
- **Blobset lists** (`P1.20`): `T/ops/<o>/batches/<k>`, `R/gc/released/<release_id>` and `R/backups/<id>/batches/<k>`:
  format version, a varint count, then the blobset UUIDs. `<k>` is the batch number in decimal; the `release_id` of
  `M-OP-RELEASE` and `M-GC-OP-CLEANUP` is `<o>-<k>`. The containers `T/ops/<o>/batches` have no data.
- **`R/backups/<id>`** (`P5.5`, section 9.7): format version, the state byte (`'W'` writing, `'A'` active, `'D'` deleting),
  the owner's node ID as a string, its incarnation as a varint, its process ID as a string, the operation ID as a string,
  the table UUID, the UUID of the `BACKUP` query, its ID in `system.backups` as a string, and the creation time in seconds as
  a varint. The container `R/backups/<id>/batches` has no data, and the `release_id` of `M-BACKUP-RELEASE` is
  `backup-<id>-<k>`.
- **`scmt_in_place_backup.bin`** (`P5.5`), the only data file of a table in an in-place backup: format version, `<id>` as a
  string, the table UUID, the position `p` as a varint, the disk name and the blob namespace as strings, then a varint count
  and the part records at `p`, each as a string with the encoding of `T/parts/<u>`.
- **`T/dedup/<q>/<h>`** (`P1.9`): format version, the blobset UUID, then the part UUID. `<h>` is the block ID of
  `ReplicatedMergeTree` (`<partition>_<hash>`); the container `T/dedup/<q>` has no data.
- **`R/cluster_id`** (`P1.9`): format version, then a random UUID. **`R/gc_generation`**: format version, then the
  generation as a varint; `M-BOOTSTRAP` writes 0. The other nodes of `M-BOOTSTRAP` have no data.
- **`T`** (`P1.9`): format version, then the catalog format of the table as a varint. **`T/metadata`**: format
  version, then the table metadata as a string; the text is the one of `ReplicatedMergeTreeTableMetadata`, then
  `columns:` on a line of its own and the columns, then (`P1.19`) `definition:` on a line of its own and the
  definition of the table: its statement `ATTACH TABLE _ (...) ENGINE = ...` without the UUID, with every setting and
  with secrets, formatted on several lines and ending with a line feed. A text without `definition:` is a catalog
  created before `P1.19`. Provisional until `P2.7`.
- **Sequential node names** (`entry-<seq>`, `assignment-<seq>`, `candidate-<seq>`) are padded to 10 digits by
  ClickHouse Keeper; beyond 10^10 the name is longer and the lexicographic order of names stops matching the
  numeric order. The sequence number is always parsed, never compared as a string (design section 5.4, K2).

Sizes of format version 1 (measured by `system.scmt_catalog_format_check` on samples with two-blobset parts,
36-byte UUID text and a seven-character partition ID): a part node is 123 bytes including two projection names; the
`parts/<part_uuid>` record is 35 bytes with two blobsets (2 bytes plus 16 bytes per blobset); a small `ADD_PARTS`
header is 51 bytes. The paths of the five znodes of an insert (blobset, `refs` container, one reference, part
record, dedup node) are fixed by the frozen layout of section 4 and are unchanged; reference nodes carry no data
(protocol section 4.2).
