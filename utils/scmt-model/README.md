# Model of the `SharedCatalogMergeTree` catalog protocol

A TLA+ model of the catalog protocol specified in `design/clickhouse-on-ceph-protocol.md` (draft 4, design revision
7), checked with TLC. This directory holds parts 1 and 2 of the model, plan items `P0.2` and `P0.3` of
`design/clickhouse-on-ceph-plan.md`.

- Part 1 (`P0.2`): the catalog log with groups, block numbers `2 · seq` and `2P + 1`, the insert, merge, range-drop,
  and part-drop commits (with `DETACH`, `ATTACH`, `DROP DETACHED`, mutations, `KILL MUTATION`, `ALTER`, and lightweight
  updates, which share their checks), fences taken from the applied state, `layout_version`, `mutation_fence`, and
  patch fences, together with the outcome resolution of every one of these commits.
- Part 2 (`P0.3`): the blobset state machine and R1–R3 under GC, GC steps 1–4 (collection, deletion, abandonment, the
  orphan scan), the GC horizon protocol, snapshots and log truncation, reader registration and the serving gate
  (with session losses and late requests of closed sessions), and the multi-step operations
  (`ATTACH PARTITION FROM`, `REPLACE PARTITION FROM`, in-place backups and their restores).

Part 3 (`P0.4`) extends the same modules; see "Not in part 2".

Why TLA+ and not P: the protocol is a set of atomic Keeper `multi`s over a shared state, which is exactly a TLA+ action
each; TLC explores every interleaving of a bounded configuration exhaustively, and needs only Java (P needs .NET,
which the build machines do not have).

## Running

```
utils/scmt-model/run.sh            # every configuration of configs.tsv
utils/scmt-model/run.sh drop f1    # some of them
```

The script needs Java 11 or later. It downloads `tla2tools.jar` of TLA+ release v1.7.4 (TLC 2.19) once into
`~/.cache/scmt-model` and checks its SHA-256, runs TLC on each configuration, compares the result with the expected
one, and prints a table; it fails if any result differs. Logs go to `tmp/scmt-model/` in the repository.
`SCMT_MODEL_WORKERS`, `SCMT_MODEL_HEAP`, and `SCMT_MODEL_TIMEOUT` tune the runs (see the script). The last full run
took about 25 minutes with 8 workers, most of it in the `updates` configuration.

## Files

| File | Content |
|------|---------|
| `KeeperMulti.tla` | ClickHouse Keeper as the protocol relies on it (specification section 2): the `multi` interpreter |
| `SCMT.tla` | the log and the applied state, the operation list of every write, the committers, GC, readers, operation owners, the adversaries, the invariants, the reachability witnesses |
| `gen_configs.py` | the table of configurations; generates `MC_<name>.tla`, `MC_<name>.cfg`, and `configs.tsv` (all committed) |
| `run.sh` | the one command that checks everything |

## What is modelled

### Keeper

`KeeperMulti.tla` interprets an operation list literally: `create`, `create-if-absent` (`CreateIfNotExists`), `set`,
`check`, `check-absent` (`CheckNotExists`), `remove`, `TRY_REMOVE`, and `create-seq` under `T/log`. Every operation sees
the effects of the earlier ones of the same `multi`, the first failing one rolls the whole `multi` back and is
reported with its index (K1, K3); versions are checked as in K5, `ZNONODE` / `ZNODEEXISTS` / `ZNOTEMPTY` as in K6–K8;
the entries created by one `multi` under `T/log` get consecutive sequence numbers in operation order (K2, K4). The
`cversion` of a parent is not modelled, because the protocol never reads it.

| Property (specification 2) | In the model |
|----------------------------|--------------|
| K1–K8 | `KeeperMulti.tla`, as above |
| K9 `sync`, stale reads | every read the specification makes after `sync` (outcome resolution, the duplicate check of `M-INSERT`) reads the current state; reads of the log without `sync` are a lagging applied state, which a delayed `multi` models (see "Committers") |
| K10 Keeper time | not used: only hygiene depends on it (owner liveness, `old_parts_lifetime`, `orphan_grace`), and GC may act at any time instead (part 2) |
| K11 ephemeral nodes | reader nodes belong to the session that created them and vanish when the server closes it; a registration applied after its session closed creates a node that the session's next expiry removes (part 2; leader candidates are `P0.4`'s) |
| K12 no order between sessions | a request of a lost connection stays in flight and may be applied after anything the client does later |
| K13 `czxid` order | the creation stamp of a node is the log length at that point, which grows in Raft order; `M-DEDUP-CLEAR` compares it with the sequence number of the drop's header |

### Log, groups, applied state

`log` is `T/log`; `log[i + 1]` is `entry-<i>`, starting with `CREATE_TABLE` at 0. `M-LOG-DELETE` (part 2) deletes a
prefix; `log` keeps the whole history, and `ldel` is the length of the deleted prefix. A group is a header and its part
nodes, created by the `GROUP` fragment, last in its `multi`. `ApplyGroup` is the applier of specification 5.3–5.4: the
defense-in-depth checks of 5.3 (a group that fails them is skipped and counted), then the effect of the group type on
the applied state (active and detached parts, parts covered by range drops whose records GC has not collected yet,
range and patch fences, `table_fence`, `layout_version`, `mutation_fence`, metadata version, the last conversion
layout, pending and killed mutations). `st` is the applied state at the tip, `StateAt` the fold of the log to any
position. Block numbers come from the part node's sequence number (`2 · seq`), merge results keep the range of their
sources, patch parts have `[2P + 1, 2P + 1]`, mutation versions are `2 · s` of the header.

Parts carry abstract data: every inserted row is identified by its sub-insert and its commit, and records the set of
mutations, conversions, and lightweight updates physically applied to it. Merges and mutations apply them as upstream
does (`FutureMergedMutatedPart::assign`, `getPatchesToApplyOnMerge`, `MutateTask` reading with patches), so a part's
data version decides which pending mutations and active patch parts still apply to it.

### Writes

Every write builds the operation list of its section of the specification, in the same order, with versions taken
from the applied state of its basis (I-BASIS). The labels of the operations ("guard", "fence", "dedup", ...) say what a
failure means to the committer.

| Write | Specification | Modelled as |
|-------|---------------|-------------|
| `M-INSERT` | 7.1 | one part per element of the request, one deduplication hash per sub-insert (asynchronous inserts have several); the reactions to a duplicate (filter and retry with the same blobset, or `M-ABANDON-OWN`), a layout conflict, an unknown outcome |
| `M-MERGE` | 7.2 | `MERGE` results (contiguous sources, the merge predicate of design 8.2 and 9.3, patches applied as upstream) and `MUTATE` results (reusing the source's blobsets, the `R` of 7.2), from any applied state; see "Abstractions" for the assignment and the role guard |
| `M-PART-DROP` | 7.3 | `DROP PART` of a regular part, and removal of an obsolete patch part |
| `M-DETACH` | 7.4 | `DETACH PART` and `DETACH PARTITION`, with the validation of I-PATCH and the patch fence bump |
| `M-DROP-DETACHED` | 7.5 | one detached part |
| `M-ATTACH-DETACHED` | 7.6 | one detached part, with the rule on the last conversion layout |
| `M-DROP-RANGE` | 7.7 | `DROP PARTITION` (fence `create` + `set v0`, or `set vN`) and `TRUNCATE` (`table_fence`), followed by `M-DEDUP-CLEAR` |
| `M-MUTATION` | 7.8 | the guard first, then the metadata check |
| `M-KILL-MUTATION` | 7.9 | no guard, re-issued after an unknown outcome; conversions are never killed |
| `M-ALTER` | 7.10 | metadata-only, layout-changing, layout-changing with conversion (a mutation in the same group) |
| `M-PATCH` | 7.11 | one patch part per touched partition at `P` = the tip after `sync`, targeting the rows active at `P` |
| `M-INTENT` | 8.2 | applied atomically before the commit; a lost one is the adversary `lostIntent` (part 2) |
| `M-ABANDON-OWN` | 8.3 | after a definitive failure, a duplicate with nothing left, a recomputed lightweight update; with its own outcome resolution |
| `M-DEDUP-CLEAR` | 11.6 | after `M-DROP-RANGE` and `DETACH PARTITION`: removes the hashes created before the drop's header |
| `M-TABLE-CREATE` | 11.4 | the initial state |

### Committers and outcome resolution

A client is one logical request. It builds its `multi` from the applied state at the tip, and the `multi` waits in
`net` until Keeper applies it; meanwhile any number of other commits may apply. A committer whose applied state lags
behind the tip by some commits is therefore the same as a committer whose `multi` is delayed by them, and this is how
the lagging scheduler, the lagging writer, and stale reads of the log are modelled.

The adversary `ConnLoss` loses the connection of a client while its request is in flight: the client sees an unknown
outcome, and the request stays in `net`, where it may be applied at any later time, after the client re-issued it,
gave up, or finished (K12), or never. The client then follows 3.6: `sync`, read the guard; re-issue the identical
`multi` while the guard is unchanged; decide by the committing blobset (step 3) or by the `commit_id` in the log (step 4)
once it changed; and interpret a failure of a re-issued `multi` by the position of the failed operation relative to
the guard (step 2), including the exception of deduplication nodes. `M-ABANDON-OWN` has its own resolution (3.7).
With GC (part 2), the committing blobset may be gone when the committer reads it (step 3): GC deleted it after the
parts that used it were removed, or removed it as abandoned. Then the commit applied if and only if its `commit_id` is
in the log (step 4); `w_resolved_gone` reaches this case.

### Part 2: GC, readers, truncation, multi-step operations

Part 2 adds the variables `gc` (the GC leader), `rd` (query nodes serving the table), `op` (owners of multi-step
operations), `objs` (objects that zombie writers wrote), `del` (blobsets whose objects were deleted), `ldel` (the
length of the deleted prefix of the log, `M-LOG-DELETE`), and `dead` (closed Keeper sessions of readers). Every part-2
actor and adversary is off unless the configuration switches it on in `On`; the configurations of part 1 switch none
on, so they check exactly what they checked before (each has the same number of distinct states as before, now with
every part-2 invariant checked as well).

| Switch | Turns on |
|--------|----------|
| `gc` | the GC leader: `M-HORIZON-ADVANCE`, `M-GC-COLLECT-PART`, `M-GC-DELETE`, `M-GC-REMOVE-BLOBSET`, `M-GC-RELEASED`, `M-GC-OP-CLEANUP`, `M-BACKUP-DELETE` of abandoned backups |
| `zombie` | GC declares the owner of any writing attempt dead at any time (`M-GC-ABANDON`) while it goes on (adversary 3); zombie writers write objects of abandoned and removed blobsets |
| `lostIntent` | a writer's first `M-INTENT` is lost and applied at any later time (K12) after the writer started again with a new UUID; the self-cleanup of 8.3 |
| `orphan` | the orphan scan (`M-GC-ORPHAN-RECHECK`), bounded by `Lim.scan` |
| `snap`, `trunc` | `M-SNAPSHOT-PUBLISH`; `M-TRUNCATE` and `M-LOG-DELETE` |
| `truncFree` | the variant in which operations do not hold the log back (open item of specification 14) |
| `rdLoss` | a reader loses its session; the server closes it before or after the client notices (adversary 9) |
| `rdUpdate`, `rdUnreg` | `M-READER-UPDATE`, `M-READER-UNREGISTER` |
| `opZombie` | GC declares the owner of any operation or restore dead at any time (`M-GC-OP-ABANDON`) while it goes on (adversary 8) |
| `restore`, `bkdel` | the restore of a finished backup (`M-OP-START`, `M-RESTORE-ATTACH`); `M-BACKUP-DELETE` by the backup's owner at any time |

`Lim` bounds the registrations per reader (`reg`), session losses per reader (`ses`), queries per reader (`q`), and
orphan scans (`scan`).

| Write | Specification | Modelled as |
|-------|---------------|-------------|
| `M-GC-COLLECT-PART` | 8.6 | a removed part with `r ≤ H` (and `r` at most GC's applied position): the record `v0` if it still exists (covered parts), the references that exist |
| `M-GC-DELETE` | 8.7 | for any blobset of a collected part or a released record: `set v1 deleting`, plain `remove` of `refs`; `ZNOTEMPTY` changes nothing |
| `M-GC-REMOVE-BLOBSET` | 8.7, 8.8 | after the objects are deleted: `remove v2` (deleting) or `v1` and the attempt entry (abandoned) |
| `M-GC-ABANDON` | 8.8 | for any blobset at any time: `set v0 abandoned`, `remove refs`; a failure of operation 1 is the owner's commit or abandonment in between, any other failure a violation |
| `M-GC-ORPHAN-RECHECK` | 8.9 | list (blobset nodes and zombie objects), `sync`, record the candidates without a node; then `check-absent` per candidate and delete |
| `M-GC-RELEASED` | 8.7, 8.10 | once each listed blobset is still referenced or gone |
| `M-HORIZON-ADVANCE` | 10.5 | two steps: read `gc_horizon` (`H`, `u`), list readers and pinning operations, `M` = the minimum of their pins and GC's applied position (`M < H` is a violation); later `set gc_horizon v<u> {M}` |
| `M-SNAPSHOT-PUBLISH` | 10.1 | at the tip, `truncated_below` unchanged; the snapshot objects are always loadable |
| `M-TRUNCATE`, `M-LOG-DELETE` | 10.2 | two steps: read `snapshot` (`S`, `T`, `w`), list, `T'` = min(`S`, readers' applied positions, pins of pinning operations); later `set snapshot v<w> {S, T'}`; then the entries below `T'` are deleted |
| `M-READER-REGISTER` | 10.3 | `create readers/<r>` {pinned `max(A, H)`, applied `A`, session} with the same-value `set`s of `gc_horizon` and `snapshot`; `A` is the node's own applied position if `A + 1 ≥ T`, otherwise the snapshot `S`; the request goes through `net`, so it can be applied late, after its session was closed (K11) |
| serving gate | 5.8, 10.3 | a registered reader serves only once its applied position is at least its pin |
| `M-READER-UPDATE` | 10.4 | pinned = the position of the running query, or the applied position if none runs; values only grow |
| `M-READER-UNREGISTER` | 10.4 | the reader drops its state and registers again from the snapshot |
| truncation detection | 10.6 | `applied + 1 < truncated_below`: stop serving, register again (which loads the snapshot) |
| `M-OP-PIN` | 9.2 | the record, its batches (and for a backup the backup record and its batches), same-value `set`s of `gc_horizon` and `snapshot`; `P = max(A, H)` |
| `M-OP-REF` | 9.3 | one batch per source blobset: `check v<w>`, the batch record, `refs/op-<o>` |
| `M-OP-COMMIT-ATTACH`, `M-OP-COMMIT-REPLACE` | 9.4 | `set v<w> committed`, `LAYOUT-CHECK`, `FENCE-CHECK(q)` or `FENCE-BUMP(q)`, `ADD-PART` of every copy, the group; retried on a new basis after a layout or fence conflict |
| `M-OP-RELEASE`, `M-OP-FINISH` | 9.5 | per batch: `check v<w'>`, remove `refs/op-<o>`, the batch, create the released record; then remove the batches and the record |
| `M-OP-ABANDON-OWN` | 9.5 | after a refused validation (no source, a source below the last conversion layout, I-PATCH) or a final commit that failed `MaxRetries` times |
| `M-GC-OP-ABANDON`, `M-GC-OP-CLEANUP` | 9.6 | `set v<w> abandoned` of a running or committed operation or restore; per batch: `check` the abandoned record, remove the references that exist, the batch, create the released record; then remove the batches and the record |
| `M-OP-BACKUP-CONVERT`, `M-BACKUP-ACTIVATE` | 9.7 | an in-place backup: per batch, `refs/op-<o>` becomes `refs/backup-<id>`; then the operation `committed` and the backup `active` in one `multi`; then `M-OP-FINISH` |
| `M-OP-START`, `M-RESTORE-ATTACH` | 9.4, 9.7 | the `restore` record after reading the backup `active` (version `y`); one batch: `set` the record, `check` the backup `v<y>`, `LAYOUT-CHECK`, `ADD-PART` of every restored part with the backup's blobsets, the group; then `M-OP-FINISH` or `M-OP-ABANDON-OWN` of the record |
| `M-BACKUP-DELETE`, `M-BACKUP-RELEASE`, `M-BACKUP-FINISH` | 9.6, 9.7 | by the owner (adversary `bkdel`) or by GC for the backup of an abandoned operation: `set deleting`; per batch: `check`, remove `refs/backup-<id>`, the batch, create the released record; then remove the batches and the backup |

**GC.** One GC leader that never fails over. A write whose reads after `sync` are exact, because only GC changes
what it reads (collection, deletion, removal, released records, the cleanup of abandoned operations), is one step
together with its reads. `M-GC-ABANDON` reads what writers change too, so it may be issued for any blobset at any
time: a stale candidate makes it fail on its version. The two writes that race with registrations and pins,
`M-HORIZON-ADVANCE` and `M-TRUNCATE`, list in one step and write in a later one, so any number of registrations,
pins, updates, and session expiries can come in between (adversaries 7 and 13). Every GC write includes `GC-FENCE`
(I-GC) in the form it takes with one leader: the check of `gc_generation` and the `check-absent` of the latch. GC's
candidates are a superset of those of the protocol (any blobset of a collected part or a released record, at any
time): the writes must be safe whenever they are issued, which is what the protocol claims (8.10).

**Blobsets and objects.** The objects of a blobset are implicit while its node exists. `del` records the blobsets
whose objects GC deleted: when it removes a deleting or abandoned blobset, and when the orphan scan deletes the
objects of a zombie writer (`objs`) whose blobset node is gone.

**Readers.** A reader `x` registers as node `readers/<x, rid>` with the session that sent the request. It applies the
log group by group, runs queries (`Lim.q`) that read the active parts of its applied position and their blobsets
until they end, updates its pin, unregisters, and loses its session (`rdLoss`). The server closes a session
(removing its ephemeral nodes) either after the client noticed the loss, or before: then the reader's node vanishes
while the reader goes on tailing the log and serving (adversary 9), until it notices. Such a reader is not pinned:
its queries may read blobs that GC deletes (design 5.9 lets them fail), and truncation may pass it, after which it
stops serving and registers again (10.6); the invariants about readers therefore apply to registered ones, and that
the reader eventually notices is liveness, which the model does not check. A registration that is still in `net`
when its session closes is applied late and creates a node that belongs to the closed session (K11, as `P0.6` found
in ClickHouse Keeper). Its pin is at least the horizon it read, because the same-value `set` of `gc_horizon` fails
otherwise, so the stale node can only hold `M` and the truncation bound back, never let GC collect below a live
pin; it lasts until the session's next expiry removes it (`ReExpire`, K11), so it does not hold GC back for ever.
`w_stale_node` reaches it, and every invariant holds with it.

**Operations.** The source and the target are the table itself: `ATTACH PARTITION q FROM` and
`REPLACE PARTITION q FROM` add copies of the regular parts of `q` (new part UUIDs and row IDs, the same blobsets);
an in-place backup references the parts of `q`, and its restore adds copies of them again. The owner is a node that
lags at position 0 when it pins, or, if the log was truncated past it, loads the snapshot; it applies the log to its
pin before it takes the sources (the gate of 9.2), and loads the snapshot when its next entry was deleted. The owner's
writes are single steps: each checks or sets the operation record at the version the owner last wrote (I-OP), so a
write applied late, after GC changed the record, is the same as one issued after it, which `opZombie` covers.

### Invariants

| Invariant | Checks | Source |
|-----------|--------|--------|
| `InvLogWellFormed` | the log is `CREATE_TABLE` followed by whole groups | I-LOG |
| `InvNoSkippedGroup` | no group fails the defense-in-depth checks: consumed and detached parts are active, attached and dropped detached parts are detached, no part UUID is added twice, every version a header records follows from the applied state, `P < s` | 5.3, I-PART, I-FENCE, I-BASIS, I-LOG |
| `InvKeeperCoupled` | Keeper's fence and version nodes equal the applied state at the tip; a part record is at version 0 exactly while the part is active or covered and not collected by GC, at version 1 exactly while it is detached | I-PART, 4.2 |
| `InvExactlyOnce` | no commit is in the log twice (except the idempotent `KILL_MUTATION`); a committer reports "applied" only for a commit in the log, and a commit it reported as not applied (failed, deduplicated, refused) never appears, also later, while its lost copies are still in flight | 3.6, design 10 (no lost or duplicated rows, no commit after abandonment) |
| `InvNoViolation` | no committer meets a failure that the specification calls a violation | 3.5 |
| `InvBlockNumbers` | regular parts have even block numbers and disjoint ranges per partition, patch parts `2P + 1` with `P` before their header, mutation versions are even | design 5.4, D10 |
| `InvPatchOrder` | in a base partition, a lightweight update committed after another one has `P` at or after the end of the other's group | derived property of 7.11 |
| `InvRows` | every row is in exactly one active (or detached) part, and the mutations, conversions, and lightweight updates it has, or will get from the pending mutations and active patch parts above its part's data version, are exactly those it is owed by the meaning of the groups in log order | design 10 (no lost rows, no duplicated rows), I-MUT, I-PATCH, design 9.3 |
| `InvLayout` | no active part misses a conversion: a part written under an older layout than a committed conversion still has that conversion pending | I-LAYOUT |
| `InvDedup` | two inserts of the same sub-insert hash into a partition are both in the log only if a range drop or a detach of that partition lies between them | design 5.11, 11.6 |
| `InvR1R2` | `refs` exists exactly while its blobset is `writing` or `committed`; every active or detached part references only committed blobsets, and its references exist; so does every part record that GC has not collected yet | R1, R2 |
| `InvBlobsets` | the blobset state machine of 8.1: `writing` at version 0, `committed` and `abandoned` at 1, `deleting` at 2; a writing blobset has its attempt entry, an attempt entry belongs to a writing or abandoned blobset, every reference is to a committed blobset | 8.1, R3, design 10 (no reference added to a `deleting` or `abandoned` blobset) |
| `InvNoCommitAfterAbandon` | no part in the log reads a blobset that is writing or abandoned, whichever order a commit and an abandonment were tried in | I-BS1, design 10 |
| `InvNoDeleteReachable` | no blobset whose objects were deleted is read by an active or detached part, is referenced, or belongs to a backup that is writing or active | I-BS2, design 10 (no blob deleted while reachable) |
| `InvNoDeleteReadable` | no blobset whose objects were deleted belongs to a part removed after `gc_horizon`, to a part that a running query of a registered reader reads, or to a source of a pinning operation that is not abandoned | I-H2, design 10 (no blob deleted while a pinned reader can read it) |
| `InvH1` | every reader node and every pinning operation that is not abandoned is pinned at or above `gc_horizon`, which is the value GC acts on and at most GC's applied position | I-H1, design 10 (no reader pinned below an acted-on horizon) |
| `InvT1` | `truncated_below` is at most `applied + 1` of every reader node, `pinned + 1` of every pinning operation that is not abandoned (not with `truncFree`), and the snapshot position; no entry at or above it is deleted | I-T1 |
| `InvNoServeTruncated` | a registered reader that serves or waits at its gate can apply its next group | design 10 (no node serving a table below `truncated_below`) |
| `InvOps` | the versions of operation and restore records; each operation and each restore commits at most once, and never after it was abandoned while running; no owner met a failure that the specification calls a violation (including `ZNONODE` on `M-OP-REF` while its check passed, and a failed `M-BACKUP-RELEASE`) | I-OP, 9.3, design 10 (no multi-step operation commit after abandonment) |
| `InvGCSound` | GC never met a failure that the specification excludes: `M < H`, a failed collection, deletion, removal, abandonment (other than on its version), or cleanup, a blobset node found by the orphan re-check | 8.5–8.9, 9.6, 10.5 |
| `InvLogBound` | the bound on the log length never cuts a behaviour (all configurations are explored completely) | |

`InvRows` defines what each row is owed independently of the parts: a mutation applies to the rows active at its
position, a lightweight update linearized at `P` to the rows active at `P` (design 9.3), a detach keeps a row's value
(and loses only mutations not yet applied to the part, as in `MergeTree`), an attach gives it back, a range drop or a
`DROP PART` removes it. Killed mutations are excluded on both sides, because a `MUTATE` result committed concurrently
with `KILL MUTATION` stays (7.9).

### Abstractions

- One table, one Keeper cluster. Snapshots are positions: publishing one, loading it, and applying the log after it
  are exact (the snapshot objects are always valid, and `StateAt` gives the state at any position).
- `M-INTENT` is applied atomically together with the writing of the attempt's objects. Its unknown outcome is the
  adversary `lostIntent`: the writer starts again with a new UUID, and the lost intent, applied later, is an attempt
  that no process tracks; the self-cleanup of 8.3 or GC abandons it.
- One GC leader in one round, which never fails over: `GC-FENCE` is the generation check and the latch's
  `check-absent`, without the leader's candidate; `M-GC-LATCH`, `M-GC-GENERATION`, `M-GC-CLOCK`, and the regression
  check of 8.5 are not modelled (zombie GC leaders and Keeper restores are `P0.4`'s). Owner liveness (8.4) and the
  hygiene timeouts of Keeper time (K10: `old_parts_lifetime`, `orphan_grace`) are hygiene: GC may declare any owner
  dead at any time (`zombie`, `opZombie`), and collects any part at or before the horizon at once.
- The objects of a blobset are implicit: they exist while its node does, and the journal lists all of them. Zombie
  writers add objects that the journal does not list (`objs`).
- `M-GC-COLLECT-PART` and `M-GC-DELETE` run for any candidate at any time; the bookkeeping of 8.10 (the
  pending-removal list of the next snapshot) is a liveness rule and is not modelled.
- One reader in the reader configurations; its first registration loads the snapshot. The batching of
  `M-READER-UPDATE` (10.4.1) is one update per step, which is the same for safety: positions are read and written as
  values, and each update only raises them.
- Multi-step operations run on the table itself (source = target), so every copy is an `ATTACH` or `DROP_RANGE` group
  of the same log; the restore goes into the same table too, and its parts are validated against the table's last
  conversion layout like attached copies. One reference batch per source blobset; the final commit and the restore
  are one batch. The owner's writes have no unknown outcome: by I-OP a late application is the same as a later issue,
  which the adversary `opZombie` covers. `M-ATTACH-COPY` (across Keeper clusters), copying backups and `M-OP-DONE`
  are not modelled: they add a blobset written by the owner (`M-INTENT` and `COMMIT-BLOBSET`, modelled for inserts)
  and a second Keeper cluster.
- `M-MERGE` and `M-PART-DROP` are modelled without an assignment (operation 5, respectively 3) and without
  `SCHED-FENCE` (operation 0 of the P1 interim path), and may be issued by any number of executors from any applied
  state. Neither omitted operation is a check that the safety of the commit relies on: the removal of the assignment
  accepts any version, so an old and a new owner of an assignment are two executors of the same sources, which the
  model has; the role guard only makes a zombie executor fail. Assignments (`M-ASSIGN`, `M-CLAIM`, `M-RELEASE`,
  `M-REASSIGN`, `M-CANCEL`) and leader fencing come with the zombie leader and node restart adversaries (`P0.4`).
- `M-DEDUP-CLEAR` removes all its hashes in one step; its batches are removals without checks.
- Merges of patch parts with each other are not modelled: their predicate (7.2, a merged patch must not span the
  data version of a regular part or a pending mutation version) is a scheduler rule that the specification assigns to
  `P2.2` and `P2.8`; the model update of `P2.9` adds it. Patch parts here are applied by merges and mutations of
  regular parts, removed when obsolete, and covered by range drops.
- Not modelled because they add no new `multi` or check: an insert block above `max_parts_per_commit` (several
  `M-INSERT`s, each modelled), `DETACH PARTITION` above it (several `M-DETACH`s), TTL (rows expiring in a merge; whole-
  part TTL drops are `M-PART-DROP`), the asynchronous insert rewritten after a layout conflict (a new insert).
- Rows are abstract: an `UPDATE` touches every row of the partition, a mutation every row of its partitions; values
  are the sets of operations applied, ordered by version, which is how both the reference and the parts order them.

## Configurations

Generated by `gen_configs.py`; `configs.tsv` lists them with their expected result. Four kinds:

- **Protocol** (`pass`): the specification as written (and `op_trunc_free`, the variant of the open item below);
  every invariant must hold in every reachable state.
- **Regression scenarios of review round 1** (`f1`, `f2`, `f3`; specification section 15): the pre-fix form of the
  write, as in draft 1 (commit `109ca71e43e`), must be rejected. F1: `M-MUTATION` with the metadata check before its
  guard, and draft 1's reading of a failed re-issue, commits a mutation twice (`InvExactlyOnce`). F2: a deduplicated
  asynchronous insert rewritten into a new blobset leaves the old one `writing`; its lost `multi` applies after
  `DROP PARTITION` and `M-DEDUP-CLEAR` and brings the rows back (`InvExactlyOnce`). F3: `M-DETACH` without the I-PATCH
  validation and the patch fence bump loses an acknowledged lightweight update (`InvRows`).
- **Mutants** (`mut_*`): one check removed; the model must find the consequence, which shows that the invariants are
  sensitive to each check. Part 1: no `FENCE-CHECK` in merges, fence versions read from Keeper instead of the basis,
  part records consumed with any version, no `LAYOUT-CHECK` in inserts, no `mutation_fence` check in lightweight
  updates, no merge predicate, `M-DEDUP-CLEAR` removing hashes newer than the drop, no layout rule in `ATTACH`. Part
  2, each on the protocol configuration it names: collection above the horizon, `TRY_REMOVE` in `M-GC-DELETE`,
  `M-GC-ABANDON` with any version, the orphan scan reading the nodes before listing, `M-HORIZON-ADVANCE` ignoring
  readers or operations or writing with any version, a registration without the same-value `set` of `gc_horizon` or
  of `snapshot`, pinned at its applied position, or not loading the snapshot after truncation, no serving gate,
  `M-READER-UPDATE` ignoring the running query, `M-TRUNCATE` ignoring readers or the snapshot or writing with any
  version, `M-OP-PIN` without either same-value `set` or pinned at its applied position, an operation taking its
  sources before its pin, `M-OP-REF` or `M-OP-BACKUP-CONVERT` without its check, the final commit with any version or
  without `LAYOUT-CHECK`, `M-BACKUP-ACTIVATE` or `M-RESTORE-ATTACH` writing its record with any version,
  `M-RESTORE-ATTACH` without the check of the backup. Two checks of part 2 have no mutant, because no invariant
  depends on them, which the model shows: `FENCE-CHECK(q)` of `M-OP-COMMIT-ATTACH` (the copies are numbered above
  every range drop before their group, design 5.5, and the operation validates nothing that a fence version
  protects), and the record check of `M-OP-RELEASE` (removing the batch already makes the owner's release and GC's
  cleanup of a batch exclusive; the check only stops the owner). Nor do checks that cannot fail in the model: those of
  writes issued in one step with their reads (GC's writes whose reads only GC changes, `M-BACKUP-RELEASE`, and
  `M-GC-OP-ABANDON`, whose version only decides whether GC abandons a running or a committed operation, both of which
  are allowed), and the defense-in-depth checks (`v0` in `M-GC-COLLECT-PART`, the orphan re-check).
- **Witnesses** (`w_*`): a situation that a protocol configuration must reach (a merge losing a race, a merge failing
  its fence check after a range drop, a lost response resolved either way, a `MUTATE` result, a lightweight update
  recomputed after a conflict, a patch materialized by a merge, `DETACH` refused or retried, `ATTACH` applied or
  refused, a deduplicated insert committing the rest, ...; in part 2 every race and adversary the configurations are
  meant to cover: a horizon advance or a truncation failing on a registration in between, a reader gated below the
  horizon, a late registration of a closed session, a reader node vanishing while the reader serves, a reload after
  truncation, GC abandoning a writer or an operation whose owner goes on, a zombie's objects deleted by the orphan
  scan, a lost intent cleaned up, copies of sources removed after selection, truncation past a running operation's
  pin, a restore applied or refused, ...); TLC must report the witness invariant as violated.

## Results

Last full run: 2026-12-02, `utils/scmt-model/run.sh` at commit `809215c7e32` with TLC 2.19 (TLA+ tools v1.7.4), 8
workers, 2.5 GB heap, on a shared build machine: all 112 configurations gave the expected result, in 1453 seconds in
total. Every configuration of part 1 has the same number of distinct states as in part 1's last run: part 2 changes
nothing while its actors are off.

Protocol configurations of part 1, every invariant (of both parts) checked in every reachable state, no violation:

| Configuration | Lost responses | Distinct states | Depth | Seconds |
|---------------|----------------|-----------------|-------|---------|
| `ingest` | 2 | 333,224 | 20 | 15 |
| `drop` | 2 | 1,557,902 | 25 | 52 |
| `truncate` | 2 | 2,109,480 | 24 | 73 |
| `mutation` | 2 | 1,447,932 | 22 | 64 |
| `alter` | 1 | 1,149,019 | 23 | 39 |
| `kill` | 2 | 823,816 | 22 | 27 |
| `patch` | 1 | 258,318 | 21 | 10 |
| `updates` | 2 | 14,872,626 | 28 | 781 |
| `detach` | 1 | 433,892 | 25 | 15 |
| `detached` | 2 | 176,554 | 23 | 7 |
| `layout` | 2 | 676,531 | 23 | 21 |
| `mixed` | 1 | 322,850 | 25 | 12 |
| `dedup` | 2 | 137,371 | 22 | 5 |

Protocol configurations of part 2 (every switch not listed is off), every invariant checked in every reachable state,
no violation:

| Configuration | Switched on | Lost responses | Distinct states | Depth | Seconds |
|---------------|-------------|----------------|-----------------|-------|---------|
| `gc_merge` | `gc` | 1 | 3,260 | 23 | 1 |
| `gc_ingest` | `gc` | 0 | 146,492 | 33 | 7 |
| `gc_drop` | `gc` | 1 | 57,274 | 29 | 2 |
| `gc_mutate` | `gc` | 1 | 42,798 | 27 | 3 |
| `gc_detach` | `gc` | 1 | 4,196 | 23 | 1 |
| `gc_zombie` | `gc`, `zombie`, `orphan` | 0 | 4,505 | 16 | 1 |
| `gc_intent` | `gc`, `lostIntent`, `zombie` | 0 | 35,054 | 21 | 2 |
| `reader` | `gc`, `rdUpdate`, `rdUnreg` | 0 | 5,568 | 26 | 1 |
| `reader_loss` | `gc`, `rdLoss` | 0 | 14,258 | 24 | 1 |
| `trunc` | `gc`, `snap`, `trunc`, `rdLoss` | 0 | 458,924 | 29 | 8 |
| `op_attach` | `gc`, `opZombie` | 1 | 192,858 | 29 | 7 |
| `op_replace` | `gc` | 0 | 21,850 | 35 | 2 |
| `op_drop` | `gc` | 1 | 11,034 | 24 | 1 |
| `op_layout` | `gc` | 1 | 17,776 | 24 | 1 |
| `op_trunc` | `gc`, `snap`, `trunc` | 1 | 1,701,138 | 41 | 52 |
| `op_trunc_free` | `gc`, `snap`, `trunc`, `truncFree` | 1 | 2,593,080 | 41 | 78 |
| `backup` | `gc`, `restore`, `bkdel`, `opZombie` | 1 | 2,397,282 | 39 | 60 |

Regression scenarios, mutants, and witnesses: TLC reported the expected invariant as violated in each. The number of
states is where TLC stopped; with several workers it varies slightly from run to run.

| Configuration | Violated invariant (expected and found) | States to the violation |
|---------------|-----------------------------------------|-------------------------|
| `f1` | `InvExactlyOnce` | 131 |
| `f2` | `InvExactlyOnce` | 1,124 |
| `f3` | `InvRows` | 25 |
| `mut_no_fence_check` | `InvNoSkippedGroup` | 84 |
| `mut_fence_from_keeper` | `InvNoSkippedGroup` | 108 |
| `mut_merge_any_version` | `InvNoSkippedGroup` | 56 |
| `mut_no_layout_check` | `InvLayout` | 12 |
| `mut_no_mfence_check` | `InvRows` | 51 |
| `mut_no_merge_predicate` | `InvRows` | 82 |
| `mut_dedup_clear_all` | `InvDedup` | 98 |
| `mut_no_attach_layout_rule` | `InvLayout` | 37 |
| `w_merge_race` | `WitMergeRace` | 10,719 |
| `w_merge_fenced` | `WitMergeFenced` | 5,791 |
| `w_lost_applied` | `WitLostApplied` | 79 |
| `w_lost_not_applied` | `WitLostNotApplied` | 16,906 |
| `w_truncate_fenced` | `WitMergeFenced` | 26,057 |
| `w_mutate` | `WitMutateCommitted` | 2,308 |
| `w_insert_layout` | `WitInsertLayoutConflict` | 320 |
| `w_killed_mutated` | `WitKilledButMutated` | 4,238 |
| `w_update_recomputed` | `WitUpdateRecomputed` | 14,636 |
| `w_patch_materialized` | `WitPatchMaterialized` | 6,082 |
| `w_obsolete_patch` | `WitObsoletePatchDropped` | 26,590 |
| `w_updates_recomputed` | `WitUpdateRecomputed` | 32,383 |
| `w_detach_refused` | `WitDetachRefused` | 453 |
| `w_detach_retried` | `WitDetachRetried` | 1,444 |
| `w_attach_applied` | `WitAttachApplied` | 892 |
| `w_attach_refused` | `WitAttachRefused` | 2,890 |
| `w_dedup_rewrite` | `WitDedupRewrite` | 2,111 |
| `w_dedup_lost` | `WitLostApplied` | 91 |
| `mut_collect_ignores_horizon` | `InvNoDeleteReadable` | 333 |
| `mut_gc_delete_try_remove` | `InvR1R2` | 5,914 |
| `mut_abandon_any_version` | `InvGCSound` | 64 |
| `mut_orphan_check_before_list` | `InvGCSound` | 139 |
| `mut_horizon_ignores_readers` | `InvH1` | 133 |
| `mut_horizon_any_version` | `InvH1` | 139 |
| `mut_reg_no_horizon_set` | `InvH1` | 155 |
| `mut_pin_applied_only` | `InvH1` | 125 |
| `mut_no_serving_gate` | `InvNoDeleteReadable` | 3,000 |
| `mut_update_pin_applied` | `InvNoDeleteReadable` | 3,628 |
| `mut_reg_no_snapshot_set` | `InvT1` | 1,625 |
| `mut_trunc_ignores_readers` | `InvT1` | 1,487 |
| `mut_trunc_any_version` | `InvT1` | 5,748 |
| `mut_trunc_ignores_snapshot` | `InvT1` | 209 |
| `mut_reg_no_reload` | `InvT1` | 6,166 |
| `mut_horizon_ignores_ops` | `InvH1` | 359 |
| `mut_op_pin_no_horizon_set` | `InvH1` | 427 |
| `mut_op_pin_no_snapshot_set` | `InvT1` | 1,523 |
| `mut_op_pin_applied_only` | `InvH1` | 194 |
| `mut_op_no_gate` | `InvNoDeleteReadable` | 5,153 |
| `mut_op_ref_no_check` | `InvOps` | 4,847 |
| `mut_op_commit_any_version` | `InvOps` | 4,901 |
| `mut_op_no_layout_check` | `InvLayout` | 4,603 |
| `mut_op_convert_no_check` | `InvOps` | 25,770 |
| `mut_op_activate_any_version` | `InvOps` | 31,188 |
| `mut_restore_any_version` | `InvOps` | 123,842 |
| `mut_restore_no_backup_check` | `InvOps` | 615,186 |
| `w_deleted` | `WitDeleted` | 1,115 |
| `w_resolved_gone` | `WitResolvedGone` | 1,677 |
| `w_gc_abandoned` | `WitGCAbandoned` | 33 |
| `w_zombie_wrote` | `WitZombieWrote` | 75 |
| `w_orphan_deleted` | `WitOrphanDeleted` | 681 |
| `w_self_clean` | `WitSelfClean` | 66 |
| `w_hz_race` | `WitHzRace` | 171 |
| `w_reg_failed` | `WitRegFailed` | 212 |
| `w_gated` | `WitGated` | 314 |
| `w_query_held` | `WitQueryHeld` | 561 |
| `w_stale_node` | `WitStaleNode` | 109 |
| `w_vanished` | `WitVanished` | 72 |
| `w_truncated` | `WitTruncated` | 798 |
| `w_tr_race` | `WitTrRace` | 2,702 |
| `w_reload` | `WitReload` | 4,206 |
| `w_op_applied` | `WitOpApplied` | 2,323 |
| `w_op_zombie` | `WitOpZombie` | 128 |
| `w_op_cleanup` | `WitOpCleanup` | 5,065 |
| `w_released` | `WitReleased` | 8,783 |
| `w_op_source_gone` | `WitOpSourceGone` | 1,470 |
| `w_op_retried` | `WitOpRetried` | 3,917 |
| `w_op_reload` | `WitOpReload` | 18,288 |
| `w_trunc_past_op` | `WitTruncPastOp` | 1,071 |
| `w_restored` | `WitRestored` | 84,649 |
| `w_restore_failed` | `WitRestoreFailed` | 125,542 |
| `w_backup_released` | `WitBackupReleased` | 61,163 |

## Open item: do operation pins have to hold the log back?

Specification section 14 asks whether the pins of operations need to be in the bound of `M-TRUNCATE`. They do not.
Configuration `op_trunc_free` runs `op_trunc` (an operation pinned while GC publishes snapshots, truncates, and deletes
log entries) with the operations left out of the bound, and every invariant holds; `w_trunc_past_op` shows that
truncation then does pass the pin of a running operation. The reasons, which the model confirms:

- The owner needs the log only to apply it up to a position at or after its pin. When its next entry is deleted it
  loads the latest snapshot `S`, which is at or after `truncated_below` (I-T1) and so after the deleted entry, and
  applies the log from there; the parts it takes at any position `p ≥ P` are protected by `H ≤ P` (I-H1), not by the
  log.
- Even with the operation in the bound, the pin at `P` does not keep the entries from the owner's applied position
  `A` to `P`; a lagging owner must be able to load the snapshot anyway (`w_op_reload`).
- After the sources are taken, the operation works from its record, its batches, and the references; the outcome of
  its writes is resolved by the record (I-OP), never by the log; the catalog state of a backup is the one at the
  selection position, which the owner has applied.

The specification keeps the operations in the bound, which is safe as well (`op_trunc`): leaving them out, together
with operation 5 of `M-OP-PIN` (the same-value `set` of `snapshot`, whose only purpose is to serialize the pin with
truncation), is an allowed simplification that would stop long operations from holding the log back.

## Not in part 2

Writes of the specification that parts 1 and 2 do not model, and where they go:

| Writes | Item |
|--------|------|
| `M-NODE-START`, `M-NODE-HEARTBEAT`, `M-NODE-REMOVE`, `M-LEADER-CANDIDATE`, the leader's candidate in `GC-FENCE`, `SCHED-FENCE`, `M-ASSIGN`, `M-CLAIM`, `M-RELEASE`, `M-REASSIGN`, `M-CANCEL`, `M-BOOTSTRAP` | `P0.4` (zombie GC and scheduler leaders, node restart, lagging scheduler with assignments) |
| `M-GC-LATCH`, `M-GC-GENERATION`, `M-GC-CLOCK`, the regression check of 8.5 | `P0.4` (Keeper restored from an older snapshot, also inside a GC round) |
| `M-TABLE-DROP`, `M-TABLE-UNDROP`, `M-TABLE-PURGE`, `M-DEDUP-CLEANUP` | `P0.4` |
| `M-ATTACH-COPY`, `M-OP-DONE`, copying backups | `P0.4` (a second Keeper cluster) |
| `M-BUCKET-MAP` | `P0.4` if it stays a single versioned `set`; its formats belong to `P4.3` / `P4.6` |

Adversaries of design section 10 that parts 1 and 2 model (numbered as in the list there): 1 (a lagging scheduler:
any executor commits from an applied state that lags behind the tip), 2 (stale reads of the log), 3 (a zombie writer,
`zombie`), 4 (Keeper session loss during a `multi` whose outcome is unknown, including its late application, K12), 7
(GC listing the readers just before a registration), 8 (a zombie operation owner, `opZombie`), 9 (a reader node
vanishing while the node tails the log, `rdLoss`), 10 (a mutation committed between a lightweight update's `P` and
`Q`), 11 (a lost response of an operation's write: by I-OP the same as `opZombie`), 12 (a node starting from a snapshot
below the horizon: the serving gate, `w_gated`), and 13 (truncation concurrent with a registration, `w_tr_race`).
Adversaries 5 (Keeper restored from an older snapshot), 6 (node restart), and 14 (a zombie GC or scheduler leader) need
the writes of `P0.4`.

Open items of specification section 14 for the model:

| Item | Where |
|------|-------|
| whether operation pins must hold back log truncation | answered by `P0.3`: no (see above) |
| a Keeper restore inside a GC round | `P0.4` (adversary 5, with `M-GC-GENERATION` and `M-GC-LATCH`) |
| the `int32` `cversion` wrap | `P0.6`; the model does not read `cversion`, as the protocol does not (K-list of section 2) |
| `TRY_REMOVE` behaviour | `P0.6` confirmed K8; `KeeperMulti.tla` implements it, and the mutant `mut_gc_delete_try_remove` shows why `M-GC-DELETE` must not use it |
| late requests of closed sessions | persistent nodes: lost `multi`s applied late (part 1); ephemeral reader nodes: `ReExpire`, `w_stale_node` (part 2, K11 as `P0.6` established); leader candidates: `P0.4` |
