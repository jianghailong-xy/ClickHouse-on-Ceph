# Model of the `SharedCatalogMergeTree` catalog protocol

A TLA+ model of the catalog protocol specified in `design/clickhouse-on-ceph-protocol.md` (draft 4, design revision
7), checked with TLC. This directory holds parts 1–3 of the model, plan items `P0.2`, `P0.3`, and `P0.4` of
`design/clickhouse-on-ceph-plan.md`, and its update for the implemented merges, mutations, `ALTER`, and patch parts
(`P2.9`).

- Part 1 (`P0.2`): the catalog log with groups, block numbers `2 · seq` and `2P + 1`, the insert, merge, range-drop,
  and part-drop commits (with `DETACH`, `ATTACH`, `DROP DETACHED`, mutations, `KILL MUTATION`, `ALTER`, and lightweight
  updates, which share their checks), fences taken from the applied state, `layout_version`, `mutation_fence`, and
  patch fences, together with the outcome resolution of every one of these commits.
- Part 2 (`P0.3`): the blobset state machine and R1–R3 under GC, GC steps 1–4 (collection, deletion, abandonment, the
  orphan scan), the GC horizon protocol, snapshots and log truncation, reader registration and the serving gate
  (with session losses and late requests of closed sessions), and the multi-step operations
  (`ATTACH PARTITION FROM`, `REPLACE PARTITION FROM`, in-place backups and their restores).
- Part 3 (`P0.4`): leader elections with `GC-FENCE` and `SCHED-FENCE` and zombie leaders, GC rounds with
  `M-GC-GENERATION`, `M-GC-LATCH`, `M-GC-CLOCK`, and the regression check, Keeper restored from an older backup, the
  node registry with process restarts, merge assignments, `M-BOOTSTRAP`, the table lifecycle, `M-DEDUP-CLEANUP`,
  `M-BUCKET-MAP`, and operations across tables and Keeper clusters. With it every write of the specification and every
  adversary of design section 10 is modelled; "Coverage" maps them, and the Keeper writes of the implementation, to the
  model, and states the bounds.
- The update of `P2.9`: merges of patch parts with each other, `M-ASSIGN` with the version of the queue and planning in
  steps, assignments that only remove parts, the local executor, every reason of `M-CANCEL`, and the check of
  `mutation_fence` in a metadata-only `M-ALTER`; see ["Assignments"](#part-3-leaders-the-node-registry-assignments-keeper-restores-several-tables)
  and ["Keeper writes of the implementation"](#keeper-writes-of-the-implementation).
- The restore commit and in-place backups (`P5.5`), in a module of their own, `SCMTBackup.tla`: see
  ["The restore commit and in-place backups"](#the-restore-commit-and-in-place-backups). Everything between here and
  that section is about `SCMT.tla`.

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
`SCMT_MODEL_WORKERS`, `SCMT_MODEL_HEAP`, and `SCMT_MODEL_TIMEOUT` tune the runs (see the script). A full run takes
about three hours with five configurations at once; `restore_b_stale_horizon` alone takes most of that time.

## Files

| File | Content |
|------|---------|
| `KeeperMulti.tla` | ClickHouse Keeper as the protocol relies on it (specification section 2): the `multi` interpreter |
| `SCMT.tla` | the logs and applied states of the tables, the operation list of every write, the committers, GC and its leader elections, readers, operation owners, schedulers and workers, the node registry, Keeper backups and restores, the adversaries, the invariants, the reachability witnesses |
| `SCMTBackup.tla` | the writes of `P5.5`: creation, restore in batches, deletion, and completion by GC of an in-place backup |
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
| K11 ephemeral nodes | reader nodes and leader candidates belong to the session that created them and vanish when the server closes it; a registration or candidate create applied after its session closed creates a node that the session's next expiry removes (readers: part 2; candidates: part 3) |
| K12 no order between sessions | a request of a lost connection stays in flight and may be applied after anything the client does later |
| K13 `czxid` order | the creation stamp of a node is the log length at that point, which grows in Raft order; `M-DEDUP-CLEAR` compares it with the sequence number of the drop's header, or with the first basis of a detach |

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
| `M-MERGE` | 7.2 | `MERGE` results (contiguous sources, the merge predicate of design 8.2 and 9.3, patches applied as upstream), `MUTATE` results (reusing the source's blobsets, the `R` of 7.2), and merges of patch parts (only through assignments), from any applied state, with the check of every applied patch part; part 3 adds the assignment removal of a worker's commit and `SCHED-FENCE` of the interim path and of the local executor |
| `M-PART-DROP` | 7.3 | `DROP PART` of a regular part, and removal of an obsolete patch part; by a worker, the parts of a `TTL` or `DROP_PATCHES` assignment, or the sources of a TTL merge that is left without rows, together with the assignment |
| `M-DETACH` | 7.4 | `DETACH PART` and `DETACH PARTITION`, with the validation of I-PATCH and the patch fence bump; after a conflict, `DETACH PARTITION` chooses again among the parts with a lowest block number of at most `2 · P0`, `P0` being its first basis |
| `M-DROP-DETACHED` | 7.5 | one detached part |
| `M-ATTACH-DETACHED` | 7.6 | one detached part, with the rule on the last conversion layout |
| `M-DROP-RANGE` | 7.7 | `DROP PARTITION` (fence `create` + `set v0`, or `set vN`) and `TRUNCATE` (`table_fence`), followed by `M-DEDUP-CLEAR` |
| `M-MUTATION` | 7.8 | the guard first, then the metadata check |
| `M-KILL-MUTATION` | 7.9 | no guard, re-issued after an unknown outcome; conversions are never killed |
| `M-ALTER` | 7.10 | metadata-only (which checks `mutation_fence`), layout-changing, layout-changing with conversion (a mutation in the same group) |
| `M-PATCH` | 7.11 | one patch part per touched partition at `P` = the tip after `sync`, targeting the rows active at `P` |
| `M-INTENT` | 8.2 | applied atomically before the commit; a lost one is the adversary `lostIntent` (part 2) |
| `M-ABANDON-OWN` | 8.3 | after a definitive failure, a duplicate with nothing left, a recomputed lightweight update; with its own outcome resolution |
| `M-DEDUP-CLEAR` | 11.6 | after `M-DROP-RANGE`: removes the hashes created before the drop's header; after `DETACH PARTITION`: those created up to its first basis |
| `M-TABLE-CREATE` | 11.4 | the initial state (part 3: also as a write, below) |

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

| `hzSteps` | the list of readers and operations is a step of its own after `M-GC-PASS`, so a restore, a registration or a pin can come between the two; at most two `M-GC-PASS` per round |
| `gcMem` | GC collects by the removals it applied itself, over several rounds, instead of those in the current log |

`Lim` bounds the registrations per reader (`reg`), session losses per reader (`ses`), queries per reader (`q`), and
orphan scans (`scan`).

| Write | Specification | Modelled as |
|-------|---------------|-------------|
| `M-GC-COLLECT-PART` | 8.6 | a removed part with `r ≤ H` (and `r` at most GC's applied position): the record `v0` if it still exists (covered parts), the references that exist; with `PASS-CHECK` |
| `M-GC-DELETE` | 8.7 | for any blobset of a collected part or a released record: `set v1 deleting`, plain `remove` of `refs`; `ZNOTEMPTY` changes nothing |
| `M-GC-REMOVE-BLOBSET` | 8.7, 8.8 | after the objects are deleted and the tombstone is in the meta store: `remove v2` (deleting) or `v1` and the attempt entry (abandoned) |
| `M-GC-ABANDON` | 8.8 | for any blobset at any time: `set v0 abandoned`, `remove refs`; a failure of operation 1 is the owner's commit or abandonment in between, any other failure a violation |
| `M-GC-ORPHAN-RECHECK` | 8.9 | list (blobset nodes and zombie objects), `sync`, find the ones without a node: latch GC if one of them has no tombstone, record the candidates otherwise; then `check-absent` per candidate and delete |
| `M-GC-RELEASED` | 8.7, 8.10 | once each listed blobset is still referenced or gone |
| the start of a pass over a table | 8.5 | read the version `x` of `T/readers`, then `gc_horizon` (`GCPassStart`) |
| `M-GC-PASS` | 8.5 | `PASS-MOVE` with `check gc_horizon v<u>` or `check snapshot v<w>`, before the list; with `gcMem`, GC then compares the log up to its applied position with the one it applied |
| `M-HORIZON-ADVANCE` | 10.5 | two steps: `M-GC-PASS`, list readers and pinning operations, `M` = the minimum of their pins and GC's applied position (`M < H` is a violation); later `PASS-MOVE`, `set gc_horizon v<u> {M}` |
| `M-SNAPSHOT-PUBLISH` | 10.1 | at the tip, `truncated_below` unchanged; the snapshot objects are always loadable |
| `M-TRUNCATE`, `M-LOG-DELETE` | 10.2 | two steps: read `snapshot` (`S`, `T`, `w`), `M-GC-PASS`, list, `T'` = min(`S`, readers' applied positions, pins of pinning operations); later `PASS-MOVE`, `set snapshot v<w> {S, T'}`; then, with `PASS-CHECK`, the entries below `T'` are deleted |
| `M-READER-REGISTER` | 10.3 | `create readers/<r>` {pinned `max(A, H)`, applied `A`, session} with the same-value `set`s of `gc_horizon` and `snapshot`; `A` is the node's own applied position if `A + 1 ≥ T`, otherwise the snapshot `S`; the request goes through `net`, so it can be applied late, after its session was closed (K11) |
| serving gate | 5.8, 10.3 | a registered reader serves only once its applied position is at least its pin |
| `M-READER-UPDATE` | 10.4 | pinned = the position of the running query, or the applied position if none runs; values only grow |
| `M-READER-UNREGISTER` | 10.4 | the reader drops its state and registers again from the snapshot |
| truncation detection | 10.6 | `applied + 1 < truncated_below`: stop serving, register again (which loads the snapshot) |
| `M-OP-PIN` | 9.2 | the record, its batches (and for a backup the backup record and its batches), same-value `set`s of `gc_horizon` and `snapshot`; `P = max(A, H)` |
| `M-OP-REF` | 9.3 | one batch per source blobset: `check v<w>`, `SOURCE-CHECK` of the entry whose state supplied the sources, the batch record, `refs/op-<o>` |
| `M-OP-COMMIT-ATTACH`, `M-OP-COMMIT-REPLACE` | 9.4 | `M-INTENT` of the own blobset `b'` (the manifests of the new parts), then `set v<w> committed`, `SOURCE-CHECK`, `COMMIT-BLOBSET(b')`, `LAYOUT-CHECK`, `FENCE-CHECK(q)` or `FENCE-BUMP(q)`, `ADD-PART` of every copy with `{b'} ∪ B_s`, the group; retried on a new basis of the same layout after a fence conflict, definitive after a layout conflict |
| `M-OP-COMMIT-MOVE` | 9.9 | as `M-OP-COMMIT-ATTACH` into another table, and in the same `multi` for the source: `remove` of every chosen part record at version 0, `FENCE-CHECK(q)`, `PATCH-FENCE-BUMP(q)`, and the `MOVE` group in its log (`MultiLogs`: the only `multi` with groups in two logs). The choice takes the parts with a lowest block number of at most `2 · P0`, and is validated against I-PATCH, pending conversions, and the layout under which the structures were compared; after a conflict on the source the owner chooses again and references the blobsets it does not have yet |
| `M-OP-RELEASE`, `M-OP-FINISH` | 9.5 | per batch: `check v<w'>`, remove `refs/op-<o>`, the batch, create the released record; then remove the batches and the record |
| `M-OP-ABANDON-OWN` | 9.5 | after a refused validation (no source, a source below the last conversion layout, I-PATCH) or a final commit that failed `MaxRetries` times |
| `M-GC-OP-ABANDON`, `M-GC-OP-CLEANUP` | 9.6 | `set v<w> abandoned` of a running or committed operation or restore; per batch: `check` the abandoned record, remove the references that exist, the batch, create the released record; then remove the batches and the record |
| `M-OP-BACKUP-CONVERT`, `M-BACKUP-ACTIVATE` | 9.7 | an in-place backup: per batch, the operation-version and source-log checks, `refs/op-<o>` becomes `refs/backup-<id>`; then the operation `committed`, the source-log check and the backup `active` in one `multi`; then `M-OP-FINISH` |
| `M-OP-START`, `M-RESTORE-ATTACH` | 9.4, 9.7 | the `restore` record after reading the backup `active` (version `y`); one batch: `set` the record, `check` the backup `v<y>`, `LAYOUT-CHECK`, `ADD-PART` of every restored part with the backup's blobsets, the group; then `M-OP-FINISH` or `M-OP-ABANDON-OWN` of the record |
| `M-BACKUP-DELETE`, `M-BACKUP-RELEASE`, `M-BACKUP-FINISH` | 9.6, 9.7 | by the owner (adversary `bkdel`) or by GC for the backup of an abandoned operation: `set deleting`; per batch: `check`, remove `refs/backup-<id>`, the batch, create the released record; then remove the batches and the backup |

**GC.** In parts 1 and 2, one GC leader that never fails over (part 3 adds elections, rounds, and zombie leaders). A
write whose reads after `sync` are exact, because only GC changes
what it reads (collection, deletion, removal, released records, the cleanup of abandoned operations), is one step
together with its reads. `M-GC-ABANDON` reads what writers change too, so it may be issued for any blobset at any
time: a stale candidate makes it fail on its version. The two writes that race with registrations and pins,
`M-HORIZON-ADVANCE` and `M-TRUNCATE`, list in one step and write in a later one, so any number of registrations,
pins, updates, and session expiries can come in between (adversaries 7 and 13). Every GC write includes `GC-FENCE`
(I-GC); with one leader it is the check of `gc_generation` and the `check-absent` of the latch. GC's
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
pin; it lasts until the session's next expiry removes it (`ReExpire`, K11), so it does not hold GC back for ever
(part 3 checks this as a temporal property, `live_stale`). `w_stale_node` reaches it, and every invariant holds with
it.

**Operations.** In part 2 the source and the target are the table itself (part 3 adds other tables and Keeper
clusters): `ATTACH PARTITION q FROM` and
`REPLACE PARTITION q FROM` add copies of the regular parts of `q` (new part UUIDs and row IDs, the same blobsets);
an in-place backup references the parts of `q`, and its restore adds copies of them again. The owner is a node that
lags at position 0 when it pins, or, if the log was truncated past it, loads the snapshot; it applies the log to its
pin before it takes the sources (the gate of 9.2), and loads the snapshot when its next entry was deleted. The owner's
writes are single steps: each checks or sets the operation record at the version the owner last wrote (I-OP), so a
write applied late, after GC changed the record, is the same as one issued after it, which `opZombie` covers.

With `liveNodes`, `rd[x].mem` and `op[o].mem` hold the actual log prefix each node applied, including across `KRestore`.
`RdCurrent` and `OpCurrent` compare that prefix with Keeper, an abstraction of comparing the last entry's `czxid` and
`ctime`. A correct reader cannot query and a correct owner cannot select or write from a mismatch; `RdLogCheck` reloads
and re-registers, while `OpLogCheck` / `OpSourceGuard` stop the operation. `SOURCE-CHECK` matters even when the operation
record version survives the restore: without it a restored `writing` blobset could acquire an operation reference. The
mutant `NODE_NO_LOG_CHECK` removes all of these checks.

### Part 3: leaders, the node registry, assignments, Keeper restores, several tables

Part 3 makes every per-table variable a function of the table (`log[t]`, `st[t]`, `ldel[t]`, and GC's positions,
horizons, and listings), with the tables in `Tables` (`t1` in the configurations of parts 1 and 2, whose readers and
scheduler serve `t1`), and adds the GC-eligible processes `GCs` (`gc[g]`; part 2 had one GC leader), the
scheduler-eligible processes `Scheds` of `t1`, and the variables `sc` (the election state of every GC and scheduler
process), `ms` (the meta store: `gc_state` and the latest snapshot position of every table), `ks` (a Keeper backup and
its restore), `nd` (the process of the writer node), and `hv` (history for the invariants of part 3). Every part-3
actor and adversary is off unless the configuration switches it on, and the configurations of parts 1 and 2 switch
none on: each has the same number of distinct states as in `P0.3`'s last run, now with every part-3 invariant checked
as well.

| Switch | Turns on |
|--------|----------|
| `elect` | GC leader elections: every GC `multi` checks the leader's own candidate (`GC-FENCE`, `M-GC-GENERATION`, `M-GC-LATCH`); without it, the one GC process of parts 1 and 2 acts without a candidate |
| `rounds` | GC rounds (8.5): GC writes only inside a round (`Lim.gr` per process); a round starts with the regression check, `M-GC-LATCH` if it fails, `M-GC-GENERATION`, `raiseMonotonic` of the meta store's generation (`M-GC-LATCH` if it is already higher), and `M-GC-CLOCK`; `M-SNAPSHOT-PUBLISH` writes the snapshot position to the meta store |
| `leadLoss` | a GC or scheduler process loses its session (`Lim.lses` per process); the server closes it before or after the process notices: between the two the process is a zombie leader (adversary 14) |
| `node` | the node registry of the writer node: `M-NODE-HEARTBEAT` (`Lim.hb`) with lost responses applied late, restarts of the process (`Lim.rst`, adversary 6) with `M-NODE-START`, and `M-NODE-REMOVE` by GC |
| `wkFail` | a worker gives up after an exception (`M-RELEASE`) |
| `plan`, `opt` | `M-ASSIGN` planned in steps by the round of the scheduler, and by an `OPTIMIZE` as well; merges of patch parts |
| `single`, `dropPatches`, `ttl`, `ttlEmpty` | what may be assigned or happen: a merge of one part that applies patch parts, `DROP_PATCHES`, whole-part TTL drops, a TTL merge without rows |
| `maxAtt` | `M-CANCEL` of an unclaimed assignment after its first failed attempt (`max_merge_attempts`) |
| `kbackup`, `kA`, `kB`, `kIdle`, `kQuiet`, `kNoOpen`, `kLatch` | a Keeper backup taken at any time and restored later (adversary 5): the restore point before the last `M-GC-GENERATION` (`kA`) or after it (`kB`); `kNoOpen` leaves out the restore points at which a blobset was `writing` that was committed later (those are the points that need `rec`); `kIdle` restores only while no GC round is in progress; `kQuiet` restricts `kB` to the points that the snapshot check detects; `kLatch` adds the runbook rule |
| `purgeMid`, `undropAfterRestore` | the backup is between `PurgeRead` and `PurgePoint`, the restore follows the lost `PurgePoint`, and `UNDROP` starts only after that restore |
| `liveNodes` | readers and operation owners keep their session and the log they applied across `KRestore`; before a query, source selection or a write using the sources, the last applied entry must still identify a prefix of Keeper's log; a reader reloads and registers again, and an operation stops |
| `rec` | the commit records of 8.11: an insert or an update writes the record of its blobset (`ms.rec`) after the commit and before the acknowledgement, and then reads the blobset again; a deduplicated insert also writes the record of the insert that it repeats; GC looks for the record of an `abandoned` blobset before it deletes the first object, and collects only parts that were removed before its round began |
| `purge` | `M-TABLE-PURGE` by GC |
| `dclean` | `M-DEDUP-CLEANUP` by GC, for any hash at any time |
| `copyRep` | an operation of kind `copy` is a `REPLACE`: `FENCE-BUMP` and a `DROP_RANGE` group in `M-ATTACH-COPY` |

Scheduler processes take part in elections whenever `Scheds` is not empty. `Lim` also bounds the GC rounds per
process (`gr`), the candidate creates (`cand`) and session losses (`lses`) per GC or scheduler process, the
assignments (`asg`), the heartbeats (`hb`), and the restarts (`rst`). Requests of part 3 name their table (`tb`, `t1`
by default) and, for the P1 interim path, their issuer (`by: "sched"`, the scheduler leader); there are workers of the
merge service, `M-BOOTSTRAP` and `M-TABLE-CREATE` requests, rebalances, and `DROP TABLE` / `UNDROP TABLE` entries of
the database log (`e` the entry; `after` a request that the same node executed before, as nodes execute the entries
in order). Operations name their source and target tables (`src`, `tgt`), and kind `copy` copies across Keeper
clusters.

| Write | Specification | Modelled as |
|-------|---------------|-------------|
| `M-LEADER-CANDIDATE` | 11.2 | `create-eph-seq` of `{process, session}` under the role's node, through `net`: it may be applied late, also after its session was closed, and then belongs to the closed session until the server closes it again (K11, as `P0.6` established); a lost response is resolved by listing the candidates and finding ours by process ID (3.7), keeping the lowest and removing the others; a process acts as leader once it saw its candidate lowest |
| `GC-FENCE` | 3.4 | in every GC write: `check` of the own candidate (with `elect`), `check gc_generation v<w_gen>` of the round, `check-absent` of the latch; a failure ends the round |
| `SCHED-FENCE` | 3.4 | operation 0 of every scheduler `multi` and of the interim path's `M-MERGE` and `M-PART-DROP`: `check` of the own candidate; a failure ends the leadership in the process's view |
| `M-GC-LATCH`, `M-GC-GENERATION`, `M-GC-CLOCK`, regression check | 8.5 | at the start of a round, one step (a write in between only makes a versioned `multi` fail): the checks against the meta store (`cluster_id`, the generation not below the meta store's, the meta store's snapshot position not above the last entry of every table that is not purging), then the candidate check, `check-absent` of the latch, and `set gc_generation v<x>`, `raiseMonotonic` of the meta store, the clock; a failed check creates the latch |
| `M-NODE-START`, `M-NODE-HEARTBEAT`, `M-NODE-REMOVE` | 11.1 | below ("Node registry") |
| `M-ASSIGN`, `M-CLAIM`, `M-RELEASE`, `M-REASSIGN`, `M-CANCEL` | 11.5 | below ("Assignments") |
| `M-MERGE` operation 5 | 7.2 | a worker's commit removes its assignment with any version; the interim path's commit has no assignment |
| `M-BOOTSTRAP` | 11.3 | one `multi`: `create R/cluster_id` (the guard), `gc_generation`, `gc/clock`, `leaders/gc`; the parents without data are not represented |
| `M-TABLE-CREATE` | 11.4 | one `multi`: `create T` (the guard), its nodes, the `CREATE_TABLE` entry; a failure of the guard means the catalog exists |
| `M-TABLE-CREATE` attachment registration, `M-TABLE-DROP` | 11.4 | `TableAttach`, `TableDrop`: the same-value `set` of `T/attachments` serializes registration with the final-owner drop; `T/dropped` is checked before activation and on every retry. `InvAttachments` requires no registered owner in `dropped` or `purging` state |
| attachment move | 11.4 | `TableMove`: one `multi` with the same-value `set` of `T/attachments`, the `create` of the destination, the `remove` of the source, and the check of `T/dropped`. `InvLastOwner` requires that a live catalog keeps an owner |
| `M-TABLE-UNDROP` | 11.4 | `TableUndrop`: executing entry `e` sets `T/dropped` to `live`; activation registers the owner again |
| `M-TABLE-PURGE` | 11.4 | the round retains the purge decision and the `T/dropped` modification identity in `pm`, including across `KRestore`; step 1: read `T/dropped` (`x`), later `GC-FENCE`, `set v<x> {purging}`; every later step also has `PURGE-CHECK` (`CheckStat` of the version, `mzxid`, and `mtime`, abstracted by `chkid`); step 2 publishes the final snapshot and removes the log; step 3 abandons and cleans the listed operations; steps 4–5 collect every final part and delete unreferenced blobsets; step 6 removes the subtree; `PurgeResume` starts a later round over a table already `purging` |
| `M-DEDUP-CLEANUP` | 11.6 | `GC-FENCE`, `remove` of any hash or of an empty `T/dedup/<q>` (`ZNOTEMPTY`: the node stays) |
| `M-BUCKET-MAP` | 11.7 | `set T/bucket_map v<x>`; `ZBADVERSION` fails the rebalance |
| `M-OP-START` (copy record), `M-ATTACH-COPY`, `M-OP-DONE` | 9.4, 9.5 | below ("Operations across tables and clusters") |
| `M-OP-PIN` operation 6 | 9.2 | `check T_s/log`, added by `P0.4` (see "Table lifecycle"): a failure ends the operation with the exception of a dropped table |

**Leaders and their fences.** A GC or scheduler process creates a candidate (`Lim.cand` creates), is elected when its
candidate is the lowest of the role, and acts as leader until it notices that its session is gone. The server closes a
session at any time with `leadLoss` and removes its candidates; until the process notices, it is a zombie leader that
goes on with its round or its writes (adversary 14), and a candidate create of that session that is still in flight is
applied late and leaves a node of the closed session (K11). A zombie's writes fail on its fence: its own candidate is
gone for ever, because candidate numbers are never reused within one Keeper history, and a newer GC leader's round has
bumped `gc_generation`. The history records the leader term (the candidate's sequence number) of every role `multi` that
Keeper applied, and `InvLeaderTerms` checks that the terms never decrease in application order: no write of an earlier
leader applies after one of a later leader. Each check of the two fences has a mutant: finding the candidate by its
process instead of its sequence number (`GC_FENCE_BY_OWNER`, `SCHED_FENCE_BY_OWNER`), no candidate check
(`GC_FENCE_NO_CANDIDATE`), no fence at all for the scheduler (`SCHED_FENCE_NONE`), and no generation check
(`GC_FENCE_NO_GENERATION`, which a Keeper restore needs: see below; against a zombie GC leader the candidate check
suffices). With the check by process, any candidate of the process passes the fence of an earlier term. TLC's shortest
counterexamples show two ways: for GC, the zombie's late create of its closed session (K11) restores its fence after a
newer leader's round started; for the scheduler, a `DROP PART` that the zombie planned in its old term is applied late
(K12), after the same process was elected again in a new session and the newer term's `DROP PART` applied. The interim
path needs two role `multi`s for this, so the scheduler's mutants run on `sched_drop` (two `DROP PART`s and one
scheduler process, whose next session is the newer leader). The candidate check is also the first operation of
`M-GC-GENERATION` and `M-GC-LATCH`, and the GC mutants change it there too: a zombie GC leader that starts a round is
the write that `InvLeaderTerms` catches.

**GC rounds and Keeper restores (adversary 5).** With `rounds`, a GC process writes only inside a round, which starts
as described above and ends at any time or when `GC-FENCE` fails. `KBackup` takes a backup of every Keeper node (the
logs included) at any time; `KRestore` later replaces Keeper with it. The requests in flight are lost and every
waiting client resolves its outcome; the processes keep their memory (GC its round, `w_gen`, its applied positions
and horizon; with `liveNodes`, also a reader's or operation owner's applied log); the objects of the blobsets that only the lost history knows stay in the object storage without a node.
`InvRestoreSafe` states design 5.6: once Keeper is restored, no blobset committed after the restore point is deleted
(the data written after the restore point stays recoverable from the object storage). The restore point is either
before the last `M-GC-GENERATION` (`restore_a`): then the round in progress fails `GC-FENCE` on the generation and
the next round's regression check latches GC; or after it (`restore_b`): then nothing in Keeper tells a round in
progress that Keeper was restored, and `GC-FENCE` passes. A new round detects the restore only through the snapshot positions
in the meta store, and only while no commit after the restore has carried the log past them (`restore_quiet` restricts the
restore point to those cases). What protects the data then is the orphan scan itself: it deletes the objects of a blobset
without a node only if the meta store has the tombstone that GC writes before `M-GC-REMOVE-BLOBSET` (`ms.tomb`, `P1.16`), and
latches GC otherwise. `restore_b` and `restore_b_idle` (`kIdle`: every round ended at the restore) pass for that reason; see
"A Keeper restore after the last generation bump" below. With the runbook rule (`kLatch`: the operator
creates the latch in the restored Keeper before GC starts again) every GC write fails `GC-FENCE`, and
`restore_latched` passes, also with the restore point inside a round (`w_backup_in_round_latched`).

With `rec` the restore point may also be one at which a blobset was `writing` that was committed later. `InvAckedKept` states what the
commit records (8.11) promise then: a row whose insert or update was acknowledged, before or after the restore, is still in an object
that is not deleted. It is weaker than `InvRestoreSafe` on purpose: a commit that nobody acknowledged has no record, and GC may delete it.

**Node registry (adversary 6).** The writer node's process sends heartbeats (`set v<v>` through `net`, so a lost one
can apply late, also after a restart). On `ZBADVERSION`, `ZNONODE`, or an unknown outcome it reads the record after
`sync`: its process ID means an earlier heartbeat applied (adopt the version), anything else that it is a zombie, which
stops all catalog work. A restart (`Lim.rst`) replaces the process: the old one's requests in flight may still apply
(K12) and its attempts stay `writing` until GC abandons them (`zombie` covers the verdict); the new process reads the
record and sets it with the next incarnation (or creates it with its attempts container), retrying when a late
heartbeat moved the version and refusing to start when another process started; the user retries an `INSERT` that was
in progress, with new attempt UUIDs and the same data, so the retry is deduplicated against the old attempt's late
commit (or the old commit fails on the retry's hashes), and the other requests in progress end with an unknown outcome.
GC removes the record (`M-NODE-REMOVE`, with `GC-FENCE`) at any time once no attempt is left; the process's next
`M-INTENT` fails on the attempts container and its next heartbeat finds the record gone: it is a zombie. The removal
uses the current version, so it covers the operator's decommissioning too, which uses the version the process knows
and fails where this one may succeed. `M-NODE-START` reads the record in one step and writes it in the next, without
a lost response: the implementation resolves one by the process ID, which is new at every start, so a late
application only fails on the version or on the existence of the record.

One consequence that is not a safety issue: when the record is removed while a heartbeat of an earlier process is in
flight, and a new process creates the record again at version 0, the late heartbeat (`set v0`) can apply to the new
record. The new process then finds another process ID and stops as a zombie; an earlier process that is still running
adopts the record: one live process per record, as before. Blobsets are judged by the record (8.4), so nothing depends
on which of the two survives.

**Assignments.** The scheduler leader assigns a merge, a `MUTATE`, or (`ttl`) a whole-part TTL drop of its applied state
at the tip: `M-ASSIGN` with `SCHED-FENCE` and the `set` of `T/merges/queue` with the version of its listing, `Lim.asg`
assignments, the same sources possibly more than once, as a lagging or zombie scheduler would. It reassigns an owned
assignment at any time (`M-REASSIGN`, the owner declared dead: `zombie`), and cancels one (`M-CANCEL`) for the reasons of
`MergeScheduler`: a source or a patch part to apply is no longer active, a fence or the layout version of the basis moved,
its mutation was killed, an earlier assignment has the same source, or (`maxAtt`) it failed too often. A worker claims an
unowned assignment together with the `M-INTENT` of its blobset (`M-CLAIM`; a lost response is resolved by 3.7: our owner
and blobset in it mean applied, an unchanged version means not applied, anything else means skip it), commits `M-MERGE`
with the assignment's sources, basis, and result, removing the assignment, or gives up (`M-RELEASE` with `wkFail`, whose
three variants are one step because each is versioned). An assignment that only removes parts (`TTL`, `DROP_PATCHES`) is
claimed without a blobset and committed by `M-PART-DROP`; with `ttlEmpty`, a merge can also turn out to have no rows, and
commits `M-PART-DROP` of its sources and then `M-ABANDON-OWN` of its blobset. A worker with `by: "sched"` is the local
executor (`merges_executor = 'local'`): its commit has `SCHED-FENCE` too. `InvAssign` checks that an assignment whose merge
was committed is gone. No invariant depends on the versions of `M-CLAIM`, `M-REASSIGN`, and `M-CANCEL`: the consumption of
the sources with version 0 keeps every duplicate or stale assignment from committing twice.

**Planning in steps (`P2.9`).** Regular parts are safe whatever is assigned twice, but a merge of patch parts is not: a
merge of regular parts that applies one of two patch parts, and a merge of the two, can both commit, and then the merged
patch part has one update that the result has and one that it does not (specification 7.2). `InvPatchSpan` states that this
never happens. With `plan`, two planners of the leader, its round and (with `opt`) an `OPTIMIZE`, work as the code does:
they list the queue and its version, take the applied state at the tip *after* that, choose an assignment on that state
minus what the listed assignments use, and write `M-ASSIGN` at any later time. A planner that writes late is also a late
copy of an `M-ASSIGN` whose answer was lost, after which the scheduler started a new round (K12). Each rule has a mutant:
the version of the queue in `M-ASSIGN` (`mut_assign_no_queue_version`), the state after the listing
(`mut_plan_state_first`), and, for the range of versions that a merged patch part spans, the patch parts and results of the
queued assignments (`mut_plan_no_usage`, `mut_plan_no_result_versions`), the versions of pending mutations
(`mut_plan_no_pending_versions`), and those of the active parts (`mut_plan_no_part_versions`). A merge of regular parts on
different sides of an update that it does not apply loses the update for some rows (`mut_plan_across_unapplied`,
`InvRows`).

The check of the applied patch parts in operation 4 of `M-MERGE` has no mutant, because no invariant depends on it once
these rules hold: no other write removes a patch part that a queued merge applies. `patch_no_applied_check` runs
`patch_merge` without the check, and passes with the same number of states. The implementation keeps the check: it holds
also if a planner has a bug.

**Table lifecycle.** A table may be absent initially and created by `M-TABLE-CREATE` requests; `DROP TABLE` and
`UNDROP TABLE` entries are executed by nodes in database-log order (`after`), possibly by a node lagging behind a later
entry, and `M-TABLE-PURGE` by GC races both. `InvLifecycle` checks that a log has one `CREATE_TABLE` and that no purge
starts on a table that a later `UNDROP` made live; the purged table is the documented exception to the invariants
about deletion of its own parts (11.4, step 4: they are collected without the horizon condition), while blobsets it
shares with another table stay referenced (`w_purge_shared`), and the sources of an operation that is not abandoned
stay protected. The model found that the specification did not protect them: `M-OP-PIN` of a lagging node could apply
after step 2, escape the list of step 3, and take sources that step 5 deletes (configuration `purge_shared`, violation
of `InvNoDeleteReadable`; `M-OP-REF` then met the case that 9.3 calls impossible). `M-OP-PIN` now checks `T_s/log`
(operation 6), so every operation of the table either is listed in step 3 or fails to pin (`w_pin_purged`); the mutant
`mut_op_pin_no_log_check` brings the violation back. An `M-TABLE-CREATE` that arrives after the purge (a replica
replaying the `CREATE` entry late) would start a second instance of the table with a new log; the model has one
instance per table and does not deliver it (see "Abstractions"). `M-BOOTSTRAP` and `M-BUCKET-MAP` have their own
invariants (`InvBoot`, `InvBucketMap`).

Persistent attachment owners are modelled in configuration `attachments`: two owners register, drop, and race a
last-user drop. A same-value `set` of `T/attachments` serializes registration and removal, and a check of `T/dropped`
prevents activation after the final drop. `InvAttachments` requires that no owner remains in `dropped` or `purging`
state. The mutants `mut_drop_no_attach_version` and `mut_attach_no_drop_check` remove those guards and must violate it.

In configuration `attach_move` the request `tmove` moves the attachment of one owner to another, with the operations of
`CatalogAttachments::moveAttachment`: the same-value `set` of `T/attachments`, the `create` of the destination unless it is
registered, the `remove` of the source, and the check of `T/dropped`. It races the drop by the source, the drop by the
destination, the registration of the destination, and GC. `InvLastOwner` requires that the last owner leaves a catalog only
by marking it dropped: otherwise the catalog stays live without an owner, and no `DROP TABLE` is left to drop it. Without the version of `T/attachments` (`mut_move_no_attach_version`), the move does not see that
the destination, which it read as registered, was dropped in between, and removes the last owner. A move that removes the
source before it creates the destination (`mut_move_source_first`) leaves the catalog without an owner in between. The check
of `T/dropped` is defence in depth: `move_no_drop_check` passes without it, with every invariant, because each drop that
marks the catalog also changes the version of `T/attachments`.

Configurations `attach_dbremove` and `attach_dbremove_undrop` have a `Replicated` database whose last replica is removed (the
request `dbremove`). The database can be in another Keeper than the catalog, so no `multi` covers both: a registration reads
`T/attachments`, asks whether the database exists in a step of its own (`AttachDbCheck`), and then sends its `multi`; the
cleanup is a `tdrop` after the removal. `InvRemovedDatabase` requires that the catalog has no owner of the database once the
cleanup is done, because nothing would remove it later. This needs three things: the registration asks at all
(`mut_attach_no_db_check`), it asks after the read (`mut_attach_db_check_first`), and a drop changes the version of
`T/attachments` also if its owner is absent, both while another owner keeps the catalog live (`mut_drop_absent_no_version`)
and while an `UNDROP` entry does (`mut_undrop_absent_no_version`). The model does not have the restore of a database, whose
registration also asks whether another replica is active.

These two know which catalog to clean up. In `db_catalogs` and `db_given_up` the cleanup finds it (field `list` of the `tdrop`)
in the Keeper of the database: in the stub of the table, or in the record of a catalog without a stub. `DbStep` has the
`multi`s there, each of which checks that the last replica is not removed: `dbrec` records the catalog before the registration,
`dbcommit` commits the query (creates the stub, removes the record) or fails, `dbdetach` is `DETACH TABLE PERMANENTLY` (removes
the stub, creates the record), `dbdrop` is the commit of a `DROP TABLE`, after its `tdrop`. The last replica is removed at any
moment. `InvRemovedDatabase` needs the record before the registration (`mut_register_no_record`), the record of a detached table
(`mut_detach_no_record`), and a cleanup that reads the records (`mut_cleanup_stubs_only`). In `db_given_up` another replica gives
up waiting for a query (`dbgiveup`), and later queries commit and drop the same table: the registration must ask for this too
(`mut_attach_no_try_check`). In the model the catalog exists before the record, while a query records the catalog and then
creates it. The record of a table that `CREATE OR REPLACE TABLE` replaces is not modelled: its steps are those of a detached
table, followed by its `tdrop`.

**Operations across tables and clusters.** An operation's source and target may be different tables: the pin, the
references, and the releases are in the source table, the final commit is checked against the target's basis and
appended to the target's log. A copy across Keeper clusters (kind `copy`) starts its copy record and the `M-INTENT` of
its own blobset `b'` on the target's cluster after the last reference batch (the copy of the data is part of that
step), commits it with `M-ATTACH-COPY` (the copy record `v<w'>` committed, `COMMIT-BLOBSET(b')`, `LAYOUT-CHECK`,
`FENCE-CHECK(q)`, `ADD-PART` with `{b'}`, the `ATTACH` group; with `copyRep`, `FENCE-BUMP(q)` and the `DROP_RANGE` group of a
`REPLACE`), ends the source operation with `M-OP-DONE`, releases the
source's references, and removes the copy record. GC may abandon the operation, the copy record, or `b'` at any time
(`opZombie`, `zombie`); the copy record guards the target's commit. The two clusters are one store here: their nodes
are disjoint, no `multi` spans both, and one GC process serves both.

### Invariants

| Invariant | Checks | Source |
|-----------|--------|--------|
| `InvLogWellFormed` | the log is `CREATE_TABLE` followed by whole groups | I-LOG |
| `InvNoSkippedGroup` | no group fails the defense-in-depth checks: consumed and detached parts are active, attached and dropped detached parts are detached, no part UUID is added twice, every version a header records follows from the applied state, `P < s` | 5.3, I-PART, I-FENCE, I-BASIS, I-LOG |
| `InvKeeperCoupled` | Keeper's fence and version nodes equal the applied state at the tip; a part record is at version 0 exactly while the part is active or covered and not collected by GC, at version 1 exactly while it is detached | I-PART, 4.2 |
| `InvExactlyOnce` | no commit is in the log twice (except the idempotent `KILL_MUTATION`); a committer reports "applied" only for a commit in the log, and a commit it reported as not applied (failed, deduplicated, refused) never appears, also later, while its lost copies are still in flight | 3.6, design 10 (no lost or duplicated rows, no commit after abandonment) |
| `InvNoViolation` | no committer meets a failure that the specification calls a violation | 3.5 |
| `InvBlockNumbers` | regular parts have even block numbers and disjoint ranges per partition, patch parts `2P + 1` with `P` before their header, or the range of the patch parts that were merged, mutation versions are even | design 5.4, D10 |
| `InvPatchSpan` | the range of data versions of an active patch part does not contain the data version of an active regular part of its base partition: the part has all the updates of the patch part or none | 7.2, design 9.3 (otherwise the patch part could be neither applied to the part nor skipped) |
| `InvPatchOrder` | in a base partition, a lightweight update committed after another one has `P` at or after the end of the other's group | derived property of 7.11 |
| `InvRows` | every row is in exactly one active (or detached) part, and the mutations, conversions, and lightweight updates it has, or will get from the pending mutations and active patch parts above its part's data version, are exactly those it is owed by the meaning of the groups in log order | design 10 (no lost rows, no duplicated rows), I-MUT, I-PATCH, design 9.3 |
| `InvLayout` | no active part misses a conversion: a part written under an older layout than a committed conversion still has that conversion pending | I-LAYOUT |
| `InvDedup` | two inserts of the same sub-insert hash into a partition are both in the log only if a range drop of that partition, or a detach whose first basis is not before the first insert, lies between them, or (part 3) `M-DEDUP-CLEANUP` removed the hash between them | design 5.11, 11.6 |
| `InvR1R2` | `refs` exists exactly while its blobset is `writing` or `committed`; every active or detached part references only committed blobsets, and its references exist; so does every part record that GC has not collected yet | R1, R2 |
| `InvBlobsets` | the blobset state machine of 8.1: `writing` at version 0, `committed` and `abandoned` at 1, `deleting` at 2; a writing blobset has its attempt entry, an attempt entry belongs to a writing or abandoned blobset, every reference is to a committed blobset | 8.1, R3, design 10 (no reference added to a `deleting` or `abandoned` blobset) |
| `InvNoCommitAfterAbandon` | no part in the log reads a blobset that is writing or abandoned, whichever order a commit and an abandonment were tried in | I-BS1, design 10 |
| `InvNoDeleteReachable` | no blobset whose objects were deleted is read by an active or detached part, is referenced, or belongs to a backup that is writing or active | I-BS2, design 10 (no blob deleted while reachable) |
| `InvNoDeleteReadable` | no blobset whose objects were deleted belongs to a part removed after `gc_horizon`, to a part that a running query of a registered reader reads, or to a source of a pinning operation that is not abandoned | I-H2, design 10 (no blob deleted while a pinned reader can read it) |
| `InvH1` | every reader node and every pinning operation that is not abandoned is pinned at or above `gc_horizon`, which is the value GC acts on and at most GC's applied position | I-H1, design 10 (no reader pinned below an acted-on horizon) |
| `InvT1` | `truncated_below` is at most `applied + 1` of every reader node, `pinned + 1` of every pinning operation that is not abandoned (not with `truncFree`), and the snapshot position; no entry at or above it is deleted | I-T1 |
| `InvNoServeTruncated` | a registered reader that serves or waits at its gate can apply its next group | design 10 (no node serving a table below `truncated_below`) |
| `InvOps` | the versions of operation and restore records; each operation and each restore commits at most once, and never after it was abandoned while running; no owner met a failure that the specification calls a violation (including `ZNONODE` on `M-OP-REF` while its check passed, and a failed `M-BACKUP-RELEASE`) | I-OP, 9.3, design 10 (no multi-step operation commit after abandonment) |
| `InvMoveOnce` | with a move: no row is in two tables, active or detached (a copy of `ATTACH` or `REPLACE` has row IDs of its own) | I-MOVE, design 10 (no duplicated rows) |
| `InvMoveRows` | with a move: the parts that its `ATTACH` group adds to the target have exactly the rows that its `MOVE` group took out of the source, with every update, conversion and mutation that the source owed them, except pending mutations | I-MOVE, 9.9, design 10 (no lost rows) |
| `InvGCSound` | GC never met a failure that the specification excludes: `M < H`, a failed collection, deletion, removal, abandonment (other than on its version), or cleanup, a blobset node found by the orphan re-check | 8.5–8.9, 9.6, 10.5 |
| `InvLeaderTerms` | part 3: the `multi`s of a role (GC; the scheduler of a table) that Keeper applied carry non-decreasing leader terms (candidate sequence numbers), so no write of an earlier leader applies after one of a later leader | design 5.16, 11.2, design 10 (zombie GC or scheduler leader) |
| `InvRestoreSafe` | part 3: after a Keeper restore, no blobset committed after the restore point is deleted | design 5.6 (data written after the restore point stays recoverable), design 10 (no lost rows under adversary 5) |
| `InvNoLostState` | with `liveNodes`: no reader starts a query and no operation selects or writes from its remembered log after Keeper has another history | I-LIVE, sections 9.2 and 10.6, design 10 (no wrong `SELECT` or operation commit from a lost log) |
| `InvLifecycle` | part 3: one `CREATE_TABLE` per log, at position 0; no purge of a table that an `UNDROP` entry later than the purged `DROP` made live | 11.3, 11.4 |
| `InvAttachments` | no catalog with a registered attachment owner is in `dropped` or `purging` state | 11.4 |
| `InvLastOwner` | a live catalog that had an attachment owner has one (checked in `attachments`, `attach_move` and their mutants, and in `attach_dbremove`, `db_catalogs` and `db_given_up`, where no `UNDROP` runs: an undropped catalog has no owner until its table is activated) | 11.4 |
| `InvRemovedDatabase` | once the cleanup of a removed `Replicated` database is done, the catalog has no attachment owner of it (checked in `attach_dbremove`, `attach_dbremove_undrop`, `db_catalogs`, `db_given_up` and their mutants) | 11.4 |
| `InvBucketMap` | part 3: the epoch of `T/bucket_map` counts its changes, each made from the map it read; a rebalance reports applied exactly when its map was written | 11.7 |
| `InvBoot` | part 3: at most one `M-BOOTSTRAP` reports applied, and `R/cluster_id` is the one it wrote | 11.3 |
| `InvAssign` | part 3: an assignment whose merge was committed is gone | 11.5 |
| `InvAckedKept` | with `rec`: after a Keeper restore, the rows of every acknowledged insert (deduplicated ones included) and update are in a blobset whose objects are not deleted, one that held them at the restore or one of the restored catalog | 8.11, design 5.6 (no acknowledged row is lost) |
| `InvLostCommitOnlyAfterRestore` | with `rec`: GC finds a commit record on an `abandoned` blobset only after a Keeper restore | 8.11 |
| `InvT1Log` | the part of `InvT1` without the readers and operations | I-T1 |
| `InvLogBound` | the bound on the log length never cuts a behaviour (all configurations are explored completely) | |

`InvRows` defines what each row is owed independently of the parts: a mutation applies to the rows active at its
position, a lightweight update linearized at `P` to the rows active at `P` (design 9.3), a detach keeps a row's value
(and loses only mutations not yet applied to the part, as in `MergeTree`), an attach gives it back, a range drop or a
`DROP PART` removes it. Killed mutations are excluded on both sides, because a `MUTATE` result committed concurrently
with `KILL MUTATION` stays (7.9).

In part 3 every invariant is checked for every table. A table being purged is the exception of 11.4 (step 4) for its own
parts: `InvNoDeleteReachable` and the horizon clause of `InvNoDeleteReadable` skip them, and `InvR1R2` requires their
references only while their record exists (`M-GC-COLLECT-PART` removes both in one `multi`), while the running queries
of registered readers and the sources of operations that are not abandoned stay protected. After a Keeper restore
(configurations `restore_*`), `InvExactlyOnce`, `InvOps`, `InvH1`, `InvKeeperCoupled`, and `InvGCSound` are not checked:
they compare Keeper with what the processes remember or reported, which a restore invalidates by definition (a commit
reported as applied is no longer in the log). The deletion invariants then count only the deletions after the restore
that the lost history had not decided, and `InvRestoreSafe` states what must hold for the data written after the restore
point. The configurations `restore_b_open*` and `restore_b_stale_horizon` check `InvAckedKept` instead of `InvRestoreSafe`;
`restore_b_horizon_*` and `restore_b_lost_removal` check neither, because their `DROP PART` removes rows that were acknowledged.
In `restore_b_trunc` the reader updates its node, and the restore brings back the node with the older position, although GC listed
the newer one and the reader has it. So it checks the part of `InvT1` about the log (`InvT1Log`), and `InvNoServeTruncated` for the position that
the reader has.

### Abstractions

- Snapshots are positions: publishing one, loading it, and applying the log after it are exact (the snapshot objects
  are always valid, and `StateAt` gives the state at any position). Parts 1 and 2 have one table and one Keeper
  cluster. Part 3 has up to two tables, each with its own log, applied state, horizon, and GC positions, and represents
  a second Keeper cluster (operations of kind `copy`) by disjoint nodes of the same store, served by the same GC
  processes; no `multi` spans both clusters.
- `M-INTENT` is applied atomically together with the writing of the attempt's objects. Its unknown outcome is the
  adversary `lostIntent`: the writer starts again with a new UUID, and the lost intent, applied later, is an attempt
  that no process tracks; the self-cleanup of 8.3 or GC abandons it.
- Without `elect` and `rounds` (parts 1 and 2), one GC leader in one round that never fails over: `GC-FENCE` is the
  generation check and the latch's `check-absent`. Part 3 adds the elections, the candidate check, and the rounds
  with `M-GC-GENERATION`, `M-GC-LATCH`, `M-GC-CLOCK`, and the regression check. Owner liveness (8.4) and the hygiene
  timeouts of Keeper time (K10: `old_parts_lifetime`, `orphan_grace`, `blobset_owner_timeout`, the age of a node record
  and of a dropped table) are hygiene: GC may declare any owner dead at any time (`zombie`, `opZombie`), collects any
  part at or before the horizon at once, deletes orphans without waiting, removes a node record whenever no attempt is
  left, and purges a dropped table whenever it likes. `M-GC-CLOCK` is written but its time is not read.
- Leader candidates are never resigned: resigning removes the candidate, which a session loss does too (`leadLoss`).
  A process notices its session loss at any time after the server closed it, which bounds nothing: until then it is a
  zombie leader. The server closes a session either before or after the process notices it.
- A Keeper restore replaces every node at once and loses the requests in flight. The processes keep their memory; the
  latch of the runbook (`kLatch`) is created together with the restore and never removed, because the recovery of the
  data written after the restore point (design 5.6) is an operator procedure (`P6.3`) outside the model.
- One instance per table: an `M-TABLE-CREATE` that arrives after the table's purge would create a second catalog for
  the same UUID with a new log (11.4: an empty catalog that the following `DROP` entry purges again) and is not
  delivered. Requests of the purged instance that are still in flight fail on the new one where they remove or check
  its nodes; an insert whose checks find version 0 or absence (no `ALTER` or range drop happened) could commit into it
  and is purged again with it.
- The objects of a blobset are implicit: they exist while its node does, and the journal lists all of them (it may also list keys
  that were recorded in advance and never written, which the model does not need: deleting them changes nothing). Zombie
  writers add objects that the journal does not list (`objs`).
- `M-GC-COLLECT-PART` and `M-GC-DELETE` run for any candidate at any time; the bookkeeping of 8.10 (the
  pending-removal list of the next snapshot) is a liveness rule and is not modelled.
- At most two readers (configuration `readers2`), of table `t1`; a first registration loads the snapshot. The
  batching of
  `M-READER-UPDATE` (10.4.1) is one update per step, which is the same for safety: positions are read and written as
  values, and each update only raises them.
- In part 2, multi-step operations run on the table itself (source = target), so every copy is an `ATTACH` or
  `DROP_RANGE` group of the same log; the restore goes into the same table too, and its parts are validated against
  the table's last conversion layout like attached copies. Part 3 adds a target table (`op_cross`, `purge_shared`) and
  copies across Keeper clusters (`op_copy`). One reference batch per source blobset; the final commit and the restore
  are one batch. The owner's writes have no unknown outcome: by I-OP a late application is the same as a later issue,
  which the adversary `opZombie` covers. If GC abandoned a committed operation before its owner resolved a lost response, the
  code reads the outcome from the target's log (gtest
  `SharedCatalogOperationCommit.OutcomeOfAnAbandonedOperationIsReadFromTheLog`). A copying backup is the source side of `op_copy` (pin, references,
  `M-OP-DONE`, release) without a target commit, and a restore from it is the target side (`M-ATTACH-COPY`) with a
  `restore` record instead of the `copy` record; neither has a check that `op_copy` lacks, and they are not
  configured separately.
- In parts 1 and 2, `M-MERGE` and `M-PART-DROP` are issued without an assignment (operation 5, respectively 3) and
  without `SCHED-FENCE` (operation 0 of the P1 interim path) by any number of executors from any applied state, which
  part 3 shows is sound: the merges of workers remove their assignment (`assign`), those of the interim path carry
  `SCHED-FENCE` (`sched_interim`, `sched_drop`), those of the local executor both (`assign_local`), and no other invariant
  depends on either.
- `M-DEDUP-CLEAR` removes all its hashes in one step; its batches are removals without checks.
- Patch parts: one patch partition per base partition, so all updates of a partition have the same columns. The updates of
  a merged patch part are a set: the order in which their values are applied is the order of their versions, as in
  upstream. Patch parts are applied by merges and mutations of regular parts, merged with each other through assignments,
  removed when obsolete, and covered by range drops. The planner of the model may merge patch parts in more cases than the
  implementation, which also refuses a merge of regular parts with a patch part between them that it does not apply.
- An assignment of a `MUTATE` does not name the patch parts that the mutation applies, as in the implementation: the check
  of `mutation_fence` in `M-PATCH` and the `v0` of the source protect it.
- Not modelled because they add no new `multi` or check: an insert block above `max_parts_per_commit` (several
  `M-INSERT`s, each modelled), `DETACH PARTITION`, `ATTACH PARTITION`, and `DROP DETACHED PARTITION` above it or of several parts
  (several `multi`s, each modelled), `DETACH PARTITION ALL` (the detaches of its partitions), TTL (rows
  expiring in a merge; the commits of TTL drops and of TTL merges without rows are modelled), the asynchronous insert repeated after a layout conflict (a new insert,
  after `M-ABANDON-OWN` of the first one).
- Rows are abstract: an `UPDATE` touches every row of the partition, a mutation every row of its partitions; values
  are the sets of operations applied, ordered by version, which is how both the reference and the parts order them.

## Configurations

Generated by `gen_configs.py`; `configs.tsv` lists them with their expected result. Six kinds:

- **Protocol** (`pass`): the specification as written (and `op_trunc_free`, the variant of the open item below);
  every invariant must hold in every reachable state.
- **Liveness** (`live_stale`, `pass`): the temporal property `LStaleRemoved` (a reader node of a closed session is
  eventually removed) under weak fairness of the server's session expiry (`LSpec`); TLC checks it on the complete
  state graph.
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
  sources before its pin, `M-OP-REF` or `M-OP-BACKUP-CONVERT` without its check, the final commit with any version, without
  `LAYOUT-CHECK`, without `COMMIT-BLOBSET(b')`, or without the references of the new parts to the source's blobsets, `M-BACKUP-ACTIVATE` or `M-RESTORE-ATTACH` writing its record with any version,
  `M-RESTORE-ATTACH` without the check of the backup. Two checks of part 2 have no mutant, because no invariant
  depends on them, which the model shows: `FENCE-CHECK(q)` of `M-OP-COMMIT-ATTACH` (the copies are numbered above
  every range drop before their group, design 5.5, and the operation validates nothing that a fence version
  protects), and the record check of `M-OP-RELEASE` (removing the batch already makes the owner's release and GC's
  cleanup of a batch exclusive; the check only stops the owner). Nor do checks that cannot fail in the model: those of
  writes issued in one step with their reads (GC's writes whose reads only GC changes, `M-BACKUP-RELEASE`, and
  `M-GC-OP-ABANDON`, whose version only decides whether GC abandons a running or a committed operation, both of which
  are allowed), and the defense-in-depth checks (`v0` in `M-GC-COLLECT-PART`, the orphan re-check). Part 3, each on
  the protocol configuration it names: `GC-FENCE` finding the leader's candidate by its process (a zombie's late
  create of a closed session, K11, then restores its fence) or without the candidate check (`InvLeaderTerms` on
  `gc_failover`); `GC-FENCE` without the generation check, and the regression check without its generation or its
  snapshot comparison (`InvRestoreSafe` on `restore_a_zombie` and `restore_quiet_zombie`); `GC-FENCE` ignoring the latch
  (`InvRestoreSafe` on `restore_latched_zombie`; without dead owners the tombstones alone keep the data, and these four mutants
  pass); the orphan scan without the tombstone (`InvRestoreSafe` on `restore_b` and
  `restore_b_idle`), and a tombstone written after the removal of the node (`InvLostOnlyAfterRestore` on `gc_zombie`);
  the commit records (`InvAckedKept`): GC does not look for the record, the writer does not read the blobset again after it, or takes
  a missing blobset for one that was merged (all on `restore_b_open`), a deduplicated insert does not write the record of the first
  one (`restore_b_open_dedup`), a round collects the sources of a merge that committed after it began (`restore_b_open_merge`);
  `M-GC-COLLECT-PART` without `PASS-CHECK`, or with a check of the version of `gc_horizon` instead (`InvNoDeleteReadable`); `M-HORIZON-ADVANCE` with only `PASS-CHECK`;
  no `M-GC-PASS` before the list, for the horizon and for the truncation (`InvNoServeTruncated`); `M-TRUNCATE` with only `PASS-CHECK`, and `M-LOG-DELETE` without it (`InvT1Log`);
  GC that does not read the last log entry it applied after `M-GC-PASS` (`InvR1R2`); a reader or operation owner that keeps its
  applied log across a restore without the identity check (`InvNoLostState` on `restore_live_reader` and `restore_live_op`);
  `SCHED-FENCE` by process or absent (`InvLeaderTerms` on `sched_drop`);
  `M-MERGE` of a worker keeping its assignment (`InvAssign`); `M-NODE-REMOVE` removing the attempt entries with their
  container (`InvBlobsets`); `M-TABLE-PURGE`'s point of no return with any version, `M-TABLE-DROP` ignoring the entry
  that set the state, `M-TABLE-CREATE` with create-if-absent (`InvLifecycle`); the final-owner drop without the
  attachment-container version and registration without `T/dropped`'s check (`InvAttachments`); the move of an attachment
  without the attachment-container version or with the source removed first (`InvLastOwner` on `attach_move`);
  a registration for a `Replicated` database that does not ask whether the database exists, or asks before its read, and a drop
  that writes nothing for an absent owner (`InvRemovedDatabase` on `attach_dbremove` and `attach_dbremove_undrop`);
  a registration or a `DETACH TABLE PERMANENTLY` without a record of the catalog, a cleanup that reads only the stubs, and a
  registration that does not ask whether its query was given up (`InvRemovedDatabase` on `db_catalogs` and `db_given_up`);
  `M-OP-PIN` without its check of `T_s/log` (`InvNoDeleteReadable` on `purge_shared`); `M-BOOTSTRAP` with
  create-if-absent (`InvBoot`); each check of `M-OP-COMMIT-MOVE` on the source (see "Moves between tables");
  `M-BUCKET-MAP` with any version (`InvBucketMap`); a metadata-only `M-ALTER` without the check of `mutation_fence`
  (`InvNoSkippedGroup`); the version of the queue and each rule of the planner (see "Planning in steps"); and, for the
  liveness property, a server that never closes a
  re-registered session (`mut_no_reexpire`, expected `liveness`). Checks of part 3 without a mutant, because no
  invariant depends on them: the versions of `M-CLAIM`, `M-REASSIGN`, and `M-CANCEL`, and the check of the applied patch
  parts in `M-MERGE` (see "Assignments"); the check of `T/dropped` in the move of an attachment, which
  `move_no_drop_check` shows to be redundant; the
  versions of `M-NODE-START` and `M-NODE-HEARTBEAT`, which decide only which of two processes with one node ID stops
  (owners are judged by the process ID in the record, 8.4); the plain `remove` of an empty `T/dedup/<q>` in
  `M-DEDUP-CLEANUP`, because the model already lets it remove any hash at any time; and `M-GC-CLOCK`, whose time the
  model does not read.
- **Witnesses** (`w_*`): a situation that a protocol configuration must reach (a merge losing a race, a merge failing
  its fence check after a range drop, a lost response resolved either way, a `MUTATE` result, a lightweight update
  recomputed after a conflict, a patch materialized by a merge, `DETACH` refused or retried, `ATTACH` applied or
  refused, a deduplicated insert committing the rest, ...; in part 2 every race and adversary the configurations are
  meant to cover: a horizon advance or a truncation failing on a registration in between, a reader gated below the
  horizon, a late registration of a closed session, a reader node vanishing while the reader serves, a reload after
  truncation, GC abandoning a writer or an operation whose owner goes on, a zombie's objects deleted by the orphan scan,
  a lost intent cleaned up, copies of sources removed after selection, truncation past a running operation's pin, a
  restore applied or refused, ...; in part 3: two GC processes each leading a round whose writes apply, a zombie GC
  leader's write failing `GC-FENCE`, a late candidate create of a closed session while a newer leader holds the lowest
  candidate, an interim commit failing `SCHED-FENCE` and a lost merge and a lost `DROP PART` resolved after that,
  workers committing, losing the race for their sources, and skipping a changed assignment, the retry after a restart
  deduplicated against or committed after the old attempt, a process finding itself a zombie, `M-NODE-REMOVE`,
  `M-NODE-START` retrying after a late heartbeat, the regression check latching GC after a restore, a restore during a
  round and a restore point inside a round, a commit record that latches GC, an acknowledgement that is only decided after the
  restore, two readers serving at once, a commit into another table, a copy across
  clusters, a purge with a shared blobset surviving, `M-OP-PIN` failing on a purged table, `UNDROP` and a lagging
  `DROP`, the second `M-TABLE-CREATE`, `M-BOOTSTRAP`, or `M-BUCKET-MAP` losing the race, the same data inserted again
  after `M-DEDUP-CLEANUP`; with `P2.9`, a merge of patch parts committed and its result applied, a planner failing on the
  version of the queue, the drops of patch parts, of expired parts, and of the sources of a TTL merge without rows, a commit
  failing on its cancelled assignment, a commit of the local executor failing `SCHED-FENCE`, and a metadata-only `ALTER`
  failing on `mutation_fence`); TLC must report the witness invariant as violated.

### Moves between tables

`M-OP-COMMIT-MOVE` (specification 9.9) takes parts out of one table and adds their rows to another, so `InvRows`, which looks at one table,
is not enough. The copy of a moved part keeps the row IDs (the copies of `ATTACH` have new ones), and the ghost field `mexp` of the source has what it
owed every moved row when the `MOVE` group was applied. `InvMoveOnce` and `InvMoveRows` compare the tables with it. The clients of the `move_*`
configurations are the writes that can meet a move: insert, merge, `DROP PART`, `DROP PARTITION`, lightweight update, mutation, `ALTER` with
conversion, `DETACH` and `ATTACH`, another move of the same parts, a move back, an attach from them; `DROP PARTITION` and `ALTER` of the target; a reader of
the source; and, in `restore_live_move`, a Keeper restore under a running owner.

Every check on the source has a mutant. One of them has two bugs, `mut_move_any_version`: a part that was detached and attached again has a new
record, and the bump of the patch fence alone also finds that, so the version of the record matters only without the bump. The removal of the record itself is
needed (`mut_move_no_consume`). `w_move_dropped` shows what a `DROP PARTITION` before the commit leads to: it removed every part up to `P0`, so nothing is
left to choose.

## Results

Last full run: completed 2026-12-29, every configuration through `utils/scmt-model/run.sh` with TLC 2.19 (TLA+ tools v1.7.4), three to seven
configurations at once with 2 to 4 workers and a heap of 1.2 to 3 GB each, on a shared machine with 24 processors, next to builds and test runs.
The slowest was `restore_b_stale_horizon`. The model includes the pass over a table (`PASS-CHECK`,
`M-GC-PASS`), running readers and operation owners (`liveNodes`), the purge decision and `PURGE-CHECK` across a Keeper restore, and moves between tables.
All 360 configurations gave the expected result. `mut_op_pin_no_log_check` did so after its list of invariants was corrected: it violates `InvOps`
too, 17 states later, and TLC had reported that one in the full run.

TLC keeps the fingerprints of about 17 million states in a heap of 1.6 GB and of 34 million in one of 2 GB. Above that it reads them from the disk, which is slow without a
fast local disk. A run that is resumed from a checkpoint (`-recover`) counts some states twice, so the numbers here are from runs without it.

Every row of the tables is from this run. Every configuration that was there before has the same number of distinct states as in the
run before. The seconds include the wait for the processor, so they cannot be compared between runs.

Protocol configurations of part 1, every invariant (of both parts) checked in every reachable state, no violation:

| Configuration | Lost responses | Distinct states | Depth | Seconds |
|---------------|----------------|-----------------|-------|---------|
| `ingest` | 2 | 333,224 | 20 | 196 |
| `drop` | 2 | 1,557,902 | 25 | 1,507 |
| `truncate` | 2 | 2,109,480 | 24 | 2,028 |
| `mutation` | 2 | 1,447,932 | 22 | 1,662 |
| `alter` | 1 | 1,563,283 | 24 | 1,495 |
| `kill` | 2 | 823,816 | 22 | 570 |
| `patch` | 1 | 258,318 | 21 | 147 |
| `updates` | 2 | 14,872,626 | 28 | 11,313 |
| `detach` | 1 | 617,366 | 25 | 217 |
| `detached` | 2 | 234,826 | 23 | 57 |
| `detach_dedup` | 1 | 113,676 | 22 | 163 |
| `layout` | 2 | 1,025,433 | 23 | 612 |
| `mixed` | 1 | 322,850 | 25 | 159 |
| `dedup` | 2 | 137,371 | 22 | 90 |

Protocol configurations of part 2 (every switch not listed is off), every invariant checked in every reachable state,
no violation:

| Configuration | Switched on | Lost responses | Distinct states | Depth | Seconds |
|---------------|-------------|----------------|-----------------|-------|---------|
| `gc_merge` | `gc` | 1 | 3,260 | 23 | 18 |
| `gc_ingest` | `gc` | 0 | 146,492 | 33 | 152 |
| `gc_drop` | `gc` | 1 | 57,274 | 29 | 43 |
| `gc_mutate` | `gc` | 1 | 42,798 | 27 | 35 |
| `gc_detach` | `gc` | 1 | 4,196 | 23 | 14 |
| `gc_zombie` | `gc`, `zombie`, `orphan` | 0 | 4,505 | 16 | 11 |
| `gc_intent` | `gc`, `lostIntent`, `zombie` | 0 | 35,054 | 21 | 29 |
| `reader` | `gc`, `rdUpdate`, `rdUnreg` | 0 | 6,140 | 28 | 13 |
| `reader_loss` | `gc`, `rdLoss` | 0 | 14,462 | 25 | 28 |
| `trunc` | `gc`, `snap`, `trunc`, `rdLoss` | 0 | 511,152 | 34 | 125 |
| `op_attach` | `gc`, `opZombie` | 1 | 214,902 | 30 | 77 |
| `op_attach_blobset` | `gc`, `opZombie`, `zombie` | 1 | 186,955 | 31 | 45 |
| `op_replace` | `gc` | 0 | 28,456 | 38 | 30 |
| `op_drop` | `gc` | 1 | 11,844 | 27 | 18 |
| `op_layout` | `gc` | 1 | 21,031 | 25 | 22 |
| `op_fence` | `gc` | 1 | 44,890 | 33 | 31 |
| `op_trunc` | `gc`, `snap`, `trunc` | 1 | 2,076,276 | 44 | 1,682 |
| `op_trunc_free` | `gc`, `snap`, `trunc`, `truncFree` | 1 | 3,011,400 | 42 | 2,635 |
| `backup` | `gc`, `restore`, `bkdel`, `opZombie` | 1 | 2,397,282 | 39 | 1,325 |

Regression scenarios, mutants, and witnesses: TLC reported the expected invariant as violated in each. The number of
states is where TLC stopped; with several workers it varies slightly from run to run.

| Configuration | Violated invariant (expected and found) | States to the violation |
|---------------|-----------------------------------------|-------------------------|
| `f1` | `InvExactlyOnce` | 178 |
| `f2` | `InvExactlyOnce` | 1,188 |
| `f3` | `InvRows` | 20 |
| `mut_no_fence_check` | `InvNoSkippedGroup` | 77 |
| `mut_fence_from_keeper` | `InvNoSkippedGroup` | 96 |
| `mut_merge_any_version` | `InvNoSkippedGroup` | 50 |
| `mut_no_layout_check` | `InvLayout` | 12 |
| `mut_no_mfence_check` | `InvRows` | 50 |
| `mut_no_merge_predicate` | `InvRows` | 82 |
| `mut_dedup_clear_all` | `InvDedup` | 69 |
| `mut_detach_dedup_header` | `InvDedup` | 265 |
| `mut_no_attach_layout_rule` | `InvLayout` | 35 |
| `w_merge_race` | `WitMergeRace` | 5,628 |
| `w_merge_fenced` | `WitMergeFenced` | 3,133 |
| `w_lost_applied` | `WitLostApplied` | 33 |
| `w_lost_not_applied` | `WitLostNotApplied` | 8,285 |
| `w_truncate_fenced` | `WitMergeFenced` | 15,783 |
| `w_mutate` | `WitMutateCommitted` | 712 |
| `w_insert_layout` | `WitInsertLayoutConflict` | 129 |
| `w_killed_mutated` | `WitKilledButMutated` | 2,523 |
| `w_update_recomputed` | `WitUpdateRecomputed` | 10,697 |
| `w_patch_materialized` | `WitPatchMaterialized` | 4,284 |
| `w_obsolete_patch` | `WitObsoletePatchDropped` | 21,464 |
| `w_updates_recomputed` | `WitUpdateRecomputed` | 19,843 |
| `w_detach_refused` | `WitDetachRefused` | 355 |
| `w_detach_retried` | `WitDetachRetried` | 786 |
| `w_detach_rechosen` | `WitDetachRechosen` | 9,332 |
| `w_attach_applied` | `WitAttachApplied` | 386 |
| `w_attach_refused` | `WitAttachRefused` | 1,699 |
| `w_dedup_rewrite` | `WitDedupRewrite` | 820 |
| `w_dedup_lost` | `WitLostApplied` | 59 |
| `mut_collect_ignores_horizon` | `InvNoDeleteReadable` | 208 |
| `mut_gc_delete_try_remove` | `InvR1R2` | 5,034 |
| `mut_abandon_any_version` | `InvGCSound` | 26 |
| `mut_orphan_check_before_list` | `InvLostOnlyAfterRestore` | 40 |
| `mut_tombstone_after_remove` | `InvLostOnlyAfterRestore` | 238 |
| `mut_horizon_ignores_readers` | `InvH1` | 61 |
| `mut_horizon_any_version` | `InvH1` | 81 |
| `mut_reg_no_horizon_set` | `InvH1` | 74 |
| `mut_pin_applied_only` | `InvH1` | 87 |
| `mut_no_serving_gate` | `InvNoDeleteReadable` | 1,953 |
| `mut_update_pin_applied` | `InvNoDeleteReadable` | 2,867 |
| `mut_reg_no_snapshot_set` | `InvT1` | 1,651 |
| `mut_trunc_ignores_readers` | `InvT1` | 1,240 |
| `mut_trunc_any_version` | `InvT1` | 7,508 |
| `mut_trunc_ignores_snapshot` | `InvT1` | 875 |
| `mut_reg_no_reload` | `InvT1` | 5,881 |
| `mut_horizon_ignores_ops` | `InvH1` | 310 |
| `mut_op_pin_no_horizon_set` | `InvH1` | 176 |
| `mut_op_pin_no_snapshot_set` | `InvT1` | 667 |
| `mut_op_pin_applied_only` | `InvH1` | 87 |
| `mut_op_no_gate` | `InvNoDeleteReadable` | 4,588 |
| `mut_op_ref_no_check` | `InvOps` | 3,130 |
| `mut_op_commit_any_version` | `InvOps` | 5,966 |
| `mut_op_commit_no_source_refs` | `InvR1R2` | 1,943 |
| `mut_op_commit_no_blobset` | `InvR1R2` | 2,120 |
| `mut_op_no_layout_check` | `InvLayout` | 5,220 |
| `mut_op_convert_no_check` | `InvOps` | 20,520 |
| `mut_op_activate_any_version` | `InvOps` | 21,947 |
| `mut_restore_any_version` | `InvOps` | 81,611 |
| `mut_restore_no_backup_check` | `InvOps` | 541,490 |
| `w_deleted` | `WitDeleted` | 957 |
| `w_resolved_gone` | `WitResolvedGone` | 1,426 |
| `w_gc_abandoned` | `WitGCAbandoned` | 11 |
| `w_zombie_wrote` | `WitZombieWrote` | 31 |
| `w_orphan_deleted` | `WitOrphanDeleted` | 387 |
| `w_self_clean` | `WitSelfClean` | 54 |
| `w_hz_race` | `WitHzRace` | 75 |
| `w_reg_failed` | `WitRegFailed` | 99 |
| `w_gated` | `WitGated` | 285 |
| `w_query_held` | `WitQueryHeld` | 428 |
| `w_stale_node` | `WitStaleNode` | 27 |
| `w_vanished` | `WitVanished` | 27 |
| `w_truncated` | `WitTruncated` | 636 |
| `w_tr_race` | `WitTrRace` | 1,430 |
| `w_reload` | `WitReload` | 5,773 |
| `w_op_applied` | `WitOpApplied` | 3,778 |
| `w_op_zombie` | `WitOpZombie` | 56 |
| `w_op_cleanup` | `WitOpCleanup` | 3,109 |
| `w_released` | `WitReleased` | 7,300 |
| `w_op_source_gone` | `WitOpSourceGone` | 1,793 |
| `w_op_retried` | `WitOpRetried` | 5,927 |
| `w_op_reload` | `WitOpReload` | 13,510 |
| `w_trunc_past_op` | `WitTruncPastOp` | 648 |
| `w_restored` | `WitRestored` | 63,743 |
| `w_restore_failed` | `WitRestoreFailed` | 102,138 |
| `w_backup_released` | `WitBackupReleased` | 38,275 |

Protocol configurations of part 3, with their requests, the switches on, and the bounds that differ from the
defaults (one table, one GC process, no scheduler process, no reader, no operation), every invariant checked in
every reachable state, no violation; `live_stale` also checks the liveness property `LStaleRemoved`:

| Configuration | Requests | Switched on | Bounds | Lost | Distinct states | Depth | Seconds |
|---------------|----------|-------------|--------|------|-----------------|-------|---------|
| `gc_failover` | insert, `DROP PART` | `gc`, `elect`, `rounds`, `leadLoss` | 2 GC processes; `gr`=1, `cand`=2, `lses`=1 | 1 | 13,425,259 | 38 | 3,276 |
| `sched_interim` | 2 × insert, merge (scheduler) | `leadLoss` | 2 scheduler processes; `cand`=2, `lses`=1 | 1 | 2,633,166 | 26 | 1,811 |
| `sched_drop` | insert, 2 × `DROP PART` (scheduler) | `leadLoss` | 1 scheduler process; `cand`=2, `lses`=1 | 1 | 27,161 | 19 | 31 |
| `assign` | 2 × insert, 2 × worker | `zombie`, `wkFail` | 1 scheduler process; `cand`=1, `asg`=2 | 1 | 3,243,548 | 36 | 2,279 |
| `node` | insert | `gc`, `zombie`, `node` | `hb`=2, `rst`=1 | 1 | 223,694 | 27 | 114 |
| `restore_a` | 2 × insert | `gc`, `rounds`, `orphan`, `snap`, `kbackup`, `kA` | `scan`=1, `gr`=2 | 0 | 98,177 | 21 | 48 |
| `restore_b` | 2 × insert | `gc`, `rounds`, `orphan`, `snap`, `kbackup`, `kB` | `scan`=1, `gr`=2 | 0 | 178,487 | 23 | 91 |
| `restore_b_idle` | 2 × insert | as `restore_b`, `kIdle` | `scan`=1, `gr`=2 | 0 | 93,624 | 23 | 43 |
| `restore_live_reader` | 2 × insert | `kbackup`, `kB`, `liveNodes` | 1 reader; `reg`=2, `q`=1 | 0 | 6,070 | 16 | 12 |
| `restore_live_op` | 2 × insert, operation `attach` | `kbackup`, `kB`, `liveNodes` |  | 0 | 11,598 | 20 | 23 |
| `restore_b_zombie` | 2 × insert | as `restore_b`, `zombie`, `kNoOpen` | `scan`=1, `gr`=2 | 0 | 11,620,098 | 31 | 2,043 |
| `restore_b_open` | insert | `gc`, `zombie`, `rounds`, `orphan`, `snap`, `kbackup`, `kB`, `rec` | `scan`=1, `gr`=2 | 0 | 60,624 | 25 | 23 |
| `restore_b_open_orphan` | 2 × insert | as `restore_b_open` | `scan`=1, `gr`=1 | 0 | 10,790,968 | 34 | 1,909 |
| `restore_b_open_dedup` | 2 × insert, the second with the row of the first | as `restore_b_open` without `orphan` | `gr`=2 | 0 | 16,518,465 | 36 | 1,192 |
| `restore_b_open_merge` | 2 × insert, merge | as `restore_b_open` without `orphan` | `gr`=1 | 0 | 19,997,405 | 37 | 5,245 |
| `restore_b_open_update` | insert, lightweight update | as `restore_b_open` without `orphan` | `gr`=2 | 0 | 1,596,970 | 30 | 241 |
| `restore_b_stale_horizon` | 2 × insert, merge | as `restore_b_open_merge`, `hzSteps`, `gcMem` | `gr`=1 | 0 | 82,310,523 | 40 | 11,535 |
| `restore_b_purge_undrop` | `M-TABLE-CREATE`, insert, `DROP TABLE`, `UNDROP TABLE` | `gc`, `rounds`, `purge`, `kbackup`, `kB`, `purgeMid`, `undropAfterRestore` | 2 tables; `gr`=1 | 0 | 761 | 22 | 7 |
| `restore_b_horizon_reader` | insert, `DROP PART` | `gc`, `rounds`, `kbackup`, `kB`, `rec`, `hzSteps`, `rdUpdate` | 1 reader; `gr`=1, `reg`=2, `q`=1 | 0 | 2,358,481 | 35 | 469 |
| `restore_b_horizon_op` | insert, `DROP PART`, operation `attach` | `gc`, `rounds`, `kbackup`, `kB`, `rec`, `hzSteps` | `gr`=1 | 0 | 1,877,668 | 31 | 432 |
| `restore_b_trunc` | 2 × insert | `gc`, `rounds`, `snap`, `trunc`, `kbackup`, `kB`, `hzSteps`, `rdUpdate` | 1 reader; `gr`=1, `reg`=2 | 0 | 4,389,824 | 30 | 1,750 |
| `restore_b_lost_removal` | 2 × insert, `DROP PART` | `gc`, `rounds`, `kbackup`, `kB`, `kIdle`, `rec`, `gcMem` | `gr`=2 | 0 | 2,438,519 | 31 | 827 |
| `commit_record` | 2 × insert, the second with the row of the first | `gc`, `zombie`, `rounds`, `orphan`, `rec` | `scan`=1, `gr`=1 | 1 | 399,254 | 28 | 189 |
| `restore_quiet` | 2 × insert | `gc`, `rounds`, `orphan`, `snap`, `kbackup`, `kB`, `kQuiet` | `scan`=1, `gr`=2 | 0 | 49,919 | 21 | 39 |
| `restore_latched` | 2 × insert | `gc`, `rounds`, `orphan`, `snap`, `kbackup`, `kB`, `kLatch` | `scan`=1, `gr`=2 | 0 | 89,713 | 22 | 43 |
| `restore_a_zombie` | 2 × insert | as `restore_a`, `zombie` | `scan`=1, `gr`=2 | 0 | 1,799,587 | 24 | 424 |
| `restore_quiet_zombie` | 2 × insert | as `restore_quiet`, `zombie` | `scan`=1, `gr`=2 | 0 | 628,755 | 23 | 115 |
| `restore_latched_zombie` | 2 × insert | as `restore_latched`, `zombie` | `scan`=1, `gr`=2 | 0 | 1,507,716 | 24 | 366 |
| `readers2` | insert, `DROP PART` | `gc`, `rdLoss` | 2 readers; `reg`=2, `ses`=1, `q`=1 | 0 | 19,588,910 | 38 | 1,513 |
| `op_cross` | 2 × insert, operation `attach` from `t1` to `t2` | `gc`, `opZombie` | 2 tables | 1 | 84,492 | 28 | 86 |
| `op_copy` | insert, operation `copy` from `t1` to `t2` | `gc`, `opZombie`, `zombie` | 2 tables | 1 | 36,032 | 27 | 43 |
| `op_copy_replace` | 2 × insert (one per table), operation `copy` that replaces | `gc`, `opZombie`, `copyRep` | 2 tables | 1 | 375,244 | 34 | 191 |
| `lifecycle` | 2 × `M-TABLE-CREATE`, insert, 2 × `DROP TABLE`, `UNDROP TABLE` | `gc`, `purge` | 2 tables | 1 | 517,820 | 42 | 98 |
| `attachments` | `M-TABLE-CREATE`, 2 × attachment registration, 2 × `DROP TABLE` | `gc`, `purge` | 2 tables | 1 | 7,274 | 34 | 13 |
| `attach_move` | `M-TABLE-CREATE`, 2 × attachment registration, attachment move, 2 × `DROP TABLE` | `gc`, `purge` | 2 tables | 1 | 703,185 | 47 | 108 |
| `move_no_drop_check` | as `attach_move` | `gc`, `purge` | 2 tables | 1 | 703,185 | 47 | 134 |
| `attach_dbremove` | `M-TABLE-CREATE`, 2 × attachment registration, removal of a `Replicated` database, its cleanup, `DROP TABLE` | `gc`, `purge` | 2 tables | 1 | 44,195 | 38 | 21 |
| `attach_dbremove_undrop` | `M-TABLE-CREATE`, `DROP TABLE`, `UNDROP TABLE`, attachment registration, removal of a `Replicated` database, its cleanup | `gc`, `purge` | 2 tables | 1 | 1,431 | 22 | 8 |
| `db_catalogs` | `M-TABLE-CREATE`, record of the catalog, attachment registration, commit, `DETACH TABLE PERMANENTLY`, commit of the `ATTACH TABLE`, removal of a `Replicated` database, its cleanup | `gc`, `purge` | 2 tables | 1 | 5,265 | 28 | 12 |
| `db_given_up` | `M-TABLE-CREATE`, 2 × attachment registration (one of a query that is given up), record, commit and `DROP TABLE` of later queries, removal of a `Replicated` database, its cleanup | `gc`, `purge` | 2 tables | 1 | 3,398 | 26 | 11 |
| `purge_shared` | insert, `DROP TABLE`, operation `attach` from `t1` to `t2` | `gc`, `purge` | 2 tables | 1 | 192,038 | 37 | 191 |
| `dedup_cleanup` | 2 × insert | `gc`, `dclean` |  | 1 | 4,184 | 18 | 18 |
| `dedup_cleanup_async` | insert of two sub-inserts, insert of one of them | `gc`, `dclean` |  | 2 | 63,571 | 23 | 54 |
| `bucket_map` | 2 × `M-BUCKET-MAP` |  |  | 2 | 680 | 13 | 6 |
| `boot` | 2 × `M-BOOTSTRAP` |  |  | 2 | 386 | 13 | 5 |
| `live_stale` | insert, `DROP PART` | `gc`, `rdLoss` | 1 reader; `reg`=2, `ses`=1, `q`=1 | 0 | 14,462 | 25 | 25 |

The mutants and the witnesses of part 3: TLC reported the expected invariant as violated in each (for `mut_no_reexpire`, the liveness property):

| Configuration | Violated invariant (expected and found) | States to the violation |
|---------------|-----------------------------------------|-------------------------|
| `mut_record_not_checked` | `InvAckedKept` | 9,051 |
| `mut_record_no_confirm` | `InvAckedKept` | 7,011 |
| `mut_record_confirm_missing` | `InvAckedKept` | 11,220 |
| `mut_record_dedup` | `InvAckedKept` | 265,563 |
| `mut_collect_same_round` | `InvAckedKept` | 9,539,194 |
| `mut_collect_no_pass_check` | `InvNoDeleteReadable` | 6,229,123 |
| `mut_horizon_keeps_pass` | `InvNoDeleteReadable` | 6,923,410 |
| `mut_collect_checks_horizon` | `InvNoDeleteReadable` | 374,410 |
| `mut_horizon_no_pass` | `InvNoDeleteReadable` | 1,021,757 |
| `mut_trunc_no_pass` | `InvNoServeTruncated` | 72,416 |
| `mut_trunc_keeps_pass` | `InvT1Log` | 47,418 |
| `mut_log_delete_no_pass_check` | `InvT1Log` | 43,714 |
| `mut_pass_no_log_check` | `InvR1R2` | 1,239,600 |
| `mut_purge_no_drop_check` | `InvR1R2` | 408 |
| `mut_purge_checks_version_only` | `InvR1R2` | 318 |
| `mut_live_reader_no_log_check` | `InvNoLostState` | 1,311 |
| `mut_live_op_no_log_check` | `InvNoLostState` | 1,410 |
| `mut_orphan_no_tombstone` | `InvRestoreSafe` | 8,605 |
| `mut_orphan_no_tombstone_idle` | `InvRestoreSafe` | 5,440 |
| `mut_gc_fence_by_owner` | `InvLeaderTerms` | 303,435 |
| `mut_gc_fence_no_candidate` | `InvLeaderTerms` | 33,558 |
| `mut_gc_fence_no_generation` | `InvRestoreSafe` | 4,293 |
| `mut_regression_no_gen_check` | `InvRestoreSafe` | 26,686 |
| `mut_regression_no_snap_check` | `InvRestoreSafe` | 148,085 |
| `mut_fence_ignores_latch` | `InvRestoreSafe` | 4,180 |
| `mut_sched_fence_by_owner` | `InvLeaderTerms` | 17,930 |
| `mut_sched_fence_none` | `InvLeaderTerms` | 16,070 |
| `mut_merge_keeps_assignment` | `InvAssign` | 1,892 |
| `mut_node_remove_recursive` | `InvBlobsets` | 11 |
| `mut_purge_any_version` | `InvLifecycle` | 1,415 |
| `mut_drop_ignores_entry` | `InvLifecycle` | 7,426 |
| `mut_table_create_if_absent` | `InvLifecycle` | 43 |
| `mut_drop_no_attach_version` | `InvAttachments` | 76 |
| `mut_attach_no_drop_check` | `InvAttachments` | 364 |
| `mut_move_no_attach_version` | `InvLastOwner` | 1,711 |
| `mut_move_source_first` | `InvLastOwner` | 73 |
| `mut_drop_absent_no_version` | `InvRemovedDatabase` | 472 |
| `mut_undrop_absent_no_version` | `InvRemovedDatabase` | 252 |
| `mut_attach_no_db_check` | `InvRemovedDatabase` | 885 |
| `mut_attach_db_check_first` | `InvRemovedDatabase` | 870 |
| `mut_register_no_record` | `InvRemovedDatabase` | 122 |
| `mut_detach_no_record` | `InvRemovedDatabase` | 569 |
| `mut_cleanup_stubs_only` | `InvRemovedDatabase` | 127 |
| `mut_attach_no_try_check` | `InvRemovedDatabase` | 1,818 |
| `mut_op_pin_no_log_check` | `InvNoDeleteReadable` | 16,624 |
| `mut_op_copy_any_version` | `InvOps` | 1,198 |
| `mut_boot_if_absent` | `InvBoot` | 26 |
| `mut_bmap_any_version` | `InvBucketMap` | 46 |
| `mut_no_reexpire` | `liveness` | 2,808 |
| `w_gc_failover` | `WitGCFailover` | 35,446 |
| `w_gc_fenced` | `WitGCFenced` | 20,173 |
| `w_gc_late_candidate` | `WitLateCandidate` | 2,682 |
| `w_sched_fenced` | `WitSchedFenced` | 63,245 |
| `w_sched_resolved` | `WitSchedResolved` | 383,554 |
| `w_sched_drop_resolved` | `WitSchedResolved` | 6,077 |
| `w_sched_late_candidate` | `WitLateCandidate` | 5,955 |
| `w_worker_committed` | `WitWorkerCommitted` | 2,074 |
| `w_worker_lost` | `WitWorkerLost` | 125,118 |
| `w_claim_skipped` | `WitClaimSkipped` | 1,874 |
| `w_restart_dedup` | `WitRestartDedup` | 4,870 |
| `w_restart_committed` | `WitRestartCommitted` | 965 |
| `w_node_zombie` | `WitNodeZombie` | 62 |
| `w_node_removed` | `WitNodeRemoved` | 8 |
| `w_node_restarted` | `WitNodeRestarted` | 532 |
| `w_restore_latched` | `WitRestoreLatched` | 511 |
| `w_restore_lost_blobset` | `WitLostBlobset` | 1,455 |
| `w_restore_orphan_deleted` | `WitOrphanAfterRestore` | 29,808 |
| `w_restore_lost_commit` | `WitLostCommitLatched` | 3,934 |
| `w_restore_ack_after` | `WitAckAfterRestore` | 355 |
| `w_restore_in_round` | `WitRestoreInRound` | 100 |
| `w_backup_in_round` | `WitBackupInRound` | 610 |
| `w_backup_in_round_latched` | `WitBackupInRound` | 85 |
| `w_restore_quiet_latched` | `WitRestoreLatched` | 11,285 |
| `w_two_readers` | `WitTwoReaders` | 160 |
| `w_readers2_hz_race` | `WitHzRace` | 1,141 |
| `w_readers2_stale` | `WitStaleNode` | 61 |
| `w_cross_committed` | `WitCrossCommitted` | 1,717 |
| `w_cross_zombie` | `WitOpZombie` | 68 |
| `w_copy_done` | `WitCopyDone` | 3,533 |
| `w_purged` | `WitPurged` | 2,781 |
| `w_undrop` | `WitUndrop` | 182 |
| `w_lagging_drop` | `WitLaggingDrop` | 215 |
| `w_create_race` | `WitCreateRace` | 49 |
| `w_moved` | `WitMoved` | 55 |
| `w_move_refused` | `WitMoveRefused` | 952 |
| `w_move_over` | `WitMoveOver` | 305 |
| `w_attach_db_removed` | `WitAttachDbRemoved` | 3,464 |
| `w_clean_uncommitted` | `WitCleanUncommitted` | 381 |
| `w_clean_detached` | `WitCleanDetached` | 657 |
| `w_attach_given_up` | `WitAttachGivenUp` | 1,226 |
| `w_purge_shared` | `WitPurgeShared` | 54,394 |
| `w_pin_purged` | `WitPinPurged` | 326 |
| `w_dedup_cleaned` | `WitDedupCleaned` | 80 |
| `w_dedup_old_copy` | `WitDedupOldCopy` | 7,661 |
| `w_bmap_conflict` | `WitBmapConflict` | 49 |
| `w_boot_race` | `WitBootRace` | 41 |
| `w_live_stale_node` | `WitStaleNode` | 27 |

Protocol configurations of `P2.9`: merges of patch parts, planning in steps, assignments that write no data, and the local
executor. Every invariant checked in every reachable state, no violation:

| Configuration | Requests | Switched on | Bounds | Lost | Distinct states | Depth | Seconds |
|---------------|----------|-------------|--------|------|-----------------|-------|---------|
| `patch_merge` | insert, 2 × update, 2 × worker | `plan`, `opt`, `single`, `dropPatches` | 1 scheduler process; `cand`=1, `asg`=2 | 0 | 75,779 | 29 | 78 |
| `patch_no_applied_check` | as `patch_merge`, without operation 4 of `M-MERGE` | as `patch_merge` | as `patch_merge` | 0 | 75,779 | 29 | 79 |
| `patch_mutate` | insert, 2 × update, mutation, `KILL MUTATION`, 2 × worker | `plan`, `single` | 1 scheduler process; `cand`=1, `asg`=2 | 0 | 38,505 | 34 | 48 |
| `patch_sides` | 2 × insert, 2 × update, 3 × worker | `plan`, `single` | 1 scheduler process; `cand`=1, `asg`=3 | 0 | 162,355 | 37 | 95 |
| `assign_drop` | insert, 2 × worker, `DROP PARTITION` | `ttl`, `zombie`, `wkFail`, `maxAtt` | 1 scheduler process; `cand`=1, `asg`=2 | 1 | 1,366,618 | 32 | 704 |
| `assign_empty` | 2 × insert, worker, `DROP PARTITION` | `ttlEmpty`, `zombie`, `wkFail` | 1 scheduler process; `cand`=1, `asg`=1 | 1 | 70,500 | 27 | 68 |
| `assign_local` | 2 × insert, worker in the role of the scheduler | `leadLoss`, `ttl`, `ttlEmpty` | 1 scheduler process; `cand`=2, `lses`=1, `asg`=1 | 1 | 88,142 | 23 | 49 |

`patch_no_applied_check` is not a mutant that has to fail: the checks of the applied patch parts in `M-MERGE` are defence in
depth, because no other write removes a patch part that a queued merge applies. The mutants and the witnesses of `P2.9`:

| Configuration | Violated invariant (expected and found) | States to the violation |
|---------------|-----------------------------------------|-------------------------|
| `mut_alter_no_mfence_check` | `InvNoSkippedGroup` | 524 |
| `mut_assign_no_queue_version` | `InvPatchSpan` | 89,285 |
| `mut_plan_state_first` | `InvPatchSpan` | 125,264 |
| `mut_plan_no_usage` | `InvPatchSpan` | 62,843 |
| `mut_plan_no_part_versions` | `InvPatchSpan` | 52,590 |
| `mut_plan_no_result_versions` | `InvPatchSpan` | 32,183 |
| `mut_plan_no_pending_versions` | `InvPatchSpan` | 29,058 |
| `mut_plan_across_unapplied` | `InvRows` | 85,258 |
| `w_patches_merged` | `WitPatchesMerged` | 3,380 |
| `w_merged_patch_applied` | `WitMergedPatchApplied` | 18,598 |
| `w_queue_conflict` | `WitQueueConflict` | 431 |
| `w_patches_dropped` | `WitPatchesDropped` | 34,262 |
| `w_ttl_dropped` | `WitTTLDropped` | 1,524 |
| `w_ttl_empty` | `WitTTLEmpty` | 9,168 |
| `w_assignment_gone` | `WitAssignmentGone` | 9,782 |
| `w_local_fenced` | `WitSchedFenced` | 10,451 |
| `w_alter_mutation_fence` | `WitAlterMutationFence` | 306 |

Protocol configurations of moves between tables, every invariant checked in every reachable state, no violation:

| Configuration | Requests | Switched on | Lost | Distinct states | Depth | Seconds |
|---------------|----------|-------------|------|-----------------|-------|---------|
| `move` | insert, insert into `t2`, operation `move` | `gc`, `opZombie` | 1 | 113,532 | 29 | 64 |
| `move_blobset` | insert, `DROP PART`, operation `move` | `gc`, `opZombie`, `zombie` | 1 | 178,048 | 31 | 124 |
| `move_merge` | 2 × insert, merge, operation `move` | `gc` | 1 | 966,832 | 46 | 1,180 |
| `move_drop` | 2 × insert, `DROP PARTITION`, operation `move` | `gc` | 1 | 2,341,940 | 41 | 1,470 |
| `move_target` | insert, `DROP PARTITION` of `t2`, `ALTER` with conversion of `t2`, operation `move` | `gc` | 1 | 612,545 | 37 | 422 |
| `move_update` | 2 × insert, update, merge, operation `move` |  | 1 | 342,904 | 30 | 483 |
| `move_mutation` | insert, mutation, merge, operation `move` | `gc` | 1 | 192,131 | 38 | 171 |
| `move_alter` | insert, `ALTER` with conversion, merge, operation `move` | `gc` | 1 | 120,564 | 37 | 152 |
| `move_detach` | insert, `DROP PART`, `DETACH`, `ATTACH`, operation `move` | `gc` | 1 | 855,049 | 40 | 1,031 |
| `move_two` | 2 × insert, operations `move` from `t1` to `t2` and to `t3` |  | 1 | 271,992 | 30 | 374 |
| `move_two_gc` | insert, operations as in `move_two` | `gc` | 1 | 108,792 | 36 | 224 |
| `move_back` | insert, operations `move` from `t1` to `t2` and back | `gc`, `opZombie` | 1 | 10,514,056 | 44 | 7,406 |
| `move_attach` | insert, operations `move` and `attach` from `t1` to `t2` | `gc`, `opZombie` | 1 | 4,500,152 | 40 | 3,113 |
| `move_reader` | insert, `DROP PARTITION` of `t2`, operation `move`, reader of `t1` | `gc`, `rdUpdate` | 0 | 317,820 | 42 | 143 |
| `restore_live_move` | 2 × insert, operation `move` | `kbackup`, `kB`, `liveNodes` | 0 | 11,246 | 20 | 12 |

Their mutants and witnesses:

| Configuration | Violated invariant (expected and found) | States to the violation |
|---------------|-----------------------------------------|-------------------------|
| `mut_move_no_consume` | `InvMoveOnce` | 14,789 |
| `mut_move_no_fence_check` | `InvMoveRows` | 21,580 |
| `mut_move_no_patch_fence` | `InvMoveRows` | 12,226 |
| `mut_move_any_version` | `InvMoveRows` | 7,679 |
| `mut_move_no_patch_validation` | `InvMoveRows` | 20,316 |
| `mut_move_no_conversion_check` | `InvMoveRows` | 7,952 |
| `mut_move_no_layout_recheck` | `InvMoveRows` | 26,390 |
| `mut_live_move_no_log_check` | `InvNoLostState` | 1,288 |
| `w_partition_moved` | `WitPartitionMoved` | 6,099 |
| `w_move_zombie` | `WitOpZombie` | 75 |
| `w_move_merged` | `WitMovedMerged` | 44,304 |
| `w_move_dropped` | `WitMoveDropped` | 38,841 |
| `w_move_after_update` | `WitMovedAfterUpdate` | 201,797 |
| `w_partition_move_refused` | `WitPartitionMoveRefused` | 16,123 |
| `w_move_mutation_lost` | `WitMoveMutationLost` | 4,514 |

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

## A Keeper restore after the last generation bump

Specification section 14 asks to model "Keeper restored from an older snapshot" with a restore point inside a GC
round. The answer of the model, with the bounds of `restore_*` (two inserts, two GC rounds, one orphan scan, one
backup and one restore at any points):

- A restore point before the last `M-GC-GENERATION` (`restore_a`) is safe. A round in progress fails `GC-FENCE` on
  the generation, because its `w_gen` is above the restored one, and the next round's regression check finds Keeper's
  generation below the meta store's and latches GC (`w_restore_latched`). Both checks are needed: without the
  generation in `GC-FENCE` the round in progress deletes data written after the restore point
  (`mut_gc_fence_no_generation`), and without the comparison of generations the next round does
  (`mut_regression_no_gen_check`). Since the tombstones below, that data is a blobset that was `writing` at the restore point,
  so these mutants need dead owners (`restore_a_zombie`).
- A restore point after it (`restore_b`, `restore_b_idle`) passes `GC-FENCE` and the regression checks: Keeper and the meta
  store agree there by construction. The snapshot-position check catches only restore points behind a published snapshot, and
  only while no commit after the restore has carried the log past it (`restore_quiet`, `mut_regression_no_snap_check`). Until
  `P1.16` the orphan scan then deleted the objects of the blobsets that Keeper forgot. `mut_orphan_no_tombstone` and
  `mut_orphan_no_tombstone_idle` are that scan: the backup, an insert, the restore, the scan finds no node and deletes.
- Since `P1.16` GC writes a tombstone of a blobset to the meta store before it removes the node (`TombWrite` in `GCDestroy`), and the
  scan deletes only what has one. The restore does not undo the tombstone, and a blobset that GC never ended has none, so the
  scan latches GC (`w_restore_lost_blobset`). It still deletes the objects of zombies, also after a restore
  (`w_orphan_deleted`, `w_restore_orphan_deleted`). Without a restore it never latches for this reason
  (`InvLostOnlyAfterRestore`, in every configuration), provided that the tombstone is written before the node is removed
  (`mut_tombstone_after_remove`). A commit pays nothing for this. A tombstone that expired (`tombstone_lifetime`, not modelled) is the
  same as one that was never written: the scan latches, and deletes nothing.
- A blobset that was `writing` at the restore point, and that the lost history committed, is `writing` again. GC declares its owner
  dead and abandons it. Until the follow-up of `P1.16` GC then deleted its objects: Keeper and the meta store looked the same as after
  an attempt that failed. Now the writer puts a commit record into the meta store before the commit is acknowledged (`rec`,
  specification 8.11), and GC latches when it finds one on an `abandoned` blobset (`restore_b_open`, `w_restore_lost_commit`).
  Without that check the rows are lost (`mut_record_not_checked`). Three more rules are needed, and each has a mutant:
  - The writer reads the blobset again after the record. Keeper can be restored between the commit and the record, and then GC looks
    for the record before it is there (`mut_record_no_confirm`). A blobset without a node is not a confirmation either
    (`mut_record_confirm_missing`). The implementation leaves the read out when less than a second passed since before the commit; the
    model does not have that shortcut, because it has no time.
  - A deduplicated insert writes the record of the insert that it repeats, whose own client may never have got that far
    (`mut_record_dedup`).
  - A round collects only the parts that were removed before it began. A merge writes no record, so its blobset may be deleted after
    a restore, and then its sources must still have their objects (`restore_b_open_merge`, `mut_collect_same_round`).
- A commit that was never acknowledged is not kept. `restore_b_zombie`, with dead owners and zombie writers, keeps those too, with
  every restore point at which no such blobset was `writing` (`kNoOpen`).
- A round that goes on in the restored Keeper remembers the horizon that it advanced, the readers that it listed, the
  `truncated_below` that it wrote, and the removals that it applied. `GC-FENCE` holds, because the generation is the same. The pass over the table
  (specification 8.5) stops it: GC raises the version of `T/readers` before each list and with each advance, and checks it in every other write
  (`restore_b_stale_horizon`, `restore_b_horizon_reader`, `restore_b_horizon_op`, `restore_b_trunc`). The version of `gc_horizon` itself is not enough: a
  registration or a pin in the restored Keeper brings it back to the one that GC knows (`mut_collect_checks_horizon`).
- GC keeps its applied state from round to round. If new commits make the restored log as long as the one GC applied, the regression checks find nothing, and GC
  could collect a part whose removal the restore undid: its rows would be lost. So GC reads the last entry that it applied after `M-GC-PASS`
  (`restore_b_lost_removal`, `mut_pass_no_log_check`). The model compares the whole log up to that entry; the code compares the `czxid` and the `ctime`
  of the entry, which tell its history.
- `restore_b_purge_undrop` takes its backup after `PurgeRead`, loses `PurgePoint` in the restore, and then applies `UNDROP`. The restored
  record has the version of the lost purge write, but not its modification identity. `PURGE-CHECK` stops the round and every invariant
  passes; `mut_purge_no_drop_check` and `mut_purge_checks_version_only` remove the references of the live part and violate `InvR1R2`.
- `restore_live_reader` and `restore_live_op` explicitly model a node that keeps running and retains its applied log across the
  restore. The identity check makes them pass; `mut_live_reader_no_log_check` serves rows of the lost log, and
  `mut_live_op_no_log_check` references or commits sources from it, both violating `InvNoLostState`. The operation case also
  covers a restored operation record whose version is unchanged: only `SOURCE-CHECK` stops its next write. The older restore
  configurations retain their original reader/owner simplification to keep their state spaces focused on GC.
- With the runbook rule (`P6.3`: stop GC, create `R/gc/latch` in the restored Keeper before GC starts again;
  `restore_latched`), every GC write fails `GC-FENCE`, also when the restore point lies inside a round
  (`w_backup_in_round_latched`), and nothing written after the restore point is deleted. `mut_fence_ignores_latch`
  shows that the latch in `GC-FENCE` is what stops a round in progress.

So under adversary 5 the protocol keeps every acknowledged row that was written after the restore point recoverable without the
runbook rule. The rule also keeps the commits that were never acknowledged (`restore_latched_zombie`). The model deletes an orphan at once; the protocol waits for `orphan_grace` (24 hours by default) and
latches when the orphans exceed `orphan_max_fraction`, which narrows the window without closing it.

## The restore commit and in-place backups

`SCMTBackup.tla` models the Keeper writes of `P5.5`; specification section 9.8 maps its actions to the operation lists.
`SCMT.tla` has an earlier form of the same writes (configuration `backup`): one restore batch without a blobset of its
own and without `FENCE-CHECK`, and no lost answers. For these writes `SCMTBackup.tla` supersedes it. It is a separate
module because the logs, readers and committers of `SCMT.tla` would make the state space too large to finish.

The state is one source table with `NB` parts, one blobset each; one in-place backup of them; a target table with a log,
one range fence and `layout_version`; the owner of the backup, the owner of a restore in `NB` batches, the user who deletes
the backup, and GC in leader terms `1..Terms`. The adversaries are:

- **Lost answers.** Every write of every actor, also of GC and of the user, can lose its answer, `MaxLost` times in a
  behaviour. The request can be applied at any later time or never (K12), and the actor resolves the outcome by section 3.7.
- **A GC leader that loses its fence.** Any earlier term can go on writing beside the current one.
- **Abandonment at every step.** GC can declare the owner of the backup or of the restore dead at any time, and the owner
  goes on as a zombie; every actor can also stop for good at every step. `giveup` lets the owner abandon the backup itself.
- **The source is dropped** (`srcdrop`) and purged (`purge`) at any time.
- **The target changes** during the restore: `DROP PARTITION` (`dstdrop`), a layout-changing `ALTER` (`alter`).
- `user` deletes the backup. `fresh` lets a restore write a batch again with a new blobset and new part UUIDs after an
  unknown outcome, which the specification forbids; it shows that the guard of the batch is enough on its own.

Without `backup`, a behaviour starts with an `active` backup.

| Invariant | Checks |
|-----------|--------|
| `InvBkNoDeleteReachable` | no deleted blobset is read by a part of a catalog, listed by an `active` backup, or referenced by a running backup |
| `InvBkBatchOnce` | a batch of a restore is committed at most once |
| `InvBkNoCommitAfterAbandon` | no batch and no activation applies after the abandonment of its operation (I-OP) |
| `InvBkRestoreBasis` | no restored part appears after a drop or a layout change that was committed during the restore |
| `InvBkOutcome` | what a `BACKUP` or `RESTORE` reports is true; a `BACKUP` that failed leaves no `active` backup |
| `InvBkActiveKept` | only its user deletes an `active` backup |
| `InvBkTracked` | GC can find every reference, blobset and `writing` backup that has to be released |
| `InvBkLeaderTerms` | no write of an earlier GC leader applies after one of a later leader |
| `InvBkNoViolation` | nobody meets a failure that the specification calls a violation |
| `LBkReleased` (liveness) | a backup in state `deleting` goes away with its references, and in the end every blobset is gone or in use |

`LBkReleased` assumes only that the current GC leader goes on. It is stated with "GC is idle again and again" instead of
weak fairness, because TLC evaluates `ENABLED` of a `multi` in time exponential in its length. The two are the same here,
because every behaviour stops changing, which the configurations `bk_stops_*` check (`LBkStops`).

### Results of the backup model

All 43 configurations gave the expected result on 2026-12-22 and again in the last full run, which the numbers are from. The state space of
every configuration below was explored completely, with no violation. "Lost" is `MaxLost`, "Terms" the GC leader terms.

| Configuration | Switches | `NB` | Terms | Lost | Distinct states | Depth | Seconds |
|---------------|----------|------|-------|------|-----------------|-------|---------|
| `bk_create` | `backup`, `giveup`, `srcdrop`, `purge` | 2 | 1 | 2 | 4,974,082 | 32 | 1,402 |
| `bk_restore` | `restore`, `user`, `srcdrop` | 2 | 1 | 1 | 834,638 | 29 | 130 |
| `bk_restore_basis` | `restore`, `dstdrop`, `alter` | 2 | 1 | 2 | 2,656,375 | 28 | 489 |
| `bk_restore_fresh` | `restore`, `fresh` | 2 | 1 | 2 | 60,402 | 24 | 25 |
| `bk_delete` | `user`, `srcdrop`, `purge` | 2 | 3 | 2 | 8,106,867 | 23 | 3,635 |
| `bk_all` | `backup`, `restore`, `user`, `srcdrop` | 1 | 2 | 1 | 1,571,298 | 31 | 282 |
| `bk_live_create` | `backup`, `giveup`, `srcdrop`, `purge` | 1 | 1 | 1 | 13,962 | 21 | 15 |
| `bk_live_restore` | `restore`, `user`, `srcdrop` | 1 | 1 | 1 | 41,129 | 23 | 38 |
| `bk_live_delete` | `user`, `srcdrop`, `purge` | 2 | 2 | 1 | 125,907 | 20 | 148 |

`bk_stops_create`, `bk_stops_restore` and `bk_stops_delete` have the state spaces of the `bk_live_*` configurations. The times
are with five configurations at once on a shared machine. To run several at a time:

```
printf '%s\n' bk_create bk_restore bk_delete | xargs -P 3 -n 1 utils/scmt-model/run.sh
```

Every invariant is violated by at least one of these. The first four are forms that the specification had, and that this
model found to be wrong (specification section 14); the others leave out one part of a write:

| Configuration | Change | Violated |
|---------------|--------|----------|
| `f_bk_activate` | an unknown outcome of `M-BACKUP-ACTIVATE` is resolved by the operation's record alone | `InvBkOutcome` |
| `f_bk_pin` | `M-OP-PIN` is written again with the same operation ID after an unknown outcome and a changed `gc_horizon` | `InvBkTracked` |
| `f_bk_start` | a lost `M-OP-START` is re-issued with the same operation ID | `InvBkNoCommitAfterAbandon` |
| `f_bk_finish` | `M-OP-FINISH` directly after `M-BACKUP-ACTIVATE` | `InvBkNoViolation` |
| `mut_bk_no_backup_ref` | `M-OP-BACKUP-CONVERT` does not create `refs/backup-<id>` | `InvBkNoDeleteReachable` |
| `mut_bk_no_source_ref` | a restored part does not reference the blobsets of its source | `InvBkNoDeleteReachable` |
| `mut_bk_no_batch_guard` | `M-RESTORE-ATTACH` without the guard of the batch | `InvBkBatchOnce` |
| `mut_bk_restore_any_version` | the guard of the batch with any version | `InvBkNoCommitAfterAbandon` |
| `mut_bk_activate_any_version` | `M-BACKUP-ACTIVATE` sets the operation's record with any version | `InvBkNoCommitAfterAbandon` |
| `mut_bk_no_fence_check` | `M-RESTORE-ATTACH` without `FENCE-CHECK` | `InvBkRestoreBasis` |
| `mut_bk_no_layout_check` | `M-RESTORE-ATTACH` without `LAYOUT-CHECK` | `InvBkRestoreBasis` |
| `mut_bk_no_resolve` | a lost answer of `M-RESTORE-ATTACH` is taken as not applied | `InvBkOutcome` |
| `mut_bk_gc_deletes_active` | GC deletes the `active` backup of an abandoned operation | `InvBkActiveKept` |
| `mut_bk_release_no_record` | `M-BACKUP-RELEASE` without `R/gc/released` | `InvBkTracked` |
| `mut_bk_released_too_early` | `M-GC-RELEASED` before the blobsets are referenced again or gone | `InvBkTracked` |
| `mut_bk_convert_no_batch` | `M-OP-BACKUP-CONVERT` without the batch of the backup | `InvBkTracked` |
| `mut_bk_cleanup_record_first` | GC removes the operation's record before its `writing` backup | `InvBkTracked` |
| `mut_bk_no_gc_fence` | writes of GC without `GC-FENCE` | `InvBkLeaderTerms` |
| `mut_bk_no_backup_check` | `M-RESTORE-ATTACH` without the check of the backup | `InvBkNoViolation` |
| `mut_bk_convert_no_check` | `M-OP-BACKUP-CONVERT` without the check of the operation | `InvBkNoViolation` |
| `mut_bk_no_completion` | GC does not continue a deletion that the user started | `LBkReleased` |
| `mut_bk_live_no_record` | `M-BACKUP-RELEASE` without `R/gc/released`, liveness | `LBkReleased` |

The witnesses show that the interesting cases are reached: `w_bk_active`, `w_bk_abandoned`, `w_bk_committed_abandoned`, `w_bk_restored`, `w_bk_restore_partial`, `w_bk_restore_fenced`, `w_bk_completed`, `w_bk_purged`, `w_bk_destroyed`.

### Bounds and abstractions of the backup model

- One backup, one restore at a time, two parts and two batches (one in `bk_all`, `bk_live_create` and `bk_live_restore`), one
  blobset per part and per batch. The adversaries are split over the configurations; `bk_all` combines creation, restore and
  deletion with one blobset. With every adversary at once
  the runs were stopped before they finished.
- An owner whose `M-OP-PIN` ends without a usable operation ID stops. A new pin with new IDs is a new behaviour of the model.
- The horizon of the source has two positions, before and after the drop of its parts. How it is computed from pins, readers
  and snapshots is in `SCMT.tla` (`gc`, `reader`, `trunc`).
- The self-cleanup of a live owner (8.3) is the abandonment by GC, which can happen at any time.
- Objects, manifests and the files at the backup's destination are not modelled, nor are copying backups
  (`M-ATTACH-COPY`).

## Coverage

### Writes of the specification

Every write of sections 7–11 of the specification is modelled ("Writes", "Part 2", "Part 3"; every `M-*` identifier
of the specification appears in `SCMT.tla` at the action or fragment that models it). What is not represented, and
why nothing is lost:

- the time of `M-GC-CLOCK` and every hygiene timeout (K10): GC acts at any time instead;
- the batching of `M-READER-UPDATE` (10.4.1): one update per step, the same for safety;
- copying backups: the two sides of `op_copy`, without a check of their own (in-place backups: `SCMTBackup.tla`);
- resigning a leader: it removes the candidate, as a session loss does;
- a second instance of a purged table (an `M-TABLE-CREATE` replayed after the purge): see "Abstractions".

### Keeper writes of the implementation

Every Keeper write of the catalog goes through `CatalogKeeper.h` (`catalogTryMulti`, `catalogMulti`, `catalogTrySet`,
`catalogTryCreate`, `catalogTryRemove`) and names its write of the specification, a `CatalogWriteId`
(`src/Storages/MergeTree/SharedCatalog/CatalogWriteId.h`). The tables below have every `CatalogWriteId`, where it is issued
(files in `src/Storages/MergeTree/SharedCatalog/` unless a path is given), and the action of `SCMT.tla` that applies its
operation list, with the fragment that builds the list in parentheses. "Backup" means that `SCMTBackup.tla` models the
write too; section 9.8 of the specification has those actions. The three tables were made from the code on 2026-12-24, and the rows of `P1.17` on 2026-12-25.

Commits. A client of the model sends the operation list (`StartPlain`, `StartBlob`, `StartMerge`, `WorkerCommit`), Keeper
applies it at any later time (`DeliverC`), and `ConnLoss`, `Resolve`, and `Reissue` are the unknown outcome:

| Write | Code | Model | Configurations |
|-------|------|-------|----------------|
| `M-INSERT` | `InsertCommit::run` | `StartBlob` (`InsOps`), `Dedup` | `ingest`, `dedup`, `dedup_cleanup_async` |
| `M-MERGE` | `MergeCommit::run` | `WorkerCommit`, `StartMerge` (`MergeOps`; results `MergeRes`, `MutateRes`, `PatchMergeRes`) | `assign`, `assign_local`, `mutation`, `patch_merge`, `patch_mutate`, `patch_sides` |
| `M-PART-DROP` | `DropCommit::run` | `StartPlain` (`DropPartOps`) for `DROP PART`; `WorkerCommit` (`DropPartsOps`) for the assignments `TTL` and `DROP_PATCHES` and for a TTL merge without rows | `drop`, `assign_drop`, `assign_empty`, `patch_merge` |
| `M-DROP-RANGE` | `DropCommit::run` | `StartPlain` (`DropRangeOps`) | `drop`, `truncate` |
| `M-DEDUP-CLEAR` | `clearDeduplication`, `clearDeduplicationUpTo` (`DropCommit.cpp`) | `DedupClear` | `drop`, `dedup`, `detach_dedup` |
| `M-DETACH` | `DetachCommit::run` | `StartPlain` (`DetachOps`), `DetachAgain` | `detach`, `detach_dedup`, `gc_detach` |
| `M-DROP-DETACHED` | `DetachCommit::run` | `StartPlain` (`DropDetOps`) | `detached` |
| `M-ATTACH-DETACHED` | `DetachCommit::run` | `StartPlain` (`AttachOps`) | `detached`, `gc_detach` |
| `M-MUTATION` | `MutationCommit::run` | `StartPlain` (`MutOps`) | `mutation`, `kill` |
| `M-KILL-MUTATION` | `commitKillMutation` (`MutationCommit.cpp`) | `StartPlain` (`KillOps`) | `kill`, `patch_mutate` |
| `M-ALTER` | `AlterCommit::run` | `StartPlain` (`AlterOps`) | `alter`, `layout` |
| `M-PATCH` | `PatchCommit::run` | `StartBlob` (`UpdOps`) | `patch`, `updates`, `patch_merge` |
| `M-INTENT` | `Blobset::create` | `StartBlob`, `LostIntent` (`Intent`) | all; `gc_intent` |
| `M-ABANDON-OWN` | `InsertCommit::abandonOwn`, `releaseMergeClaim` (`MergeAssignment.cpp`), `OwnerSelfCleanup::cleanupAttempt` | the abandonment by a client (`AbandonOps`), `SelfClean` | `ingest`, `assign_empty`, `gc_intent` |
| `M-RESTORE-ATTACH`, `M-ATTACH-COPY` | `AttachCommit` | `OpRestore`, `OpCopyCommit`; backup | `backup`, `op_copy`, `op_copy_replace`, `bk_restore` |
| `M-OP-COMMIT-ATTACH`, `M-OP-COMMIT-REPLACE` | `OperationCommit` | `OpIntent`, `OpCommit`, `OpSourceGuard` | `op_attach`, `op_attach_blobset`, `op_replace`, `op_fence`, `op_layout`, `op_cross`, `restore_live_op` |
| `M-OP-COMMIT-MOVE` | `OperationCommit`, `StorageSharedCatalogMergeTree::movePartitionToTable` | `OpSelect`, `OpIntent`, `OpCommitMove`, `OpSourceGuard` | `move*`, `restore_live_move` |

Garbage collection, operations, and readers:

| Write | Code | Model | Configurations |
|-------|------|-------|----------------|
| `M-GC-GENERATION`, `M-GC-CLOCK` | `GarbageCollector::bumpGeneration`, `readClock` | `GCRoundStart` | `gc_failover`, `restore_*` |
| `M-GC-LATCH` | `GarbageCollector::latch`, from `checkRegression`, `useStorage`, `recordGeneration`, `recheckOrphans` and `OrphanScanner` | `GCRoundStart`, `GCOrphanCheck` (`LatchOps`) | `restore_*` |
| `M-GC-ORPHAN-RECHECK` | `GarbageCollector::recheckOrphans` | `GCOrphanList`, `GCOrphanCheck`, `GCOrphanDelete` | `gc_zombie`, `restore_*` |
| `M-GC-COLLECT-PART` | `GarbageCollector::collectPart` | `GCCollect` | `gc_*` |
| `M-GC-DELETE` | `deleteUnreferencedBlobset` | `GCDelete` | `gc_*` |
| `M-GC-REMOVE-BLOBSET` | `deleteBlobsetObjectsAndNode` | `GCDestroy` | `gc_*` |
| `M-GC-ABANDON` | `collectAttempt` | `GCAbandon` | `gc_zombie`, `gc_intent` |
| `M-GC-RELEASED` | `collectReleased` | `GCReleased`; backup | `op_attach`, `backup` |
| `M-GC-OP-ABANDON`, `M-GC-OP-CLEANUP` | `collectOperation`, `cleanupOperation` | `GCOpAbandon`, `GCOpCleanup`; backup | `op_attach`, `backup`, `bk_delete` |
| `M-GC-PASS` | `GcTablePass::begin` (`ReaderRegistration.cpp`), from `advanceGcHorizon` and `truncateCatalogLog`; the start of the pass: `collectTable` | `GCHzPass`, `GCTruncPass`; `GCPassStart` | `reader`, `trunc`, `restore_b_horizon_*`, `restore_b_trunc` |
| `M-HORIZON-ADVANCE` | `advanceGcHorizon` (`ReaderRegistration.cpp`) | `GCHzPass`, `GCHzList`, `GCHzWrite` | `reader`, `trunc`, `restore_b_horizon_*` |
| `M-SNAPSHOT-PUBLISH` | `GarbageCollector::publishSnapshot` | `GCSnapshot`; `PurgeLog` for a purged table | `trunc`, `op_trunc`, `reader`; `lifecycle` |
| `M-TRUNCATE` | `truncateCatalogLog` (`ReaderRegistration.cpp`) | `GCTruncPass`, `GCTruncList`, `GCTruncWrite` | `trunc`, `op_trunc`, `readers2`, `restore_b_trunc` |
| `M-DEDUP-CLEANUP` | `GarbageCollector::cleanupDeduplication` | `GCDedupCleanup` | `dedup_cleanup`, `dedup_cleanup_async` |
| `M-LOG-DELETE` | `GarbageCollector::deleteLogEntries` | `GCLogDelete`; `PurgeLog` for a purged table | `trunc`; `lifecycle` |
| `M-TABLE-PURGE` | `purgeTable`, `purgeLog`, `removeSubtree` | `PurgeRead`, `PurgePoint`, `PurgeResume`, `PurgeLog`, `PurgeOpsList`, `PurgeRest`; `PurgeCheck` in the operation, part, blobset, and subtree writes | `lifecycle`, `purge_shared`, `restore_b_purge_undrop`, `mut_purge_no_drop_check`, `mut_purge_checks_version_only` |
| `M-OP-PIN` | `MultiStepOperation::doPin` | `OpPin`, `OpCurrent`; backup | `op_*`, `purge_shared`, `restore_live_op` |
| `M-OP-START` | `doStart` | `OpCopyStart`, `OpRestoreStart`; backup | `op_copy`, `backup` |
| `M-OP-REF` | `reference` | `OpRefBatch`, `OpSourceGuard`; backup | `op_*`, `restore_live_op` |
| `M-OP-RELEASE`, `M-OP-FINISH` | `releaseBatch`, `finish` | `OpRelease`, `OpBkFinish`, `OpCopyFinish`, `RestoreEnd`; backup | `op_*`, `backup` |
| `M-OP-DONE` | `markDone` | `OpDone` | `op_copy` |
| `M-OP-ABANDON-OWN` | `abandon`, `OwnerSelfCleanup::cleanupOperation` | `OpAbandonOwn`, `RestoreEnd`; backup | `op_drop`, `op_layout` |
| `M-OP-BACKUP-CONVERT`, `M-BACKUP-ACTIVATE` | `convertToBackup`, `activateBackup` | `OpConvert`, `OpActivate`, `OpSourceGuard`; backup | `backup`, `bk_create` |
| `M-BACKUP-DELETE`, `M-BACKUP-RELEASE`, `M-BACKUP-FINISH` | `CatalogBackupDeletion` (`CatalogBackup.cpp`) | `BkDelete`, `GCBackupDelete`, `BkRelease`; backup | `backup`, `bk_delete` |
| `M-READER-REGISTER` | `ReaderRegistration::tryRegisterOnce` (including its own-session identity comparison after `sync`) | `RdRegister`, `RdDeliver`, `RdCurrent`, `RdLogCheck` | `reader`, `reader_loss`, `readers2`, `restore_live_reader` |
| `M-READER-UPDATE` | `ReaderRegistry::flush`, `flushUrgent` | `RdUpdate` | `reader` |
| `M-READER-UNREGISTER` | `ReaderRegistration::unregister` | `RdUnregister` | `reader` |

Nodes, leaders, assignments, and tables:

| Write | Code | Model | Configurations |
|-------|------|-------|----------------|
| `M-NODE-START` | `NodeRegistry::start` | `NodeStartRead`, `NodeStartWrite` | `node` |
| `M-NODE-HEARTBEAT` | `NodeRegistry::heartbeat` | `NodeHeartbeat`, `NodeDeliver`, `NodeHbLoss`, `NodeHbResolve` | `node` |
| `M-NODE-REMOVE` | `NodeRegistry::remove` | `GCNodeRemove`, with the current version: a superset | `node` |
| `M-LEADER-CANDIDATE` | `CatalogLeaderElection::createCandidate` | `LCand`, `LDeliver`, `LCandLoss`, `LCandFind` | `gc_failover`, `sched_*`, `assign_local` |
| `M-ASSIGN` | `assignMerges` (`MergeAssignment.cpp`), by the round and by `OPTIMIZE` | `SchedAssign`; `PlanList`, `PlanState`, `PlanWrite` (`AssignOps`) | `assign`, `patch_merge` |
| `M-CLAIM` | `claimMergeAssignment` | `StartClaim`, `ReactClaim`, `Resolve` (`ClaimOps`) | `assign`, `assign_drop` |
| `M-RELEASE` | `releaseMergeClaim` | `WorkerRelease` | `assign`, `assign_drop` |
| `M-REASSIGN` | `reassignMergeAssignment` | `SchedReassign` | `assign`, `assign_drop` |
| `M-CANCEL` | `cancelMergeAssignment` | `SchedCancel` | `assign`, `assign_drop`, `patch_mutate` |
| `M-BOOTSTRAP` | `CatalogNode::bootstrap` | `StartPlain` (`BootOps`) | `boot` |
| `M-TABLE-CREATE` | `createCatalogIfNotExists` (`src/Storages/MergeTree/StorageSharedCatalogMergeTree.cpp`), `CatalogAttachments::registerAttachment` | `StartPlain` (`TableCreateOps`), `TableAttach`, `AttachDbCheck` | `lifecycle`, `attachments`, `attach_dbremove`, `attach_dbremove_undrop` |
| `M-TABLE-DROP`, `M-TABLE-UNDROP` | `CatalogAttachments::dropAttachmentAndMarkDropped`, `CatalogAttachments::dropAttachmentOfDroppedDatabase` (`DatabaseReplicated`, `DatabaseAtomic::dropSharedCatalogsWithoutLoadedTable`), `TableLifecycle::markUndropped` | `TableDrop`, `TableUndrop` | `lifecycle`, `attachments`, `attach_move`, `attach_dbremove`, `attach_dbremove_undrop` |
| attachment move (`M-TABLE-CREATE`) | `CatalogAttachments::moveAttachment` (`DatabaseAtomic::renameTable`) | `TableMove` (`MoveOps`) | `attach_move` |
| records of catalogs without a stub (11.4) | `DatabaseReplicated::recordCatalogOfInitialQuery`, `commitCreateTable`, `removeDetachedPermanentlyFlag`, `detachTablePermanently`; `dropSharedCatalogTablesOfLastReplica` | `DbStep`; `TableDrop` (`CatalogListed`) | `db_catalogs`, `db_given_up` |
| `M-BUCKET-MAP` | `commitBucketMap` | `StartPlain` (`BmapOps`) | `bucket_map` |
| `M-BUCKET-MAP-SHARED-CREATE` | `ensureSharedBucketMap` (`BucketMap.cpp`) | not modelled: two single `create`s, no `multi`. `ZNODEEXISTS` means done, the node is never removed, and whoever creates it writes the same map for the same number of buckets | |

The writes of snapshots and truncation (`P1.17`) were compared with these actions on 2026-12-25. The operation lists are the
same: the fence, then `set T/snapshot` with the version read (`GCSnapshot` keeps `truncated_below`, `GCTruncWrite` keeps the
position); the fence, then the removals. Four differences need no change of the model:

- The code publishes the position that GC applied, which can be below the tip; the model publishes the tip. A commit writes
  neither `T/snapshot` nor what GC reads for it, so a publication below the tip is a publication at the tip followed by the
  commits.
- `GCSnapshot` reads the pointer and writes it in one step, and a failure of the `set` is a violation. In the code a registration
  or a pin can come in between; it reads the pointer again and issues the `set` with the new version. Only the last try applies.
- `truncateCatalogLog` may choose a lower `T'` than the bound (`old_parts_lifetime`), and GC deletes entries below any
  `truncated_below` that the pointer has, also of an earlier leader. Both only make `ldel` lag behind the pointer, as it does in the
  model between `GCTruncWrite` and `GCLogDelete`.
- `PurgeLog` is one step. The code publishes, deletes the entries in batches, and removes `T/log`, which fails while a lagging node's
  entry is left (`ZNOTEMPTY`); then it applies that entry and publishes again. An entry is deleted only after a snapshot at or after
  it was published, so a purge that stops in between leaves each part in the snapshot, in the log, or under `T/parts`.

The writes of the orphan scan and of the regression checks (`P1.16`) were compared with these actions on 2026-12-25. The operation lists
are the same: the leader's candidate, then `create` of the latch; `GC-FENCE`, then `check-absent` of the node of each candidate. A round
that fails a check, or finds a blobset without a node and without a tombstone, creates the latch and ends. The mutants are
`mut_regression_*` for the regression checks, `mut_orphan_*` and `mut_tombstone_after_remove` for the scan. These differences need no
change of the model:

- `GCRoundStart` is one step. In the code the checks, `M-GC-GENERATION`, the write of the meta store's generation and `M-GC-CLOCK` follow
  one another. A restore in between is a restore inside a round, which `GC-FENCE` or the tombstone stops.
- `GCOrphanList` lists everything at once. The code lists pages, and calls `sync` after each page and before it reads the nodes of
  that page, which is what `mut_orphan_check_before_list` breaks.
- The code waits for `orphan_grace`, and latches GC when there are too many candidates. Both only make GC delete later or less.
- A `check-absent` that fails latches GC in the code. The node of a blobset never comes back without a restore of Keeper.
- Also in the code only: the snapshots of a purged table, with a tombstone of the table; objects that no journal of this catalog root
  names are counted and kept; tombstones expire, after which the scan latches GC instead of deleting.

The deduplication of asynchronous inserts and `M-DEDUP-CLEANUP` (`P1.10`) were compared with these actions on 2026-12-29. The operation
lists are the same: `InsOps` with the hashes of all sub-inserts, for the rewritten part again with the same blobset and a new part UUID
(`Dedup`; the mutant with a new blobset is `f2`); `GC-FENCE`, then the removals. These differences need no change of the model:

- The code also has `PASS-CHECK` in `M-DEDUP-CLEANUP`, so it removes nothing where the model would not.
- `GCDedupCleanup` removes any hash at any time. This includes the hashes outside of the windows, batches of them, a repetition after
  a lost response, and a late copy. `ZNONODE`, which the code gets when `M-DEDUP-CLEAR` was faster, changes nothing.
- `Dedup` reads the hashes in one step. The code reads them after `sync` with several requests. A hash that appears or goes away in
  between is found by the next `multi`, or was a duplicate when it was read.

Every write with a `CatalogWriteId` has code now.

Three requests have no `CatalogWriteId`, because they are not part of a write of the specification: a leader removes its own
candidate when it resigns or finds a second one (`LeaderElection.cpp`; `LCandFind`, and as a session loss `LExpire`), a node
that registers again removes its old reader node (`ReaderRegistration.cpp`; `RdDrop`), and `ensureSharedBucketMap` creates
the parent of the shared maps. Two more are only sent by failpoints of tests (`InsertCommit.cpp`,
`scmt_reader_node_vanished`).

The late copy of a `multi` (K12) is the adversary `ConnLoss` of the model. In the implementation, the failpoints
`scmt_m_<write>_late` of `merge`, `patch`, `drop_range`, `part_drop`, `detach`, `drop_detached`, `attach_detached`, `mutation`,
`alter`, `restore_attach`, `attach_copy`, `op_commit_attach`, and `op_commit_replace` hold back the first `multi` of the commit and send it after the outcome was resolved. A late copy that applies is a
`LOGICAL_ERROR`, the counterpart of `InvExactlyOnce`. `scmt_m_snapshot_publish_late`, `scmt_m_truncate_late` and `scmt_m_log_delete_late`
do the same for the writes of GC on `T/snapshot` and `T/log`.

`Resolve` decides an unknown outcome by the whole log, as if no entry was ever deleted. In the code, a node that loads a snapshot
after the log was truncated past it does not see the groups in between. `CatalogLogTailer::lookupRegisteredCommit` then raises an
unknown outcome for the commits that were registered before (specification section 3.6, step 5), and never answers "not applied",
which would let the client issue the commit again: the client of the model that stops without an answer.

The model's `M-NODE-START` is one step, so its lost response is not represented: the code resolves it by the process
ID, which is new at every start, and a late application fails on the version or on the existence of the record.
When the record vanishes between a failed write and the read, the code starts over, which is a fresh start of the
model.

### Adversaries of design section 10

Design section 10 lists 14 adversaries (the plan's "13" counts the list before the zombie GC or scheduler leader was
added). Each is modelled, in the configurations named:

| # | Adversary | Model | Configurations |
|---|-----------|-------|----------------|
| 1 | a lagging scheduler | a commit built from an applied state that lags behind the tip is a delayed `multi` (part 1); a scheduler leader that assigns the same merge twice, a zombie scheduler leader | every configuration of part 1, `assign`, `assign_drop`, `sched_interim`, `sched_drop`; planners that act on an old listing or state: `patch_merge` |
| 2 | stale Keeper reads on followers | reads of the log without `sync` are a lagging applied state; the reads that the specification makes after `sync` are exact (K9) | every configuration |
| 3 | a zombie writer that continues after abandonment | `zombie` | `gc_zombie`, `gc_intent`, `node`, `op_copy`, `assign`, `assign_drop`, `assign_empty` |
| 4 | a Keeper session loss during a `multi` whose outcome is unknown | `ConnLoss` and the late application of lost requests (K12); part 3 also loses candidate creates, heartbeats, and claims | every configuration with lost responses |
| 5 | Keeper restored from an older snapshot | `kbackup` with `kA`, `kB`, `kIdle`, `kQuiet`, `kNoOpen`, `kLatch`, `rec` | `restore_a`, `restore_b`, `restore_b_idle`, `restore_b_zombie`, `restore_b_open` and the other `restore_b_open_*` (`rec`), `restore_b_stale_horizon`, `restore_b_horizon_reader`, `restore_b_horizon_op`, `restore_b_trunc`, `restore_b_lost_removal`, `restore_b_purge_undrop`, `restore_quiet`, `restore_latched`, and `restore_a_zombie`, `restore_quiet_zombie`, `restore_latched_zombie` |
| 6 | a node restart during an attempt | `node` (`Lim.rst`) | `node` |
| 7 | a GC round that listed `readers/*` before a reader registered | `M-HORIZON-ADVANCE` and `M-TRUNCATE` list and write in different steps | `reader`, `reader_loss`, `trunc`, `readers2`, `live_stale` |
| 8 | a zombie owner of a multi-step operation | `opZombie` | `op_attach`, `backup`, `op_cross`, `op_copy` |
| 9 | a node whose reader node vanished while it keeps tailing the log | `rdLoss` | `reader_loss`, `trunc`, `readers2`, `live_stale` |
| 10 | a mutation committed between a lightweight update's `P` and `Q` | concurrent commits (part 1) | `patch`, `updates`, `patch_mutate` |
| 11 | an operation whose owner's Keeper session blipped | by I-OP the same as `opZombie` | as for 8 |
| 12 | a starting node whose snapshot is older than `gc_horizon` | registration and the serving gate | `reader`, `trunc` (`w_gated`) |
| 13 | GC truncating the log concurrently with a node registration | `M-TRUNCATE` in two steps | `trunc` (`w_tr_race`), `op_trunc` |
| 14 | a zombie GC or scheduler leader after a session loss | `leadLoss` with elections (and `rounds` for GC) | `gc_failover`, `sched_interim`, `sched_drop`, `assign_local` |

### Bounds

TLC explores every behaviour of a configuration, so the bounds are the configuration's: the clients and their requests,
the lost responses (`lost`), the retries of a commit (`retries`), the log length (`maxlog`, which `InvLogBound` shows is
never reached), the partitions, and the `Lim` values of the switches; "Results" lists them for every protocol
configuration. Every part-3 configuration has one or two tables, at most two GC-eligible and two scheduler-eligible
processes, two readers, and one operation. The bounds stop where the state space outgrows this machine (8 GB; TLC with a
2.5 GB heap), which TLC shows as a queue that still grows after millions of distinct states, where the configurations
that complete have shrinking queues long before that: `gc_failover` with two GC rounds per process passed 5.9 million
distinct states at depth 22, and with two inserts and a merge instead of an insert and a `DROP PART` 4 million at depth
19, `sched_interim` with both the merge and a `DROP PART` 5.1 million at depth 20, `sched_drop` with two scheduler
processes 3.4 million at depth 20, and `node` with two inserts 4.3 million at depth 20, each with its queue still
growing. So `gc_failover` runs one round per GC process (the zombie's round and the newer leader's), `sched_interim`
checks the interim merge with two scheduler processes (the newer leader is another process), and `sched_drop` the two
`DROP PART`s that the mutants of `SCHED-FENCE` need with one scheduler process (the newer leader is its next session,
which the fence does not tell apart from another process, as it checks the candidate by its sequence number). `readers2`
(two readers) has 20 million distinct states and takes 10 to 40 minutes; the largest configuration is `restore_b_stale_horizon`, with 82 million. No
reduction removes a check, only a request, a process, or a round: the merge and the second scheduler process that
`sched_drop` leaves out are in `sched_interim`, the `DROP PART`s that `sched_interim` leaves out are in `sched_drop`,
and two rounds of one GC process (without a failover) are in the restore configurations. `restore_b_open_orphan` and
`restore_b_open_merge` have one round, because with two they passed 21 and 17 million distinct states with a growing queue; what
they add needs only the round that was in progress at the restore, and `restore_b_open`, `restore_b_open_dedup` and
`restore_b_open_update` have two. The configurations with `hzSteps` have one round too; `restore_b_lost_removal` has two, with the restore between them (`kIdle`).

The configurations of `P2.9` have two assignments (three in `patch_sides`, one in `assign_empty` and `assign_local`) and at
most two updates, and those with `plan` have no lost responses of clients: a late `M-ASSIGN` is a slow planner, and the
unknown outcomes of the commits are those of `assign` and `patch`. The whole-part TTL drops and the TTL merges without rows
are two configurations because one with both passed 2 million distinct states with a growing queue.

### Open items of specification section 14 for the model

| Item | Where |
|------|-------|
| whether operation pins must hold back log truncation | answered by `P0.3`: no (see above) |
| a Keeper restore inside a GC round | answered by `P0.4`; safe without the runbook rule since `P1.16` (tombstones) and its follow-up (commit records) for every acknowledged commit (see above) |
| a GC round that goes on in a restored Keeper with its old horizon | closed on 2026-12-27 by the pass over a table (see above); `restore_b_stale_horizon` and the four configurations named there pass |
| a purge that goes on after a restore and `UNDROP` | closed on 2026-12-29 by `PURGE-CHECK`; `restore_b_purge_undrop` passes and its no-check and version-only mutants violate `InvR1R2` |
| the data versions of merges that apply patch parts, the version check of `M-ASSIGN`, and planning at the tip after the listing | answered by `P2.9`: all of them are needed (see "Planning in steps") |
| the `int32` `cversion` wrap | `P0.6`; the model does not read `cversion`, as the protocol does not (K-list of section 2) |
| `TRY_REMOVE` behaviour | `P0.6` confirmed K8; `KeeperMulti.tla` implements it, and the mutant `mut_gc_delete_try_remove` shows why `M-GC-DELETE` must not use it |
| late requests of closed sessions | persistent nodes: lost `multi`s applied late (part 1); ephemeral reader nodes: `ReExpire`, `w_stale_node`, `live_stale` (part 2, part 3); leader candidates: `ReExpireCand`, `w_gc_late_candidate`, `w_sched_late_candidate`, `mut_gc_fence_by_owner`, `mut_sched_fence_by_owner` (part 3), K11 as `P0.6` established |
