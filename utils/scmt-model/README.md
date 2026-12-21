# Model of the `SharedCatalogMergeTree` catalog protocol

A TLA+ model of the catalog protocol specified in `design/clickhouse-on-ceph-protocol.md` (draft 4, design revision
7), checked with TLC. This directory holds parts 1–3 of the model, plan items `P0.2`, `P0.3`, and `P0.4` of
`design/clickhouse-on-ceph-plan.md`.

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
`SCMT_MODEL_WORKERS`, `SCMT_MODEL_HEAP`, and `SCMT_MODEL_TIMEOUT` tune the runs (see the script). The last full run
took 96 minutes with 8 workers on a shared build machine, most of it in the `updates` (38 minutes) and `readers2`
(17 minutes) configurations.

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
| `M-MERGE` | 7.2 | `MERGE` results (contiguous sources, the merge predicate of design 8.2 and 9.3, patches applied as upstream) and `MUTATE` results (reusing the source's blobsets, the `R` of 7.2), from any applied state; part 3 adds the assignment removal of a worker's commit and `SCHED-FENCE` of the interim path |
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
| `kbackup`, `kA`, `kB`, `kIdle`, `kQuiet`, `kLatch` | a Keeper backup taken at any time and restored later (adversary 5): the restore point before the last `M-GC-GENERATION` (`kA`) or after it (`kB`); `kIdle` restores only while no GC round is in progress; `kQuiet` restricts `kB` to the points that the snapshot check detects; `kLatch` adds the runbook rule |
| `purge` | `M-TABLE-PURGE` by GC |
| `dclean` | `M-DEDUP-CLEANUP` by GC, for any hash at any time |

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
| `M-TABLE-DROP`, `M-TABLE-UNDROP` | 11.4 | executing entry `e`: the read of `T/dropped` and the versioned write in one step, by entry number |
| `M-TABLE-PURGE` | 11.4 | step 1: read `T/dropped` (`x`), later `GC-FENCE`, `set v<x> {purging}`; step 2: `GC-FENCE`, the snapshot at the tip, `remove T/log` (one step); step 3: list the operations of the table, then `M-GC-OP-ABANDON` and `M-GC-OP-CLEANUP` of each; step 4, once every listed operation is abandoned: `M-GC-COLLECT-PART` of every part of the final state without the horizon condition; step 5: `M-GC-DELETE`; step 6, once no part or operation record is left: the rest of the subtree and `T` |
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
and horizon); the objects of the blobsets that only the lost history knows stay in the object storage without a node.
`InvRestoreSafe` states design 5.6: once Keeper is restored, no blobset committed after the restore point is deleted
(the data written after the restore point stays recoverable from the object storage). The restore point is either
before the last `M-GC-GENERATION` (`restore_a`): then the round in progress fails `GC-FENCE` on the generation and
the next round's regression check latches GC; or after it (`restore_b`): then nothing in Keeper tells a round in
progress that Keeper was restored, `GC-FENCE` passes, and its orphan scan deletes the objects of blobsets committed
after the restore point. A new round detects the restore only through the snapshot positions in the meta store, and
only while no commit after the restore has carried the log past them (`restore_quiet` restricts the restore point to
those cases and passes). Ending every round at the restore does not help (`restore_b_idle`, `kIdle`): the next round's
checks pass, and its orphan scan deletes the same objects. This is the open item of specification section 14, answered
below ("Open item: a Keeper restore after the last generation bump"). With the runbook rule (`kLatch`: the operator
creates the latch in the restored Keeper before GC starts again) every GC write fails `GC-FENCE`, and
`restore_latched` passes, also with the restore point inside a round (`w_backup_in_round_latched`).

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

**Assignments.** The scheduler leader assigns a merge or a `MUTATE` of its applied state at the tip (`M-ASSIGN` with
`SCHED-FENCE`, `Lim.asg` assignments, the same sources possibly more than once, as a lagging or zombie scheduler
would), reassigns an owned assignment at any time (`M-REASSIGN`, the owner declared dead: `zombie`), and cancels one
whose sources are no longer active (`M-CANCEL`). A worker claims an unowned assignment together with the `M-INTENT`
of its blobset (`M-CLAIM`; a lost response is resolved by 3.7: our owner and blobset in it mean applied, an unchanged
version means not applied, anything else means skip it), commits `M-MERGE` with the assignment's sources, basis, and
result, removing the assignment, or gives up (`M-RELEASE` with `wkFail`, whose three variants are one step because
each is versioned). `InvAssign` checks that an assignment whose merge was committed is gone. No invariant depends on
the versions of `M-CLAIM`, `M-REASSIGN`, and `M-CANCEL`: the consumption of the sources with version 0 keeps every
duplicate or stale assignment from committing twice. Assignments of whole-part TTL drops and of the removal of
obsolete patch parts (`M-PART-DROP` by a worker, no blobset) are not modelled: their assignment removal is that of
`M-MERGE`, and the commit is `M-PART-DROP`'s.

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

**Operations across tables and clusters.** An operation's source and target may be different tables: the pin, the
references, and the releases are in the source table, the final commit is checked against the target's basis and
appended to the target's log. A copy across Keeper clusters (kind `copy`) starts its copy record and the `M-INTENT` of
its own blobset `b'` on the target's cluster after the last reference batch (the copy of the data is part of that
step), commits it with `M-ATTACH-COPY` (the copy record `v<w'>` committed, `COMMIT-BLOBSET(b')`, `LAYOUT-CHECK`,
`FENCE-CHECK(q)`, `ADD-PART` with `{b'}`, the `ATTACH` group), ends the source operation with `M-OP-DONE`, releases the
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
| `InvBlockNumbers` | regular parts have even block numbers and disjoint ranges per partition, patch parts `2P + 1` with `P` before their header, mutation versions are even | design 5.4, D10 |
| `InvPatchOrder` | in a base partition, a lightweight update committed after another one has `P` at or after the end of the other's group | derived property of 7.11 |
| `InvRows` | every row is in exactly one active (or detached) part, and the mutations, conversions, and lightweight updates it has, or will get from the pending mutations and active patch parts above its part's data version, are exactly those it is owed by the meaning of the groups in log order | design 10 (no lost rows, no duplicated rows), I-MUT, I-PATCH, design 9.3 |
| `InvLayout` | no active part misses a conversion: a part written under an older layout than a committed conversion still has that conversion pending | I-LAYOUT |
| `InvDedup` | two inserts of the same sub-insert hash into a partition are both in the log only if a range drop or a detach of that partition lies between them, or (part 3) `M-DEDUP-CLEANUP` removed the hash between them | design 5.11, 11.6 |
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
| `InvLeaderTerms` | part 3: the `multi`s of a role (GC; the scheduler of a table) that Keeper applied carry non-decreasing leader terms (candidate sequence numbers), so no write of an earlier leader applies after one of a later leader | design 5.16, 11.2, design 10 (zombie GC or scheduler leader) |
| `InvRestoreSafe` | part 3: after a Keeper restore, no blobset committed after the restore point is deleted | design 5.6 (data written after the restore point stays recoverable), design 10 (no lost rows under adversary 5) |
| `InvLifecycle` | part 3: one `CREATE_TABLE` per log, at position 0; no purge of a table that an `UNDROP` entry later than the purged `DROP` made live | 11.3, 11.4 |
| `InvBucketMap` | part 3: the epoch of `T/bucket_map` counts its changes, each made from the map it read; a rebalance reports applied exactly when its map was written | 11.7 |
| `InvBoot` | part 3: at most one `M-BOOTSTRAP` reports applied, and `R/cluster_id` is the one it wrote | 11.3 |
| `InvAssign` | part 3: an assignment whose merge was committed is gone | 11.5 |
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
point.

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
- The objects of a blobset are implicit: they exist while its node does, and the journal lists all of them. Zombie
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
  which the adversary `opZombie` covers. A copying backup is the source side of `op_copy` (pin, references,
  `M-OP-DONE`, release) without a target commit, and a restore from it is the target side (`M-ATTACH-COPY`) with a
  `restore` record instead of the `copy` record; neither has a check that `op_copy` lacks, and they are not
  configured separately.
- In parts 1 and 2, `M-MERGE` and `M-PART-DROP` are issued without an assignment (operation 5, respectively 3) and
  without `SCHED-FENCE` (operation 0 of the P1 interim path) by any number of executors from any applied state, which
  part 3 shows is sound: the merges of workers remove their assignment (`assign`), those of the interim path carry
  `SCHED-FENCE` (`sched_interim`, `sched_drop`), and no other invariant depends on either. Assignments of whole-part TTL
  drops and of the removal of obsolete patch parts are not modelled (their removal of the assignment is `M-MERGE`'s,
  their commit `M-PART-DROP`'s).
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

Generated by `gen_configs.py`; `configs.tsv` lists them with their expected result. Six kinds:

- **Protocol** (`pass`): the specification as written (and `op_trunc_free`, the variant of the open item below);
  every invariant must hold in every reachable state.
- **Liveness** (`live_stale`, `pass`): the temporal property `LStaleRemoved` (a reader node of a closed session is
  eventually removed) under weak fairness of the server's session expiry (`LSpec`); TLC checks it on the complete
  state graph.
- **The open item of the Keeper restore** (`restore_b`, `restore_b_idle`; expected `InvRestoreSafe`): the
  specification without the runbook rule; the violation documents the item answered below.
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
  are allowed), and the defense-in-depth checks (`v0` in `M-GC-COLLECT-PART`, the orphan re-check). Part 3, each on
  the protocol configuration it names: `GC-FENCE` finding the leader's candidate by its process (a zombie's late
  create of a closed session, K11, then restores its fence) or without the candidate check (`InvLeaderTerms` on
  `gc_failover`); `GC-FENCE` without the generation check, and the regression check without its generation or its
  snapshot comparison (`InvRestoreSafe` on `restore_a` and `restore_quiet`); `GC-FENCE` ignoring the latch
  (`InvRestoreSafe` on `restore_latched`); `SCHED-FENCE` by process or absent (`InvLeaderTerms` on `sched_drop`);
  `M-MERGE` of a worker keeping its assignment (`InvAssign`); `M-NODE-REMOVE` removing the attempt entries with their
  container (`InvBlobsets`); `M-TABLE-PURGE`'s point of no return with any version, `M-TABLE-DROP` ignoring the entry
  that set the state, `M-TABLE-CREATE` with create-if-absent (`InvLifecycle`); `M-OP-PIN` without its check of
  `T_s/log` (`InvNoDeleteReadable` on `purge_shared`); `M-BOOTSTRAP` with create-if-absent (`InvBoot`);
  `M-BUCKET-MAP` with any version (`InvBucketMap`); and, for the liveness property, a server that never closes a
  re-registered session (`mut_no_reexpire`, expected `liveness`). Checks of part 3 without a mutant, because no
  invariant depends on them: the versions of `M-CLAIM`, `M-REASSIGN`, and `M-CANCEL` (see "Assignments"); the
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
  round and a restore point inside a round, two readers serving at once, a commit into another table, a copy across
  clusters, a purge with a shared blobset surviving, `M-OP-PIN` failing on a purged table, `UNDROP` and a lagging
  `DROP`, the second `M-TABLE-CREATE`, `M-BOOTSTRAP`, or `M-BUCKET-MAP` losing the race, the same data inserted again
  after `M-DEDUP-CLEANUP`); TLC must report the witness invariant as violated.

## Results

Last full run: 2026-12-03, `utils/scmt-model/run.sh` at commit `09ca1690cd6` with TLC 2.19 (TLA+ tools v1.7.4), 8
workers, 2.5 GB heap, on a shared build machine: all 184 configurations gave the expected result, in 5769 seconds
in total. Every protocol configuration of parts 1 and 2 has the same number of distinct states as in the last run
of `P0.3` (commit `809215c7e32`): part 3 changes nothing while its actors are off.

Protocol configurations of part 1, every invariant (of both parts) checked in every reachable state, no violation:

| Configuration | Lost responses | Distinct states | Depth | Seconds |
|---------------|----------------|-----------------|-------|---------|
| `ingest` | 2 | 333,224 | 20 | 30 |
| `drop` | 2 | 1,557,902 | 25 | 148 |
| `truncate` | 2 | 2,109,480 | 24 | 222 |
| `mutation` | 2 | 1,447,932 | 22 | 153 |
| `alter` | 1 | 1,149,019 | 23 | 84 |
| `kill` | 2 | 823,816 | 22 | 64 |
| `patch` | 1 | 258,318 | 21 | 23 |
| `updates` | 2 | 14,872,626 | 28 | 2277 |
| `detach` | 1 | 433,892 | 25 | 26 |
| `detached` | 2 | 176,554 | 23 | 11 |
| `layout` | 2 | 676,531 | 23 | 67 |
| `mixed` | 1 | 322,850 | 25 | 49 |
| `dedup` | 2 | 137,371 | 22 | 19 |

Protocol configurations of part 2 (every switch not listed is off), every invariant checked in every reachable state,
no violation:

| Configuration | Switched on | Lost responses | Distinct states | Depth | Seconds |
|---------------|-------------|----------------|-----------------|-------|---------|
| `gc_merge` | `gc` | 1 | 3,260 | 23 | 2 |
| `gc_ingest` | `gc` | 0 | 146,492 | 33 | 12 |
| `gc_drop` | `gc` | 1 | 57,274 | 29 | 4 |
| `gc_mutate` | `gc` | 1 | 42,798 | 27 | 3 |
| `gc_detach` | `gc` | 1 | 4,196 | 23 | 1 |
| `gc_zombie` | `gc`, `zombie`, `orphan` | 0 | 4,505 | 16 | 2 |
| `gc_intent` | `gc`, `lostIntent`, `zombie` | 0 | 35,054 | 21 | 3 |
| `reader` | `gc`, `rdUpdate`, `rdUnreg` | 0 | 5,568 | 26 | 2 |
| `reader_loss` | `gc`, `rdLoss` | 0 | 14,258 | 24 | 3 |
| `trunc` | `gc`, `snap`, `trunc`, `rdLoss` | 0 | 458,924 | 29 | 19 |
| `op_attach` | `gc`, `opZombie` | 1 | 192,858 | 29 | 12 |
| `op_replace` | `gc` | 0 | 21,850 | 35 | 7 |
| `op_drop` | `gc` | 1 | 11,034 | 24 | 12 |
| `op_layout` | `gc` | 1 | 17,776 | 24 | 4 |
| `op_trunc` | `gc`, `snap`, `trunc` | 1 | 1,701,138 | 41 | 178 |
| `op_trunc_free` | `gc`, `snap`, `trunc`, `truncFree` | 1 | 2,593,080 | 41 | 185 |
| `backup` | `gc`, `restore`, `bkdel`, `opZombie` | 1 | 2,397,282 | 39 | 113 |

Regression scenarios, mutants, and witnesses: TLC reported the expected invariant as violated in each. The number of
states is where TLC stopped; with several workers it varies slightly from run to run.

| Configuration | Violated invariant (expected and found) | States to the violation |
|---------------|-----------------------------------------|-------------------------|
| `f1` | `InvExactlyOnce` | 131 |
| `f2` | `InvExactlyOnce` | 1,065 |
| `f3` | `InvRows` | 25 |
| `mut_no_fence_check` | `InvNoSkippedGroup` | 84 |
| `mut_fence_from_keeper` | `InvNoSkippedGroup` | 108 |
| `mut_merge_any_version` | `InvNoSkippedGroup` | 56 |
| `mut_no_layout_check` | `InvLayout` | 12 |
| `mut_no_mfence_check` | `InvRows` | 51 |
| `mut_no_merge_predicate` | `InvRows` | 82 |
| `mut_dedup_clear_all` | `InvDedup` | 98 |
| `mut_no_attach_layout_rule` | `InvLayout` | 37 |
| `w_merge_race` | `WitMergeRace` | 9,139 |
| `w_merge_fenced` | `WitMergeFenced` | 5,060 |
| `w_lost_applied` | `WitLostApplied` | 79 |
| `w_lost_not_applied` | `WitLostNotApplied` | 19,651 |
| `w_truncate_fenced` | `WitMergeFenced` | 19,243 |
| `w_mutate` | `WitMutateCommitted` | 1,999 |
| `w_insert_layout` | `WitInsertLayoutConflict` | 306 |
| `w_killed_mutated` | `WitKilledButMutated` | 4,366 |
| `w_update_recomputed` | `WitUpdateRecomputed` | 13,576 |
| `w_patch_materialized` | `WitPatchMaterialized` | 5,925 |
| `w_obsolete_patch` | `WitObsoletePatchDropped` | 26,254 |
| `w_updates_recomputed` | `WitUpdateRecomputed` | 39,143 |
| `w_detach_refused` | `WitDetachRefused` | 544 |
| `w_detach_retried` | `WitDetachRetried` | 1,189 |
| `w_attach_applied` | `WitAttachApplied` | 794 |
| `w_attach_refused` | `WitAttachRefused` | 2,460 |
| `w_dedup_rewrite` | `WitDedupRewrite` | 1,898 |
| `w_dedup_lost` | `WitLostApplied` | 104 |
| `mut_collect_ignores_horizon` | `InvNoDeleteReadable` | 838 |
| `mut_gc_delete_try_remove` | `InvR1R2` | 6,007 |
| `mut_abandon_any_version` | `InvGCSound` | 64 |
| `mut_orphan_check_before_list` | `InvGCSound` | 129 |
| `mut_horizon_ignores_readers` | `InvH1` | 110 |
| `mut_horizon_any_version` | `InvH1` | 161 |
| `mut_reg_no_horizon_set` | `InvH1` | 156 |
| `mut_pin_applied_only` | `InvH1` | 131 |
| `mut_no_serving_gate` | `InvNoDeleteReadable` | 3,642 |
| `mut_update_pin_applied` | `InvNoDeleteReadable` | 3,696 |
| `mut_reg_no_snapshot_set` | `InvT1` | 1,227 |
| `mut_trunc_ignores_readers` | `InvT1` | 1,255 |
| `mut_trunc_any_version` | `InvT1` | 6,583 |
| `mut_trunc_ignores_snapshot` | `InvT1` | 227 |
| `mut_reg_no_reload` | `InvT1` | 6,715 |
| `mut_horizon_ignores_ops` | `InvH1` | 355 |
| `mut_op_pin_no_horizon_set` | `InvH1` | 412 |
| `mut_op_pin_no_snapshot_set` | `InvT1` | 1,165 |
| `mut_op_pin_applied_only` | `InvH1` | 226 |
| `mut_op_no_gate` | `InvNoDeleteReadable` | 5,481 |
| `mut_op_ref_no_check` | `InvOps` | 4,661 |
| `mut_op_commit_any_version` | `InvOps` | 4,388 |
| `mut_op_no_layout_check` | `InvLayout` | 4,621 |
| `mut_op_convert_no_check` | `InvOps` | 25,585 |
| `mut_op_activate_any_version` | `InvOps` | 32,590 |
| `mut_restore_any_version` | `InvOps` | 125,023 |
| `mut_restore_no_backup_check` | `InvOps` | 632,336 |
| `w_deleted` | `WitDeleted` | 1,142 |
| `w_resolved_gone` | `WitResolvedGone` | 1,769 |
| `w_gc_abandoned` | `WitGCAbandoned` | 33 |
| `w_zombie_wrote` | `WitZombieWrote` | 72 |
| `w_orphan_deleted` | `WitOrphanDeleted` | 528 |
| `w_self_clean` | `WitSelfClean` | 69 |
| `w_hz_race` | `WitHzRace` | 193 |
| `w_reg_failed` | `WitRegFailed` | 199 |
| `w_gated` | `WitGated` | 315 |
| `w_query_held` | `WitQueryHeld` | 614 |
| `w_stale_node` | `WitStaleNode` | 40 |
| `w_vanished` | `WitVanished` | 38 |
| `w_truncated` | `WitTruncated` | 1,082 |
| `w_tr_race` | `WitTrRace` | 2,118 |
| `w_reload` | `WitReload` | 4,645 |
| `w_op_applied` | `WitOpApplied` | 1,659 |
| `w_op_zombie` | `WitOpZombie` | 112 |
| `w_op_cleanup` | `WitOpCleanup` | 5,199 |
| `w_released` | `WitReleased` | 6,922 |
| `w_op_source_gone` | `WitOpSourceGone` | 1,389 |
| `w_op_retried` | `WitOpRetried` | 4,637 |
| `w_op_reload` | `WitOpReload` | 17,297 |
| `w_trunc_past_op` | `WitTruncPastOp` | 839 |
| `w_restored` | `WitRestored` | 90,467 |
| `w_restore_failed` | `WitRestoreFailed` | 126,765 |
| `w_backup_released` | `WitBackupReleased` | 55,026 |

Protocol configurations of part 3, with their requests, the switches on, and the bounds that differ from the
defaults (one table, one GC process, no scheduler process, no reader, no operation), every invariant checked in
every reachable state, no violation; `live_stale` also checks the liveness property `LStaleRemoved`:

| Configuration | Requests | Switched on | Bounds | Lost | Distinct states | Depth | Seconds |
|---------------|----------|-------------|--------|------|-----------------|-------|---------|
| `gc_failover` | insert, `DROP PART` | `gc`, `elect`, `rounds`, `leadLoss` | 2 GC processes; `gr`=1, `cand`=2, `lses`=1 | 1 | 8,467,189 | 35 | 279 |
| `sched_interim` | 2 × insert, merge (scheduler) | `leadLoss` | 2 scheduler processes; `cand`=2, `lses`=1 | 1 | 2,633,166 | 26 | 150 |
| `sched_drop` | insert, 2 × `DROP PART` (scheduler) | `leadLoss` | 1 scheduler process; `cand`=2, `lses`=1 | 1 | 27,161 | 19 | 4 |
| `assign` | 2 × insert, 2 × worker | `zombie`, `wkFail` | 1 scheduler process; `cand`=1, `asg`=2 | 1 | 1,837,244 | 34 | 248 |
| `node` | insert | `gc`, `zombie`, `node` | `hb`=2, `rst`=1 | 1 | 223,694 | 27 | 9 |
| `restore_a` | 2 × insert | `gc`, `rounds`, `orphan`, `snap`, `kbackup`, `kA` | `scan`=1, `gr`=2 | 0 | 59,291 | 19 | 2 |
| `restore_quiet` | 2 × insert | `gc`, `rounds`, `orphan`, `snap`, `kbackup`, `kB`, `kQuiet` | `scan`=1, `gr`=2 | 0 | 26,463 | 18 | 1 |
| `restore_latched` | 2 × insert | `gc`, `rounds`, `orphan`, `snap`, `kbackup`, `kB`, `kLatch` | `scan`=1, `gr`=2 | 0 | 53,955 | 19 | 3 |
| `readers2` | insert, `DROP PART` | `gc`, `rdLoss` | 2 readers; `reg`=2, `ses`=1, `q`=1 | 0 | 18,105,365 | 34 | 1043 |
| `op_cross` | 2 × insert, operation `attach` from `t1` to `t2` | `gc`, `opZombie` | 2 tables | 1 | 78,885 | 27 | 7 |
| `op_copy` | insert, operation `copy` from `t1` to `t2` | `gc`, `opZombie`, `zombie` | 2 tables | 1 | 36,032 | 27 | 3 |
| `lifecycle` | 2 × `M-TABLE-CREATE`, insert, 2 × `DROP TABLE`, `UNDROP TABLE` | `gc`, `purge` | 2 tables | 1 | 52,458 | 24 | 3 |
| `purge_shared` | insert, `DROP TABLE`, operation `attach` from `t1` to `t2` | `gc`, `purge` | 2 tables | 1 | 45,649 | 28 | 4 |
| `dedup_cleanup` | 2 × insert | `gc`, `dclean` |  | 1 | 4,184 | 18 | 1 |
| `bucket_map` | 2 × `M-BUCKET-MAP` |  |  | 2 | 680 | 13 | 1 |
| `boot` | 2 × `M-BOOTSTRAP` |  |  | 2 | 386 | 13 | 1 |
| `live_stale` | insert, `DROP PART` | `gc`, `rdLoss` | 1 reader; `reg`=2, `ses`=1, `q`=1 | 0 | 14,258 | 24 | 3 |

The open item of the Keeper restore, the mutants, and the witnesses of part 3: TLC reported the expected invariant
as violated in each (for `mut_no_reexpire`, the liveness property):

| Configuration | Violated invariant (expected and found) | States to the violation |
|---------------|-----------------------------------------|-------------------------|
| `restore_b` | `InvRestoreSafe` | 4,870 |
| `restore_b_idle` | `InvRestoreSafe` | 5,447 |
| `mut_gc_fence_by_owner` | `InvLeaderTerms` | 312,701 |
| `mut_gc_fence_no_candidate` | `InvLeaderTerms` | 20,433 |
| `mut_gc_fence_no_generation` | `InvRestoreSafe` | 5,055 |
| `mut_regression_no_gen_check` | `InvRestoreSafe` | 18,653 |
| `mut_regression_no_snap_check` | `InvRestoreSafe` | 22,484 |
| `mut_fence_ignores_latch` | `InvRestoreSafe` | 7,059 |
| `mut_sched_fence_by_owner` | `InvLeaderTerms` | 17,711 |
| `mut_sched_fence_none` | `InvLeaderTerms` | 16,156 |
| `mut_merge_keeps_assignment` | `InvAssign` | 2,653 |
| `mut_node_remove_recursive` | `InvBlobsets` | 92 |
| `mut_purge_any_version` | `InvLifecycle` | 957 |
| `mut_drop_ignores_entry` | `InvLifecycle` | 1,912 |
| `mut_table_create_if_absent` | `InvLifecycle` | 75 |
| `mut_op_pin_no_log_check` | `InvNoDeleteReadable` | 8,126 |
| `mut_boot_if_absent` | `InvBoot` | 75 |
| `mut_bmap_any_version` | `InvBucketMap` | 94 |
| `mut_no_reexpire` | `liveness` | 13,962 |
| `w_gc_failover` | `WitGCFailover` | 18,305 |
| `w_gc_fenced` | `WitGCFenced` | 15,238 |
| `w_gc_late_candidate` | `WitLateCandidate` | 1,534 |
| `w_sched_fenced` | `WitSchedFenced` | 68,489 |
| `w_sched_resolved` | `WitSchedResolved` | 423,618 |
| `w_sched_drop_resolved` | `WitSchedResolved` | 5,180 |
| `w_sched_late_candidate` | `WitLateCandidate` | 3,713 |
| `w_worker_committed` | `WitWorkerCommitted` | 2,590 |
| `w_worker_lost` | `WitWorkerLost` | 78,276 |
| `w_claim_skipped` | `WitClaimSkipped` | 2,429 |
| `w_restart_dedup` | `WitRestartDedup` | 7,138 |
| `w_restart_committed` | `WitRestartCommitted` | 1,917 |
| `w_node_zombie` | `WitNodeZombie` | 60 |
| `w_node_removed` | `WitNodeRemoved` | 25 |
| `w_node_restarted` | `WitNodeRestarted` | 894 |
| `w_restore_latched` | `WitRestoreLatched` | 511 |
| `w_restore_in_round` | `WitRestoreInRound` | 59 |
| `w_backup_in_round` | `WitBackupInRound` | 701 |
| `w_backup_in_round_latched` | `WitBackupInRound` | 86 |
| `w_restore_quiet_latched` | `WitRestoreLatched` | 8,499 |
| `w_two_readers` | `WitTwoReaders` | 208 |
| `w_readers2_hz_race` | `WitHzRace` | 2,593 |
| `w_readers2_stale` | `WitStaleNode` | 88 |
| `w_cross_committed` | `WitCrossCommitted` | 1,377 |
| `w_cross_zombie` | `WitOpZombie` | 117 |
| `w_copy_done` | `WitCopyDone` | 4,146 |
| `w_purged` | `WitPurged` | 1,627 |
| `w_undrop` | `WitUndrop` | 150 |
| `w_lagging_drop` | `WitLaggingDrop` | 133 |
| `w_create_race` | `WitCreateRace` | 98 |
| `w_purge_shared` | `WitPurgeShared` | 14,612 |
| `w_pin_purged` | `WitPinPurged` | 146 |
| `w_dedup_cleaned` | `WitDedupCleaned` | 177 |
| `w_bmap_conflict` | `WitBmapConflict` | 99 |
| `w_boot_race` | `WitBootRace` | 85 |
| `w_live_stale_node` | `WitStaleNode` | 38 |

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

## Open item: a Keeper restore after the last generation bump

Specification section 14 asks to model "Keeper restored from an older snapshot" with a restore point inside a GC
round. The answer of the model, with the bounds of `restore_*` (two inserts, two GC rounds, one orphan scan, one
backup and one restore at any points):

- A restore point before the last `M-GC-GENERATION` (`restore_a`) is safe. A round in progress fails `GC-FENCE` on
  the generation, because its `w_gen` is above the restored one, and the next round's regression check finds Keeper's
  generation below the meta store's and latches GC (`w_restore_latched`). Both checks are needed: without the
  generation in `GC-FENCE` the round in progress deletes data written after the restore point
  (`mut_gc_fence_no_generation`), and without the comparison of generations the next round does
  (`mut_regression_no_gen_check`).
- A restore point after it (`restore_b`) is not. The counterexample has 9 states: a round bumps the generation; the
  backup is taken inside that round; an insert commits; the orphan scan lists the objects and the blobset nodes;
  Keeper is restored, so the insert's blobset node is gone while its objects stay; the orphan scan's re-check finds no
  node; GC deletes the objects of a blobset committed after the restore point. Nothing in Keeper tells the round that
  Keeper was restored: the generation and the absence of the latch are as GC left them. Ending every round at the
  restore does not help (`restore_b_idle`, also 9 states: the backup, an insert, the restore, a new round whose
  regression check passes, its orphan scan deletes). The snapshot-position check catches only restore points behind a
  published snapshot, and only while no commit after the restore has carried the log past it: `restore_quiet`
  restricts the restore to such points and passes, and `mut_regression_no_snap_check` shows that the check is what
  saves it there.
- With the runbook rule (`P6.3`: stop GC, create `R/gc/latch` in the restored Keeper before GC starts again;
  `restore_latched`), every GC write fails `GC-FENCE`, also when the restore point lies inside a round
  (`w_backup_in_round_latched`), and nothing written after the restore point is deleted. `mut_fence_ignores_latch`
  shows that the latch in `GC-FENCE` is what stops a round in progress.

So under adversary 5 the protocol keeps the data written after the restore point recoverable only with the runbook
rule, or with a defence of `P1.16` that detects the restore without it. No check that compares Keeper with the meta
store can detect a restore point after the meta store's last write: the two agree there by construction. Only the
object storage knows more (the journals of the lost blobsets), which is where the candidate defence of specification
section 14 looks (a stricter threshold for journal objects without a blobset node, which normally only zombie
writers produce). The model deletes an orphan at once; the protocol waits for `orphan_grace` (24 hours by default) and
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

Run of 2026-12-22 at commit `d20d58eea86` with TLC 2.19: all 43 configurations gave the expected result. The state space of
every configuration below was explored completely, with no violation. "Lost" is `MaxLost`, "Terms" the GC leader terms.

| Configuration | Switches | `NB` | Terms | Lost | Distinct states | Depth | Seconds |
|---------------|----------|------|-------|------|-----------------|-------|---------|
| `bk_create` | `backup`, `giveup`, `srcdrop`, `purge` | 2 | 1 | 2 | 4,974,082 | 32 | 241 |
| `bk_restore` | `restore`, `user`, `srcdrop` | 2 | 1 | 1 | 834,638 | 29 | 88 |
| `bk_restore_basis` | `restore`, `dstdrop`, `alter` | 2 | 1 | 2 | 2,656,375 | 28 | 186 |
| `bk_restore_fresh` | `restore`, `fresh` | 2 | 1 | 2 | 60,402 | 24 | 11 |
| `bk_delete` | `user`, `srcdrop`, `purge` | 2 | 3 | 2 | 8,106,867 | 23 | 486 |
| `bk_all` | `backup`, `restore`, `user`, `srcdrop` | 1 | 2 | 1 | 1,571,298 | 31 | 130 |
| `bk_live_create` | `backup`, `giveup`, `srcdrop`, `purge` | 1 | 1 | 1 | 13,962 | 21 | 7 |
| `bk_live_restore` | `restore`, `user`, `srcdrop` | 1 | 1 | 1 | 41,129 | 23 | 14 |
| `bk_live_delete` | `user`, `srcdrop`, `purge` | 2 | 2 | 1 | 125,907 | 20 | 52 |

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
- assignments of whole-part TTL drops and of the removal of obsolete patch parts: their assignment removal is
  `M-MERGE`'s, their commit `M-PART-DROP`'s;
- resigning a leader: it removes the candidate, as a session loss does;
- a second instance of a purged table (an `M-TABLE-CREATE` replayed after the purge): see "Abstractions".

### Keeper writes of the implementation

At the project tip merged into this branch, the implementation issues Keeper writes only in the node registry,
`src/Storages/MergeTree/SharedCatalog/NodeRegistry.cpp`: the engine's catalog paths throw `NOT_IMPLEMENTED` until their
work items land (`P1.1`), and the manifest store (`P1.5`) writes no Keeper node. Every one of them is a write of the
model:

| Code | Keeper requests | Specification | Model actions |
|------|-----------------|---------------|---------------|
| `NodeRegistry::start`, no record | `tryMulti`: `create R/nodes/<n> {incarnation: 1, process, host, role}`, `create R/nodes/<n>/attempts` | `M-NODE-START` (11.1) | `NodeStartRead`, then `NodeStartWrite` with the record absent |
| `NodeRegistry::start`, a record | `trySet R/nodes/<n> {incarnation: i + 1, ...}` with the version read | `M-NODE-START` | `NodeStartRead`, then `NodeStartWrite` with the record present |
| `NodeRegistry::start`, after a failure or an unknown outcome | `sync`, `tryGet`: our process ID means adopt it, the incarnation read before means retry, anything else refuses to start (an exception) | 11.1 | the outcome of `NodeStartWrite`: retry (`w_node_restarted`) or `refused` |
| `NodeRegistry::heartbeat` | `trySet R/nodes/<n>` with the known version; after `ZBADVERSION` or a hardware error `sync`, `tryGet`: our process ID means adopt the version, otherwise (and after `ZNONODE`) the process is a zombie | `M-NODE-HEARTBEAT` | `NodeHeartbeat`, `NodeDeliver`, `NodeHbLoss`, `NodeHbResolve` (`w_node_zombie`) |
| `NodeRegistry::remove` | `tryMulti`: `remove R/nodes/<n>/attempts`, `remove R/nodes/<n>` with the known version; `ZNONODE` tolerated | `M-NODE-REMOVE` (decommissioning) | `GCNodeRemove`, with the current version: a superset (`w_node_removed`, `mut_node_remove_recursive`) |
| `NodeRegistry::isOwnerDead` | `tryGet` only | owner liveness (8.4) | `zombie`: any owner may be declared dead at any time |

The model's `M-NODE-START` is one step, so its lost response is not represented: the code resolves it by the process
ID, which is new at every start, and a late application fails on the version or on the existence of the record.
When the record vanishes between a failed write and the read, the code starts over, which is a fresh start of the
model.

### Adversaries of design section 10

Design section 10 lists 14 adversaries (the plan's "13" counts the list before the zombie GC or scheduler leader was
added). Each is modelled, in the configurations named:

| # | Adversary | Model | Configurations |
|---|-----------|-------|----------------|
| 1 | a lagging scheduler | a commit built from an applied state that lags behind the tip is a delayed `multi` (part 1); a scheduler leader that assigns the same merge twice, a zombie scheduler leader | every configuration of part 1, `assign`, `sched_interim`, `sched_drop` |
| 2 | stale Keeper reads on followers | reads of the log without `sync` are a lagging applied state; the reads that the specification makes after `sync` are exact (K9) | every configuration |
| 3 | a zombie writer that continues after abandonment | `zombie` | `gc_zombie`, `gc_intent`, `node`, `op_copy`, `assign` |
| 4 | a Keeper session loss during a `multi` whose outcome is unknown | `ConnLoss` and the late application of lost requests (K12); part 3 also loses candidate creates, heartbeats, and claims | every configuration with lost responses |
| 5 | Keeper restored from an older snapshot | `kbackup` with `kA`, `kB`, `kIdle`, `kQuiet`, `kLatch` | `restore_a`, `restore_b`, `restore_b_idle`, `restore_quiet`, `restore_latched` |
| 6 | a node restart during an attempt | `node` (`Lim.rst`) | `node` |
| 7 | a GC round that listed `readers/*` before a reader registered | `M-HORIZON-ADVANCE` and `M-TRUNCATE` list and write in different steps | `reader`, `reader_loss`, `trunc`, `readers2`, `live_stale` |
| 8 | a zombie owner of a multi-step operation | `opZombie` | `op_attach`, `backup`, `op_cross`, `op_copy` |
| 9 | a node whose reader node vanished while it keeps tailing the log | `rdLoss` | `reader_loss`, `trunc`, `readers2`, `live_stale` |
| 10 | a mutation committed between a lightweight update's `P` and `Q` | concurrent commits (part 1) | `patch`, `updates` |
| 11 | an operation whose owner's Keeper session blipped | by I-OP the same as `opZombie` | as for 8 |
| 12 | a starting node whose snapshot is older than `gc_horizon` | registration and the serving gate | `reader`, `trunc` (`w_gated`) |
| 13 | GC truncating the log concurrently with a node registration | `M-TRUNCATE` in two steps | `trunc` (`w_tr_race`), `op_trunc` |
| 14 | a zombie GC or scheduler leader after a session loss | `leadLoss` with elections (and `rounds` for GC) | `gc_failover`, `sched_interim`, `sched_drop` |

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
(two readers) is the largest configuration that completes, with 18 million distinct states in 10 to 17 minutes. No
reduction removes a check, only a request, a process, or a round: the merge and the second scheduler process that
`sched_drop` leaves out are in `sched_interim`, the `DROP PART`s that `sched_interim` leaves out are in `sched_drop`,
and two rounds of one GC process (without a failover) are in the restore configurations.

### Open items of specification section 14 for the model

| Item | Where |
|------|-------|
| whether operation pins must hold back log truncation | answered by `P0.3`: no (see above) |
| a Keeper restore inside a GC round | answered by `P0.4`: safe only with the runbook rule or a defence of `P1.16` (see above) |
| the `int32` `cversion` wrap | `P0.6`; the model does not read `cversion`, as the protocol does not (K-list of section 2) |
| `TRY_REMOVE` behaviour | `P0.6` confirmed K8; `KeeperMulti.tla` implements it, and the mutant `mut_gc_delete_try_remove` shows why `M-GC-DELETE` must not use it |
| late requests of closed sessions | persistent nodes: lost `multi`s applied late (part 1); ephemeral reader nodes: `ReExpire`, `w_stale_node`, `live_stale` (part 2, part 3); leader candidates: `ReExpireCand`, `w_gc_late_candidate`, `w_sched_late_candidate`, `mut_gc_fence_by_owner`, `mut_sched_fence_by_owner` (part 3), K11 as `P0.6` established |
