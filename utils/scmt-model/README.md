# Model of the `SharedCatalogMergeTree` catalog protocol

A TLA+ model of the catalog protocol specified in `design/clickhouse-on-ceph-protocol.md` (draft 4, design revision
7), checked with TLC. This directory is part 1 of the model, plan item `P0.2` of `design/clickhouse-on-ceph-plan.md`:
the catalog log with groups, block numbers `2 · seq` and `2P + 1`, the insert, merge, range-drop, and part-drop commits
(with `DETACH`, `ATTACH`, `DROP DETACHED`, mutations, `KILL MUTATION`, `ALTER`, and lightweight updates, which share
their checks), fences taken from the applied state, `layout_version`, `mutation_fence`, and patch fences, together
with the outcome resolution of every one of these commits. Parts 2 and 3 (`P0.3`, `P0.4`) extend the same modules;
see "Not in part 1".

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
| `SCMT.tla` | the log and the applied state, the operation list of every write, the committers, the adversaries, the invariants, the reachability witnesses |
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

| Property (specification 2) | In part 1 |
|----------------------------|-----------|
| K1–K8 | `KeeperMulti.tla`, as above |
| K9 `sync`, stale reads | every read the specification makes after `sync` (outcome resolution, the duplicate check of `M-INSERT`) reads the current state; reads of the log without `sync` are a lagging applied state, which a delayed `multi` models (see "Committers") |
| K10 Keeper time | not used: only hygiene depends on it (owner liveness, `old_parts_lifetime`), which comes with GC in `P0.3` |
| K11 ephemeral nodes | not used by the part-1 writes; readers and leader candidates come in `P0.3` and `P0.4` |
| K12 no order between sessions | a request of a lost connection stays in flight and may be applied after anything the client does later |
| K13 `czxid` order | the creation stamp of a node is the log length at that point, which grows in Raft order; `M-DEDUP-CLEAR` compares it with the sequence number of the drop's header |

### Log, groups, applied state

`log` is `T/log`; `log[i + 1]` is `entry-<i>`, starting with `CREATE_TABLE` at 0. A group is a header and its part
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
| `M-INTENT` | 8.2 | applied atomically before the commit (see "Abstractions") |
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

### Invariants

| Invariant | Checks | Source |
|-----------|--------|--------|
| `InvLogWellFormed` | the log is `CREATE_TABLE` followed by whole groups | I-LOG |
| `InvNoSkippedGroup` | no group fails the defense-in-depth checks: consumed and detached parts are active, attached and dropped detached parts are detached, no part UUID is added twice, every version a header records follows from the applied state, `P < s` | 5.3, I-PART, I-FENCE, I-BASIS, I-LOG |
| `InvKeeperCoupled` | Keeper's fence and version nodes equal the applied state at the tip; a part record is at version 0 exactly while the part is active or covered and not collected, at version 1 exactly while it is detached | I-PART, 4.2 |
| `InvExactlyOnce` | no commit is in the log twice (except the idempotent `KILL_MUTATION`); a committer reports "applied" only for a commit in the log, and a commit it reported as not applied (failed, deduplicated, refused) never appears, also later, while its lost copies are still in flight | 3.6, design 10 (no lost or duplicated rows, no commit after abandonment) |
| `InvNoViolation` | no committer meets a failure that the specification calls a violation | 3.5 |
| `InvBlockNumbers` | regular parts have even block numbers and disjoint ranges per partition, patch parts `2P + 1` with `P` before their header, mutation versions are even | design 5.4, D10 |
| `InvPatchOrder` | in a base partition, a lightweight update committed after another one has `P` at or after the end of the other's group | derived property of 7.11 |
| `InvRows` | every row is in exactly one active (or detached) part, and the mutations, conversions, and lightweight updates it has, or will get from the pending mutations and active patch parts above its part's data version, are exactly those it is owed by the meaning of the groups in log order | design 10 (no lost rows, no duplicated rows), I-MUT, I-PATCH, design 9.3 |
| `InvLayout` | no active part misses a conversion: a part written under an older layout than a committed conversion still has that conversion pending | I-LAYOUT |
| `InvDedup` | two inserts of the same sub-insert hash into a partition are both in the log only if a range drop or a detach of that partition lies between them | design 5.11, 11.6 |
| `InvR1R2` | `refs` exists exactly while its blobset is `writing` or `committed`; every active or detached part references only committed blobsets, and its references exist (the form R1 and R2 take without GC) | R1, R2 |
| `InvLogBound` | the bound on the log length never cuts a behaviour (all configurations are explored completely) | |

`InvRows` defines what each row is owed independently of the parts: a mutation applies to the rows active at its
position, a lightweight update linearized at `P` to the rows active at `P` (design 9.3), a detach keeps a row's value
(and loses only mutations not yet applied to the part, as in `MergeTree`), an attach gives it back, a range drop or a
`DROP PART` removes it. Killed mutations are excluded on both sides, because a `MUTATE` result committed concurrently
with `KILL MUTATION` stays (7.9).

### Abstractions

- One table, one Keeper cluster, no snapshots and no truncation (`P0.3`): the log is never truncated, so step 5 of 3.6
  (outcome unknown) does not arise.
- `M-INTENT` is applied atomically and never lost. A lost intent is an attempt that the self-cleanup of 8.3 abandons;
  that belongs to the blobset state machine (`P0.3`).
- No GC: covered parts keep their records, and blobsets are never abandoned by GC, so the guard of a commit with a
  blobset changes only through its own commit or its owner's abandonment.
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

Generated by `gen_configs.py`; `configs.tsv` lists them with their expected result. Three kinds:

- **Protocol** (`pass`): the specification as written; every invariant must hold in every reachable state.
- **Regression scenarios of review round 1** (`f1`, `f2`, `f3`; specification section 15): the pre-fix form of the
  write, as in draft 1 (commit `109ca71e43e`), must be rejected. F1: `M-MUTATION` with the metadata check before its
  guard, and draft 1's reading of a failed re-issue, commits a mutation twice (`InvExactlyOnce`). F2: a deduplicated
  asynchronous insert rewritten into a new blobset leaves the old one `writing`; its lost `multi` applies after
  `DROP PARTITION` and `M-DEDUP-CLEAR` and brings the rows back (`InvExactlyOnce`). F3: `M-DETACH` without the I-PATCH
  validation and the patch fence bump loses an acknowledged lightweight update (`InvRows`).
- **Mutants** (`mut_*`): one check removed; the model must find the consequence, which shows that the invariants are
  sensitive to each check: no `FENCE-CHECK` in merges, fence versions read from Keeper instead of the basis, part
  records consumed with any version, no `LAYOUT-CHECK` in inserts, no `mutation_fence` check in lightweight updates, no
  merge predicate, `M-DEDUP-CLEAR` removing hashes newer than the drop, no layout rule in `ATTACH`.
- **Witnesses** (`w_*`): a situation that a protocol configuration must reach (a merge losing a race, a merge failing
  its fence check after a range drop, a lost response resolved either way, a `MUTATE` result, a lightweight update
  recomputed after a conflict, a patch materialized by a merge, `DETACH` refused or retried, `ATTACH` applied or
  refused, a deduplicated insert committing the rest, ...); TLC must report the witness invariant as violated.

## Results

Last full run: 2026-12-01, `utils/scmt-model/run.sh` with TLC 2.19 (TLA+ tools v1.7.4), 8 workers, 2.5 GB heap,
on a shared build machine: all 42 configurations gave the expected result, in 1445 seconds in total.

Protocol configurations, every invariant checked in every reachable state, no violation:

| Configuration | Lost responses | Distinct states | Depth | Seconds |
|---------------|----------------|-----------------|-------|---------|
| `ingest` | 2 | 333,224 | 20 | 17 |
| `drop` | 2 | 1,557,902 | 25 | 76 |
| `truncate` | 2 | 2,109,480 | 24 | 193 |
| `mutation` | 2 | 1,447,932 | 22 | 63 |
| `alter` | 1 | 1,149,019 | 23 | 64 |
| `kill` | 2 | 823,816 | 22 | 30 |
| `patch` | 1 | 258,318 | 21 | 13 |
| `updates` | 2 | 14,872,626 | 28 | 915 |
| `detach` | 1 | 433,892 | 25 | 13 |
| `detached` | 2 | 176,554 | 23 | 5 |
| `layout` | 2 | 676,531 | 23 | 15 |
| `mixed` | 1 | 322,850 | 25 | 8 |
| `dedup` | 2 | 137,371 | 22 | 4 |

Regression scenarios, mutants, and witnesses: TLC reported the expected invariant as violated in each.

| Configuration | Violated invariant (expected and found) | States to the violation |
|---------------|-----------------------------------------|-------------------------|
| `f1` | `InvExactlyOnce` | 131 |
| `f2` | `InvExactlyOnce` | 1,210 |
| `f3` | `InvRows` | 25 |
| `mut_no_fence_check` | `InvNoSkippedGroup` | 84 |
| `mut_fence_from_keeper` | `InvNoSkippedGroup` | 108 |
| `mut_merge_any_version` | `InvNoSkippedGroup` | 56 |
| `mut_no_layout_check` | `InvLayout` | 12 |
| `mut_no_mfence_check` | `InvRows` | 51 |
| `mut_no_merge_predicate` | `InvRows` | 82 |
| `mut_dedup_clear_all` | `InvDedup` | 98 |
| `mut_no_attach_layout_rule` | `InvLayout` | 37 |
| `w_merge_race` | `WitMergeRace` | 10,489 |
| `w_merge_fenced` | `WitMergeFenced` | 6,339 |
| `w_lost_applied` | `WitLostApplied` | 71 |
| `w_lost_not_applied` | `WitLostNotApplied` | 19,259 |
| `w_truncate_fenced` | `WitMergeFenced` | 28,047 |
| `w_mutate` | `WitMutateCommitted` | 2,544 |
| `w_insert_layout` | `WitInsertLayoutConflict` | 353 |
| `w_killed_mutated` | `WitKilledButMutated` | 4,384 |
| `w_update_recomputed` | `WitUpdateRecomputed` | 14,258 |
| `w_patch_materialized` | `WitPatchMaterialized` | 6,362 |
| `w_obsolete_patch` | `WitObsoletePatchDropped` | 22,500 |
| `w_updates_recomputed` | `WitUpdateRecomputed` | 31,323 |
| `w_detach_refused` | `WitDetachRefused` | 566 |
| `w_detach_retried` | `WitDetachRetried` | 1,359 |
| `w_attach_applied` | `WitAttachApplied` | 745 |
| `w_attach_refused` | `WitAttachRefused` | 2,844 |
| `w_dedup_rewrite` | `WitDedupRewrite` | 2,160 |
| `w_dedup_lost` | `WitLostApplied` | 101 |

## Not in part 1

Writes of the specification that part 1 does not model, and where they go:

| Writes | Item |
|--------|------|
| blobset state machine beyond the commit guard: `M-CLAIM` (intent part), `M-GC-ABANDON`, `M-GC-DELETE`, `M-GC-REMOVE-BLOBSET`, `M-GC-COLLECT-PART`, `M-GC-RELEASED`, `M-GC-ORPHAN-RECHECK`, `M-GC-LATCH`, `M-GC-GENERATION`, `M-GC-CLOCK`, R1–R3, the self-cleanup of 8.3, lost `M-INTENT` | `P0.3` |
| `M-HORIZON-ADVANCE`, `M-READER-REGISTER`, `M-READER-UPDATE`, `M-READER-UNREGISTER`, the serving gate, `M-SNAPSHOT-PUBLISH`, `M-TRUNCATE`, `M-LOG-DELETE`, truncation detection | `P0.3` |
| multi-step operations: `M-OP-PIN`, `M-OP-REF`, `M-OP-START`, `M-OP-COMMIT-ATTACH`, `M-OP-COMMIT-REPLACE`, `M-ATTACH-COPY`, `M-OP-RELEASE`, `M-OP-FINISH`, `M-OP-DONE`, `M-OP-ABANDON-OWN`, `M-GC-OP-ABANDON`, `M-GC-OP-CLEANUP`, `M-OP-BACKUP-CONVERT`, `M-BACKUP-*`, `M-RESTORE-ATTACH` | `P0.3` |
| `M-TABLE-DROP`, `M-TABLE-UNDROP`, `M-TABLE-PURGE`, `M-DEDUP-CLEANUP` | `P0.3` (GC) |
| `M-NODE-START`, `M-NODE-HEARTBEAT`, `M-NODE-REMOVE`, `M-LEADER-CANDIDATE`, `GC-FENCE`, `SCHED-FENCE`, `M-ASSIGN`, `M-CLAIM`, `M-RELEASE`, `M-REASSIGN`, `M-CANCEL`, `M-BOOTSTRAP` | `P0.4` (zombie leaders, node restart, lagging scheduler with assignments) |
| `M-BUCKET-MAP` | `P0.4` if it stays a single versioned `set`; its formats belong to `P4.3` / `P4.6` |

Adversaries of design section 10 modelled here: a lagging scheduler (any executor commits from an applied state that
lags behind the tip), stale reads of the log (the same: every decision-relevant read of Keeper itself is after `sync`
in the specification), Keeper session loss during a `multi` whose outcome is unknown (including the late application
of the lost `multi`, K12), and a mutation committed between a lightweight update's `P` and `Q`. The others need the
writes of `P0.3` and `P0.4` and are checked there.

Open items of specification section 14 for the model:

| Item | Where |
|------|-------|
| whether operation pins must hold back log truncation | `P0.3` (multi-step operations and truncation) |
| a Keeper restore inside a GC round | `P0.3` / `P0.4` (GC regression detection; adversary "Keeper restored from an older snapshot") |
| the `int32` `cversion` wrap | `P0.6`; the model does not read `cversion`, as the protocol does not (K-list of section 2) |
| `TRY_REMOVE` behaviour | `P0.6` confirms the Keeper semantics; `KeeperMulti.tla` implements K8's `TRY_REMOVE`; the writes that use it are GC's (`P0.3`) |
| late requests of closed sessions | persistent nodes: here (lost `multi`s applied late); ephemeral nodes (readers, leader candidates, K11): `P0.3`, `P0.4`; `P0.6` tests K11 |
