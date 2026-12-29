# Fault-injection test plan (`P0.8`)

Part of the `P0.1` specification family: `design/clickhouse-on-ceph-protocol.md` ("the protocol specification",
sections without prefix below refer to it), design `design/clickhouse-on-ceph.md` §10 "Fault injection". This plan
lists the failpoints to be added to `src/Common/FailPoint.cpp` (list only: no code is written by `P0.8`; the code is
`P1.21`), the fault-injection paths, and for every failpoint the invariant that the test asserts. It extends the
protocol specification "per write", as section 1 of it announces.

## 1. Fault classes {#fault-classes}

| Class | Name suffix | Meaning | Mechanism |
|-------|-------------|---------|-----------|
| B | `_before` | The request never reaches Keeper (or the object store); the call throws a hardware-style error (`ZCONNECTIONLOSS`, `ZOPERATIONTIMEOUT`; for the object store a retryable error). | `ONCE` failpoint at the call site; for Keeper also `ZooKeeperWithFaultInjection` with `insert_keeper_fault_injection_probability`. |
| A | `_after` | The `multi` is **applied**, the response is lost. The caller sees the same error as in class B. This is the unknown outcome of section 3.6. | `ONCE` failpoint that throws after the response has been received, as `replicated_merge_tree_commit_zk_fail_after_op` does; also the fault-injection wrapper's after-operation mode. |
| L | `_late` | The `multi` is sent, the response is lost, **and the request is applied only later**, after the issuer started resolution on a new session (K12). | `PAUSEABLE_ONCE` on the Keeper server side of an integration test (the request is held in the dispatcher), released after the re-issued `multi` ran. Needed only for steps 2 and 4 of section 3.6 and for K11. |
| X | `_crash` | The process dies at the point (`kill -9`), no cleanup. | Integration test; or `ONCE` failpoint that calls `abort` under a test-only setting. |
| P | `_pause` | The process stops at the point until the test releases it (zombie writer, lagging scheduler). | `PAUSEABLE_ONCE`. |

Every write `W` of sections 7–11 gets the points `scmt_<W>_before` and `scmt_<W>_after` (classes B and A) automatically
from one wrapper around the catalog's `multi` call, with `<W>` the write identifier in lower case with `_`
(`scmt_m_insert_after`). Classes L, X, P apply only at the named points of section 3 below. The wrapper means that the
list of failpoints for the 62 writes is generated from the identifiers of the protocol specification, and a check in
the style tests asserts that every `multi` call site passes an identifier that exists there (this is also item 4 of the
plan's definition of done).

## 2. Resolution oracle {#resolution-oracle}

For every `_after` and `_late` test, the assertion does not depend on the write: after the fault, the test waits until
the caller returned, then checks

1. **Outcome truth:** the caller's reported result equals the truth read from Keeper after `sync` (the guard, the log
   header with the `commit_id`, the record's state), never the opposite: success reported for a write that is not
   applied, or `UNKNOWN_STATUS_OF_INSERT` / failure reported for a write that is applied and acknowledged.
2. **At most once:** the one-shot guard of the write has changed exactly once (version `v0 → v1`); the log has at most
   one header per `commit_id`.
3. **The invariants of section 6** (I-*) hold on the whole tree; the checker `SYSTEM CHECK SCMT CATALOG` (the `P1.19`
   follow-up; design section 5.13 lists the invariants it checks and those it cannot) or the test's own Keeper walker
   runs them. The stateless tests `05985`, `05986`, `05987` and `05994` run the checker after their faults. A violated invariant is a bug: it is reported on the task, never "fixed" by
   weakening a check, a fence, rule R1, or the GC horizon protocol.
4. **No leak, no loss:** after GC rounds, every blob written by the attempt is either referenced by a committed
   blobset or deleted; no committed row is missing (`SELECT count()` and `sum(cityHash64(*))` equal the expected).

## 3. Failpoints {#failpoints}

Names are the proposed entries of `APPLY_FOR_FAILPOINTS`. `ONCE` unless stated otherwise.

### 3.1 Insert path: between blob write, manifest write, and commit {#insert-path}

The core of the plan row. One insert attempt is, in order: `M-INTENT` (8.2) → blobs `<b>/<random>` written (journal
entry first) → manifest `manifests/<b>/<u>` written → `M-INSERT` (7.1) → the node applies its own group. Failpoints
sit at every boundary:

| Failpoint | Class | Position | Expected resolution (specification) | Test |
|-----------|-------|----------|-------------------------------------|------|
| `scmt_insert_before_intent` | X | Nothing written yet. | Nothing to clean. | sh |
| `scmt_m_intent_after` | A | Intent applied, response lost. | New blobset UUID (3.7); the lost one is `writing` with an `attempts/<b>` node: self-cleanup (8.3) or GC (`M-GC-ABANDON`, 8.8) abandons it; its blobs are none. | sh |
| `scmt_insert_after_intent` | X, P | Blobset `writing`, no object. | Self-cleanup after restart; zombie variant (P): GC abandons after `owner` is dead, then the resumed writer's commit fails (`I-NO-COMMIT-AFTER-ABANDON`), it gets `definitive`. | int (X, `P1.24`: `test_kill_query_nodes`); sh (P) |
| `scmt_insert_before_blob_write` | B | Journal entry written, blob not yet. | Journal entry names a missing object; GC's orphan scan and abandon tolerate a missing object. | sh |
| `scmt_insert_pause_before_blob_write` | P, X | As above; the process is killed there. | The next incarnation or GC abandons the attempt; GC deletes the journal, and the orphan scan finds nothing: `06376_scmt_journal_batching`. | sh |
| `scmt_insert_after_blob_write` | B, X | Blob written, journal and manifest not. (Journal entry is first, so the object is always listed.) | Abandon deletes the blob listed in the journal. | sh |
| `scmt_insert_blob_write_fail_after_n` | `ONCE` with a count setting | Object store write of the n-th blob fails (retryable, then permanent). | Retry per object-store policy; permanent: `M-ABANDON-OWN`, error to the client, no part visible. | sh |
| `scmt_insert_between_blobs_and_manifest` | B, X | All blobs written, manifest not. | As above; blobs unreferenced and journalled. | sh |
| `scmt_insert_after_manifest_write` | B, X | Blobs and manifest written, commit not sent. | Abandon; the manifest and blobs are deleted by GC; no part visible. | sh |
| `scmt_m_insert_before` | B | Commit not sent. | `retry` once; then client error; abandon. | sh |
| `scmt_m_insert_after` | A | Commit applied, response lost. | Resolution 3.6 step 3: blobset `committed` → applied; the insert is acknowledged after the node applied its group; a retried client `INSERT` with insert dedup returns no duplicate rows. | sh |
| `scmt_m_insert_late` | L | Commit lost, applied after the re-issued commit. | Step 2: the re-issued commit fails on the guard or succeeds first; the late copy fails on `set ... v0` of the blobset; exactly one group in the log. `P1.24`: `06370_scmt_insert_late_copy_of_closed_session` (Keeper is in the test server, so one server is enough). | sh |
| `scmt_m_insert_after_unresolvable` | A + log truncated | Blobset gone and log truncated past the applied position (3.6 step 5). | `UNKNOWN_STATUS_OF_INSERT`; the test forces truncation with `M-TRUNCATE` between. `P1.17`: `CatalogSnapshotGc.CommitOvertakenByASnapshotHasAnUnknownOutcome` does it with real GC rounds, for an insert and for a mutation, whose node loads the snapshot. | gtest |
| `scmt_insert_pause_before_commit` | P (`PAUSEABLE`: every commit) | Blobs and manifests written, commit not sent. | An `ALTER` that commits here changes the layout: `ZBADVERSION` on operation 3, `M-ABANDON-OWN`; a flush of asynchronous inserts is repeated as a new insert, at most 5 attempts, if nothing of it was committed (7.1): `06513_scmt_async_insert_flush_meets_alter`. | sh |
| `scmt_insert_before_ack` | P | Committed, own group not yet applied. | Acknowledged only after own group is applied (design §5.10). Kill here (X): data present after restart, client got an error or `UNKNOWN_STATUS_OF_INSERT`, never a silent loss. `P1.24`: `test_kill_query_nodes`, where the client repeats the block on another node. | int |
| `scmt_commit_record_before_write` | P | Commit applied, commit record not written. | Not acknowledged before the record exists (protocol 8.11); if Keeper is restored meanwhile: `UNKNOWN_STATUS_OF_INSERT`. gtest `CatalogCommitRecord.NotAcknowledgedAfterARestoreOfKeeper` covers the restore. | sh, gtest |
| `scmt_commit_record_write_error` | `ONCE` | The write of the commit record fails. | `UNKNOWN_STATUS_OF_INSERT`; the rows are there; the repetition is deduplicated and writes the record (`06377_scmt_commit_record`). | sh |
| `scmt_insert_dedup_conflict` | `REGULAR` | The dedup node exists at commit. | `ZNODEEXISTS` on dedup → abandon, return the existing part's result (7.1 "On failure"). | sh |
| asynchronous inserts | A, B, L, commit record | A flush of which some sub-inserts are duplicates: response or request lost, a late copy from before the rewrite (also when its hash is gone), no commit record. | One version of the part is committed; nobody is acknowledged without the records (`06395_scmt_async_insert_unknown_outcome`, `ScmtFaultInjection.InsertCommitRewritesPartsWithDuplicates`). | sh, gtest |

The table is repeated for the other blobset writers with the same positions, substituting the commit: `M-MERGE` (7.2,
interim path), `M-PATCH` (7.11), `M-ATTACH-COPY`/`M-OP-REF` (9.3) and `M-RESTORE-ATTACH` (9.7). Each gets
`_after_blob_write`, `_after_manifest_write`, `_before`, `_after`, `_late`.

### 3.2 Commits without a blobset {#commits-without-blobset}

For `M-PART-DROP` (7.3), `M-DETACH` (7.4), `M-DROP-DETACHED` (7.5), `M-ATTACH-DETACHED` (7.6), `M-DROP-RANGE` (7.7),
`M-MUTATION` (7.8), `M-KILL-MUTATION` (7.9), `M-ALTER` (7.10), `M-OP-COMMIT-ATTACH` / `-REPLACE` (9.4), `M-OP-COMMIT-MOVE` (9.9):
`scmt_<W>_before`, `_after`, `_late`. Resolution is step 4 of 3.6 (the `commit_id` in the log), except
`M-KILL-MUTATION`, which is re-issued. Specific assertions:

- `_after` for `M-ALTER`, `M-MUTATION`: the fence version moved; the re-issued `multi` fails on the guard, and the
  committer resolves "applied" by `commit_id`, not by retrying the DDL a second time (no duplicated `MUTATION` entry:
  finding F1 of the review record).
- `scmt_alter_after_basis` (P, `P2.7`): `M-ALTER` pauses after its basis is taken; another node commits an `ALTER`, or a
  mutation if the paused one changes the layout. The paused commit fails on `T/metadata` or `T/mutation_fence` and is
  validated and planned on the new metadata (`06315_scmt_alter_concurrency`). `_before` and `_after` of `M-ALTER`:
  `06316_scmt_alter_keeper_faults`.
- `_late` for `M-MUTATION`, `M-ALTER`, and `M-PART-DROP` (`P2.9`): `scmt_m_mutation_late`, `scmt_m_alter_late`, and
  `scmt_m_part_drop_late` keep the first `multi` back and send it after the commit is resolved. It fails on the guard, or on
  the record of the removed part; one that applies is a `LOGICAL_ERROR` (`06330_scmt_late_commits`).
- `_after` for `M-DETACH` with a pending patch: I-PATCH is not bypassed by the re-issue.
- `_late` for `M-DETACH`, `M-DROP-DETACHED`, and `M-ATTACH-DETACHED` (`P5.3`): `scmt_m_detach_late`,
  `scmt_m_drop_detached_late`, and `scmt_m_attach_detached_late` hold the first `multi` back in the same way. It fails on the
  record of the first part (`06346_scmt_detach_late_commits`).
- `scmt_detach_after_basis` (P, `P5.3`): the three writes pause after their basis is taken; meanwhile the parts are merged, a
  row is inserted, or another command takes the part. The paused commit chooses its parts again on a new basis
  (`06345_scmt_detach_dedup_concurrent`).
- `scmt_m_op_commit_move_before`, `_after` and `_late` (`P5.4`): one group in the log of the source and one in that of the target, and the
  rows are in the target only. The late copy fails on the guard. `scmt_op_before_final_commit` (P) stops the move before the commit, and
  every write of the table in protocol section 9.9 runs meanwhile: the rows are in exactly one of the tables, or were
  dropped (`06398_scmt_move_partition_to_table_late_commits`). GC abandons the move at each pauseable failpoint of an operation
  (`06399_scmt_move_partition_to_table_gc`).
- `_late` for `M-DROP-RANGE` against a concurrent insert: the late copy fails on the fence; no row of the insert is
  dropped by a stale basis. `P1.14` runs it in a stateless test without a Keeper-side hold: `scmt_m_drop_range_late`
  keeps the first `multi` back as the lost copy, and `scmt_drop_range_before_late_copy` (P) pauses after the drop is
  resolved, so the test inserts into the partition before the late copy is sent (`05994_scmt_drops_fault_injection`).
- `scmt_register_attachment_after_basis` (P, `P1.19`): the registration of an attachment owner pauses after it has read
  `T/attachments` and `T/dropped`; another replica of the database cancels the query, and the registration refuses
  (`06359_scmt_owner_of_cancelled_query`). `database_replicated_fail_before_metadata_commit` and
  `database_replicated_lose_answer_of_metadata_commit` end the initial query of a `Replicated` database before or after its
  metadata transaction: the cleanup of the database finds the catalog (`06357_scmt_owners_without_table_in_database`).
  `database_atomic_fail_before_table_commit` does the same in a database without a DDL log
  (`06366_scmt_drop_database_failed_create`).
- `scmt_drop_after_basis` (P, `P1.14`): `M-DROP-RANGE` and `M-PART-DROP` pause after their basis is taken; another
  node commits a range drop, a `TRUNCATE`, or drops the same part. The paused commit fails on `CHECK_NOT_EXISTS` of the
  fence, on its versioned `check` or `set`, on `table_fence`, or on the record removal, and retries on a new basis or
  raises `NO_SUCH_DATA_PART`; it never drops a part it was not asked for.
- `scmt_m_op_commit_*_after_n_batches`: the final commit of a 10^3-part `ATTACH` applied with the response lost; the
  operation ends `committed`, and `M-OP-RELEASE` / `M-OP-FINISH` run afterwards.
- `SCHED-FENCE` (P1 interim path): `scmt_m_merge_leader_lost` (P) — the scheduler loses leadership between assignment
  and commit; the commit fails on the fence and the merge's blobset is abandoned.

### 3.3 Garbage collection {#gc}

GC is the most dangerous sequence: it deletes objects. Failpoints between the steps of section 8.5, and between the
Keeper write and the object delete of every step:

| Failpoint | Class | Position | Expected |
|-----------|-------|----------|----------|
| `scmt_gc_after_listing_readers` | P | GC listed `readers/*`, then a reader registers (the adversary of design §10). | The reader's registration serializes against `M-HORIZON-ADVANCE` (10.3, 10.5): either the reader is pinned at or above the horizon, or its registration fails and it re-registers; no collected part is readable by it. |
| `scmt_m_gc_collect_part_after` / `_before` | A, B | Step 1, removed parts. | Re-issue for what still exists (3.7); no part collected at `r > H`. |
| `scmt_m_gc_pass_before` / `scmt_m_gc_pass_after` | B, A | 8.5, before the readers are listed. | The version of `T/readers` decides (3.7); the round goes on with the version it wrote. A restore of Keeper in the middle of a round: gtests `CatalogSnapshotGc.Restore*`. |
| `scmt_gc_before_horizon_advance` / `scmt_m_horizon_advance_after` | B, A | 10.5. | `gc_horizon`'s version decides; horizon never moves backward; collection never uses an unconfirmed horizon. |
| `scmt_m_gc_delete_after` | A | Blobset moved to `deleting`, response lost. | Read state: target state means applied (3.7); objects are deleted only after the state is read as `deleting` with our version. |
| `scmt_gc_between_deleting_and_object_delete` | P, X | `deleting` set, no object deleted. | A resumed or a new GC deletes the objects; **no reference can be added** to a `deleting` blobset (R1): a concurrent `M-OP-REF` / commit that references it fails. Test runs both orders. |
| `scmt_gc_after_n_object_deletes` | X | Partial deletion. | Re-run deletes the rest; deleting a missing object is not an error. |
| `scmt_gc_between_object_delete_and_remove_blobset` | X | All objects deleted, node `R/blobsets/<b>` stays. | `M-GC-REMOVE-BLOBSET` removes it; `ZNOTEMPTY` handled (8.10). |
| `scmt_m_gc_abandon_after` | A | Step 3. | Abandon of a blobset whose owner commits concurrently: exactly one wins on the blobset `v0`; if the commit won, the blobset is not deleted (3.6 step 3). |
| `scmt_gc_orphan_scan_between_list_and_recheck` | P | Step 4, a blob written after the listing. | `M-GC-ORPHAN-RECHECK` re-checks against `journals` and the blobset; `orphan_grace` and the fraction latch (`M-GC-LATCH`) hold. `P1.16`: `06367_scmt_orphan_scan`. |
| `scmt_meta_store_pause_after_probe` | P, X | The S3 meta store wrote its probe and did not remove it yet. | The orphan scan deletes the probe of a killed process after `orphan_grace`. `test_shared_catalog::test_orphan_scan`. |
| `scmt_gc_orphan_fraction_trip` | `REGULAR` | Many objects look orphaned (restored Keeper, section 14). | Latch is created, GC stops deleting; nothing deleted. `P1.16`: `06368_scmt_gc_keeper_regression`. |
| `scmt_m_gc_latch_late`, `scmt_m_gc_orphan_recheck_late` | L | 8.5, 8.9: the response is lost and a copy arrives later. | The latch is read back; the recheck writes nothing, so its copy changes nothing. `P1.16`: `06368_scmt_gc_keeper_regression`, `06367_scmt_orphan_scan`. |
| `scmt_gc_zombie_leader` | P | GC leader loses its session, continues. | `GC-FENCE` (8.5, 11.6): all its writes fail; generation (`M-GC-GENERATION`) mismatches; no deletion by the old leader. |
| `scmt_m_log_delete_after`, `scmt_m_truncate_after`, `scmt_m_log_delete_late`, `scmt_m_truncate_late`, `scmt_gc_before_truncate` | A, L, P | 10.2. | Re-read the pointer; `truncated_below ≤ applied + 1` (I-T1); a node below `truncated_below` stops serving and reloads the snapshot (10.6). `P1.17`: `06361_scmt_snapshot_faults` and `06363_scmt_snapshot_lagging_node`; a reader or a pin between the listing and the `set` in `CatalogSnapshotGc`. |

Safety assertions for the whole group are those of design §10 invariants: no blob deleted while reachable or readable
by a pinned reader; no reference to a `deleting` or `abandoned` blobset; no reader pinned below an acted-on horizon.
The test harness reads every object a pinned reader can reach (`SELECT` on a reader started before GC) after the GC
rounds.

### 3.4 Multi-step operations {#multi-step}

Failpoints between the steps of `ATTACH` / `REPLACE PARTITION FROM` / backup / restore (sections 9.2–9.7):

`scmt_op_after_pin`, `scmt_op_after_ref_batch_k` (k as a setting), `scmt_op_before_final_commit`,
`scmt_op_after_final_commit`, `scmt_op_between_release_steps` (between `M-OP-RELEASE` and `M-OP-FINISH`), with classes
X and P, and `_before` / `_after` / `_late` for `M-OP-PIN`, `M-OP-START`, `M-OP-REF`, `M-OP-BACKUP-CONVERT`,
`M-OP-DONE`, `M-OP-ABANDON-OWN`, `M-OP-RELEASE`, `M-OP-FINISH`, `M-BACKUP-*`, `M-RESTORE-ATTACH`.

Assertions: kill at every point leaves an operation that GC abandons (`M-GC-OP-ABANDON`) and cleans (`M-GC-OP-CLEANUP`);
references of an abandoned operation are released through `R/gc/released/<id>` (`M-GC-RELEASED`); a zombie owner (P)
commit fails after abandonment (I-OP); the source table's horizon is pinned from `M-OP-PIN` until removal and the pin
survives a truncation attempt (same-value `set` of `snapshot`); no part of the target is visible before the final
commit (atomic `REPLACE`).

### 3.5 Snapshots, readers, nodes, leaders, tables {#supporting}

| Group | Failpoints | Assertion |
|-------|------------|-----------|
| Snapshots / truncation | `scmt_m_snapshot_publish_before/after/late`, `scmt_snapshot_between_write_and_publish` (X), `scmt_gc_snapshot_every_commit` (`REGULAR`: the threshold is 1) | Orphan snapshot object is collected; pointer is the guard; concurrent publishers: one wins. `P1.17`: `06361_scmt_snapshot_faults`, gtests `CatalogSnapshotGc`. |
| Readers | `scmt_m_reader_register_before/after`, `scmt_m_reader_update_after`, `scmt_reader_node_vanished` (P: the reader node is removed while the node tails the log) | Registration retried until pinned; a vanished reader node leads the node to re-register or stop serving (10.6), never to read below the horizon. |
| Node registry | `scmt_m_node_start_after`, `scmt_m_node_heartbeat_after`, `scmt_node_zombie` (P: heartbeat paused past session expiry, then resumed) | Process ID in the node decides applied/taken over (3.7, 11.1); zombie stops all catalog work. |
| Leaders | `scmt_m_leader_candidate_after`, `scmt_leader_paused_after_win` (P), `scmt_m_assign_after`, `scmt_m_claim_after`, `scmt_m_cancel_after`, `scmt_m_reassign_after` | Duplicate candidates removed; a paused ex-leader's writes fail on its fence; duplicate assignments are harmless (one consuming commit wins). `P2.9` runs `_before` and `_after` of the writes of the merge queue: `06331_scmt_merge_queue_keeper_faults`, and with `M-REASSIGN` in `SharedCatalogMergeScheduler.UnknownOutcomesOfQueueWrites`. |
| Table lifecycle | `scmt_m_table_create_after`, `scmt_m_table_drop_after`, `scmt_m_table_undrop_after`, `scmt_table_purge_between_steps` (X; `REGULAR`, so that a test holds its own table in `purging` whatever other catalogs the server purges), `scmt_table_purge_after_log_removed` and `scmt_table_purge_before_snapshots_removed` (X; `06362_scmt_snapshot_purge`), `scmt_m_bootstrap_after`, `scmt_m_bucket_map_after` | Read-and-resolve per 3.7; purge resumes; readers of a table being purged stop (10.6, N6). |
| Dedup | `scmt_m_dedup_cleanup_after`, `scmt_m_dedup_clear_after` | Cleanup of a node that a lost commit later wants: step 2 of 3.6's exception holds (every reaction ends in a commit of the same blobset or `M-ABANDON-OWN`). `_before`, `_after` and `_late` of the cleanup: `CatalogSnapshotGc/*.DeduplicationHashesOutsideOfTheWindowAreRemoved` (`P1.10`). |

## 4. Keeper-level fault paths {#keeper-faults}

Independent of failpoints, the following run on the engine's test suite (`P1.21`):

1. **`ZooKeeperWithFaultInjection` on every catalog `multi` and read**, `insert_keeper_fault_injection_probability`
   (and a new `scmt_keeper_fault_injection_probability` for non-insert paths), seeds fixed per test, with both before and after modes. Stateless
   tests run a sequence of inserts, merges, drops and checks the oracle of section 2 at the end.
2. **Session expiry during commit:** `SYSTEM RESTART`-free: `KILL` the session through the Keeper four-letter command or `keeper-client`'s
   session close while a commit is paused (P); covers K11 (an ephemeral node created by a late request of a closed
   session is removed again) for `M-LEADER-CANDIDATE` and node registration.
3. **Keeper restart during a `multi`** and **Keeper leader change**: integration, three Keeper nodes; the writer must
   resolve through 3.6 with a `sync` that goes to the new leader. `P1.24`: `test_keeper_session_loss`, under inserts, reads and
   merges; it also hangs every Keeper server in turn, so that a follower that is behind serves its clients again (item 4), and
   requests time out (item 6).
4. **Stale follower reads** (reads without `sync`): the test routes reads to a lagging follower (paused applier) and
   asserts that no decision uses them (I-READ): every state-dependent decision in sections 7–11 is preceded by `sync` or
   a version-checked write.
5. **Keeper restored from an older snapshot** (model adversary): integration, one test: GC listing, restore, then GC
   rounds; asserts the latch (14) and that nothing is deleted before the runbook step (`P6.3`).
6. **Slow Keeper:** latency injected into `multi` with the dispatcher pause; asserts timeouts produce unknown outcomes
   (class A semantics), never an assumed result.

## 5. Object-store fault paths {#object-store-faults}

On `local_blob_storage` with a fault-injecting wrapper disk (`P1.21`) and on MinIO: write errors (retryable and
permanent), write acknowledged but response lost (the object exists), partial multipart/striped write for `rados`
(`P1.x` blob write: stripe 3 of 8 fails), delete errors, a `list` that misses recent objects (eventual listing: the orphan
scan's `orphan_grace` must cover it), and a read that fails mid-`SELECT` after GC ran. Assertions: the write path never
commits a manifest that names an unwritten blob, and a `SELECT` of committed data never returns a silently short result.

## 6. Test form and size {#test-form}

Per `.claude/CLAUDE.md` of the repository: a `.sql` / `.sh` stateless test for every row marked `sh` (failpoints are
available with `SYSTEM ENABLE FAILPOINT`; Keeper, MinIO and `remote('127.0.0.{1,2}')` are available), and an integration
test only where the table says `int`: process kill, Keeper restart or leader change, a server-side paused request (class
L), Keeper restore. The integration tests share one module-scoped cluster (three Keepers, two nodes) and never wait with
a fixed `sleep`; they wait on a condition (a log line, a node's version, a metric). Rows with `X` and `P` that can be
expressed with `SYSTEM ENABLE FAILPOINT ... PAUSE` plus `SYSTEM WAIT FAILPOINT` stay `sh`.

Counts: about 60 `_after` / `_before` cases generated by the wrapper (one parametrised `.sh` per group of writes, not
per write), about 35 named points of section 3, 6 Keeper-level scenarios, 5 object-store scenarios, 8 integration
tests. Each point is one line of an `APPLY_FOR_FAILPOINTS` entry; the list is the content of `P1.21`.

## 7. Coverage cross-check {#coverage}

- Every write of the protocol specification's write matrix (section 4.2) is in section 1 (automatically) or section 3.
- Every adversary of design §10 maps to a row: lagging scheduler (3.2, `scmt_m_merge_leader_lost`), stale follower
  reads (4.4), zombie writer after abandonment (3.1, 3.4), Keeper session loss during a `multi` (class A and L
  everywhere), Keeper restored from an older snapshot (4.5, 3.3), node restart during an attempt (X in 3.1), GC list
  before reader registration (3.3), zombie owner of an operation (3.4), vanished reader node (3.5), mutation between a
  lightweight update's `P` and `Q` (`scmt_m_patch_*` with a mutation committed at `scmt_patch_between_p_and_q` (P)),
  an insert between `P` and the read of a lightweight update (`scmt_patch_after_basis`, P),
  operation's owner session blip (3.4), starting node older than `gc_horizon` (`scmt_node_start_before_snapshot_read`,
  P), GC truncating during node registration (3.3, 3.5), zombie GC or scheduler leader (3.3, 3.5).
- The model (`P0.2`–`P0.4`) uses the same classes: B is "no effect", A is "effect with lost response", L is "delayed
  delivery", so each model action has the matching test.
- No test weakens a commit check, fence, rule R1, or the GC horizon rule; a test that needs one to pass is a bug report.

## 8. Review {#review}

The plan verifies `P0.8` by review: the reviewer checks sections 3.1–3.5 against sections 7–11 of the protocol
specification (every write, every boundary of an attempt, every step of a multi-step sequence has a point and an
expected resolution that matches section 3.6 / 3.7 there), and that no expected resolution relies on a retry that the
specification forbids.
