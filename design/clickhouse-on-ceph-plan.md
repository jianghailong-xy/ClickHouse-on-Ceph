# ClickHouse on Ceph: project plan

Status: draft 3, 2026-12-01. Derived from `design/clickhouse-on-ceph.md`, revision 6; revision 7 (the protocol
specification of `P0.1`, `design/clickhouse-on-ceph-protocol.md`) changes no item, dependency, or size. Section
references ("§5.7") point into the design document. Work item IDs (`P1.3`) are stable and meant to be used in task
trackers and PR titles.

## 1. Goal and scope

Deliver, in a private fork, a ClickHouse deployment whose data lives in Ceph and whose compute is stateless:

- **G1** — `RadosObjectStorage`: an `IObjectStorage` backend over the librados C API, loaded with `dlopen` (§4). The
  delivered system needs no S3 service: all its shared-storage I/O goes through librados (`P6.7`).
- **Catalog** — a new engine family `SharedCatalogMergeTree` whose part set is a shared catalog log in ClickHouse
  Keeper, with exactly one copy of the data in object storage, blobset-based garbage collection, and validated
  snapshots (§5).
- **G2** — elastic shards: ranges of the hash of a sharding key, called buckets, and a bucket → shard map; changing the
  shard count moves no data (§7).
- **G3** — merges, mutations, and GC executed by `clickhouse-server` nodes with the role `merge_worker` (§8, §9).

The catalog is built and tested first on `s3` (MinIO) and `local_blob_storage`; RADOS is a parallel track that
joins in P3 (§2). The protocol is specified and model-checked before the engine is written (§10).

Upstream base: the project branch contains upstream `master` up to `5c034c374b94174266b0459164a505c97976daca` (2026-12-29); design
section 13 has an entry for the merge.

Out of scope (§1, §7.1, §8.1): cross-datacenter Ceph; `MergeTreeTransaction`; upstream mergeability; zero-copy
replication compatibility; storage policies with several volumes; `ALTER ... FREEZE`; `MOVE PART TO SHARD`; Apache
ZooKeeper (D9); `rados_plain` / `rados_plain_rewritable` metadata types (§4.6); MSan, TSan, `USE_MUSL`, macOS, and
FreeBSD builds of the `rados` disk (§4.2); changing `bucket_count` or the sharding key of an existing table (§7.1);
a separate lightweight merge binary (§8.1); the out-of-process RADOS sidecar (not pursued: D1, owner decision 2026-12-04).

## 2. Milestones

Sizes are in engineer-weeks (ew). Totals come from section 3.

### P0 — Protocol specification and model (17 ew)

Purpose: prove the commit, GC, and snapshot protocols before writing them in C++, and remove the known code-level
unknowns.

Entry: design revision 5 accepted as the baseline; D2 and D9 agreed in principle (the model assumes them).

Exit:

- [x] Written protocol specification: every Keeper `multi` of §5.5–§5.9, §9 listed with its operations and checks.
      Delivered by `P0.1` in `design/clickhouse-on-ceph-protocol.md`; reviewed in three rounds (its section 15).
- [x] Model checked with zero violations for all invariants of §10, with each of the 13 listed adversaries enabled.
      Every invariant holds under all 14 adversaries that §10 now lists, in the bounds stated in
      `utils/scmt-model/README.md`. For adversary 5 (Keeper restored from an older snapshot) this holds without the runbook rule of the
      protocol specification's section 14: a restore point before the last `gc_generation` bump (`restore_a*`), after it, inside a GC round or between
      rounds (`restore_b*`), with blobsets that were `writing` (`restore_b_open*`, the commit records), and with a round that goes on in the
      restored Keeper (`restore_b_stale_horizon`, `restore_b_horizon_*`, `restore_b_trunc`, `restore_b_lost_removal`,
      `restore_b_purge_undrop`), and with a reader or
      operation owner that keeps its applied log across the restore (`restore_live_reader`, `restore_live_op`, and their no-check mutants).
      By definition, a restore loses what was
      committed after the restore point; for the invariants that compare with the lost history the restore configurations check the
      statements for a restored Keeper instead (`InvAckedKept`, `InvRestoreSafe`, `InvNoLostState`; the README lists them). A commit that nobody was told about can
      still be lost, and the runbook rule stays as a second protection. Complete run: 2026-12-29, all 360 configurations as expected (results in the README).
- [x] Model sources and the check configuration committed; the run is reproducible with one command.
      `utils/scmt-model/run.sh` (`P0.2`–`P0.4`).
- [x] `MAX_BLOCK_NUMBER` audit merged: every use listed, the constant raised for this engine, odd-number audit done
      (`P0.5`, [`max-block-number-audit.md`](max-block-number-audit.md)).
- [ ] Keeper semantics confirmed by tests: consecutive sequence numbers in a `multi`, no numbers consumed by a
      failed `multi`, linearizable `sync`.
- [ ] Fault-injection test plan (list of failpoints and `ZooKeeperWithFaultInjection` paths) reviewed.
- [x] Synthetic Keeper capacity estimate available (first data point for §6): `P0.9`,
      [`keeper-capacity/report.md`](keeper-capacity/report.md).
- [x] Decisions D1–D10 recorded as signed off, deferred to a named gate, or rejected (section 7 of this plan):
      [decision record](#decision-record) (`P0.10`).
- [x] Performance baseline (`P0.11`) published ([`perf-baseline/README.md`](perf-baseline/README.md)) and performance
      targets (`P0.12`) recorded (section 7).

### P1 — `SharedCatalogMergeTree` on S3/MinIO and `local_blob_storage` (62 ew)

Purpose: a correct multi-node engine with in-process merges; the bulk of the project and of its risk.

Entry: P0 exit, except that `P1.1`, `P1.2`, `P1.5`, and `P1.11` may start earlier (they do not depend on the model).

Exit:

- [x] Stateless suite passes through the new engine-replacement option, with a reviewed allow-list of unsupported
      features; the allow-list has an owner and a count that is tracked per week.
      Delivered by `P1.23` (2026-12-19): `tests/scmt_allowlist.txt` (`2,873` fail-closed entries: `871` `non-goal`,
      `2,002` scheduled for `P1.10`/`P2.6`–`P2.8`/`P4`/`P5.1`–`P5.6`, startup counts printed by
      `tests/clickhouse-test`), verified post-merge on project tip `344b87b381d1` by the full 10-shard randomized
      MinIO suite under `--replace-merge-tree-engine SharedCatalogMergeTree`, `local_blob_storage` SCMT tests,
      `*scmt*` tests x3 with and without `zookeeper_auth.xml`, and SharedCatalog/module gtests (exact counts and job
      IDs recorded in the `P1.23` completion evidence). `rados` and ASan execution are tracked in `P3.3`; allow-list
      burn-down continues in `P1.10`, `P2.11`, `P5.7`. After `P5.7` (2026-12-27) the list had 1,490 entries, 147 of them
      scheduled (`P1.10`, `P4`, and `MOVE PARTITION TO TABLE`); the groups are in design section 13. After `P1.10` (2026-12-29)
      it had 1,472 entries, 114 of them scheduled (`P4` and `MOVE PARTITION TO TABLE`). After the merge of upstream 5c034c374b94
      (2026-12-29) it had 1,564 entries, 131 of them scheduled, and after the follow-up of `P5.4` for `MOVE PARTITION TO TABLE`
      (2026-12-30) it had 1,547, and after `P3.3` (2027-01-01) it has 1,567, 102 of them scheduled (`P4`).
- [x] 3-node integration test: concurrent inserts, selects, merges, `kill -9`, Keeper session loss; row counts and
      checksums exact (no lost or duplicated rows). `P1.24`: `test_shared_catalog::test_kill_query_nodes` and
      `test_keeper_session_loss`.
- [x] A query longer than `old_parts_lifetime` completes while GC collects around it (`P1.24`:
      `test_shared_catalog::test_long_query_under_gc`).
- [ ] GC: removed parts, unreferenced blobsets, abandoned attempts, orphan scan (two-phase, latch), Keeper
      regression detection all exercised by tests; no object remains after `DROP TABLE` plus GC.
- [x] Snapshot validation and log truncation exercised; a node restarted from a snapshot converges (`P1.17`:
      `06361_scmt_snapshot_faults` to `06364_scmt_snapshot_restart`, gtests `CatalogSnapshotObjects` and
      `CatalogSnapshotGc`).
- [ ] Manifest conformance suite passes on the plain-object layout.
- [x] Keeper operations per second, latency, and memory measured at 500 thousand active parts and the target
      insert rate (§6); report published (`P1.25`: [`keeper-capacity/sizing.md`](keeper-capacity/sizing.md); the design has no
      number for the insert rate, so the report gives the latency at 100, 500 and 1,000 inserts per second and the capacity).

### P1R — `RadosObjectStorage` (30 ew, parallel)

Purpose: G1, and the RADOS layouts of manifests and journals.

Entry: none. A Ceph test cluster of the minimum release (Reef, 18.2) is available.

Exit:

- [x] Load-time checks pass on the minimum Ceph release on x86_64 and aarch64 (`dlopen`, static TLS, no tcmalloc,
      exceptions and stack traces through librados frames after `updatePHDRCache`), in `-DUSE_MUSL=OFF` builds.
      Decision D1 (owner, 2026-12-04): in-process C API; the `rados` disk is shipped only in a separate glibc
      build; the default musl binary uses Ceph through RGW S3; no sidecar. CI needs a glibc release and a glibc ASan
      build for every `rados` job: `P1R.2` provides the Ceph cluster, the integration helper and the optional
      stateless configuration; `P3.3` adds the two build types and the jobs. Parts:
  - [x] x86_64, harness (`P1R.1`): glibc release and ASan pass; the default musl build cannot `dlopen`; the
        "no exported `malloc`" check is dropped, because a glibc build exports `malloc` by design (`malloc.cpp`) and
        `librados` then shares ClickHouse's allocator.
  - [x] x86_64, full `clickhouse` binary of a `-DUSE_MUSL=OFF` build: export list compared with the harness
        (`design/clickhouse-on-ceph-load-spike.md` section 6). Finding: the real binary overrides `dlopen` with a
        stub returning null (`programs/main.cpp`, `programs/keeper/keeper_main.cpp`), so `P1R.3` must lift it in
        builds with the `rados` disk (keeping `dlclose` a no-op, section 6.1).
  - [x] aarch64 (`P1R` exit, 2026-12-30): `utils/librados-spike/run.sh` passes 61 of 61 checks (0 failed) in the
        three configurations on Reef 18.2.8 (`librados2-18.2.8-0.el9.aarch64`) and Squid 19.2.3 (`librados2`
        19.2.3, Ubuntu 24.04), and the full `aarch64` `clickhouse` binary exports and `PT_TLS` segment were
        checked (`design/clickhouse-on-ceph-load-spike.md` section 7).
- [x] Every "to be verified" librados item of §4 has a written result (`P1R.4`: section 8 of
      `design/clickhouse-on-ceph-load-spike.md`, 113 checks passed on Reef 18.2.8).
- [x] Object storage conformance suite passes on `s3`, `local_blob_storage`, and `rados` (`P1R.9`:
      `tests/queries/0_stateless/object_storage_conformance.lib`, tests `05977`–`05979` with one reference; glibc
      release build, 2026-12-10).
- [x] Manifest conformance suite passes on the omap layout (`P1R.13`:
      `PartManifestStores/ManifestConformance` with `RadosOmap`, plus `PartManifestOmap`;
      `tests/queries/0_stateless/part_manifest_conformance.lib`, tests `06392` on
      `local_blob_storage` and `06393` on a Reef cluster; glibc release build, 2026-12-29).
- [x] Catalog meta store conformance suite passes on `s3`, `local_blob_storage`, and `rados` (`P1R.14`).
- [x] `MergeTree` and `ReplicatedMergeTree` (full copies) smoke tests pass on a `rados` disk, including an
      erasure-coded data pool without `allow_ec_overwrites` (`P1R.12`: `tests/integration/test_rados_disk`, full and
      packed parts, two replicas on two disks, a k = 2, m = 1 pool; release glibc build, 2026-12-07).
- [x] Full-pool test returns `NOT_ENOUGH_SPACE`; OSD-timeout test returns a retryable exception; neither hangs (
      `P1R.8`: Ceph pool-quota and stopped-OSD integration tests).
- [x] Throughput benchmark against RGW S3 published (`P1R.15`: [`rados-vs-rgw/README.md`](rados-vs-rgw/README.md),
      fixed benchmark machine, 2026-12-07; reads and merges faster on `rados`, bulk load and removal findings recorded).
- [x] ASan run of the RADOS tests is clean (`P1R` exit, 2026-12-30, `aarch64` `glibc` ASan + LeakSanitizer:
      `tests/integration/test_rados_disk` 11/11, object storage conformance `05977`–`05979` x3, `P1R`/`P3.1`
      `rados` stateless tests x3, and `SIGTERM` LeakSanitizer shutdown clean after fixing `SymbolIndex::reload`
      and keeping `dlclose` a no-op in `USE_RADOS` builds; `design/clickhouse-on-ceph-load-spike.md` section 9).

### P2 — Merge service, mutations, `ALTER`, lightweight updates (27 ew)

Purpose: G3, and the features without which a merge service is not deployable (§9).

Entry: P1 exit. `P2.1` may start during P1.

Exit:

- [x] `kill -9` of workers and of the scheduler under load: part count stays bounded, results exact (`P2.10`:
      `test_shared_catalog`, `test_kill_workers_and_scheduler`, on MinIO; `P3.4`: also on Ceph).
- [x] Continuous inserts into one partition while a merge longer than 10 minutes commits (§5.5: inserts do not
      abort merges) (`P2.10`: `test_long_merge_under_inserts`).
- [x] Layout-changing and metadata-only `ALTER` during merges; `ALTER ... ON CLUSTER` rejected with a clear
      exception; `alter_sync = 2` waits on applied positions (`P2.10`: `test_alter_during_merges`; `P2.7`).
- [x] Mutation, lightweight update, and lightweight delete stateless tests pass (removed from the allow-list) (`P2.11`; the
      entries that remain need a later phase or assert internals of the other engines, each with its reason).
- [x] Query nodes with `merges_executor = 'service'` execute no merges (checked through `system.part_log`).
- [x] Any protocol deviation from P0 is reflected in the model and re-checked (`P2.9`: the table "Keeper writes of the
      implementation" in [`utils/scmt-model/README.md`](../utils/scmt-model/README.md); all 251 configurations gave the
      expected result, 2026-12-22).

### P3 — Catalog on RADOS (11 ew)

Purpose: run the catalog engine on Ceph.

Entry: P1 exit and P1R exit. Final exit also needs P2 exit.

Exit:

- [ ] P1 exit criteria hold on `rados` (stateless suite, 3-node test, GC tests). (The stateless suite: `P3.3`; the 3-node and GC tests:
      `P3.4`, 2027-01-02. Open until the P1 exit itself is complete.)
- [x] P2 exit criteria hold on `rados`. (`P3.4`, 2027-01-02: `test_shared_catalog` and `test_scmt_replicated_database` with the
      parameter `rados`; the stateless tests of mutations and lightweight changes: `P3.3`.)
- [x] GC runs with its own cephx user. Read-only query credentials cannot delete; tenant writer credentials
      cannot delete across tenant namespaces. The catalog engine routes physical deletion only through GC (§4.10).
      (`P3.2`, 2026-12-31: `test_shared_catalog_rados`, `06527_scmt_rados_gc_credential`, `test_rados_disk`.)
- [x] Pool-wide orphan scan with PG slices completes on a pool with at least 10 million objects within a recorded
      time. (`P3.5`, 2027-01-02: 12.7 million objects, 98 s in background rounds, [report](ceph-tuning/README.md#scan).)
- [x] Meta pool omap usage per part measured. (`P3.5`, 2027-01-02: [report](ceph-tuning/README.md#omap).)

### P4 — Elastic shards (19 ew)

Purpose: G2.

Entry: P1 exit. Independent of P2.

Exit:

- [x] Benchmark report: logical key ranges against physical buckets on the target workloads; D3 decided.
      The [report](bucket-benchmark/README.md) is of 2026-12-29. The owner decided the same day: ranges of the hash, the data is not split (§7.1).
- [x] Reads divided by ranges of the hash return every row exactly once, with the hash in the sorting key and without it. A statement
      after which that would not hold is refused (§7.2). (`P4.2`: stateless tests `06516`–`06521` with 1 to 4 shards; the queries that the
      initiator divides itself come with `P4.4`.)
- [ ] Rebalance 2 → 4 → 3 shards under continuous insert and select load: every result exact.
- [ ] Each bucket is read exactly once when the map changes during a query.
- [ ] Shard removal waits until the minimum bucket-map epoch over `readers/*` reaches the new epoch.
- [x] An insert writes one part per user partition, and partition commands (`DROP PARTITION`, `system.parts.partition`) work on user
      partition values (`P4.2`: `06516_scmt_read_buckets`).

### P5 — Remaining features (16 ew)

Purpose: feature completeness.

Entry: P2 exit.

Exit:

- [ ] Stateless tests for projections, TTL, `DETACH` / `ATTACH`, `ATTACH` / `REPLACE PARTITION FROM`, and
      `BACKUP` / `RESTORE` pass and are removed from the allow-list.
- [ ] Global snapshot reads (`scmt_snapshot_reads = 1`): an insert block, whose rows are in the buckets of several shards, is
      visible entirely or not at all.
- [ ] A multi-step operation survives a Keeper session blip; a zombie owner cannot commit after abandonment.

### P6 — Operations (9.5 ew)

Purpose: make the system operable.

Entry: P2 exit. System tables that P1 needs for debugging are delivered in `P1.22`.

Exit:

- [x] All system tables of §5.13 and the metrics of §4.9 and §8.5 exist (`P6.1`; `P6.2`: design section 8.6).
- [ ] Runbook reviewed, including the GC latch and the Keeper restore procedure; the Keeper restore drill was
      executed once on a test cluster.
- [ ] User documentation for the engine and the `rados` disk merged under `docs/`.
- [ ] Soak test of at least 7 days passed.
- [ ] The whole engine runs on a Ceph cluster without any S3 service (no RADOS Gateway, MinIO, or `s3` disk), with
      zero S3 requests (`P6.7`).

## 3. Work breakdown

Columns: **Size** is S (up to 1 ew), M (1–2.5 ew), L (3–4 ew), XL (more than 4 ew; none remain, all were split).
**Verified by**: `sql`/`sh` = stateless test in `tests/queries/0_stateless/`; `integration` = `tests/integration/`
(only where several servers, restarts, or Ceph are needed); `model` = model check; `bench` = benchmark report.
New source files go under `src/Storages/MergeTree/SharedCatalog/` (proposed; the design does not name a directory).

### P0

| ID | Title and deliverable | Files / areas | Depends on | Size | Verified by |
|----|-----------------------|---------------|------------|------|-------------|
| P0.1 | Protocol specification: every `multi` of §5.5–§5.9 and §9 as an operation list with checks; Keeper layout of §5.2 frozen | new `design/` document | — | M, 2 | review |
| P0.2 | Model, part 1: catalog log with groups, block numbers `2 · seq` and `2P + 1`, insert / merge / range-drop / part-drop commits, fences from applied state, `layout_version`, `mutation_fence`, patch fences | new `utils/scmt-model/` (TLA+ or P) | P0.1 | L, 3 | model |
| P0.3 | Model, part 2: blobset state machine and R1–R3, GC steps 1–4, GC horizon protocol, snapshots and truncation, reader registration and serving gate, multi-step operations | same | P0.2 | L, 4 | model |
| P0.4 | Adversaries and invariants of §10: all 13 adversaries, all invariants, bounded configurations documented; the writes that `P0.2` and `P0.3` leave to it (node registry, leader election and fencing, merge assignments, `M-BOOTSTRAP`, `M-GC-LATCH` / `M-GC-GENERATION` / `M-GC-CLOCK`, the table lifecycle, `M-DEDUP-CLEANUP`, `M-ATTACH-COPY`, `M-OP-DONE`, `M-BUCKET-MAP`; "Not in part 2" of `utils/scmt-model/README.md`) | same | P0.3 | M, 2 | model |
| P0.5 | `MAX_BLOCK_NUMBER` audit and 64-bit range: list the uses (`MergeTreePartInfo.h`, `MergeTreeData.cpp`, `StorageReplicatedMergeTree.cpp`, `ReplicatedMergeTreeQueue.cpp`, `Compaction/MergePredicates/DistributedMergePredicate.h`), raise the limit for the engine; audit assumptions that block numbers are consecutive or always inserted blocks (§13) | `src/Storages/MergeTree/MergeTreePartInfo.{h,cpp}`, `MergeTreeData.cpp`, `PatchParts/` | — | M, 2 | `sql` (part names with large block numbers), existing suite |
| P0.6 | Keeper semantics: tests that a `multi` creates consecutive sequential nodes, a failed `multi` consumes none, the counter survives 10^10 (name width; this crosses the 2^31 wrap of the parent's `int32` `cversion`, protocol specification §14), `sync` is linearizable (§13); confirm `CHECK_NOT_EXISTS` and `CREATE_IF_NOT_EXISTS` feature flags | `src/Coordination/KeeperStorageImpl.cpp`, `KeeperStateMachine.cpp`, `src/Common/ZooKeeper/KeeperFeatureFlags.h`, `src/Coordination/tests/` | — | S, 1 | `sh` with `keeper-client`; gtest in `src/Coordination/tests/` only where a `.sh` test cannot reach |
| P0.7 | `readers/*` write rate: batching interval for pinned and applied positions with many tables; decide per-table or per-node aggregation (§13) | P0.1 document | P0.1 | S, 0.5 | analysis + `P0.9` numbers |
| P0.8 | Fault-injection test plan: failpoints between blob write, manifest write, and commit; unknown-outcome `multi` | P0.1 document, `src/Common/FailPoint.cpp` (list only) | P0.1 | S, 1 | review |
| P0.9 | Keeper capacity prototype: synthetic catalog workload (§6 node sizes; operations per commit from the protocol specification §12.3, 12 for a one-part insert) | `utils/keeper-bench` configuration | P0.1 | S, 1 | bench |
| P0.10 | Decision record for D1–D10 | this plan, section 7 | P0.4, P0.5, P0.6, P0.12 | S, 0.5 | sign-off |
| P0.11 | Performance baseline before any engine code lands: ClickBench (`hits`), a TPC-H subset, insert throughput (sync and async), merge throughput, and startup time with many parts, on `MergeTree` (local NVMe) and `ReplicatedMergeTree` on `s3` (MinIO) with the filesystem cache; later re-run on Ceph through RGW. Fixed hardware, pinned commit, results stored with the plan | `tests/performance/scripts/perf.py`, `clickhouse-benchmark`, new `design/perf-baseline/` report (first result set: [`perf-baseline/README.md`](perf-baseline/README.md), 4-core sandbox; merge and startup with many parts, and the Ceph re-run, pending) | — | M, 2 | bench |
| P0.12 | Performance targets for the new engine against `P0.11`, recorded in section 7 with the decisions. Defaults to adjust: warm-cache `SELECT` within 10% of `ReplicatedMergeTree` on `s3`; cold reads on `rados` no slower than `s3` through RGW; insert p99 latency bounded by one Keeper round trip plus the object write; merge throughput on merge nodes at least that of `ReplicatedMergeTree` | this plan, section 7 | P0.11 | S, 0.5 | review |

### P1

| ID | Title and deliverable | Files / areas | Depends on | Size | Verified by |
|----|-----------------------|---------------|------------|------|-------------|
| P1.1 | Engine skeleton: `StorageSharedCatalogMergeTree` derived from `MergeTreeData`, all `MergingParams` variants registered, `supports_schema_inference`, engine settings, rejection of unsupported features (several volumes, `FREEZE`, transactions) | `src/Storages/MergeTree/registerStorageMergeTree.cpp`, `src/Storages/StorageFactory.h`, `MergeTreeSettings.cpp`, new `StorageSharedCatalogMergeTree.{h,cpp}` | — | M, 2 | `sql` |
| P1.2 | Test harness: `--replace-merge-tree-engine` option and `no-scmt` tag; leave Cloud's `--shared-catalog` options and `no-shared-catalog` tag untouched; re-check what the `shared_merge_tree` and `no-shared-or-replicated-merge-tree` tags exclude (§3) | `tests/clickhouse-test` (`_replace_data_engines`, `--replace-replicated-with-shared`) | — | S, 1 | run of the suite |
| P1.3 | Catalog schema library: Keeper paths, serialization of group headers and part nodes, sequence-number parsing (never string order), versioned formats | new `SharedCatalog/CatalogLogEntry.*`, `CatalogPaths.*` | P0.1 | M, 2 | `sql` through a debug system table; round-trip covered by `P1.9` tests |
| P1.4 | Catalog log applier: applied state (parts, fences, layout version, metadata), tailing with an `exists` watch on the next node, whole-group application, truncation detection through the `snapshot` pointer, defense-in-depth check on `REPLACE_PARTS` | new `SharedCatalog/CatalogState.*`, `CatalogLogTailer.*` | P1.3 | L, 3 | `sh`, fault injection |
| P1.5 | `IPartManifestStore`, the plain-object layout with a footer index, and the manifest conformance suite | new `SharedCatalog/PartManifest.*`, `PartManifestStorePlain.*` | — | M, 2 | `sh` conformance suite |
| P1.6 | `DataPartStorageFromManifest`, read side: new `MergeTreeDataPartStorageType`, part files read through the manifest and the object storage, small files from the manifest | `src/Storages/MergeTree/IDataPartStorage.h`, `MergeTreeDataPartType.h`, `MergeTreeDataPartBuilder.cpp`, new `DataPartStorageFromManifest.*` | P1.5 | L, 4 | `sql` |
| P1.7 | Write side: blobset intent (`blobsets/<uuid>` and `refs` in one `multi`), journal, blob keys `<blobset_uuid>/<random>`, manifest accumulation, no-op rename | new `SharedCatalog/Blobset.*`, `BlobsetJournal.*`, `DataPartStorageFromManifest.*` | P1.6, P1.11 | L, 3 | `sql`, failpoints |
| P1.8 | `loadDataParts` from the catalog (snapshot + log); local cleanup (`grabOldParts`, `clearOldPartsFromFilesystem`, temporary directories) disabled; `format_version.txt` in table metadata | `src/Storages/MergeTree/MergeTreeData.{h,cpp}` | P1.4, P1.6 | M, 2 | `sql` (`DETACH` / `ATTACH TABLE`) |
| P1.9 | Insert commit: sink, the `multi` of §5.5, dedup nodes, `layout_version` check, block number from `path_created`, `max_parts_per_commit`, unknown-outcome resolution by reading the log, apply own commit before acknowledging | new `SharedCatalogMergeTreeSink.*` (modelled on `ReplicatedMergeTreeSink.cpp`), `MergeTreeDataWriter.cpp` | P1.4, P1.7 | L, 3 | `sql`, fault injection |
| P1.10 | Async insert deduplication: one dedup node per sub-insert hash, filter and retry on conflict; dedup window cleanup (§5.11) | `SharedCatalogMergeTreeSink.*`, `InsertCommit.*`, `GarbageCollector.*` | P1.9 | M, 1.5 | `sql` / `sh` |
| P1.11 | Node registry: `nodes/<node_id>`, incarnation, heartbeat; liveness evaluated in Keeper time | new `SharedCatalog/NodeRegistry.*` | P0.1 | S, 1 | `sh` |
| P1.12 | Reader registration and GC horizon protocol: `readers/<reader_id>`, pin `max(applied, H)`, serving gate, jitter, session-loss handling with `session_loss_query_grace`, position batching from `P0.7`; the `M-HORIZON-ADVANCE` primitive that `P1.15` calls | new `SharedCatalog/ReaderRegistration.*` | P1.4 | L, 3 | `sh`, fault injection, `integration` (`P1.24`) |
| P1.13 | Read path, per-bucket snapshot with `bucket_count = 1`: per-query pin, `scmt_min_catalog_version`, retryable exception for a missing blob (never a broken part) | `StorageSharedCatalogMergeTree.cpp`, `MergeTreeDataSelectExecutor.cpp`, `src/Core/Settings.cpp` | P1.8, P1.12 | M, 2 | `sql` |
| P1.14 | Range drops and part-level drops: `DROP PARTITION`, `TRUNCATE`, `DROP PART`; fence lifecycle (`CHECK_NOT_EXISTS`, versioned `check`), `table_fence` | `StorageSharedCatalogMergeTree.cpp`, `CatalogState.*` | P1.9 | M, 2.5 | `sql`, fault injection |
| P1.15 | GC leader, steps 1–3: leader election, removed parts below `gc_horizon`, unreferenced blobsets, abandoned attempts, horizon advance with `sync`, `DROP TABLE` cleanup and `UNDROP` | new `SharedCatalog/GarbageCollector.*`; evaluate `src/Disks/DiskObjectStorage/Replication/BlobKillerThread.*` for the deletion worker; new `SharedCatalog/LeaderElection.*` with fenced `multi`s (§5.16; the existing `LeaderElection.h` only cleans up legacy nodes) | P1.9, P1.12, P1.14 | L, 4 | `sh`, failpoints |
| P1.16 | Orphan scan and Keeper regression detection: two-phase deletion, `orphan_grace`, fail-closed latch, `cluster_id`, `gc_generation`, snapshot-position check; all deletion stops on a failed check. As done: design section 13; tombstones prove a deletion after a Keeper restore, and commit records (follow-up) an acknowledged commit | `GarbageCollector.*`, new `OrphanScanner.*`, `GcMetaState.*` | P1.15, P1.17 | L, 3 | `sh` with shortened grace, `integration` for the Keeper restore case |
| P1.17 | Snapshots: per-partition objects and root, pending-removal list, validation by reload, `snapshot` pointer, `snapshot_retention`, log truncation with `truncated_below`, node start from a snapshot. As done: design section 13; `listKeys` in `ICatalogMetaStore`; commits overtaken by a snapshot end with an unknown outcome | new `SharedCatalog/CatalogSnapshot.*`, `GarbageCollector.*`, `CatalogLogTailer.*` | P1.4, P1.12 | L, 4 | `sh`, fault injection |
| P1.18 | In-process merges: `IPartsCollector` and `IMergePredicate` over the catalog, `REPLACE_PARTS` commit, `OPTIMIZE`, `parts_to_delay_insert` / `parts_to_throw_insert` on the catalog index | `src/Storages/MergeTree/Compaction/PartsCollectors/`, `Compaction/MergePredicates/`, `MergeTask.cpp`, `StorageSharedCatalogMergeTree.cpp` | P1.9, P1.14 | L, 3 | `sql` |
| P1.19 | `Replicated` database integration: stub statement, `CREATE` replay keyed by UUID, local metadata cache, dependency substitution at startup, startup without Keeper, `SHOW CREATE TABLE` from storage metadata, `recoverLostReplica` | `src/Databases/DatabaseReplicated.cpp` (`commitCreateTable`), `DatabaseOnDisk.cpp`, `TablesLoader.cpp`, `DDLLoadingDependencyVisitor.cpp`, `src/Interpreters/DatabaseCatalog.cpp` | P1.8 | L, 4 | `sql` in a `Replicated` database, `integration` for a new replica and for start without Keeper |
| P1.20 | Multi-step operation framework: `ops/<op_id>`, pin, batched references with `CREATE_IF_NOT_EXISTS`, operation-version check, abandonment by GC | new `SharedCatalog/MultiStepOperation.*`, `GarbageCollector.*` | P1.12, P1.15 | M, 2 | `sh`, failpoints (first user arrives in `P5.4`) |
| P1.21 | Fault injection: `ZooKeeperWithFaultInjection` on all catalog paths; failpoints of `P0.8` | `src/Common/ZooKeeper/ZooKeeperWithFaultInjection.h`, `src/Common/FailPoint.cpp` | P1.9 | M, 2 | `sql` / `sh` with `insert_keeper_fault_injection_probability` |
| P1.22 | Minimal `system.scmt_catalog`, `system.scmt_blobsets`, `system.scmt_gc` (needed by the tests above) | `src/Storages/System/`, `attachSystemTables.cpp` | P1.4, P1.15 | S, 1 | `sql` |
| P1.23 | Stateless suite on the engine: CI job, allow-list, burn-down of failures | `tests/clickhouse-test`, `ci/jobs/functional_tests.py`, `tests/config/` | P1.2, P1.13, P1.18, P1.19 | L, 3 | suite run |
| P1.24 | 3-node correctness test: inserts, selects, merges, `kill -9`, Keeper session loss, long query under GC; one module-scoped cluster (created by `P2.10`: `test.py` has the cluster and the helpers for load and exact checks) | `tests/integration/test_shared_catalog/` | P1.15, P1.17, P1.18 | M, 2 | `integration` |
| P1.25 | Keeper sizing measurement at 500 thousand parts (§6) | `utils/keeper-bench`, report | P1.15, P1.17 | M, 1.5 | bench |
| P1.26 | Performance regression guard: a CI job that runs the `tests/performance` comparison of fork PRs against the `P0.11` baseline commit, for the shared code the fork changes (`MergeTreePartInfo`, `MergeTreeData`, `DatabaseReplicated`, part storage) | `tests/performance/scripts/perf.py`, `compare_perf_tsv.py`, `ci/` | P0.11 | M, 1.5 | CI job run |
| P1.27 | New performance tests for the engine's hot paths. As `tests/performance/*.xml`: queries over many small parts (manifest-based part storage against normal parts), catalog log apply rate, part loading at startup from a snapshot. As benchmark reports (several nodes, Keeper, or Ceph): insert commit latency under concurrency, GC and orphan-scan throughput | `tests/performance/`, report | P1.4, P1.8, P1.9, P1.13, P1.16, P1.17 | M, 2.5 | `tests/performance`, bench |

### P1R

| ID | Title and deliverable | Files / areas | Depends on | Size | Verified by |
|----|-----------------------|---------------|------------|------|-------------|
| P1R.1 | Load-time spike: `dlopen("librados.so.2")` into a release and an ASan binary, static TLS, tcmalloc dependency, `nm -D` for `malloc`, `updatePHDRCache`, exception and profiler unwinding through librados frames | throwaway branch; `base/base/phdr_cache.{h,cpp}` | — | M, 1.5 | written result; gate D1 |
| P1R.2 | Ceph in CI: MicroCeph or `cephadm` single-host image (check `quay.io/ceph/demo` maintenance), helper for integration tests, an optional `rados` stateless configuration | `tests/integration/compose/`, `tests/integration/helpers/cluster.py`, `ci/docker/`, `tests/config/` | — | M, 2 | a trivial test that connects |
| P1R.3 | `RadosAPI` function table: vendored C header, symbol presence check with a clear exception, `SUPPORT_IS_DISABLED` in unsupported builds (including `USE_MUSL`), lifting the `dlopen` stub of `programs/main.cpp` and `programs/keeper/keeper_main.cpp` in builds with the `rados` disk (load-spike result, section 6.1), amended comments, and the requirements of section 4 of the `P1R.1` result | new `contrib/librados-headers/`, `src/Disks/DiskObjectStorage/ObjectStorages/Rados/RadosAPI.*`, `CMakeLists.txt`, `base/base/phdr_cache.h`, `src/Disks/DiskType.h` | P1R.1 | M, 2 | `sql` (disabled build), `integration` |
| P1R.4 | Verification of open librados items: `LIBRADOS_OPERATION_FULL_TRY` on writes and removals, `rados_object_list_slice` with `LIBRADOS_ALL_NSPACES`, omap C symbols on Reef, `rados_aio_cancel` availability | notes in the P1R report | P1R.2 | S, 1 | written result |
| P1R.5 | `RadosObjectStorage` core, plus two items deferred from `P1R.3`: add `ObjectStorageType::Rados` (with every `switch` over it), and make `SymbolIndex` see objects loaded after start and after the first connect (load-spike §4 items 3 and 4; done as a rebuilt index published atomically, §4.2), and keep what a `rados` disk needs visible under the default `filesystem_isolation` (§4.2): cluster handle and `ioctx` per (pool, namespace), configuration of §4.8, striping, compound head write with `ch.*` xattrs, `-EEXIST` + `ch.id` retry rule, removal by size | `ObjectStorages/Rados/RadosObjectStorage.*`, `ObjectStorageFactory.cpp`, `src/Common/SymbolIndex.*`, `programs/server/FilesystemIsolationPaths.cpp` | P1R.3 | L, 4 | conformance suite (`P1R.9`); `sh` tests `05968`–`05971` |
| P1R.6 | `ReadBufferFromRados` (`readBigAt`) and `WriteBufferFromRados`: bounded in-flight window, operation records owned on the ClickHouse side, reaper for cancelled operations, callbacks that only signal | `ObjectStorages/Rados/` | P1R.5 | L, 3 | `sh`, ASan, query cancellation test |
| P1R.7 | Remaining `IObjectStorage` surface: `listObjects` / `iterate` with PG slices, `getObjectMetadata`, `copyObject`, key generator, throttlers, profile events | `ObjectStorages/Rados/`, `src/Common/ProfileEvents.cpp` | P1R.5 | M, 2 | conformance suite |
| P1R.8 | Timeouts and full pool: `op_timeout_ms` before `rados_connect`, `NOT_ENOUGH_SPACE` mapping, `max_pool_used_ratio` poller | `ObjectStorages/Rados/` | P1R.5, P1R.4 | M, 2 | `integration` (pool quota, stopped OSD) |
| P1R.9 | Object storage conformance suite, run on `s3`, `local_blob_storage`, `rados` | `tests/queries/0_stateless/` (`.sh` with `clickhouse disks`), `programs/disks/` | P1R.2 | M, 2 | `sh` |
| P1R.10 | `clickhouse disks` command listing objects not referenced by local metadata (§4.4) | `programs/disks/` (new `Command*.cpp`) | P1R.7 | S, 1 | `sh` |
| P1R.11 | cephx roles and per-tenant namespaces: separate GC user, documented caps | `ObjectStorages/Rados/`, deployment notes | P1R.5 | S, 1 | `integration` (delete denied for a restricted user) |
| P1R.12 | Smoke tests: `MergeTree` and `ReplicatedMergeTree` on `rados`, erasure-coded data pool, packed parts; a `rados` disk created by a query (`disk(...)`) under the default `filesystem_isolation`, which gets no automatic isolation paths (`P1R.5`): a clear exception naming `filesystem_isolation_paths` instead of `CANNOT_DLOPEN` or an unreadable `ceph_conf`, and a test | `tests/integration/test_rados_disk/` | P1R.6, P1R.7, P1R.8 | M, 2 | `integration` |
| P1R.13 | Omap manifest layout: `f/`, `p/`, `s/`, `h` keys, payload for large small-files, paginated reads, read by keys | new `SharedCatalog/PartManifestStoreRados.*` | P1.5, P1R.5 | M, 2.5 | manifest conformance suite |
| P1R.14 | Meta pool primitives on RADOS: omap journals, `gc_state` with `rados_write_op_omap_cmp`, `orphans/<scan_id>`, omap snapshot partition objects | `SharedCatalog/`, `ObjectStorages/Rados/` | P1.7, P1.16, P1.17, P1R.5 | M, 2.5 | `sh` / `integration` |
| P1R.15 | Throughput benchmark against RGW S3 (insert, cold select, merge) | report: [`rados-vs-rgw/README.md`](rados-vs-rgw/README.md) | P1R.12 | M, 1.5 | bench |

### P2

| ID | Title and deliverable | Files / areas | Depends on | Size | Verified by |
|----|-----------------------|---------------|------------|------|-------------|
| P2.1 | `merge_worker` server role: no client endpoints, replica of `Replicated` databases, no filesystem cache for sources | `programs/server/Server.cpp`, `src/Core/ServerSettings.cpp`, `DatabaseReplicated.cpp` (replica group), `Context.cpp` (`getReadSettings`); test in `test_scmt_replicated_database` | P1.19 | M, 2 | `integration` |
| P2.2 | Scheduler: leader election, selectors over applied state, predicate for pending mutation versions, assignments in `merges/queue/<id>` with fence and layout versions from the applied state; the owner's self-cleanup of untracked claims (`M-RELEASE`, protocol §8.3) at the extension point of `OwnRecordTracker` and `OwnerSelfCleanup` left by the `P1.9` follow-up. As done: also the `merges_executor` setting with `'local'` only (`'service'` is refused until `P2.5`) and its in-process executor, which replaces the `P1.18` path: the leader claims assignments (`M-CLAIM`), merges, commits with the removal of the assignment, releases on failure (`M-RELEASE`), and reassigns claims of owners dead by their node record (`M-REASSIGN`); `P2.3` keeps heartbeat leases, reassignment on heartbeat timeout, and the worker of merge nodes | `Compaction/`, new `SharedCatalog/MergeScheduler.*` | P1.18 | L, 3 | `sh` with `merges_executor = 'local'` |
| P2.3 | Worker: claim by versioned `set`, heartbeat leases, execution, merge commit of §5.5 including assignment removal, reassignment of dead owners. As done: `merges_executor = 'service'` accepted for background merges (merge nodes schedule and work, query nodes take no part); the lease check of an executing merge is in `MergeSharedCatalogTask.cpp` (no change to `MergeTask.cpp` was needed); `OPTIMIZE` with `'service'` stays with `P2.5`; besides `P2.10`, `test_scmt_replicated_database` covers a merge executed by a merge node | new `SharedCatalog/MergeWorker.*`, `MergeTask.cpp` | P2.2 | L, 3 | `sh`, `integration` (`P2.10`) |
| P2.4 | Failure handling and signals: backoff, `max_merge_attempts`, `system.merge_assignments`, `MergeQueueDepth` | `MergeScheduler.*`, `src/Storages/System/`, `src/Common/CurrentMetrics.cpp` | P2.3 | M, 1.5 | `sql` with a failpoint |
| P2.5 | `merges_executor` setting: `'service'` and `'local'` share the scheduler and worker code; `P1.18` path removed. After `P2.3` (which accepts `'service'` for background merges): `OPTIMIZE` routed to the merge service, and the `sql` check that query nodes with `'service'` execute no merges | `MergeTreeSettings.cpp`, `StorageSharedCatalogMergeTree.cpp` | P2.3 | S, 1 | `sql` |
| P2.6 | Mutations: `MUTATION` group, `mutation_fence`, `MUTATE` assignments, references to reused source blobsets, lightweight deletes, `system.mutations`, `KILL MUTATION`. As done: also the exemption of mutations from the DDL log of `Replicated` databases (`DatabaseReplicated::shouldReplicateQuery`), and mutations executed by merge workers in `test_scmt_replicated_database`; `MutationCommands.h` needed no change; removing allow-list entries stays with `P2.11` | `MutateTask.cpp`, new `SharedCatalog/MutationCommit.*`, new `StorageSharedCatalogMergeTreeMutations.cpp`, `MergeScheduler.*`, `MergeSharedCatalogTask.cpp`, `DataPartStorageFromManifest.cpp`, `DatabaseReplicated.cpp` | P2.3 | L, 4 | `sql` |
| P2.7 | Catalog-authoritative `ALTER`: `ALTER_METADATA` group, fail-closed allow-list, `layout_version`, `shouldReplicateQuery` exemption, `ON CLUSTER` rejection, `alter_sync = 2`, dependency re-registration, local metadata cache rewrite. As done: `ON CLUSTER` is also rejected for mutations, `DELETE` and `UPDATE`; `test_scmt_replicated_database` covers two query nodes, a worker and a restart; removing allow-list entries stays with `P2.11` | `src/Databases/DatabaseReplicated.cpp`, `src/Interpreters/InterpreterAlterQuery.cpp`, `src/Storages/AlterCommands.h`, new `SharedCatalog/AlterCommit.*`, new `StorageSharedCatalogMergeTreeAlter.cpp`, `StorageSharedCatalogMergeTree.cpp`, `ReaderRegistration.*` | P2.6, P1.19 | L, 4 | `sql`, `integration` (`P2.10`) |
| P2.8 | Lightweight updates: patch version `2P + 1`, patch fences, `mutation_fence` and range-fence checks, recompute on conflict, range drops covering patch partitions | `src/Storages/MergeTree/PatchParts/`, `MergeTreeSinkPatch.cpp`, new sink for the engine | P2.6 | L, 3 | `sql`, `utils/lightweight_updates_stress.py` |
| P2.9 | Model and fault-injection update for merge, mutation, `ALTER`, and patch commits | `utils/scmt-model/`, failpoints | P2.3, P2.6, P2.7, P2.8 | S, 1 | model, `sql` |
| P2.10 | Merge service test: `kill -9` of workers and scheduler, merge longer than 10 minutes under continuous inserts, `ALTER` during merges (reuses the `P1.24` cluster module). As done: `P1.24` had not started, so this item created the module (two query nodes, two merge workers, background GC), and `P1.24` adds its tests to it | `tests/integration/test_shared_catalog/` | P2.4, P2.7 | M, 2.5 | `integration` |
| P2.11 | Allow-list burn-down for mutations, `ALTER`, lightweight updates. As done: 1,179 of 2,770 entries removed, and 86 tests that the full suite run found added; also the wait of an `ALTER` for the mutations it cannot overtake, and `SYSTEM SYNC REPLICA`; gaps without an owner moved to `P5.7` | `tests/clickhouse-test`, allow-list, `StorageSharedCatalogMergeTreeAlter.cpp`, `SystemCommandsReplication.cpp` | P2.6, P2.7, P2.8 | M, 2 | suite run |

### P3

| ID | Title and deliverable | Files / areas | Depends on | Size | Verified by |
|----|-----------------------|---------------|------------|------|-------------|
| P3.1 | Catalog on a `rados` disk: meta pool and data pool wiring, tenant namespace in every manifest blob reference. As done: also the setting `manifest_inline_value_max_bytes`, the classification of RADOS errors for `CHECK TABLE`, and the default storage policy of `install.sh --scmt --rados`; the orphan scan skips the data pool until `P3.2` | `SharedCatalog/`, `ObjectStorages/Rados/`, `StorageSharedCatalogMergeTree*.cpp`, `checkDataPart.cpp`, `tests/config/` | P1 exit, P1R.13, P1R.14 | M, 2 | `sql` on `rados` |
| P3.2 | GC on RADOS: separate cephx user and keyring, pool-wide sliced orphan scan for all tables. As done: also that only a server with the keyring can lead GC | `GarbageCollector.*`, `OrphanScanner.*` | P3.1, P1R.11 | M, 2 | `integration` |
| P3.3 | Stateless suite on `rados` as a CI job, with glibc release and ASan build types (`-DUSE_MUSL=OFF -DENABLE_RADOS=1`), a stateless-test image that can run the Ceph cluster of `setup_ceph.sh` (Ceph daemons or Docker), and `test_rados_disk` in the integration jobs of those builds | `ci/jobs/functional_tests.py`, `ci/defs/`, `ci/docker/stateless-test/`, `tests/config/` | P3.1, P1R.2 | M, 2 | suite run |
| P3.4 | P1 and P2 integration tests parameterized by object storage; fixes. As done: each test runs on MinIO and on a `rados` disk without any S3 service, also those of `test_scmt_replicated_database`, and those of `test_shared_catalog_keeper_restore` on a local and a `rados` disk; the Ceph harness starts the RADOS Gateway only on request; the CI jobs of `P3.3` run them | `tests/integration/test_shared_catalog/`, `test_scmt_replicated_database/`, `test_shared_catalog_keeper_restore/`, `helpers/shared_catalog_storage.py`, `ci/defs/job_configs.py` | P3.2, P2.10 | L, 3 | `integration` |
| P3.5 | Small-file and cache tuning on Ceph: packed parts, `min_bytes_for_wide_part`, omap bytes per part, scan time on 10 million objects | settings defaults, report | P3.3 | M, 2 | bench |

### P4

| ID | Title and deliverable | Files / areas | Depends on | Size | Verified by |
|----|-----------------------|---------------|------------|------|-------------|
| P4.1 | Benchmark for D3: logical ranges (`parallel_replicas_custom_key`, `range` filter) against physical buckets emulated with an explicit `sipHash64(...) % 16` partition component; no engine change needed | `tests/performance/` or report | P1 exit | M, 2 | bench; gate D3 |
| P4.2 | Logical hash ranges (D3): a bucket is a range of the hash of the sharding key, and `bucket_count` (default 256) only the granularity of the map. The setting `sharding_key` with its checks, and the statements that could move a row to another bucket or combine rows of two are refused (§7.1, §7.2); `scmt_read_buckets`, the filter of a set of buckets on one node (§7.4); every node has all parts (§7.6) | new `SharedCatalog/ShardingKey.*`, `BucketMap.*`, `StorageSharedCatalogMergeTree*.cpp` | P4.1, P4.3 | L, 3 | `sql` |
| P4.3 | Bucket map: `bucket_map` with `epoch`, shard definitions, oldest epoch in `readers/*`, shared map for co-located joins | new `SharedCatalog/BucketMap.*` | P1.12 | M, 2 | `sql`, `system.bucket_map` |
| P4.4 | Distributed reads (§7.4): the initiator leases the map and sends to each shard its list of buckets (`scmt_read_buckets`), the UUID of the table and the catalog position; the shards wait for the position and return partial aggregation states. Only the shards of the matching buckets are asked for `=` and `IN` on the whole sharding key, shared with `optimize_skip_unused_shards`; joins of tables with one shared map and equal key types run on the shards; re-routing of an unavailable shard. A user needs no grant on the columns of the sharding key. A table without a sharding key, or with one shard, is read by the initiator alone | `src/Interpreters/ClusterProxy/`, `StorageSharedCatalogMergeTree.cpp` | P4.2, P4.3 | L, 4 | `sql` on `test_cluster_*` local clusters; `integration` (`P4.7`) |
| P4.5 | Superseded by `P4.2`. The lazy state per served bucket was built, and is removed again: a part has rows of every bucket, so every node needs all parts (§7.6) | — | P4.3 | M, 2 | — |
| P4.6 | `SYSTEM REBALANCE TABLE` / `CLUSTER` (§7.5): a map that moves the fewest buckets and gives each shard few intervals; the check that the nodes of the new map are registered readers of the table; optional warm-up; commit of `epoch + 1`; every node takes the new map into use and publishes its epoch; shard removal waits for the epochs. Nothing is prepared, no readiness is stored in Keeper, and old owners drop nothing | `src/Parsers/ASTSystemQuery.h`, `src/Interpreters/InterpreterSystemQuery.cpp`, `BucketMap.*` | P4.4 | L, 3 | `integration` (`P4.7`) |
| P4.7 | Rebalance test: 2 → 4 → 3 shards under insert and select load, exact results, also of queries during which the map changes | `tests/integration/test_shared_catalog_rebalance/` | P4.6 | M, 2 | `integration` |
| P4.8 | Nothing is left: an insert writes one part per user partition, so the memory bound of packed parts and the limits on parts are those of every table (§4.5, §7.1). To be closed by the coordinator | — | P4.2 | S, 1 | — |

The sizes are those from before D3: `P4.6` is smaller now, and `P4.8` needs no work.

### P5

| ID | Title and deliverable | Files / areas | Depends on | Size | Verified by |
|----|-----------------------|---------------|------------|------|-------------|
| P5.1 | Projections: projection file lists in manifests, merges and mutations of projections. As done: the objects of temporary projections of a rebuild stay in the blobset until the part is collected (design §5.3); tests `06378`, `06379` | `PartManifest.*`, `DataPartStorageFromManifest.*` | P2 exit | M, 1.5 | `sql` |
| P5.2 | TTL: `TTL` assignments, whole-part TTL drops as empty `REPLACE_PARTS` with fence checks, recompression. As done: the catalog record carries the TTL infos and default codec for the selectors (`Compaction/`), the whole-part drop is `M-PART-DROP` with the assignment (`DropCommit`, `MergeSharedCatalogTask`); tests `06300_scmt_ttl`, `SharedCatalogMergeTtl.*` | `MergeScheduler.*`, `Compaction/` | P2.3 | M, 2 | `sql` |
| P5.3 | `DETACH` / `ATTACH PART` and `PARTITION` as catalog operations (`detached` record state). As done: also `DROP DETACHED` and `system.detached_parts`; an attached part keeps its manifest (`manifest_part_uuid` in its record); tests `06341`–`06347` | `DetachCommit.*`, `StorageSharedCatalogMergeTreeDetached.cpp`, `CatalogState.*` | P2 exit | M, 2 | `sql` |
| P5.4 | `ATTACH` / `REPLACE PARTITION FROM` as multi-step operations; copy across tenants and Keeper clusters | `MultiStepOperation.*`, `OperationCommit.*`, `AttachCommit.*`, `AdoptedPart.*` | P1.20, P5.3 | M, 2.5 | `sql`, failpoints. As done: a server serves one Keeper cluster (decision of 2026-12-24, design §6 and §13), so SQL reaches the copy between Keeper clusters only with a failpoint, and a gtest runs it on two clusters. Follow-up (2026-12-29): `MOVE PARTITION ... TO TABLE` with one commit for both tables (`M-OP-COMMIT-MOVE`), refused between Keeper clusters |
| P5.5 | `BACKUP` / `RESTORE`: copying backup first, then in-place with `backup-<id>` references; database backup carries the full statement. As done: in-place is the `BACKUP` setting `shared_catalog_in_place`, deleted with `SYSTEM DROP SCMT BACKUP`; a restored table always has a new catalog; unapplied patch parts and unfinished conversions of an `ALTER` are refused | `src/Backups/`, `MultiStepOperation.*`, `DatabaseReplicated.cpp` | P1.20, P2.7 | L, 4 | `sql` / `sh` with a `local_blob_storage` backup destination |
| P5.6 | Global snapshot reads: `added_at` / `removed_at` per part, retention until `gc_horizon`, visibility filter, `scmt_snapshot_reads` | `CatalogState.*`, `StorageSharedCatalogMergeTree.cpp` | P4.4 (for multi-shard), P2 exit | L, 3 | `sql`, `integration` case in `P4.7` module |
| P5.7 | Engine variants sweep (`Replacing`, `Aggregating`, `Summing`, `Collapsing`, `VersionedCollapsing`) and allow-list close-out, including the gaps of phase `P5.7` found by `P2.11`. As done: the variants match their `MergeTree` counterparts; partitions of a mutation, `table_readonly`, removal of empty parts, `affected_rows`, `finished_mutations_to_keep`, existing rows, parallel upload of an insert, and the serialization hints; the remaining entries need `MOVE PARTITION TO TABLE`, which is a follow-up, or are non-goals (counts in design section 13) | allow-list, `tests/clickhouse-test`, `StorageSharedCatalogMergeTree*.cpp`, `SharedCatalog/CatalogState.cpp` | P5.1–P5.5, P5.8 | S, 1 | suite run |
| P5.8 | `CHECK TABLE`: the parts of one pinned catalog state against their manifests and checksums, read-only; a damaged or missing blob is a failed part, an error of the access an exception. As done: also `CHECK ALL TABLES` and parts whose manifest no node can load; tests `06338`–`06340` | `StorageSharedCatalogMergeTreeCheck.cpp`, `checkDataPart.*` | P2.11 | S, 1 | `sql` / `sh` with damaged blobs, failpoints |

### P6

| ID | Title and deliverable | Files / areas | Depends on | Size | Verified by |
|----|-----------------------|---------------|------------|------|-------------|
| P6.1 | Complete system tables of §5.13; `system.part_log` written by the executing node. As done: `RemovePart` once per part, by the node whose commit removed it; `parts_postpone_reasons` and the finished mutations of a snapshot for `system.mutations`; the orphan candidates of `system.scmt_gc` are left to `P1.16` | `src/Storages/System/` | P2 exit | M, 2 | `sql` |
| P6.2 | Metrics and autoscaling signal: `Rados*` profile events, `MergeQueueDepth`, pending merge bytes, catalog lag, GC latch. As done: design section 8.6; the queue is counted by the scheduler leader only, so the sum over the nodes is the backlog | `src/Common/ProfileEvents.cpp`, `CurrentMetrics.cpp` | P2.4 | S, 1 | covered by existing tests of `P1`–`P2`; no dedicated test |
| P6.3 | Runbook: GC latch (how to resolve each reason: protocol section 14), Keeper restore (set the latch before the restored Keeper serves requests), full pool, adding and removing shards and merge nodes, cephx keys, meta pool omap monitoring | new `design/` or `docs/` page | P3 exit | M, 1.5 | review |
| P6.4 | User documentation: engine, settings, `rados` disk, build matrix, known limits (stripe leak with `metadata_type = local`) | `docs/` (frontmatter and anchors per repository rules) | P5 exit | M, 1.5 | docs check |
| P6.5 | Soak test and drills: 7-day mixed load on Ceph, Keeper restore drill, orphan-scan latch drill | test cluster | P3 exit, P4 exit, P5 exit, P6.6, P6.7 | M, 2 | soak report |
| P6.6 | Final performance comparison: every `P0.12` target with baseline, measured value, and pass/fail on the pinned hardware (including rebalance time from `P4.7`); `tests/performance` comparison of the final fork commit against the baseline commit with no unexplained regressions; plain upstream 5c034c374b94, the last upstream commit merged (2026-12-29), is measured too, because the comparison with the baseline also contains upstream's own changes | report | P0.12, P1.26, P1.27, P3.4, P4.7, P5.7 | M, 1.5 | bench |
| P6.7 | No-S3 proof: a multi-node run on a Ceph cluster without a RADOS Gateway and with no S3 endpoint or `s3` disk in any server configuration, covering insert, select, merges on merge workers, mutations, rebalance, garbage collection, and backup and restore; results are exact, the S3 request profile events of every server are zero, and the `Rados*` ones are not | `tests/integration/test_shared_catalog/` | P3.3, P3.4, P4.7, P5.7 | M, 1.5 | `integration` |

### Totals

| Phase | Items | Engineer-weeks |
|-------|-------|----------------|
| P0 | 12 | 19.5 |
| P1 | 27 | 66 |
| P1R | 15 | 30 |
| P2 | 11 | 27 |
| P3 | 5 | 11 |
| P4 | 8 | 19 |
| P5 | 7 | 16 |
| P6 | 7 | 11 |
| **Sum** | **92** | **199.5** |
| Contingency (about 15%) | | 30 |
| **Planned** | | **about 230** |

## 4. Dependency graph

### Phase level

```mermaid
graph LR
    P0 --> P1
    P1 --> P2
    P1 --> P4
    P1 --> P3
    P1R --> P3
    P2 --> P3
    P2 --> P5
    P2 --> P6
    P3 --> P6
    P4 --> P6
    P5 --> P6
```

`P2 --> P3` is partial: P3 starts after P1 and P1R, and finishes after P2 (it re-runs the P2 suites). `P4 --> P5`
exists only for the multi-shard test of `P5.6`.

### Critical path

`P0.1` → `P0.2` → `P0.3` → `P0.4` → `P1.3` → `P1.4` → `P1.9` → `P1.14` → `P1.15` → `P1.17` → `P1.16` → `P1.24` →
`P2.2` → `P2.3` → `P2.6` → `P2.7` → `P2.10` → `P3.4` → `P6.6` → `P6.5`.

`P0.11` (baseline) runs in Weeks 1–3 in parallel with the model, on track C; `P0.12` must finish before the P0 exit.

The longest single chain inside P1 is the part storage chain `P1.5` → `P1.6` → `P1.7` → `P1.9`; it joins the
catalog chain at `P1.9`, so `P1.5` and `P1.6` must start no later than `P1.3`.

### Item-level cross-dependencies worth watching

| From | To | Why |
|------|----|-----|
| `P1.5` | `P1R.13` | the omap layout implements `IPartManifestStore`; the interface must be stable before the RADOS engineer starts |
| `P1.7`, `P1.16`, `P1.17` | `P1R.14` | journals, `gc_state`, orphan candidates, and snapshots go through `ICatalogMetaStore` (§5.15); define the interface and the S3 / `local_blob_storage` implementations in `P1.7`, so the RADOS one in `P1R.14` implements a stable interface |
| `P0.5` | `P1.9` | block numbers `2 · seq` exceed `Int32` quickly |
| `P0.6` | `P1.3`, `P1.14` | the log numbering and the fence checks rely on Keeper semantics and feature flags |
| `P0.7` | `P1.12` | the batching interval shapes the reader node format |
| `P1.2` | `P1.23` | no suite run without the harness option |
| `P1.19` | `P2.1`, `P2.7` | merge nodes are database replicas; `ALTER` relies on the stub |
| `P1.20` | `P5.4`, `P5.5` | the framework is built in P1, its users in P5 |
| `P1.18` | `P2.2`, `P2.5` | the P1 in-process path is replaced by scheduler + worker in local mode |
| `P1R.2` | `P3.3`, `P3.4` | Ceph CI environment |
| `P4.1` | `P4.2` | D3 gate, decided on 2026-12-29 for logical ranges: `P4.2` is rewritten, `P4.5` superseded, nothing is left of `P4.8` |
| `P4.4` | `P5.6` | global snapshot reads are only observable with several shards |

### Parallel tracks and staffing (4 engineers)

| Track | Engineers | Content |
|-------|-----------|---------|
| A — protocol and catalog | 2 | P0 model; `P1.3`, `P1.4`, `P1.9`–`P1.17`, `P1.20`, `P1.21`; then P2 |
| B — RADOS | 1 | P1R end to end; then P3 |
| C — engine and integration | 1 | `P0.5`, `P0.6`; `P1.1`, `P1.2`, `P1.5`–`P1.8`, `P1.18`, `P1.19`, `P1.22`, `P1.23`; then P4 |

After P1, track A takes P2, track C takes P4, track B takes P3; P5 and P6 are shared by whoever frees up first.
With 3 engineers, drop track B to half-time until P1 is done (P1R exit moves by about 12 weeks; the critical path
is unaffected until P3). With 5, add the fifth to track C during P1: the part storage chain is the second-longest.

## 5. Schedule

Assumption: 4 engineers full-time, tracks as above, one shared Ceph test cluster from Week 1, no calendar holidays
counted, 15% contingency placed at the end of P1 and before the final soak. **Bold** rows are on the critical path.

| Weeks | Track A (2) | Track B (1) | Track C (1) |
|-------|-------------|-------------|-------------|
| 1–2 | **`P0.1`**, `P0.9` | `P1R.1` (D1 gate at Week 2), `P1R.2` | `P0.5`, `P0.6` |
| 3–7 | **`P0.2`, `P0.3`, `P0.4`**, `P0.7`, `P0.8` | `P1R.3`, `P1R.4`, `P1R.5` | `P1.1`, `P1.2`, `P1.5` |
| 7 | **P0 exit, `P0.10` sign-off** | | |
| 8–13 | **`P1.3`, `P1.4`**, `P1.11`, `P1.12` | `P1R.5`, `P1R.6`, `P1R.9` | `P1.6`, `P1.7` |
| 14–20 | **`P1.9`, `P1.14`, `P1.15`**, `P1.10`, `P1.21` | `P1R.7`, `P1R.8`, `P1R.10`, `P1R.11`, `P1R.12` | `P1.8`, `P1.13`, `P1.18`, `P1.22` |
| 21–26 | **`P1.17`, `P1.16`**, `P1.20`, **`P1.24`**, `P1.25` | `P1R.13`, `P1R.15` | `P1.19`, `P1.23` |
| 27–28 | **P1 exit** (contingency, allow-list burn-down) | `P1R.14` | `P1.23` |
| 29–35 | **`P2.2`, `P2.3`**, `P2.1`, `P2.4`, `P2.5` | P1R exit (Week 30); `P3.1`, `P3.2`, `P3.3` | `P4.1` (D3 gate at Week 31), `P4.2`, `P4.3` |
| 36–42 | **`P2.6`, `P2.7`**, `P2.8`, `P2.9`, **`P2.10`**, `P2.11` | `P3.5`, `P3.4` (P1 suites) | `P4.4`, `P4.5`, `P4.8` |
| 42 | **P2 exit** | | |
| 43–48 | `P5.3`, `P5.4`, `P5.5`, `P6.1`, `P6.2` | **`P3.4`** (P2 suites; P3 exit at Week 46), `P5.1`, `P5.2`, `P6.3` | `P4.6`, `P4.7` (P4 exit at Week 47), `P5.6` |
| 49–52 | `P5.7`, `P6.4` (P5 exit at Week 50) | **`P6.5`** soak and drills | `P6.7`, fixes from the soak |
| 52 | **Project exit** | | |

Summary: P0 ends Week 7, P1 Week 28, P1R Week 30, P2 Week 42, P3 Week 46, P4 Week 47, P5 Week 50, P6 Week 52.
Capacity is 208 ew against 199.5 ew estimated (190 plus 8 for the performance items `P0.11`, `P0.12`, `P1.26`, `P1.27`, `P6.6`, plus 1.5 for the no-S3 proof `P6.7`); the remaining contingency is therefore about 4%, well below plan.
If P1 slips by more than 4 weeks, the first things to move out are `P5.6` (global snapshot reads), in-place backup
in `P5.5`, and the optional warm-up in `P4.6`.

## 6. Risks register

L = likelihood, I = impact (H / M / L).

| # | Risk | L | I | Early-warning signal | Mitigation | Decision point and fallback |
|---|------|---|---|----------------------|------------|-----------------------------|
| R1 | librados does not load cleanly into the binary (static TLS exhaustion, tcmalloc pulled in, unwinding through its frames fails) | M | H | `P1R.1` result; `std::terminate` or allocator mismatch under ASan | Do `P1R.1` in Weeks 1–2, before any other RADOS code | Week 2, gate D1: switch to the out-of-process sidecar (adds about 6–8 ew to P1R; `IObjectStorage` surface unchanged); RGW with `type=s3` remains for unsupported builds |
| R2 | The model finds a protocol flaw that changes the Keeper layout | M | H | Invariant violations late in `P0.3` / `P0.4`; more than one design revision during P0 | Model the riskiest parts first (GC horizon, R1–R3, truncation); freeze `P1.3` formats only after `P0.4` | Week 7: P0 exit is a hard gate for `P1.3`, `P1.4`, `P1.9`; track C items are unaffected |
| R3 | Keeper capacity: memory or latency at 500 thousand parts, or `readers/*` and heartbeat write rates | M | H | `P0.9` shows more than 1.5 KB per part or commit latency growing with part count (met for memory: about 2.2 KB per part, `design/keeper-capacity/report.md`); `P1.25` confirmed it (2.1 KB; the median latency does not grow, pauses of Keeper snapshots do), and found the reads of idle tables to be the nearer limit, which was fixed on 2026-12-26 (`design/keeper-capacity/sizing.md`) | Batch position updates (`P0.7`); cap `max_parts_per_commit`; keep per-part nodes minimal | After `P1.25` (Week 26): split the tables between separate installations, each with its own Keeper cluster (§6), and copy data between them; a server serves one Keeper cluster (decision of 2026-12-24, §13) |
| R4 | `DataPartStorageFromManifest` touches more of `MergeTreeData` than expected (code that assumes a disk path, hardlinks, renames, `checksums.txt` on disk) | H | M | `P1.6` exceeds 5 ew; allow-list above 15% of the suite at Week 20 | Start `P1.6` at Week 8; run the suite from the first working insert | Week 20: narrow P1 to wide + compact parts without projections (already P5) and defer packed parts on the catalog |
| R5 | Stateless allow-list does not shrink (features in P2 and P5 are used by many tests) | H | M | Weekly allow-list count flat for 3 weeks | Classify failures by missing feature, not by test; P1 exit is judged on the "unexplained" class being empty | P1 exit review at Week 27 |
| R6 | D3 benchmark is inconclusive or logical ranges win | M | M | `P4.1` differences within noise on the target workloads | Fix the workloads and the decision rule before running | Week 31: default to `bucket_count = 1` (logical ranges), keep physical buckets as a table option only if `P4.2` is cheap; `P4.2`, `P4.5`, `P4.8` shrink. **Happened on 2026-12-29** ([report](bucket-benchmark/README.md)). The owner decided for logical ranges the same day, without physical buckets as an option; `P4.2` implements them (design section 7) |
| R7 | GC bug deletes live data | L | H | Any "blob missing on read" retryable exception in tests; orphan candidates above zero in a quiet cluster | Model (P0), fail-closed latch, two-phase deletion, GC disabled by default until `P1.24` passes; run tests with `orphan_grace` shortened and a checker that verifies every catalog part is readable | Any occurrence stops GC rollout until root-caused; pool snapshots or a delayed-delete mode during early deployments |
| R8 | Omap-heavy meta pool performs poorly or OSD limits are hit (entries per request, RocksDB value sizes) | M | M | `P1R.13` conformance run slow; omap bytes per part above estimate in `P3.5` | Inline limit `manifest_inline_value_max_bytes`; meta pool on NVMe OSDs | Not needed after `P3.5` (2027-01-02); if it comes back: the plain-object manifest layout on RADOS too (D6 reversal; journals stay on omap) |
| R9 | Ceph in CI is flaky or too slow, so RADOS tests do not run per PR | M | M | `P1R.2` takes more than 3 weeks; test cluster start above 2 minutes | Keep RADOS tests few; conformance suite is the main gate; nightly job for the full suite | Week 6: run RADOS jobs nightly only, with the conformance suite per PR |
| R10 | `Replicated` database stub breaks existing invariants (digest, dependencies, `recoverLostReplica`, `RESTORE`) | M | M | Digest mismatch exceptions in `P1.19` tests; dependency-order failures at startup | Tests with dictionaries in `DEFAULT` expressions and a new replica; keep the change behind the engine check | Week 24: fall back to storing the full statement and updating it from the catalog applier (weakens D8, keeps the catalog authoritative) |
| R11 | Patch-part numbering `2P + 1` conflicts with code assumptions | M | M | `P0.5` audit finds code assuming consecutive or even-only numbers | Audit in P0, before the schema is frozen | Week 7 (D10): otherwise reserve patch versions through a commit-time numbering and add an in-flight check to merges |
| R12 | Team bus factor on the protocol (two people understand it) | M | H | Reviews of catalog PRs wait on one person | Protocol specification (`P0.1`) is a reviewed document; rotate one engineer through GC work | Continuous |
| R13 | Minimum Ceph release differs from what operators run; symbols missing | L | M | Symbol check failures in `P1R.3` on other releases | Symbol table checked at load; test Reef and the current release | P1R exit: document the tested matrix |
| R14 | Schedule: contingency is 9%, not 15% | H | M | P1 exit after Week 30 | Scope levers listed in section 5 | Week 28 review |

## 7. Decision gates

| Decision | Sign-off at | Evidence required | If rejected |
|----------|-------------|-------------------|-------------|
| D1 — librados C API through `dlopen` | Week 2 (provisional, after `P1R.1`); final at P1R exit | `P1R.1` results on x86_64 and aarch64, release and ASan; `P1R.12` stability; ASan clean | Sidecar (R1) |
| D2 — new engine with a shared catalog log | Before Week 1 (entry to P0); confirmed at P0 exit | Design review; model passes (`P0.4`) | Project re-plan |
| D3 — buckets as an implicit partition component, `bucket_count = 16` | Week 31, after `P4.1` | Benchmark report with a decision rule agreed beforehand | Logical ranges, one physical bucket per table (R6). **Chosen by the owner on 2026-12-29** |
| D4 — merge nodes as a `clickhouse-server` role | P0 exit | Review of §8.1; no measurement needed. Revisit at P2 exit with the memory footprint of an idle merge node | Separate binary, later |
| D5 — blobset references with R1–R3 | P0 exit | Model: "no blob deleted while reachable", "no reference added to a `deleting` or `abandoned` blobset" under all adversaries | Forbid sharing (mutations copy whole parts) |
| D6 — omap manifests and journals on RADOS | Provisional at P0 exit; final after `P3.5` | `P1R.4` (symbols on Reef), `P1R.13` conformance (omap layout, including a Reef run), omap bytes per part and read latency from `P3.5` | Plain-object manifests on RADOS (R8) |
| D7 — per-bucket snapshot reads by default | P0 exit | Review of §5.10 caveats with the users of the system (partly visible multi-bucket blocks) | Pull `P5.6` before P4 exit |
| D8 — `ALTER` bypasses the `Replicated` database; stub statement | P0 exit; confirmed after `P1.19` | Code reading of `DatabaseReplicated` digest and recovery paths; `P1.19` tests | Full statement mirrored from the catalog (R10) |
| D9 — ClickHouse Keeper only | P0 exit | `P0.6` tests | None (the log numbering depends on it) |
| D10 — block numbers `2 · seq`, patch versions `2P + 1` | P0 exit | `P0.5` audit result; model of the lightweight update rule with a mutation between `P` and `Q` | Alternative numbering (R11) |

### Decision record (`P0.10`, signed off 2026-12-20) {#decision-record}

The owner signed off D2 and D4-D10 and the provisional D3 on 2026-12-20; D1 is the owner's decision of 2026-12-04,
confirmed in the same sign-off. "Accepted, provisional" means: accepted as the working design, with evidence of the
gate table above still to come at the named gate, which can still change or reject it. At the sign-off no decision was
rejected or changed; D3 was changed by the owner at its gate, on 2026-12-29.

| Decision | Status | Evidence at sign-off | Still to come |
|----------|--------|----------------------|---------------|
| D1 | Accepted (confirmed at the P1R exit, 2026-12-30) | Owner decision of 2026-12-04: in-process C API, `rados` disk only in `-DUSE_MUSL=OFF` glibc builds, no sidecar. `P1R.1` on x86_64 and aarch64 (release and ASan, Reef 18.2.7/18.2.8 and Squid 19.2.3) and the export lists of full binaries ([load spike](clickhouse-on-ceph-load-spike.md), sections 1–7); `P1R.12` smoke tests on a release build; clean `glibc` ASan + LeakSanitizer run of `test_rados_disk`, `05977`–`05979`, and the `rados` stateless tests ([load spike](clickhouse-on-ceph-load-spike.md), section 9) | - |
| D2 | Accepted | Specification reviewed (`P0.1`); model: all 360 configurations as expected on 2026-12-29, adversary 5 without the runbook rule | Defence of `P1.16` (tombstones, and commit records for blobsets that were `writing` at the restore point: owner's decision of 2026-12-26); the runbook rule in `P6.3` stays as a second protection |
| D3 | **Decided by the owner on 2026-12-29T23:09:11Z: "Ranges, one bucket per table".** A table is divided between shards by ranges of `sipHash64(<sharding key>)`, and its data is not split (design section 7.1). Replaces the proposal of an implicit partition component with 16 buckets | [`P4.1` report](bucket-benchmark/README.md), 2026-12-29: outcome 3 of its rule. ClickBench on 4 shards takes 0.91 of the time with buckets (0.90 needed), TPC-H 1.17, bulk loads 2.1, merges 1.8, p99 of unbatched inserts 7-9. Also offered, not chosen: physical buckets as an option of a table, 16 buckets by default | - |
| D4 | Accepted | Review of design section 8.1; `P2.1` implemented the role | Revisit at the P2 exit with the memory footprint of an idle merge node |
| D5 | Accepted | Model: `InvNoDeleteReachable`, `InvNoDeleteReadable`, `InvBlobsets`, `InvR1R2`, `InvNoCommitAfterAbandon` | - |
| D6 | Accepted, final since `P3.5` (2027-01-02) | `P1R.4`: the omap symbols work on Reef 18.2.8 ([load spike](clickhouse-on-ceph-load-spike.md), section 8); `P1R.13` conformance suite on the omap layout | none; `P3.5` measured omap per part and latency ([report](ceph-tuning/README.md#d6)) |
| D7 | Accepted | Review of the caveat of design section 5.10 by the owner, as the user of the system: one insert block or `REPLACE PARTITION` that spans several buckets can be partly visible | `P5.6` stays in P5 |
| D8 | Accepted | Stub statement and recovery paths of `DatabaseReplicated`, implemented and tested in `P1.19` (`06002_scmt_replicated_database`, `test_scmt_replicated_database`; design section 13) | The `ALTER` path itself is `P2.7` |
| D9 | Accepted | `P0.6`: `TestSequentialNumbersInMulti`, `TestFenceFeatureFlagsEnabledByDefault`, `TestSequentialNumbersAcrossCversionWrap`, `TestTryRemoveSemantics`, `TestLateRequestOfClosedSession` (10 of 10 passed on 2026-12-20) | - |
| D10 | Accepted; the alternative numbering of R11 is not needed | [`P0.5` audit](max-block-number-audit.md), section 4: no reused path depends on consecutive or even block numbers. Model: `patch` (a mutation between `P` and `Q`), `InvBlockNumbers`, `InvRows` | - |

For D2, D5 and D10, 27 model configurations were re-run on 2026-12-20 (`utils/scmt-model/run.sh`) and all gave the
expected result; the long `updates` configuration was not among them.

**Recorded with the decisions.**

- Performance targets: the table below (`P0.12`).
- Engine settings whose defaults the design did not fix (`P1.1`): `bucket_count` 16 (256 since `P4.2`: a bucket is only a range of
  the hash now), `orphan_grace` 24 hours, `blobset_owner_timeout` 10 minutes, `session_loss_query_grace` 30 seconds. `session_loss_query_grace` must stay well
  below `old_parts_lifetime` (8 minutes by default; design section 5.9).
- Risk R3: its early-warning signal fired for memory. `P0.9` measured 2,233 B of Keeper memory per part against the
  trigger of 1.5 KB. `P1.25` confirmed it on dedicated hardware (2.1 KB). The fallback, separate installations with one
  Keeper cluster each, is not needed at the target: it takes 2.4 GB and at most 3.3 GB. The requests of idle tables, too
  many for 10,000 tables on 50 nodes, were reduced from 2.6 to 0.05 per second, table and node on 2026-12-26 ([report](keeper-capacity/sizing.md)).
- `reader_position_update_interval`: by the rule of protocol specification 10.4.1, the `P0.9` numbers make the default
  60 s instead of 30 s ([report](keeper-capacity/report.md)). Applied on 2026-12-20: the server default of
  `shared_catalog.reader_position_update_interval_ms` is 60000.
- The `P0.9` throughput numbers come from a shared host and are not capacity limits. `P1.25` measured the capacity: about
  3,000 one-part inserts per second with one server, 2,200 with three servers on one host.

### Performance targets (`P0.12`, recorded 2026-12-20)

`SCMT` is `SharedCatalogMergeTree`, `RMT` is `ReplicatedMergeTree`. `P6.6` reports pass or fail for every row.

**What is measured and against what.** The delivered system works without any S3 service (design goal G1, project
acceptance criterion, `P6.7`), so T1 and T3-T6 measure `SCMT` on a `rados` disk. The reference is the pinned `P0.11`
binary (`f13004719`): `RMT` on `s3` = MinIO behind a 2 GiB filesystem cache. The server of the measured system has no
`s3` disk and no S3 endpoint.

**How they are measured.** On `ch-ceph-bench` (`n2-standard-16`,
[`perf-baseline/README.md`](perf-baseline/README.md#hardware)), with the data, workloads and server settings of
`P0.11` on both sides (a setting that has to change, such as `max_server_memory_usage` for Ceph, changes on both and is
recorded). Reference and engine run in the same session, so that the threshold is a ratio and machine drift cancels;
while one side runs, the storage daemons of the other are stopped. At least 5 hot runs and 3 cold runs per query, at
least 5 repetitions of insert, merge and load; report median and min-max. "Within the reference's spread" means that
the engine's median is no worse than the worst repetition of the reference. "Cold" drops the ClickHouse caches, the
filesystem cache, the OS page cache and, on Ceph, the BlueStore cache (`ceph tell osd.* cache drop`).

**The Ceph setup**, as in `P1R.15` ([`rados-vs-rgw/README.md`](rados-vs-rgw/README.md#setup)), so that `P6.6`
reproduces it with `run_rados_bench.sh ceph`:

| Item | Value |
|------|-------|
| Cluster | single host, the benchmark machine itself, loopback; `ci/jobs/scripts/functional_tests/setup_ceph.sh` with native daemons: 1 monitor, 1 manager |
| OSD | 1 BlueStore OSD on the second local NVMe (`/dev/nvme0n2`, ext4, 300 GB block file); `CEPH_MEMORY_LIMITED=0` (`osd_memory_target` 4 GiB, BlueStore cache autotuned) |
| Release | Squid 19.2.3, Ubuntu packages (the plan's minimum is Reef 18.2); `P6.6` records its version |
| Pools | replicated, size 1 (`min_size` 1), autoscaling off: data pool `clickhouse-data` 32 PGs, meta pool `clickhouse-meta` 8 PGs |
| Disk | `rados`, `stripe_size` 4 MiB, `max_inflight_ops` 64, the cephx roles of design section 4.10, behind a 2 GiB filesystem cache (`cache` disk) |
| Binary | the delivered Ceph-node build: Release, glibc (`-DUSE_MUSL=OFF -DENABLE_RADOS=1 -DENABLE_JEMALLOC=1`) |

One OSD with one copy matches the reference, one MinIO process with one copy. Two differences remain and are part of
every ratio: the OSD has an NVMe of its own while MinIO shares the one of the server, and the engine's binary is a
glibc build while the pinned reference is a musl build.

**Prerequisite.** The engine runs on a `rados` disk since `P3.1` (2026-12-30), so T1-T6 can be measured.

The values in the last column are those of the recorded result sets (`python3 design/perf-baseline/scripts/targets.py`
derives them from the raw files) and show the size of each bound.

| ID | Target | Pass rule | Recorded reference, bound |
|----|--------|-----------|---------------------------|
| T1 | Warm-cache `SELECT` of `SCMT` on `rados` within 10% of `RMT` on `s3`, both behind a 2 GiB filesystem cache | ClickBench (43 queries) and TPC-H SF1 (22), each: sum and geometric mean of the per-query hot medians <= 1.10 x reference. Cold runs are reported, not judged. A query more than 25% and more than 10 ms slower is explained in the report | ClickBench 5.23 s, 41.0 ms: <= 5.75 s, <= 45.1 ms. TPC-H 2.99 s, 117.5 ms: <= 3.29 s, <= 129.2 ms |
| T2 | Cold reads of `SCMT` on `rados` no slower than `SCMT` on `s3` through RGW of the same Ceph cluster. A comparison of access paths: RGW runs only in this benchmark and is not part of the delivered system | ClickBench, no filesystem cache on either disk, every cache dropped: sum and geometric mean of the per-query cold medians, `rados` / RGW <= 1.00 | `P1R.15`, plain `MergeTree`, one cold run: 0.81-0.82 |
| T3 | Insert p99 of `SCMT` on `rados` no worse than `RMT` on `s3`, batched (server default) and with `async_insert = 0` | `sync_10rows`, `strictsync_10rows`, `strictsync_1000rows` (4 clients): median p99 within the reference's spread. With `async_insert = 0` and no conflict, one insert block makes 2 Keeper write requests (intent and commit), as `RMT` does | p99 227 (192-258) ms batched; 86 (78-90) and 82 (35-101) ms unbatched: <= 258, <= 90, <= 101 ms. `RMT` makes 2 `multi`s per `INSERT` |
| T4 | Merge throughput of `SCMT` on `rados` on a merge node at least that of `RMT` on `s3` | The 10-part, 5.0 M-row `hits` merge of `P0.11`, cold, run by a merge worker: a `clickhouse-server` process of its own on the benchmark machine: uncompressed MiB/s within the reference's spread or better | 120.3 (119.9-121.4) MiB/s: >= 119.9 |
| T5 | Loading a table of 10,000 parts from `rados` no slower than `RMT` on `s3` | Cold restart, table load time within the reference's spread or better | 14.47 (14.37-14.52) s: <= 14.52 s |
| T6 | Rebalance on `rados` moves no data and is no slower than a cold load | 2 -> 4 shards, 10,000 parts, `rebalance_warmup = 0`: from `SYSTEM REBALANCE` to the committed map within the T5 bound; no part data is written | <= 14.52 s |
| T7 | No regression of `MergeTree` and `RMT` | Existing engines, on their `P0.11` storage (local disk and MinIO), final fork against the pinned binary: `tests/performance` with the rule of the `P1.26` guard (median >= 10% slower, `p <= 0.01`, confirmed by a second run), and the `perf.py` ClickBench files of `P0.11` | [`perf-baseline/ci-guard.md`](perf-baseline/ci-guard.md#coverage-and-verdict) |

**Diagnostic, no pass or fail.** `P6.6` also runs the T1 and T3-T5 workloads with `SCMT` on `s3` (MinIO, the same
cache), which separates the cost of the engine from the cost of the storage when a target is missed.

**Changes to the default targets of section 3, and why.**

- Insert: "one Keeper round trip plus the object write" is not reachable and is not what `RMT` does. The engine writes
  its blobset intent before the first object (design section 5.6) and commits after the last, so it needs two Keeper
  writes; `RMT` makes two as well. The bound is therefore the measured `RMT` p99, and the request count is fixed at 2.
- Insert: `async_insert` is on by default, so the `sync_*` workloads of `P0.11` were batched by the server: their p50
  of 170-210 ms is mostly the wait in the queue. Unbatched, p50 is 1 ms on `MergeTree` and 21 ms on `RMT`
  ([`2026-12-20` result set](perf-baseline/results/2026-12-20-gcp-n2-standard-16-nvme-insert/summary.md)). Both modes
  are targets. The batched one is possible since `P1.10` (2026-12-29); it is not measured yet.
- Measured system: the defaults compare "the new engine" with `RMT` on `s3` without naming its storage. It is `rados`,
  the storage that is delivered; `SCMT` on `s3` is a diagnostic only. The reference stays `RMT` on `s3` of `P0.11`.
- T1: "warm cache" means a 2 GiB filesystem cache on both sides, filled by the cold run. Without it the reference would
  read from its cache and the engine from the OSD. Reads that miss the cache are judged by T2.
- T1 and T3-T5 keep the default bounds on `rados`; none is relaxed. No `SCMT` or `RMT` number on `rados` exists yet. The
  nearest evidence is plain `MergeTree` of `P1R.15` (glibc build, no filesystem cache): batched insert p99 219-226 ms
  for `sync_10rows`, inside the T3 bound, and a cold merge of 119.5 (119.1-119.7) MiB/s, 0.3% under the T4 bound. T4 is
  therefore the target most likely to be missed; unbatched inserts and part loading have not been measured on `rados`.
- T4: the merge node is a second server process on the benchmark machine, not a second machine: there is one
  benchmark machine, and Ceph on it is reached over loopback, as MinIO is by the reference.
- T5 and T6 are added: `P0.11` measured startup with many parts, and `P6.6` reports the rebalance time of `P4.7`.
- Keeper latency has no bound of its own: `ZooKeeperWaitMicroseconds` reads 0 for the `RMT` inserts, so the baseline
  does not measure it. `P1.25` measured the commit latency: 1.0 ms at the median at 500 inserts per second.

A missed target is reported as a failure by `P6.6`; changing a threshold is a change of this table with its reason.

## 8. Open items of design §13

| Open item | Work item | Output |
|-----------|-----------|--------|
| Write rate of `readers/*` updates with many tables (batching interval) | `P0.7`, measured in `P0.9`, implemented in `P1.12`, re-measured in `P1.25` | batching interval and node format in the protocol specification |
| Confirm that Keeper `sync` is linearizable | `P0.6` | test plus a code reference in `src/Coordination/KeeperStateMachine.cpp`; consumed by `P1.15`, `P1.16`, `P1.17` |
| Nothing outside the patch-part paths assumes consecutive block numbers or that every number is an inserted block | `P0.5` | audit list and fixes; input to D10 |

Items marked "to be verified" or "unverified" elsewhere in the design, also assigned:

| Item | Section | Work item |
|------|---------|-----------|
| Load-time behaviour of `librados.so.2` | §4.2 | `P1R.1` (x86_64 and aarch64 done) |
| `rados_object_list_slice` with `LIBRADOS_ALL_NSPACES` | §4.6 | `P1R.4` |
| `LIBRADOS_OPERATION_FULL_TRY` on writes and removals | §4.7 | `P1R.4`, `P1R.8` |
| Exact omap C API symbols on the minimum release | §5.3 | `P1R.4` |
| `rados_aio_cancel` availability | §4.2 | `P1R.4` |
| `quay.io/ceph/demo` maintenance status | §10 | `P1R.2` (done: not maintained, not used; design §13) |
| Keeper memory and operations per second at the target part count | §6 | `P0.9`, `P1.25` |
| Test tags: what they actually exclude | §3 | `P1.2` |
| `BlobKillerThread` as the GC deletion worker | §3 | `P1.15` |

## 9. Definition of done

The project is done when all of the following hold on a Ceph cluster of the minimum supported release:

1. All phase exit criteria of section 2 are checked, with links to the test runs and reports.
2. The stateless suite passes on `SharedCatalogMergeTree` with `s3` and with `rados`, in release and ASan builds;
   the remaining allow-list contains only the non-goals of §1 and each entry names its reason.
3. The integration tests of `P1.24`, `P2.10`, `P4.7` pass on MinIO and on Ceph, and run in CI.
4. The protocol model matches the implemented protocol (every `multi` in the code maps to a model action) and is
   checked in CI or by a documented command.
5. No data loss or duplication in the 7-day soak with node kills, Keeper session losses, rebalances, `ALTER`s,
   and GC running; the Keeper restore drill and the GC latch drill were executed and the runbook was corrected
   from them.
6. Measured and published: Keeper memory per part and commit latency; RADOS throughput against RGW S3; the D3
   benchmark; meta pool omap usage per part; orphan-scan duration.
7. D1–D10 are each recorded as accepted, changed, or rejected, with the evidence.
8. User documentation and the runbook are merged; the build matrix and known limits (unsupported builds, stripe
   leak with `metadata_type = local`, sharing limits across tenants and Keeper clusters) are documented.
9. No open defect of the classes "wrong result", "data loss", "GC deletes reachable data", or "node cannot start".
