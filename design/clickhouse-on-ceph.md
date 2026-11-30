# ClickHouse on Ceph: native RADOS storage, elastic shards, and an external merge service

Status: draft for review, 2026-12-01. Target: private fork (no upstream compatibility constraints).

## 1. Goals and non-goals

Goals:

1. **G1 — Native RADOS storage.** Part files are written to and read from Ceph through librados, without RGW.
2. **G2 — Elastic shards.** The number of shards can be increased or decreased online, without copying table data.
3. **G3 — Compaction as a service.** Merges (and later mutations) run in a separate, independently scalable
   process instead of inside the query-serving `clickhouse-server`.

Non-goals (for the first iterations): cross-datacenter Ceph, transactions (`MergeTreeTransaction`),
upstream mergeability, compatibility with zero-copy replication.

## 2. Key observation: the three goals are one architecture

Implementing the three goals independently on top of `ReplicatedMergeTree` leads to three hard problems:

- Every replica of `ReplicatedMergeTree` owns its own copy of every part. On shared storage this requires
  zero-copy replication (`allow_remote_fs_zero_copy_replication`), which is documented as not production-ready
  and is a long-standing source of data loss bugs (reference counting of shared blobs across replicas).
- Resharding with per-shard data ownership means moving rows between shards. Parts mix rows of all sharding-key
  values, so this requires rewriting data. The existing `PartMovesBetweenShardsOrchestrator`
  (`part_moves_between_shards_enable`) moves whole parts, which only helps if parts are already split by
  destination shard, and is experimental and limited to one move at a time.
- An external merger must commit its result into the replication log of every replica of the shard, and race
  with `DROP PARTITION`, `REPLACE PARTITION`, mutations, and the replicas' own merge selection.

All three become simple if **data and its part catalog live in shared storage, and ClickHouse nodes are
stateless compute over that catalog**:

- G1 gives the shared data plane (RADOS).
- A **shared part catalog** in Keeper (the control plane) is the single source of truth for which parts exist.
  There is no per-replica part set, so no zero-copy reference counting.
- Data is split into a fixed number of **buckets**. A shard is only "the set of nodes that serves a subset of
  buckets for reads". Changing the number of shards changes a small bucket → shard map; no data moves (G2).
- A merge is a catalog transaction "replace parts A, B, C by part D". Any process with access to RADOS and Keeper
  can perform it, including a dedicated merge service (G3).

This is the same direction as the "shared-storage MergeTree" designs used by cloud ClickHouse deployments. The
rest of this document describes it in terms of the code that exists in this repository.

```
                 ┌──────────── query / insert nodes (stateless) ────────────┐
   clients ──►   │  node-1 (buckets 0..127)   node-2 (128..255)   node-3 ... │
                 └──────┬──────────────────────────┬──────────────────────────┘
                        │ catalog reads / commits  │  part data (librados, local FS cache)
                        ▼                          ▼
                 ┌──────────────┐          ┌────────────────────┐
                 │ ClickHouse   │◄────────►│ Ceph RADOS pool    │
                 │ Keeper       │          │ (replicated / EC)  │
                 │ - catalog    │          └────────────────────┘
                 │ - bucket map │                    ▲
                 │ - merge queue│                    │
                 └──────▲───────┘                    │
                        │ assignments / commits      │ read sources, write result
                 ┌──────┴────────────────────────────┴───┐
                 │ merge service: scheduler + N workers  │
                 │ (`clickhouse merger`)                  │
                 └───────────────────────────────────────┘
```

## 3. G1 — `RadosObjectStorage`

### 3.1 Where it plugs in

Disks are built from an `IObjectStorage` plus an `IMetadataStorage`
(`src/Disks/DiskObjectStorage/`). Add:

- `src/Disks/DiskObjectStorage/ObjectStorages/Rados/RadosObjectStorage.{h,cpp}` implementing `IObjectStorage`.
- `ObjectStorageType::Rados` in `src/Disks/DiskType.h`.
- `registerRadosObjectStorage` in `ObjectStorageFactory.cpp`, registering types `rados` and `rados_plain`.
- `ReadBufferFromRados` (seekable, `supportsReadAt` for parallel ranged reads through `readBigAt`) and
  `WriteBufferFromRados` (asynchronous, bounded in-flight window).

Because it is an ordinary object storage, the filesystem cache (`type=cache` disk), the prefetch thread pool,
`ReadBufferFromRemoteFSGather`, and the background-I/O scheduling settings work unchanged.

### 3.2 Linking librados: use the C API, loaded with `dlopen`

ClickHouse is built hermetically with its own libc++ and a static binary. The librados **C++** API
(`librados::bufferlist`, `std::string` in signatures) is compiled against libstdc++ and is ABI-incompatible with
libc++. Building Ceph from source in `contrib/` would pull in most of Ceph's build (Boost, its own CMake, many
dependencies) and is not reasonable to maintain.

Decision: use the stable **C API** (`rados/librados.h`) and load `librados.so.2` at runtime with `dlopen`,
resolving the symbols we need into a function table (`RadosAPI`). Consequences:

- The ClickHouse binary keeps building without Ceph present; a `rados` disk fails at startup with a clear
  exception if `librados.so.2` cannot be loaded.
- Only the C header is vendored (`contrib/librados-headers/`, LGPL-2.1 headers; dynamic loading keeps the
  binary free of LGPL code).
- The C API covers everything needed: `rados_aio_write`, `rados_aio_read`, `rados_aio_remove`, compound
  `rados_write_op_*` / `rados_read_op_*`, xattrs, omap, and object versions.
- `copyObject` is implemented as streaming read + write. Copies are rare (`ALTER ... FREEZE`, backups,
  `MOVE PARTITION`), so a server-side copy is not needed in phase 1.

### 3.3 Object layout and striping

RADOS objects have a size limit (`osd_max_object_size`, 128 MiB by default) and perform best at a few MiB.
Part files can be much larger, so `RadosObjectStorage` stripes one logical object (one `StoredObject`) over
several RADOS objects:

- `<key>` — the head object. Holds stripe 0 and xattrs: `ch.size` (logical size), `ch.stripe` (stripe size,
  default 4 MiB, configurable), `ch.count` (number of stripes).
- `<key>.<n>` for `n >= 1` — the following stripes.

The head xattrs are written last, in `finalize` of the write buffer. A head without `ch.size` is an incomplete
object and is treated as non-existent by `exists` and `getObjectMetadata`. Atomicity of a part is still provided
by the metadata layer (local metadata or the catalog), not by the object storage.

Reads map an offset range to stripes and issue parallel `rados_aio_read` calls. Removal deletes all stripes.

We do not use `libradosstriper`: it is effectively unmaintained, and its locking per object adds round trips
we do not need, because our objects are immutable once written.

### 3.4 Small files

A wide part has 2–3 files per column plus `checksums.txt`, `columns.txt`, `count.txt`, marks, and indices.
Thousands of tiny RADOS objects per part are slow to write and expensive for the OSDs (per-object metadata in
BlueStore/RocksDB). Mitigations, in order of preference:

1. Use the existing packed part storage (`DataPartStorageOnDiskPacked`, one `data.packed` archive per part,
   `max_bytes_to_buffer_for_packed_part`) for small and medium parts.
2. Prefer compact parts for fresh inserts (`min_bytes_for_wide_part`, `min_rows_for_wide_part`).
3. Large wide parts keep one object per file; those files are large, so striping applies.

### 3.5 Listing

RADOS has no ordered prefix listing: `rados_nobjects_list_*` enumerates a whole pool (or namespace) in placement
group order. Therefore:

- `supportsPrefixListing`, `supportsDelimitedListing` return `false`; `listObjects` / `iterate` are implemented
  only for the whole namespace and used only by garbage collection and `clickhouse disks`.
- Metadata types that rely on listing (`plain`, `plain_rewritable`) are not supported with `rados`.
  Supported: `local` (phase 1) and the shared catalog (phase 2 onwards).
- Each table uses its own RADOS namespace (`rados_ioctx_set_namespace`), so garbage collection lists only that
  table's objects.

### 3.6 Configuration

```xml
<storage_configuration>
    <disks>
        <ceph>
            <type>object_storage</type>
            <object_storage_type>rados</object_storage_type>
            <metadata_type>local</metadata_type>
            <ceph_conf>/etc/ceph/ceph.conf</ceph_conf>  <!-- or <mon_host> -->
            <client_name>client.clickhouse</client_name>
            <keyring>/etc/ceph/ceph.client.clickhouse.keyring</keyring>
            <pool>clickhouse</pool>
            <namespace_prefix>prod</namespace_prefix>
            <stripe_size>4194304</stripe_size>
            <max_inflight_ops>64</max_inflight_ops>
            <op_timeout_ms>30000</op_timeout_ms>
        </ceph>
        <ceph_cache>
            <type>cache</type>
            <disk>ceph</disk>
            <path>/var/lib/clickhouse/ceph_cache/</path>
            <max_size>500Gi</max_size>
        </ceph_cache>
    </disks>
</storage_configuration>
```

One `rados_t` cluster handle per disk (it is thread-safe and multiplexes connections); one `rados_ioctx_t` per
namespace.

### 3.7 Other `IObjectStorage` details

- `getType` → `Rados`; `isRemote` → `true`; `supportsCache` → `true`.
- `getObjectMetadata`: `ch.size` xattr plus the object version (`rados_get_last_version`) as the etag;
  `supportsObjectGenerationComparison` → `true`.
- `createKeyGenerator`: random keys (as for S3: `<prefix>/<random 32 chars>`) to spread objects over PGs.
- Throttling: reuse the existing remote read/write throttlers and `IOSchedulingSettings`.
- Profile events: `RadosReadRequests`, `RadosWriteRequests`, `RadosRemoveRequests`, `RadosReadBytes`,
  `RadosWriteBytes`, `RadosRequestErrors`, `RadosRequestMicroseconds`.

### 3.8 What G1 alone delivers

A `rados` disk usable by plain `MergeTree` and by `ReplicatedMergeTree` with full copies per replica (no
zero-copy). This is useful on its own and is the foundation for the rest.

## 4. Shared part catalog and the `SharedCatalogMergeTree` engine

This is the foundation of G2 and G3.

### 4.1 Engine

A new engine family `SharedCatalogMergeTree` (with `Replacing`, `Aggregating`, `Summing`, `Collapsing`,
`VersionedCollapsing` variants via the same `MergingParams` as other `MergeTree` engines), derived from
`MergeTreeData`. It reuses everything below the part level (readers, writers, `MergeTask`, indices, projections)
and replaces the part-set management of `ReplicatedMergeTree`:

| Concern            | `ReplicatedMergeTree`                    | `SharedCatalogMergeTree`                      |
|--------------------|-------------------------------------------|-----------------------------------------------|
| Set of parts       | per replica, in local metadata + Keeper   | one global catalog in Keeper                  |
| Data copies        | one per replica (or zero-copy)            | exactly one, in RADOS                         |
| Replication        | replication log + fetches                 | none: nodes watch the catalog                 |
| Merges             | each replica executes log entries         | executed once, by anyone, committed atomically |
| Durability         | number of replicas                        | Ceph pool (replication or erasure coding)     |

### 4.2 Keeper layout

```
/clickhouse/scmt/<table_uuid>/
    metadata              -- CREATE query + metadata version (for ALTER)
    bucket_count          -- fixed at CREATE time
    block_numbers/<partition_id>      -- sequential nodes, as in ReplicatedMergeTree
    dedup/<partition_id>/<hash>       -- insert deduplication
    parts/<bucket>/<partition_id>     -- "partition-bucket" node (its version is the fence, see 4.4)
    parts/<bucket>/<partition_id>/<part_name> -- part record
    removed/<seq>         -- parts removed from the catalog, waiting for GC
    readers/<node_id>     -- ephemeral: oldest catalog version still in use by the node
    bucket_map            -- see section 5
    merges/...            -- see section 6
```

A part record is small: part name, bucket, row count, bytes, a manifest key, and the checksum of the manifest.
The **part manifest** is a RADOS object (`<namespace>/manifests/<part_name>-<uuid>`) whose omap maps each file
name of the part to its blob key and size, which is what `DiskObjectStorageMetadata` stores per file today. This
keeps Keeper memory proportional to the number of parts, not files.

Keeper keeps all data in memory. With ~200 bytes per part record, 1 million active parts take ~200 MB, which is
acceptable; the merge policy (section 6) must keep the number of active parts per partition-bucket bounded.

### 4.3 Metadata storage

A new `IMetadataStorage` implementation, `MetadataStorageFromPartManifest`, resolves the files of a part through
its manifest (cached in memory; manifests are immutable). Each node keeps the catalog in memory and receives
updates through Keeper watches on `parts/` (batched: one watch per partition-bucket node with
`ListRequest`, plus a version counter node to detect changes cheaply).

### 4.4 Write path (`INSERT`)

1. Split the block by partition and by bucket (`bucket = sipHash64(sharding_key) % bucket_count`). Bucket
   splitting is the same mechanism as partition splitting in `MergeTreeDataWriter::splitBlockIntoParts`.
2. Write each part to RADOS (packed or compact for small inserts) and write its manifest.
3. Commit with one Keeper `multi`:
   - allocate the block number (as `ReplicatedMergeTree` does);
   - create the dedup node (fails if it exists → the insert is a duplicate, delete the written blobs);
   - create the part record;
   - `set` the partition-bucket node (bumps its version).
4. If the commit fails for a non-duplicate reason, the written blobs are garbage-collected (section 4.6).

Any node can insert into any bucket: bucket ownership (section 5) is for reads only.

### 4.5 Read path

A node reads the parts of the buckets it serves, from its in-memory catalog snapshot. Primary key analysis,
skip indices, and the filesystem cache work as today. A query pins the snapshot it started with, and parts
removed from the catalog after the snapshot remain readable until the query ends (section 4.6).

### 4.6 Garbage collection and safe deletion

A part removed from the catalog (by a merge, `DROP PARTITION`, `TRUNCATE`, TTL) cannot be deleted immediately,
because other nodes may still be reading it. Epoch-based reclamation:

- Every catalog commit that removes parts appends `removed/<seq>` with the removed part records.
- Each node publishes in `readers/<node_id>` (ephemeral) the oldest catalog `seq` used by any running query.
- A GC leader (Keeper leader election, in the merge service) deletes blobs and manifests of `removed/<seq>`
  entries with `seq` lower than the minimum over all `readers/*`, plus a safety delay
  (`old_parts_lifetime`), then deletes the entries.
- Blobs written by failed inserts or failed merges are never referenced by the catalog. They are found by a
  slow periodic scan of the table namespace (section 3.5) that deletes unreferenced objects older than a
  threshold (for example 24 hours).

Blobs are deleted only by GC and only once they are unreachable, so there is no reference counting.

## 5. G2 — Elastic shards

### 5.1 Buckets

`bucket_count` is fixed at `CREATE TABLE` (default 256, power of two). A part belongs to exactly one
`(partition, bucket)`. Merges never cross buckets. The bucket is exposed as a virtual column `_bucket`, and
partition pruning also prunes by bucket, so a filter on the sharding key reads only one bucket.

Trade-off: more buckets give finer rebalancing but more parts (each insert creates up to
`min(bucket_count, distinct keys in block)` parts per partition). To limit this, inserts can use
**insert-side bucket grouping**: an insert writes one part per *bucket group* of the current shard layout
(buckets owned by the same shard), and the background merges split it later. **Phase 1 does not do this**;
`bucket_count` is chosen so that `bucket_count × partitions` stays reasonable, and async inserts are recommended.

### 5.2 Bucket map

`/clickhouse/scmt/<table_uuid>/bucket_map` (or a cluster-wide map shared by tables with the same
`bucket_count`) contains `epoch` and an array `bucket → shard`. A shard is a named group of nodes; replicas
inside a shard serve the same buckets (for availability and load balancing), and they all read the same parts
from the catalog.

### 5.3 Distributed queries

The initiator (a `Distributed` table over `SharedCatalogMergeTree`, or the engine itself with a cluster
setting) reads the bucket map snapshot (`epoch`), and sends to each shard the explicit list of buckets to read.
Each shard applies `_bucket IN (...)` with bucket pruning. Because the list comes from one map snapshot and
every node reads the same catalog, **each bucket is read exactly once, even if the map changes during the
query**; the map only affects which node does the work (and has the warm cache).

The same mechanism lets an initiator re-route the buckets of an unavailable shard to another one, at the cost of
cold cache reads.

This is similar to parallel replicas with `parallel_replicas_custom_key`; the implementation should reuse its
query plan pieces where possible.

### 5.4 Changing the number of shards

`SYSTEM REBALANCE TABLE t` / `SYSTEM REBALANCE CLUSTER c` with a target list of shards:

1. Compute a new map that moves the minimal number of buckets (consistent assignment: each shard gets
   `bucket_count / shards` ±1).
2. **Warm-up** (optional, `rebalance_warmup = 1`): destination nodes load the marks, primary index, and hot
   columns of the moved buckets into their caches.
3. Commit the new map with `epoch + 1`.
4. Old owners drop caches for the buckets they no longer serve.

No data is copied or rewritten. Adding a shard = start new nodes, then rebalance. Removing a shard =
rebalance away from it, wait until no running query uses the old epoch, then stop the nodes.

Inserts are unaffected because any node may insert into any bucket.

### 5.5 What does not change

Joins and `GLOBAL IN` work as with `Distributed` today. Co-located joins on the sharding key work when both
tables use the same `bucket_count` and the same bucket map.

## 6. G3 — Merge service

### 6.1 Components

- **Merge scheduler** (one active instance, elected via Keeper). For every partition-bucket, it runs the existing
  `MergeSelector`s (`SimpleMergeSelector`, TTL selectors, `MergeTreeDataMergerMutator` part-selection logic)
  over the catalog. It writes **assignments**:
  `/clickhouse/scmt/<uuid>/merges/queue/<id>` = source part names, future part name, partition-bucket node
  version, table metadata version, priority, estimated size.
- **Merge workers** (`clickhouse merger`, N stateless processes). Each claims an assignment (create
  `merges/leases/<id>` ephemeral), executes it, commits, and deletes the assignment.
- **GC leader** (section 4.6), co-located with the scheduler.

`SharedCatalogMergeTree` gets a setting `merges_executor = 'local' | 'service'`. In `service` mode the server
never selects or runs merges; in `local` mode the server runs the same scheduler and worker code in-process
(useful for single-node tests and small deployments).

### 6.2 Why the worker is the `clickhouse` binary

`MergeTask` depends on `MergeTreeData` (settings, `MergingParams`, storage metadata, codecs, TTL and skip-index
expressions, projections, functions, dictionaries in default expressions). Reimplementing this in a separate
small binary is not realistic. The worker is a new tool `clickhouse merger` (`programs/merger/`), like
`clickhouse keeper` and `clickhouse local`: it creates a global `Context`, connects to Keeper and RADOS, and for
each table it works on, attaches a **headless** `SharedCatalogMergeTree` (catalog read-only except merge commits,
no query serving, no inserts), then runs the regular `MergeTask` writing into the `rados` disk. Workers have no
local state other than a scratch directory for temporary data (vertical merge column files, external sort if
any).

### 6.3 Commit protocol

A worker commits with one Keeper `multi`:

- `check` the partition-bucket node version recorded in the assignment's *current* catalog state, **and** that
  every source part record still exists;
- `remove` the source part records, `create` the new part record, append `removed/<seq>`;
- `set` the partition-bucket node (bump version);
- `remove` the assignment and its lease.

If any check fails (the partition was dropped, replaced, or a conflicting operation committed), the merge is
aborted and its blobs are left for GC. Because the source parts are only removed from the catalog at commit,
readers always see either the old parts or the new part, never both and never neither.

`DROP PARTITION`, `REPLACE PARTITION`, `TRUNCATE`, and lightweight-delete/patch operations bump the
partition-bucket version, so they always win over concurrent merges, without coordinating with the merge
service.

### 6.4 Failure handling

- Worker crash: its ephemeral lease disappears; the scheduler reassigns after `merge_lease_timeout`. A new
  attempt writes to new blob keys (keys contain the attempt UUID), so attempts never overwrite each other.
- Duplicate execution (network partition: old lease expired but the worker continues): both attempts try to
  commit; the `check` on source parts guarantees only one succeeds.
- Scheduler failover: assignments are durable in Keeper; the new leader resumes.
- Poison assignments (repeated failures): exponential backoff per assignment, `system.merge_assignments`
  shows the last exception, and the partition-bucket is excluded after `max_merge_attempts`.

### 6.5 Scheduling and scaling

- Priority: small merges first per partition-bucket (they reduce part count fastest), large merges limited by a
  per-worker memory and size budget.
- Back-pressure: if the number of active parts in a partition-bucket exceeds `parts_to_delay_insert` /
  `parts_to_throw_insert`, inserts are delayed/rejected exactly as today; the metric
  `MergeQueueDepth` is the autoscaling signal for workers (e.g. a Kubernetes HPA).
- Isolation: workers run on separate machines/containers, so merges never compete with queries for CPU, memory,
  or the local cache. Workers read source parts without the filesystem cache (sequential reads from RADOS).

### 6.6 Mutations, TTL, `ALTER`

Phase 4 handles `MERGE_PARTS` only. Then:

- mutations (`ALTER ... UPDATE/DELETE`, `MATERIALIZE ...`) as assignments of type `MUTATE`, using
  `MutateTask` the same way;
- TTL deletes as merges (TTL selectors in the scheduler); TTL moves to another volume are out of scope (data is
  already in one place);
- `ALTER` metadata: the table metadata version is stored in `metadata`; nodes and workers reload the table
  definition when it changes; an assignment created for an older metadata version is still valid for metadata-only
  `ALTER`s, and is cancelled by `ALTER`s that require data conversion.

## 7. Phased plan

Each phase ends with something usable and tested.

| Phase | Content | Depends on | Exit criteria |
|-------|---------|------------|---------------|
| P1 | `RadosObjectStorage`: `dlopen` C API, striping, read/write buffers, disk registration, profile events | — | `MergeTree` and `ReplicatedMergeTree` (full copies) on a `rados` disk pass a smoke suite against a real Ceph cluster (single-node MicroCeph / `quay.io/ceph/demo` container); throughput benchmark vs RGW S3 |
| P2 | Part manifests, `MetadataStorageFromPartManifest`, catalog in Keeper, `SharedCatalogMergeTree` on one node with in-process merges and GC | P1 | stateless tests of `MergeTree` pass with the engine substituted (allow-list of skipped features) |
| P3 | Multiple nodes per table: catalog watches, snapshot pinning, `readers/` epochs, insert dedup across nodes | P2 | multi-node integration test: concurrent inserts/selects/merges on 3 nodes, no lost or duplicated rows |
| P4 | Buckets, `_bucket` virtual column and pruning, bucket map, distributed read with bucket lists, `SYSTEM REBALANCE` | P3 | rebalance 2 → 4 → 3 shards during a continuous insert+select load; query results stay exact |
| P5 | Merge service: scheduler, assignments, `clickhouse merger`, commit protocol, leases, `merges_executor = 'service'` | P3 (P4 not required) | kill -9 workers and scheduler during load; part count stays bounded; no lost/duplicated rows |
| P6 | Mutations, TTL, `ALTER`, projections, lightweight deletes / patch parts in the service | P5 | corresponding stateless tests pass |
| P7 | Operations: `system.merge_assignments`, `system.bucket_map`, `system.scmt_catalog`, metrics, backup/restore of catalog + RADOS namespace | P5 | runbook |

P4 and P5 are independent once P3 is done and can be developed in parallel.

## 8. Risks and open questions

1. **Keeper as the catalog.** All commits of all tables go through Keeper. Write rate = inserts (after
   batching/async inserts) + merges; this is the same order as `ReplicatedMergeTree` today, without replication
   log fan-out, so it should be lower. Must be measured in P3. Fallback: shard the catalog over several Keeper
   clusters by table.
2. **Small-object performance of RADOS.** Inserts with many buckets produce many small parts. Packed parts and
   async inserts are essential; measure in P1 (objects/s per OSD).
3. **librados availability on hosts.** Requires `librados2` from the same major Ceph version family on every
   node; version skew is tolerated by the C API.
4. **Consistency of the catalog view across nodes.** A node may lag behind Keeper by the watch latency. For
   read-your-writes after an insert on another node, add a setting
   `select_sequential_consistency`-like behavior: the initiator passes the catalog version, and nodes wait until
   they reach it.
5. **Bucket count is fixed.** Changing it requires rewriting the table (`INSERT SELECT` into a new table). A
   future option is bucket splitting (bucket `b` of `2^k` becomes `b` and `b + 2^k`) performed by the merge
   service; not in scope.
6. **Feature coverage.** Transactions, zero-copy, `MOVE PART TO SHARD`, storage policies with multiple volumes,
   and `FREEZE` are out of scope for `SharedCatalogMergeTree`.

## 9. Decisions requested from reviewers

- D1: C API + `dlopen` for librados (3.2), instead of linking librados statically or dynamically.
- D2: A new engine with a shared catalog (section 4) instead of extending `ReplicatedMergeTree` + zero-copy.
- D3: Fixed `bucket_count` per table, default 256 (5.1).
- D4: Merge workers as a `clickhouse merger` mode of the same binary (6.2).
