# ClickHouse on Ceph: native RADOS storage, elastic shards, and an external merge service

Status: draft, revision 2, 2026-12-01. Target: private fork (no upstream compatibility constraints).

Revision 2 incorporates the review of revision 1 (see section 13 for the list of changes).

## 1. Goals and non-goals

Goals:

1. **G1 — Native RADOS storage.** Part files are written to and read from Ceph through librados, without RGW.
2. **G2 — Elastic shards.** The number of shards can be increased or decreased online, without copying table data.
3. **G3 — Compaction as a service.** Merges and mutations run on dedicated nodes, independently scalable, instead
   of inside the query-serving nodes.

Non-goals for the first iterations: cross-datacenter Ceph, `MergeTreeTransaction`, upstream mergeability,
compatibility with zero-copy replication, storage policies with several volumes, `ALTER ... FREEZE`,
`MOVE PART TO SHARD`.

## 2. Key observation: the three goals are one architecture

Implementing the goals independently on top of `ReplicatedMergeTree` leads to three hard problems:

- Every replica of `ReplicatedMergeTree` owns its own copy of every part. On shared storage this requires
  zero-copy replication (`allow_remote_fs_zero_copy_replication`), which is documented as not production-ready
  (`src/Storages/MergeTree/MergeTreeSettings.cpp`, the description of `remote_fs_execute_merges_on_single_replica_time_threshold`).
- Resharding with per-shard data ownership means moving rows between shards. Parts mix rows of all sharding-key
  values, so this requires rewriting data. The existing `PartMovesBetweenShardsOrchestrator`
  (`part_moves_between_shards_enable`) moves whole parts, is experimental, and coordinates one movement at a
  time (see the `TODO` in `src/Storages/MergeTree/PartMovesBetweenShardsOrchestrator.h`).
- An external merger must commit its result into the replication log of every replica of the shard, and race
  with `DROP PARTITION`, `REPLACE PARTITION`, mutations, and the replicas' own merge selection.

All three become tractable if **data and its part catalog live in shared storage, and query nodes are stateless
compute over that catalog**:

- An object storage (S3/MinIO today, RADOS with G1) is the data plane.
- A **shared part catalog** in Keeper is the single source of truth for which parts exist, ordered by a
  **catalog log**. There is no per-replica part set and no zero-copy.
- Data can be split into **buckets**. A shard is only "the set of nodes that serves a subset of buckets for
  reads". Changing the number of shards changes a small bucket → shard map; no data moves (G2).
- A merge is a catalog commit "replace parts A, B, C by part D". Any node with access to the object storage and
  Keeper can perform it, including dedicated merge nodes (G3).

**The catalog does not depend on RADOS.** It is built and tested on the existing `s3` (MinIO) and
`local_blob_storage` object storages, which stateless tests already have. The RADOS backend is a parallel track
that only has to pass an object-storage conformance suite. This puts the riskiest work (the commit and garbage
collection protocols) first, and keeps Ceph off the critical path.

```
                 ┌──────────── query / insert nodes (stateless) ────────────┐
   clients ──►   │  node-1 (buckets 0..7)     node-2 (8..15)     node-3 ...  │
                 └──────┬──────────────────────────┬──────────────────────────┘
                        │ catalog log / commits    │ part data (object storage, local FS cache)
                        ▼                          ▼
                 ┌──────────────┐          ┌─────────────────────────────────┐
                 │ ClickHouse   │◄────────►│ object storage                  │
                 │ Keeper       │          │ RADOS: meta pool (replicated) + │
                 │ - catalog log│          │        data pool (repl. or EC)  │
                 │ - blobsets   │          │ or S3 / MinIO                   │
                 │ - bucket map │          └─────────────────────────────────┘
                 │ - merge queue│                    ▲
                 └──────▲───────┘                    │
                        │ assignments / commits      │ read sources, write result
                 ┌──────┴────────────────────────────┴───┐
                 │ merge nodes: `clickhouse-server` with  │
                 │ role `merge_worker` (no query serving) │
                 └───────────────────────────────────────┘
```

## 3. Existing code to build on

The tree already contains extension points for a shared-storage `MergeTree`. The design uses them instead of
parallel implementations:

- `MetadataStorageType::Keeper` (`src/Disks/DiskType.h`) and `MetadataStorageFromKeeper`, registered only under
  `#if CLICKHOUSE_CLOUD` in `MetadataStorageFactory.cpp`. To be evaluated as a reference; the catalog itself does
  not go through `IMetadataStorage` (section 5.3).
- `src/Disks/DiskObjectStorage/Replication/` (`BlobKillerThread`, `BlobCopierThread`, `ObjectStorageRouter`):
  candidates for the blob deletion worker of garbage collection.
- `src/Storages/MergeTree/Compaction/`: merge selectors operating on `PartProperties`, parts collectors, and merge
  predicates, including `DistributedMergePredicate`. The merge scheduler (section 8) is another
  `IPartsCollector` + `IMergePredicate` pair over the catalog.
- `tests/clickhouse-test` options `--replace-replicated-with-shared` and `--replace-non-replicated-with-shared`,
  and the `shared_merge_tree` / shared-catalog test tags: the harness for running the existing stateless tests
  against the new engine.
- Parallel replicas with `parallel_replicas_custom_key` (including the `range` filter type and
  `parallel_replicas_custom_key_range_lower` / `_upper`): the query-plan pieces for splitting work by key range
  (section 7).

## 4. G1 — `RadosObjectStorage`

### 4.1 Where it plugs in

- `src/Disks/DiskObjectStorage/ObjectStorages/Rados/RadosObjectStorage.{h,cpp}` implementing `IObjectStorage`.
- `ObjectStorageType::Rados` in `src/Disks/DiskType.h`.
- `registerRadosObjectStorage` in `ObjectStorageFactory.cpp`, registering type `rados` only. There is no
  `rados_plain` / `rados_plain_rewritable`: those metadata types rely on prefix listing (section 4.6).
- `ReadBufferFromRados` (seekable, `supportsReadAt` for parallel ranged reads through `readBigAt`) and
  `WriteBufferFromRados` (asynchronous, bounded in-flight window).

The filesystem cache (`type=cache` disk), the prefetch thread pool, `ReadBufferFromRemoteFSGather`, and the
background-I/O scheduling settings work unchanged.

### 4.2 Linking librados

The glibc build of ClickHouse links glibc dynamically (`-lc -lm -lrt -lpthread -ldl`) but everything else
statically, with its own libc++ and jemalloc; the `USE_MUSL` build is fully static (`-static-pie`,
`cmake/linux/default_libs.cmake`). The librados **C++** API uses libstdc++ types and is ABI-incompatible with
libc++, and building Ceph in `contrib/` is not maintainable.

Decision D1: use the stable **C API** (`rados/librados.h`), loaded at runtime with `dlopen("librados.so.2")`
into a function table `RadosAPI`. Only the C header is vendored (`contrib/librados-headers/`).

Supported build matrix:

| Build | `rados` disk |
|-------|--------------|
| glibc release, debug, ASan, UBSan (x86_64, aarch64) | supported |
| MSan, TSan | not supported (uninstrumented `.so` produces false positives / missed races); RADOS code is tested in ASan |
| `USE_MUSL` (static-pie) | not supported: cannot load a glibc shared library |
| macOS, FreeBSD | not supported |

In unsupported builds the disk type is registered but throws `SUPPORT_IS_DISABLED` at creation. Those builds can
still use Ceph through RGW with `type=s3`.

Rules that follow from loading a foreign shared library into the process:

- **Allocators.** The binary is linked with `--no-export-dynamic` (`CMakeLists.txt`), so `librados.so` uses glibc
  `malloc`, not jemalloc. Memory crosses the boundary only as caller-owned buffers (we pass our buffers to
  `rados_aio_write` / `rados_aio_read`). Every buffer returned by librados (`rados_getxattrs` iterators,
  operation outputs) is released with the matching librados function (`rados_getxattrs_end`, `rados_buffer_free`),
  never with `free`. Memory allocated inside librados is not counted by `MemoryTracker`; this is documented and
  bounded by the in-flight operation window.
- **Threads and callbacks.** librados completion callbacks run on librados' own finisher threads, which have no
  `ThreadStatus` and no `MemoryTracker`. Callbacks only store the result and signal a `std::promise` / eventfd;
  they never allocate through ClickHouse code, throw, or block. All further processing happens on ClickHouse
  threads.
- **Buffer lifetime and cancellation.** An aio operation may complete after the query that issued it was
  cancelled. Each in-flight operation owns its buffer through a shared state that the callback releases;
  cancellation never frees buffers of in-flight operations. `rados_aio_cancel` is used where the linked Ceph
  version provides it (checked at load time).
- **`CMakeLists.txt`.** The comment "The main clickhouse binary does not use dlopen" is updated; the
  `--no-export-dynamic` flag stays, which is what keeps librados on its own allocator.
- **Version skew.** A minimum tested Ceph release is fixed in P1 (initially Reef, 18.2). At load time, the
  presence of every required symbol is checked, and the disk fails to start with a clear exception listing missing
  ones.

Alternative considered: an out-of-process RADOS sidecar (local RPC over a Unix socket or shared memory). It
removes every in-process concern above and works with all builds, at the cost of one extra copy and a daemon to
operate. It is the fallback if P1 shows the in-process integration to be unstable; RGW S3 remains available
for unsupported builds in any case.

### 4.3 Pools

Two pools, as is standard for Ceph services:

- **meta pool** (replicated, never erasure-coded): part manifests, blobset journals (section 5.6), catalog
  snapshots. Small objects; manifests and journals use omap, which replicated pools support.
- **data pool** (replicated or erasure-coded): part file data. Every object is written once with
  `rados_write_full`, never partially overwritten or appended, so erasure-coded pools work without
  `allow_ec_overwrites`. The data pool does not use omap.

### 4.4 Object layout and striping

RADOS objects have a size limit (`osd_max_object_size`, 128 MiB by default), a per-write limit
(`osd_max_write_size`, 90 MiB by default), and perform best at a few MiB. One logical object (one `StoredObject`)
is striped over several RADOS objects:

- `<key>.<n>` for `n >= 1` — stripes 1..N-1, each written with one `rados_write_full` of at most `stripe_size`
  (default 4 MiB, must be below `osd_max_write_size`).
- `<key>` — the head object: stripe 0 plus xattrs `ch.size`, `ch.stripe`, `ch.count`.

The head is written last, after all other stripes completed, as one compound `rados_write_op`:
`rados_write_op_create` (`LIBRADOS_CREATE_EXCLUSIVE`), `rados_write_op_write_full`,
`rados_write_op_setxattr` × 3. An object either has a complete head or no head, so there is no "incomplete
object" state. Stripes without a head are orphans and are removed by garbage collection (section 5.6).

Reads map an offset range to stripes and issue parallel `rados_aio_read` calls. Removal deletes all stripes
(head last). `libradosstriper` is not used: it is effectively unmaintained and its per-object locking adds round
trips not needed for immutable objects.

### 4.5 Small files

A wide part has 2–3 files per column plus `checksums.txt`, `columns.txt`, `count.txt`, marks, and indices.
Mitigations, in order of preference:

1. Packed part storage (`DataPartStorageOnDiskPacked`, one `data.packed` archive per part,
   `max_bytes_to_buffer_for_packed_part`) for small and medium parts. Projections are stored outside the
   archive, so a part with projections has more objects.
2. Compact parts for fresh inserts (`min_bytes_for_wide_part`, `min_rows_for_wide_part`).
3. Large wide parts keep one object per file; those files are large, so striping applies.

Packed parts buffer the whole part in memory; the number of parts written concurrently by one insert is bounded
by the number of partitions × buckets touched (section 7.1), which is why the default `bucket_count` is low.

### 4.6 Listing

RADOS has no ordered prefix listing. Listing enumerates placement groups; a namespace is a filter, not a
partition, so listing one namespace still walks every PG of the pool. Therefore:

- `supportsPrefixListing` and `supportsDelimitedListing` keep their default `false`. `listObjects` / `iterate` are
  only used by the pool-wide orphan scan (section 5.6) and `clickhouse disks`.
- The orphan scan is one pool-wide scan for all tables (`LIBRADOS_ALL_NSPACES`), parallelized over PG slices with
  `rados_object_list_slice`, not a scan per table.
- Metadata types that rely on listing (`plain`, `plain_rewritable`) are not supported with `rados`. Supported:
  `local` (for plain `MergeTree` / `ReplicatedMergeTree` on RADOS) and the shared catalog.

### 4.7 Timeouts, errors, full pool

- librados blocks indefinitely on an inactive PG or a full pool unless timeouts are set. The disk setting
  `op_timeout_ms` is applied through `rados_conf_set` as `rados_osd_op_timeout` and `rados_mon_op_timeout`; a timed
  out operation raises a retryable network exception.
- `-ENOSPC` / `-EDQUOT` map to `NOT_ENOUGH_SPACE`. A pool quota is the way to cap a cluster's usage.
- Inserts are rejected early when the pool's used ratio (`rados_ioctx_pool_stat`, polled in the background)
  exceeds a disk setting `max_pool_used_ratio`, so that merges, which need temporary headroom, can still finish.

### 4.8 Configuration

```xml
<storage_configuration>
    <disks>
        <ceph>
            <type>object_storage</type>
            <object_storage_type>rados</object_storage_type>
            <metadata_type>local</metadata_type>
            <ceph_conf>/etc/ceph/ceph.conf</ceph_conf>  <!-- or <mon_host> -->
            <client_name>client.clickhouse-query</client_name>
            <keyring>/etc/ceph/ceph.client.clickhouse-query.keyring</keyring>
            <data_pool>clickhouse-data</data_pool>
            <meta_pool>clickhouse-meta</meta_pool>
            <namespace_prefix>prod</namespace_prefix>
            <stripe_size>4194304</stripe_size>
            <max_inflight_ops>64</max_inflight_ops>
            <op_timeout_ms>30000</op_timeout_ms>
            <max_pool_used_ratio>0.85</max_pool_used_ratio>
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

One `rados_t` cluster handle per disk (thread-safe, multiplexes connections); one `rados_ioctx_t` per
(pool, namespace).

### 4.9 Other `IObjectStorage` details

- `getType` → `Rados`; `isRemote` → `true`; `supportsCache` → `true`.
- `getObjectMetadata`: `ch.size` xattr; the etag is the object version taken from the completion of the read
  (`rados_aio_get_version`), not from `rados_get_last_version`, which is per-`ioctx` state and is racy with a
  shared `ioctx`. `supportsObjectGenerationComparison` keeps its default (`true`).
- `createKeyGenerator`: random keys, to spread objects over PGs. For catalog tables, keys are
  `<blobset_uuid>/<random>` (section 5.6).
- Throttling: the existing remote read/write throttlers and `IOSchedulingSettings`.
- Profile events: `RadosReadRequests`, `RadosWriteRequests`, `RadosRemoveRequests`, `RadosReadBytes`,
  `RadosWriteBytes`, `RadosRequestErrors`, `RadosRequestMicroseconds`, `RadosTimeouts`.

### 4.10 Security

cephx users per role, with capabilities restricted to the ClickHouse pools:

| Role | data pool | meta pool | Notes |
|------|-----------|-----------|-------|
| query/insert node | read, write | read, write | writes new blobs, manifests, journals; never deletes |
| merge node | read, write | read, write | same as query node |
| GC leader (on merge nodes) | read, write, delete | read, write, delete | the only role that deletes |

RADOS caps cannot separate "write" from "delete" for an object (`w` covers both), so the separation is
enforced by using a distinct cephx user (and keyring) for the GC process, and by the code never deleting
outside garbage collection. Namespaces are per table (`<namespace_prefix>/<table_uuid>`), which allows
per-tenant caps (`namespace=` in `osd` caps) when tables belong to different tenants.

### 4.11 What G1 alone delivers

A `rados` disk usable by plain `MergeTree` and by `ReplicatedMergeTree` with full copies per replica (no
zero-copy). Useful on its own, and the RADOS backend of the catalog engine.

## 5. Shared part catalog and the `SharedCatalogMergeTree` engine

### 5.1 Engine

A new engine family `SharedCatalogMergeTree` (`Replacing`, `Aggregating`, `Summing`, `Collapsing`,
`VersionedCollapsing` variants via the same `MergingParams`), derived from `MergeTreeData`. It reuses everything
below the part level (readers, writers, `MergeTask`, `MutateTask`, indices, projections) and replaces the
part-set management of `ReplicatedMergeTree`:

| Concern            | `ReplicatedMergeTree`                    | `SharedCatalogMergeTree`                       |
|--------------------|-------------------------------------------|------------------------------------------------|
| Set of parts       | per replica, in local metadata + Keeper   | one global catalog, ordered by a catalog log   |
| Data copies        | one per replica (or zero-copy)            | exactly one, in object storage                 |
| Replication        | replication log + fetches                 | none: nodes apply the catalog log              |
| Merges, mutations  | each replica executes log entries         | executed once, committed atomically            |
| Durability         | number of replicas                        | object storage (Ceph replication or EC)        |

Databases containing such tables must be `Replicated` (section 5.10).

### 5.2 Keeper layout

```
/clickhouse/scmt/tables/<table_uuid>/
    metadata              -- CREATE query; version bumped by every ALTER
    layout_version        -- bumped only by ALTERs that require data conversion (section 9.2)
    log/<epoch>/entry-<seq>    -- the catalog log (section 5.4)
    log_epoch             -- current log epoch
    snapshot              -- pointer to the latest catalog snapshot object in the meta pool and its log position
    parts/<part_uuid>     -- existence record of each active part (for commit checks), small
    fences/<partition_id> -- bumped by DROP/REPLACE PARTITION of that partition (section 5.5)
    truncate_fence        -- bumped by TRUNCATE and table-wide drops
    dedup/<partition_id>/<hash>  -- insert deduplication (section 5.9)
    readers/<node_id>     -- reader positions (section 5.7)
    bucket_map            -- see section 7
    merges/queue/<id>, merges/workers/<node_id>  -- see section 8
/clickhouse/scmt/blobsets/<blobset_uuid>   -- cluster-wide, see section 5.6
    owner, state, refs/<part_uuid>
```

### 5.3 Parts, manifests, and part storage

A **part manifest** is immutable once committed and contains everything needed to load a part with one read
operation: the file list with blob keys and sizes (what `DiskObjectStorageMetadata` stores per file today), the
contents of `columns.txt`, `checksums.txt`, `count.txt`, the minmax index, `ttl.txt`, `serialization.json`,
`metadata_version.txt`, the default compression codec, and the list of projections with their own file lists. It
does not contain the part name, so a part can be committed under a name decided at commit time (section 5.4).

The manifest is accessed through an interface `IPartManifestStore` with two layouts:

- **RADOS (meta pool, omap):** object `manifests/<part_uuid>`. The omap holds one key per file
  (`f/<file name>` → blob key, size) and one key per projection file (`p/<projection>/<file name>`); the small part
  files (`columns.txt`, `checksums.txt`, …) are stored as omap values `s/<file name>`, and the key `h` holds the format
  version and checksum (an ordinary key rather than the omap header, which the C API may not expose). The writer
  builds it with one `rados_write_op` (`rados_write_op_create` exclusive + `rados_write_op_omap_set2`), and a reader loads it with one
  `rados_read_op_omap_get_vals2` (paginated for parts with very many files). Omap also allows reading a single
  entry (`rados_read_op_omap_get_vals_by_keys2`), useful for loading only `columns.txt` and `checksums.txt` of parts
  in buckets the node does not serve. The exact C API symbols are verified against the minimum Ceph release in P1R. The meta pool is replicated, so omap is available; the data pool, which may be
  erasure-coded, never uses omap.
- **S3 / MinIO / `local_blob_storage`:** one plain object `manifests/<part_uuid>` with the same content serialized
  as a single binary document. This is the layout used in P1, before the RADOS track lands.

The catalog log entry for an added part carries what the merge scheduler and query planning need without reading
the manifest: part UUID, partition ID, bucket, block range, level, data version, metadata version, rows, bytes,
TTL min/max infos, projection names, creation time, and the manifest checksum. This is about 400–500 bytes per
part.

Part storage is implemented at the `IDataPartStorage` level, not as an `IMetadataStorage`:
`IMetadataStorage` models a filesystem (directories, `moveDirectory`, `createHardLink`, `replaceFile`; about 85
virtual methods in `IMetadataStorage.h`), and `MergeTreeData` discovers parts by scanning disks (`loadDataParts`)
and deletes outdated parts itself (`grabOldParts`). The new pieces:

- `DataPartStorageFromManifest` (a new `MergeTreeDataPartStorageType`): reads part files through the manifest and
  the object storage directly. A writer variant accumulates the manifest while writing blobs into the attempt's
  blobset; "renaming" a temporary part to its final name is a no-op because nothing in storage depends on the name.
- `SharedCatalogMergeTree::loadDataParts` builds the part set from the catalog (snapshot + log), not from disks.
- Local cleanup of outdated parts (`grabOldParts`, `clearOldPartsFromFilesystem`) and of temporary directories is
  disabled for the engine; garbage collection (section 5.6) replaces it.
- `format_version.txt` moves into the `metadata` node.
- `DETACH PART` / `ATTACH PART` become catalog operations: a detached part is a catalog record in state
  `detached` that still references its blobset, so it is not garbage-collected.

This is the largest piece of work in the catalog phase (P1).

### 5.4 Catalog log and block numbers

All changes to the catalog are entries of a totally ordered **catalog log**: sequential Keeper nodes
`log/<epoch>/entry-<seq>`, appended in the same `multi` as the commit checks. Entry types: `ADD_PARTS`,
`REPLACE_PARTS` (merge or mutation result), `DROP_RANGE` (tombstone), `MUTATION`, `ALTER_METADATA`,
`DETACH`, `ATTACH`.

The **catalog version** of a node is the position `(epoch, seq)` of the last applied entry. Every node applies the
same entries in the same order, so all views are prefixes of one history. Nodes learn about new entries through a
watch on `log/<epoch>`. Catalog snapshots (state at a position, written by the GC leader to the meta pool, pointed
to by `snapshot`) bound startup time: a node loads the snapshot, then applies the log from the snapshot position.
Log entries older than both the latest snapshot and the minimum reader position (section 5.7) are deleted.

**Block numbers are commit positions.** A part's block number is `epoch << 32 | seq` of the log entry that added
it, which Keeper assigns atomically when the `multi` succeeds. The committing node learns it from the `multi`
response; other nodes from the log. Consequences:

- There are no in-flight block numbers, so an insert can never land inside a range that was already merged, and
  merge selection needs no committing-blocks check (unlike `ReplicatedMergeTree`, which allocates numbers through
  `EphemeralLockInZooKeeper` before commit and must avoid in-flight numbers in its merge predicate).
- There is no shared counter to compare-and-set, so concurrent inserts from many nodes do not retry against each
  other.
- A mutation's version is the position of its `MUTATION` entry: it applies to every part whose data version is
  lower, in every partition, without allocating per-partition numbers.

The sequence counter of a Keeper parent is 32-bit. When it passes 2^31 − 2^20, the next commit creates
`log/<epoch + 1>` and updates `log_epoch`; block numbers keep increasing because the epoch is their high part.

### 5.5 Commit protocols

All commits are one Keeper `multi`. "Fences" are the only cross-operation conflict checks; inserts never bump
anything that merges check, so continuous inserts do not abort merges.

**Insert.** All parts produced by one `INSERT` (one per partition, where the partition includes the bucket,
section 7.1) are committed in one `multi`, so an insert is atomic:

1. `create` the dedup node(s) (fails → duplicate insert; the attempt's blobset is abandoned);
2. `check` `layout_version` equals the version the parts were written with (fails → rewrite the parts with the
   new structure and retry; rare);
3. `create parts/<part_uuid>` for every part;
4. for the attempt's blobset: `set state = committed` with the version read at attempt start, and `create
   refs/<part_uuid>` (section 5.6);
5. `create` the `ADD_PARTS` log entry.

A Keeper `multi` has a request size limit (`max_request_size`); an insert touching very many partitions is split
into several commits, and is then not atomic. A setting `max_partitions_per_insert_block` already bounds this.

**Merge / mutation result.**

1. `remove parts/<uuid>` of every source part (fails if another merge or a drop already removed it);
2. `check fences/<partition_id>` and `truncate_fence` versions recorded in the assignment;
3. `check layout_version` recorded in the assignment;
4. blobset `state = committed` + `refs/<new_part_uuid>`; for mutations, also `create refs/<new_part_uuid>` on every
   source blobset whose files the new part reuses (section 5.6);
5. `remove` the assignment;
6. `create` the `REPLACE_PARTS` log entry.

**Drop / replace / truncate.** `DROP PARTITION`, `REPLACE PARTITION`, `TRUNCATE`, and TTL drops of whole parts
commit a `DROP_RANGE` tombstone, bump the affected `fences/<partition_id>` (or `truncate_fence`), and do **not**
remove the `parts/` records in the same `multi`: a table-wide drop would otherwise be a multi-megabyte request.
Records and blobset references are removed asynchronously by the GC leader in small batches. Because a merge
checks the fence, it cannot commit sources that a tombstone already dropped, even while their records still exist.

**Defense in depth.** When applying a `REPLACE_PARTS` entry, every node verifies that all source parts are active
in its view; a violation is a `LOGICAL_ERROR` exception and the entry is skipped identically on all nodes.

### 5.6 Blobsets: shared blobs and garbage collection

Blobs are shared between parts: `MutateTask` hardlinks files of columns it does not change
(`src/Storages/MergeTree/MutateTask.cpp`), `ATTACH PARTITION FROM` / `REPLACE PARTITION FROM` share parts across
tables, and `DETACH` keeps blobs alive. So blob lifetime needs reachability, tracked at the granularity of a
**blobset**: the set of blobs written by one write attempt (one insert, merge, or mutation execution).

- An attempt starts by creating `/clickhouse/scmt/blobsets/<uuid>` with `owner = <node_id, attempt id>`,
  `state = writing`, and a heartbeat (the node's `mtime`, refreshed while writing). This is the **intent**: it
  exists before any blob of the attempt is written.
- Every blob key of the attempt is `<blobset_uuid>/<random>`. Before writing a blob, the writer records its key in
  the blobset journal `journals/<blobset_uuid>` in the meta pool: on RADOS, one omap key per blob
  (`rados_write_op_omap_set2`, batched per in-flight window), which needs no read-modify-write and tolerates
  concurrent writers of the same attempt; on S3, a journal object rewritten on each part finalization.
- A part references every blobset holding one of its files: `blobsets/<uuid>/refs/<part_uuid>`, created in the
  part's commit (section 5.5).
- A blobset is deleted when it is `committed` and has no `refs`, or when it is `abandoned`.

**Garbage collection** is done by the GC leader (leader election among merge nodes):

1. **Removed parts.** For each `REPLACE_PARTS` / `DROP_RANGE` entry older than the minimum reader position
   (section 5.7) and older than `old_parts_lifetime` measured with Keeper time (the `ctime` of the log entry
   compared to the `ctime` of a node the GC leader creates for the purpose, never the local clock): remove the
   parts' `parts/` records (if still present) and their `refs` in all blobsets, then delete their manifests.
2. **Unreferenced blobsets.** A `committed` blobset with no `refs`: `set state = deleting` (versioned), delete its
   blobs from the journal, the journal, then the node.
3. **Abandoned attempts.** A `writing` blobset whose owner node is not live (no `readers/<node_id>`) or whose
   heartbeat is older than `blobset_heartbeat_timeout`: `set state = abandoned` **with the version last read**.
   The owner's commit sets `state = committed` with the version it read at start, so exactly one of the two
   succeeds. If GC wins, the attempt can never commit, and GC deletes its blobs. No time reasoning is needed for
   safety; the heartbeat only bounds how long garbage lives.
4. **Orphan scan (backstop).** A periodic pool-wide scan (section 4.6) deletes any blob whose key prefix names a
   blobset that no longer exists in Keeper. This is safe without timestamps: the blobset node is created before
   its first blob, and UUIDs are never reused, so a blob whose blobset node is gone can never be committed. It
   catches blobs written by a paused "zombie" writer after GC abandoned its attempt.

Trade-off of blobset granularity: a mutated part keeps its source blobset alive, including files of columns it
rewrote, until no part references that blobset. Merges eventually rewrite all data into new blobsets, so this space
overhead is temporary; `system.scmt_blobsets` shows it.

### 5.7 Reader positions and safe deletion

`readers/<node_id>` (ephemeral) contains the oldest catalog position and the oldest bucket-map epoch still used by
any running query on the node.

- A node creates `readers/<node_id>` **before** loading the catalog, with the position it will start from (the
  snapshot position), so a starting node is always counted.
- A query pins the node's current catalog version, which is never lower than the published position. The published
  position advances as old queries finish.
- If the Keeper session is lost, the ephemeral node disappears and GC may proceed without this node. Therefore, on
  session loss the node stops accepting queries for the table, and cancels its running queries after
  `session_loss_query_grace` (which must be well below `old_parts_lifetime`). It rejoins by recreating
  `readers/<node_id>` and reloading the catalog.
- A blob not found on read raises a retryable exception (`ABORTED`-like), never marks the part broken.

### 5.8 Read path and consistency

A query uses the catalog version pinned at its start. Primary key analysis, skip indices, and the filesystem
cache work as today. Every node keeps the whole catalog **index** (log entries: names, ranges, sizes) of every
table in memory, but loads manifests (and marks, primary indexes) only for the buckets it serves, lazily.

Read-your-writes across nodes: the client may pass the catalog version returned by an insert (a new setting
`scmt_min_catalog_version`, also forwarded by the initiator to shards); a node waits until it has applied that
version before reading.

### 5.9 Deduplication

- Path: `dedup/<partition_id>/<hash>`; the partition ID includes the bucket.
- Window: the GC leader keeps the last `replicated_deduplication_window` hashes per partition and the hashes
  younger than `replicated_deduplication_window_seconds`, like `ReplicatedMergeTree`.
- Async inserts: each flushed part carries the hashes of its sub-inserts; the commit creates one dedup node per
  hash. On conflict, the duplicated sub-inserts are filtered out and the part is rewritten and retried, as in the
  existing async insert deduplication of `ReplicatedMergeTree`.

### 5.10 DDL, dictionaries, functions

Stateless query nodes and merge nodes need the same table definitions, user-defined functions, dictionaries used
in `DEFAULT` / `TTL` expressions, and named collections.

- Databases with `SharedCatalogMergeTree` tables must be `Replicated`; the table UUID is stable across nodes.
  Merge nodes are replicas of these databases (section 8.1).
- UDFs use the Keeper-backed storage (`user_defined_zookeeper_path`); named collections use Keeper storage;
  dictionaries are created by DDL in `Replicated` databases.
- `DROP TABLE` marks the table dropped in Keeper; after `database_atomic_delay_before_drop_table_sec` the GC
  leader removes all `refs` of its parts, which frees blobsets not shared with other tables, then the table's
  Keeper subtree. `UNDROP` works until then.

### 5.11 System tables and logs

- `system.parts` shows catalog parts of the buckets the node serves, plus a column `bucket`; a setting shows all.
- `system.part_log` entries are written by the node that performed the operation (a merge node for merges).
- New: `system.scmt_catalog` (log position, snapshot, lag), `system.scmt_blobsets`, `system.merge_assignments`,
  `system.bucket_map`.

### 5.12 Backup

`BACKUP TABLE` records the catalog at a position, and creates a `refs/backup-<id>` on every blobset referenced at
that position, so GC keeps them while the backup copies blobs (or, for an "in-place" backup within the same Ceph
cluster, permanently until the backup is deleted). `RESTORE` creates new parts in a new table referencing either
copied blobsets or, in place, the same blobsets.

## 6. Keeper sizing

- Catalog index entries are ~400–500 bytes; with packed small parts and the merge policy keeping parts per
  partition bounded, 1 million active parts per Keeper cluster is ~500 MB of log/snapshot data in Keeper memory
  plus `parts/` records (~150 bytes each).
- Commit rate = inserts (one per `INSERT`, independent of the bucket count because all parts of an insert are one
  `multi`) + merges + mutations. Each commit is several Keeper operations, so this is measured in P1: Keeper
  operations per second and memory at the target part count and insert rate.
- Fallback if one Keeper cluster is not enough: assign tables to several Keeper clusters (the table's Keeper path
  can already name an auxiliary ZooKeeper).

## 7. G2 — Elastic shards

### 7.1 Buckets as part of the partition key

`bucket_count` is set at `CREATE TABLE` (default **16**; 1 for small tables; a power of two). The engine appends
an implicit last component `_bucket = sipHash64(<sharding key>) % bucket_count` to the partition key. For a tuple
partition key the partition ID is the components joined by `-` (for example `202612-5`), so:

- block numbers, part naming, `ActiveDataPartSet`, and "merges never cross buckets" work with existing code, because
  every bucket is a distinct partition;
- partition pruning prunes buckets: a filter on the sharding key with a constant or `IN` list reads only the
  matching buckets (the evaluation is shared with `optimize_skip_unused_shards`);
- `parts_to_delay_insert` / `parts_to_throw_insert` apply per bucket.

User-level partition commands (`DROP PARTITION 202612`, `system.parts.partition`) refer to the user partition
value; the engine expands them to all bucket partitions and commits one tombstone with one fence bump per bucket
partition.

Cost: an insert produces up to `min(bucket_count, distinct sharding-key hashes)` parts per user partition, and the
minimum part count is `bucket_count × partitions`. The default 16 keeps this moderate; 256 would be too expensive
for objects, Keeper, and the packed-part memory buffer.

### 7.2 Alternative to benchmark first: logical key ranges

Before implementing physical buckets, P4 benchmarks a baseline: `bucket_count = 1`, the sharding hash as the
primary-key prefix, and each shard reading a hash range with the `range` filter of `parallel_replicas_custom_key`.
It has no part multiplication and no fixed bucket count, but loses sort-order locality for the rest of the key.
Physical buckets are kept only if they win on the target workloads. The catalog design supports both (a table with
`bucket_count = 1` is the logical variant).

### 7.3 Bucket map

`bucket_map` (per table, or shared by tables with the same `bucket_count` so that co-located joins work) contains
`epoch` and an array `bucket → shard`. A shard is a named group of nodes; replicas in a shard serve the same
buckets. Every node knows the whole map.

### 7.4 Distributed queries

The initiator reads the map at `epoch`, sends to each shard the explicit list of buckets to read and its pinned
catalog version, and each shard applies the bucket list as a partition filter. Because the bucket list comes from
one map snapshot and every node applies the same catalog log, **each bucket is read exactly once, even if the map
changes during the query**. The map decides only which node does the work and whose cache is warm. The initiator
can re-route the buckets of an unavailable shard to another one, with cold cache reads.

### 7.5 Rebalancing

`SYSTEM REBALANCE TABLE t` / `SYSTEM REBALANCE CLUSTER c` with a target list of shards:

1. Compute a new map moving the minimal number of buckets (each shard gets `bucket_count / shards` ± 1).
2. **Prepare (mandatory):** destination nodes load manifests, marks, and primary indexes of the moved buckets, and
   report readiness in Keeper.
3. **Warm-up (optional, `rebalance_warmup = 1`):** destination nodes load hot columns into the filesystem cache.
4. Commit the new map with `epoch + 1`.
5. Old owners drop the in-memory state and caches of buckets they no longer serve once their published bucket-map
   epoch (section 5.7) passes `epoch + 1`.

No data is copied or rewritten. Adding a shard: start the nodes, then rebalance. Removing a shard: rebalance away
from it, wait until the minimum bucket-map epoch over `readers/*` is at least the new epoch, then stop the nodes.
Inserts are unaffected because any node may insert into any bucket.

Changing `bucket_count` requires rewriting the table. A future option is bucket splitting (`b` of `2^k` becomes
`b` and `b + 2^k`) by a splitting merge that produces two output parts, which `MergeTask` does not support today;
out of scope.

## 8. G3 — Merge service

### 8.1 Merge nodes are a server role

A merge node is a regular `clickhouse-server` with `<merge_worker>1</merge_worker>`:

- no client query endpoints (only the interserver port and health checks), not part of any bucket map;
- a replica of the `Replicated` databases, so it gets DDL, dictionaries, UDFs, named collections, and
  configuration through the normal paths, and has the full table objects needed by `MergeTask` / `MutateTask`
  (settings, `MergingParams`, codecs, TTL and skip-index expressions, projections);
- reads source parts without the filesystem cache, writes results through the same part storage as inserts.

Query nodes run tables with `merges_executor = 'service'` and never select or execute merges. With
`merges_executor = 'local'` (single-node and test deployments) the same scheduler and worker code runs inside the
server. A separate lightweight binary can be considered later if the server role proves too heavy.

### 8.2 Scheduler

One active scheduler (leader election among merge nodes). For every partition (including bucket) it runs the
existing selectors from `src/Storages/MergeTree/Compaction/` over `PartProperties` built from the catalog index, with
a parts collector and merge predicate for the catalog. The predicate forbids merging parts across a pending
mutation version, as `ReplicatedMergeTree` does. It writes assignments to `merges/queue/<id>`: type (`MERGE`,
`MUTATE`, `TTL`), source part UUIDs, the fence and `layout_version` versions observed, priority, estimated size.

### 8.3 Leases

A worker claims an assignment by writing `owner = <node_id, attempt uuid>` into it (versioned `set`) and heartbeats
in `merges/workers/<node_id>` (persistent node, `mtime` refreshed). Leases are not ephemeral nodes: a brief Keeper
session loss must not invalidate hours of merge work. The scheduler reassigns an assignment whose owner's
heartbeat is older than `merge_lease_timeout`. Reassignment does not need to stop the old owner: the commit
protocol (section 5.5) lets at most one of the attempts commit, because each removes the same source records; the
loser's blobset is abandoned and collected.

### 8.4 Failure handling

- Worker crash: heartbeat stops; reassignment after `merge_lease_timeout`; the crashed attempt's blobset is
  abandoned by GC (section 5.6).
- Scheduler failover: assignments are durable in Keeper; the new leader resumes.
- Poison assignments: exponential backoff per assignment; `system.merge_assignments` shows the last exception; the
  partition is excluded after `max_merge_attempts`.

### 8.5 Scheduling and scaling

- Small merges first per partition (they reduce part count fastest); large merges limited by per-worker memory and
  size budgets.
- `parts_to_delay_insert` / `parts_to_throw_insert` are evaluated on the catalog index, which every node has
  (section 5.8).
- The metric `MergeQueueDepth` (and the bytes of pending merges) is the autoscaling signal for merge nodes.

## 9. Mutations and `ALTER`

These are designed now because they shape the catalog schema and commit checks; they ship in the same phase as the
merge service (P2), since a merge service that cannot coexist with `ALTER` is not deployable.

### 9.1 Mutations

`ALTER ... UPDATE/DELETE`, `MATERIALIZE ...`: commit a `MUTATION` log entry; its position is the mutation version.
The scheduler creates `MUTATE` assignments for parts with a lower data version, executed with `MutateTask`. The
result reuses unchanged files of the source part (references to its blobsets, section 5.6). Lightweight deletes and
patch parts are applied by merges as today.

### 9.2 `ALTER`

- Every `ALTER` sets `metadata` (new version) and commits an `ALTER_METADATA` entry; part records carry the
  metadata version they were written with.
- `ALTER`s that need data conversion (type changes, dropping/adding columns with materialization) also bump
  `layout_version` and commit a `MUTATION` entry for the conversion.
- Insert and merge commits check `layout_version` (section 5.5): a part written with an older layout cannot be
  committed after a converting `ALTER`, because it would have a higher block number than the conversion mutation
  and would never be converted.
- Metadata-only `ALTER`s (comments, `MODIFY TTL` without materialization, settings) do not bump `layout_version`
  and do not abort inserts or merges.

## 10. Verification strategy

- **Protocol model.** Before code (P0), a model of the catalog log, commits, fences, blobsets, reader positions,
  and GC (TLA+ or P), checked for: no lost rows, no duplicated rows, no blob deleted while reachable or readable, no
  commit after abandonment.
- **Fault injection.** `ZooKeeperWithFaultInjection` on all catalog paths; failpoints between blob writes,
  manifest write, and commit; Keeper session expiry during commit (the `multi` may have succeeded: commits are
  idempotent by blobset state and part UUID, and the node resolves the outcome by reading the log).
- **Stateless tests.** The existing suite through `--replace-replicated-with-shared` /
  `--replace-non-replicated-with-shared`, with an allow-list of unsupported features.
- **Object storage conformance suite.** One gtest-free functional suite (`clickhouse disks` + `.sh` tests) run
  against `s3` (MinIO), `local_blob_storage`, and `rados`.
- **Integration tests** (few, module-scoped clusters): multi-node correctness under kill -9, Keeper session loss,
  rebalancing under load, merge service failover. Ceph tests use MicroCeph or a `cephadm` single-host cluster
  (the `quay.io/ceph/demo` image is to be verified as maintained before use).

## 11. Phased plan

| Phase | Content | Depends on | Exit criteria |
|-------|---------|------------|---------------|
| P0 | Protocol specification and model: catalog log, block numbers, commits, fences, blobsets, reader positions, GC, mutation and `ALTER` fences; catalog schema final for mutations/`ALTER` | — | model checked for the invariants in section 10; fault-injection test plan written; decisions D1–D5 signed off |
| P1 | `SharedCatalogMergeTree` on S3/MinIO and `local_blob_storage`, multi-node from the start: catalog log + snapshots, `DataPartStorageFromManifest`, inserts with dedup, reads with pinned versions, blobsets and GC, in-process merges (`merges_executor = 'local'`), `Replicated` database integration | P0 | stateless suite passes through `--replace-*-with-shared` (allow-list); 3-node test with concurrent inserts/selects/merges, kill -9 and Keeper session loss: no lost/duplicated rows; GC under a query longer than `old_parts_lifetime` does not break it; Keeper ops/s and memory measured at the target part count |
| P1R (parallel) | `RadosObjectStorage`: `dlopen` C API, striping, two pools, timeouts, full-pool handling, cephx roles | — | conformance suite passes on `rados`; `MergeTree` / `ReplicatedMergeTree` (full copies) smoke tests on a `rados` disk; full-pool and OSD-timeout tests; erasure-coded data pool test; throughput vs RGW S3 benchmark |
| P2 | Merge service: `merge_worker` role, scheduler, assignments, persistent leases, merge and mutation commits, mutation and `ALTER` support including `layout_version` | P1 | kill -9 of workers and scheduler under load: part count stays bounded, no lost/duplicated rows; **continuous inserts into one partition while a merge longer than 10 minutes commits**; `ALTER` (converting and metadata-only) during merges; mutation stateless tests pass |
| P3 | Catalog on RADOS: run P1/P2 test suites with `rados` | P1, P1R | the same exit criteria as P1/P2 on Ceph |
| P4 | G2: benchmark logical key ranges vs physical buckets (section 7.2); then implicit `_bucket` partition component, bucket map, distributed reads with bucket lists, `SYSTEM REBALANCE` | P1 | benchmark report and decision; rebalance 2 → 4 → 3 shards under continuous insert+select load with exact results; shard removal waits for old-epoch queries |
| P5 | Remaining features: projections, TTL, lightweight deletes / patch parts in the service, `DETACH`/`ATTACH`, `REPLACE PARTITION FROM`, backup/restore | P2 | corresponding stateless tests pass |
| P6 | Operations: system tables, metrics, runbook, autoscaling signal | P2 | runbook reviewed |

P1R runs in parallel with P0–P2. P4 and P2 are independent once P1 is done.

## 12. Decisions requested from reviewers

- D1: librados C API loaded with `dlopen` for glibc builds (section 4.2); out-of-process sidecar as the fallback
  if P1R shows instability.
- D2: a new engine with a shared catalog log (section 5) instead of extending `ReplicatedMergeTree` + zero-copy.
- D3: buckets as an implicit partition-key component, default `bucket_count = 16`, decided after the benchmark
  against logical key ranges (section 7).
- D4: merge nodes as a `clickhouse-server` role (section 8.1).
- D5: blob sharing tracked by blobset references (section 5.6), instead of forbidding sharing (which would make
  every mutation copy the whole part).

## 13. Changes from revision 1

- Merge commits no longer check a version that inserts bump; fences are bumped only by drop/replace/truncate and
  converting `ALTER`s (5.5).
- Block numbers are catalog log positions, assigned at commit; no in-flight numbers (5.4).
- The bucket is part of the partition ID, so `MergeTreeData` part-set logic works unchanged (7.1).
- Time-based orphan deletion replaced by blobset intents with versioned state transitions (5.6).
- Blob sharing (mutations, `REPLACE PARTITION FROM`, detached parts) handled by blobset references (5.6).
- A totally ordered catalog log defines catalog versions; reader positions are published before loading; session
  loss and missing blobs are specified (5.4, 5.7).
- `dlopen` build matrix, allocator, thread, and cancellation rules (4.2).
- Default `bucket_count` lowered from 256 to 16; all parts of an insert committed in one `multi`; insert-side bucket
  grouping removed (5.5, 7.1).
- Manifests carry all small part files; catalog entries carry `PartProperties` fields; part storage implemented at
  `IDataPartStorage` level (5.3).
- Manifests and blobset journals live in a separate replicated meta pool and use omap there (the meta pool is never
  erasure-coded); a plain-object manifest layout exists for S3. The data pool uses no omap, and data is written only
  with `rados_write_full`, so the data pool can be erasure-coded (4.3, 4.4, 5.3).
- Tombstones for drops; asynchronous record deletion (5.5).
- Metadata and layout versions in all commits (5.5, 9).
- DDL distribution through `Replicated` databases (5.10); pool-wide sliced orphan scan (4.6); explicit librados
  timeouts and buffer lifetime (4.2, 4.7); mandatory rebalance preparation and epoch tracking (7.5); persistent
  leases (8.3); dedup path, window, and async inserts (5.9); security, quotas, backup, system tables, verification
  (4.10, 4.7, 5.11, 5.12, 10).
- Wrong claims fixed: no `rados_plain`; object versions from completions, not `rados_get_last_version`;
  `supportsObjectGenerationComparison` default; static-linking description; namespace listing cost.
- Phase plan: protocol P0 first; catalog developed on S3/MinIO with RADOS as a parallel track; P2/P3 of revision 1
  merged into P1; merge nodes as a server role; mutation and `ALTER` fences moved into the merge-service phase;
  logical-range baseline before physical buckets; tightened exit criteria.
