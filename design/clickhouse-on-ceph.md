# ClickHouse on Ceph: native RADOS storage, elastic shards, and an external merge service

Status: draft, revision 8, 2026-12-01. Target: private fork (no upstream compatibility constraints).

Revisions 2–5 incorporate the reviews of revisions 1–4; revision 6 fills the gaps found while writing the project
plan (`design/clickhouse-on-ceph-plan.md`); revision 7 applies the protocol specification
(`design/clickhouse-on-ceph-protocol.md`, work item `P0.1`), which freezes the Keeper layout and lists every Keeper
`multi` with its operations and checks; revision 8 applies the Keeper capacity prototype (`P0.9`). Where the design and
the specification differ, the specification is normative. Section 13 lists the changes, the open items left for P0, and
the items to be verified.

## 1. Goals and non-goals

Goals:

1. **G1 — Native RADOS storage.** Part files are written to and read from Ceph through librados, without RGW.
   The delivered system needs no S3 service: all access to part data, manifests, and the catalog's objects in
   shared storage (journals, snapshots, GC state) goes directly to the Ceph data and meta pools through librados
   (section 4.3). Query nodes read, insert and merge nodes also write, and only the GC leader on a merge node
   deletes (section 4.10). The `s3` and `local_blob_storage` backends stay supported, as an option and for tests
   (plan item `P6.7`).
2. **G2 — Elastic shards.** The number of shards can be increased or decreased online, without copying table data.
3. **G3 — Compaction as a service.** Merges and mutations run on dedicated nodes, independently scalable, instead
   of inside the query-serving nodes.

Non-goals for the first iterations: cross-datacenter Ceph, `MergeTreeTransaction`, upstream mergeability,
compatibility with zero-copy replication, storage policies with several volumes, parts on a local disk (the engine
needs object storage), `ALTER ... FREEZE` and `UNFREEZE`, `MOVE PART TO SHARD`.

**Accepted limits** (decision of the owner, 2026-12-27; section 13, entry of `P5.7`, has the counts of tests). These
are non-goals too: permanent, documented limits for which no work item is filed. One can still be lifted later.

What a user can see:

- **Part names** differ (`all_1_1_0` has other numbers): block numbers are positions of the catalog log. The data is the same.
- **`STREAM` queries and incremental refreshable materialized views** are refused: the engine gives no stream of new rows.
- **`Ordinary` and `Memory` databases** are refused: the catalog of a table is found by its UUID.
- **Temporary tables** are refused: the catalog is for tables that all nodes share, not for the tables of one session.
- **`UNIQUE KEY`** is refused: its index of keys is a local structure of `MergeTree`.
- **A refreshable materialized view without `APPEND`** needs a `Replicated` database, as with `ReplicatedMergeTree`:
  every node must see the table that replaces the old one.
- **`ATTACH` of a part detached before an `ALTER` that converts the data** is refused: the conversion does not run
  again (protocol section 7.6).
- **`ON CLUSTER` for `ALTER`, `UPDATE` and `DELETE`** is refused: the catalog brings the change to every node (section 9.2).
- **`KILL MUTATION` of the conversion of an `ALTER`** is refused: the metadata is already changed (section 9.1).
- **A statement at the same time as an `ALTER` or a `DROP`** can end with a retryable error or an unknown outcome:
  commits are checked against the state of the table, and no lock spans the nodes.
- **Disks on Azure Blob Storage** are refused: catalog and GC are built for S3 and RADOS (section 5.15).
- **Identical inserts are deduplicated** by default, as with `ReplicatedMergeTree`, so that a retried insert adds nothing.
- **An `INSERT` that would pass a `max_table_size_*` limit adds nothing** of the commit that is refused, where `MergeTree` keeps the
  parts before the limit: the parts of a block are committed together (section 5.5). Follows from that section; added on 2026-12-28,
  after the decision above.
- **`ATTACH TABLE` without a live catalog** (also with the UUID of a dropped table), **`table_disk`,
  `plain_rewritable` and read-only disks** are refused: the catalog, not the files of a disk, defines the table.
- **`FETCH PARTITION`, `FORGET PARTITION`, the conversion of the engine, `leader_election`, `SYSTEM SCHEDULE MERGE`**
  are refused: they control replicas or the merges of one server, and here every node shares one catalog.
- **Statements on a partition of patch parts, or on the parts of a table with unapplied patches,** are refused where
  they would undo or lose a lightweight update.
- **`CREATE TABLE ... AS SELECT` in a `Replicated` database** is refused, as for `ReplicatedMergeTree`, and so is
  **`MODIFY ORDER BY` that removes a column** of an engine that collapses rows: parts that are already merged are trusted (section 9.2).
- **`DROP TABLE` cancels the running reads** of the table and **`DROP DATABASE ... SYNC` does not wait** for the
  deletion of the data, because GC deletes objects later. A table that is not loaded is loaded to move it to another
  database, because the owner in its catalog moves too.
- **Very large JSON values need space in the server's temporary folder.** When a part is written, serialized data that does not fit in memory
  goes only there, never next to the part, as `MergeTree` can do. If the folder is full, the write or merge fails (section 5.3).
  Accepted by the owner on 2026-12-29.
- **`system.parts` shows fewer inactive and empty parts**, and `inactive_parts_to_delay_insert` / `_throw_insert` do
  not fire: one commit removes parts, and a node does not keep them.

What only tests see: tests of what only the other engines have. They check the replication queue, replicas and Keeper
nodes of `ReplicatedMergeTree`; the files, read pipeline and counters of a part on a local disk; the name of the
engine; failpoints in the code of the other engines; and other internals. Some of the latter can be noticed outside a
test, and none changes the result of a query: the deprecated syntax of `MergeTree` is refused; mutations that replicas
would compute differently are allowed; metadata text is normalized as by `ReplicatedMergeTree`; a mutation skips
partitions that it cannot match; `OPTIMIZE ... FINAL` merges one partition after another; an error message, or the
order of a refusal and a privilege check, can differ.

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

- Ceph, reached directly through librados (G1), is the data plane of the delivered system, which needs no S3
  service. The catalog is first built on S3/MinIO and `local_blob_storage`, which stay supported as options.
- A **shared part catalog** in Keeper is the single source of truth for which parts exist, ordered by a
  **catalog log**. There is no per-replica part set and no zero-copy.
- A table can be divided between shards by ranges of a hash, called **buckets**; its parts are not divided. A shard is only
  "the set of nodes that reads a subset of the buckets". Changing the number of shards changes a small bucket → shard map; no
  data moves (G2).
- A merge is a catalog commit "replace parts A, B, C by part D". Any node with access to the object storage and
  Keeper can perform it, including dedicated merge nodes (G3).

**The catalog does not depend on RADOS.** It is built and tested on the existing `s3` (MinIO) and
`local_blob_storage` object storages, which stateless tests already have. The RADOS backend is a parallel track
that only has to pass an object-storage conformance suite. This puts the riskiest work (the commit and garbage
collection protocols) first, and keeps Ceph off the critical path.

```
                 ┌──────────── query / insert nodes (stateless) ────────────┐
   clients ──►   │  node-1 (buckets 0..85)    node-2 (86..170)   node-3 ...  │
                 └──────┬──────────────────────────┬──────────────────────────┘
                        │ catalog log / commits    │ part data, manifests, journals (librados)
                        ▼                          ▼
                 ┌──────────────┐          ┌─────────────────────────────────┐
                 │ ClickHouse   │          │ Ceph, through librados (no S3)  │
                 │ Keeper       │          │ meta pool (replicated) +        │
                 │ - catalog log│          │ data pool (repl. or EC)         │
                 │ - blobsets   │          │ (S3 / MinIO, local_blob_storage:│
                 │ - bucket map │          │  development and tests)         │
                 │ - merge queue│          └─────────────────────────────────┘
                 └──────▲───────┘                    ▲
                        │                            │
                        │ assignments / commits      │ librados: read sources, write result
                 ┌──────┴────────────────────────────┴───┐
                 │ merge nodes: `clickhouse-server` with  │
                 │ role `merge_worker` (no query serving) │
                 └───────────────────────────────────────┘
```

## 3. Existing code to build on

The tree already contains extension points for a shared-storage `MergeTree`. The design uses them instead of
parallel implementations:

- `MetadataStorageType::Keeper` (`src/Disks/DiskType.h`) and a factory reference to `MetadataStorageFromKeeper`
  under `#if CLICKHOUSE_CLOUD` in `MetadataStorageFactory.cpp`. The implementation is not in this tree, so it is
  not a building block; the catalog does not go through `IMetadataStorage` anyway (section 5.3).
- `src/Disks/DiskObjectStorage/Replication/` (`BlobKillerThread`, `BlobCopierThread`, `ObjectStorageRouter`,
  `ClusterConfiguration`): candidates for the blob deletion worker of garbage collection.
- Source directory of the new engine: `src/Storages/MergeTree/SharedCatalog/` (engine, catalog log, blobsets, GC,
  meta store); the `rados` backend lives in `src/Disks/DiskObjectStorage/ObjectStorages/Rados/`.
- `src/Storages/MergeTree/Compaction/`: merge selectors operating on `PartProperties`, parts collectors, and merge
  predicates, including `DistributedMergePredicate`. The merge scheduler (section 8) is another
  `IPartsCollector` + `IMergePredicate` pair over the catalog.
- `tests/clickhouse-test` engine replacement (`_replace_data_engines`): the options
  `--replace-replicated-with-shared` and `--replace-non-replicated-with-shared` rewrite engine names to
  `SharedMergeTree` (the Cloud engine), not to this engine. P1 adds an option
  `--replace-merge-tree-engine=SharedCatalogMergeTree` and a test tag `no-scmt` for tests that cannot run on this
  engine. With that change, this is the harness for running the existing stateless tests against the new engine.
  **Name collision.** `tests/clickhouse-test` also has `--shared-catalog` / `--shared-catalog-stress`, the cluster
  `test_cluster_shared_catalog`, and the tag `no-shared-catalog`. These refer to Cloud's shared catalog (a
  database-level metadata feature), which is unrelated to this engine despite the similar name. The harness of this
  engine never uses or reinterprets them; internally and in tags the engine is abbreviated `scmt`, and its user
  documentation states that it is unrelated to Cloud's shared catalog.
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

A glibc build of ClickHouse (`-DUSE_MUSL=OFF`) links glibc dynamically (`-lc -lm -lrt -lpthread -ldl`) but
everything else statically, with its own libc++ and jemalloc. The **default** Linux build is not that: `USE_MUSL` is on
by default and gives a fully static binary (`-static-pie`, `cmake/linux/default_libs.cmake`), which cannot `dlopen`.
The librados **C++** API uses libstdc++ types and is ABI-incompatible with
libc++, and building Ceph in `contrib/` is not maintainable.

Decision D1: use the stable **C API** (`rados/librados.h`), loaded at runtime with `dlopen("librados.so.2")`
into a function table `RadosAPI`. Only the C header is vendored (`contrib/librados-headers/`).

Supported build matrix:

| Build | `rados` disk |
|-------|--------------|
| `-DUSE_MUSL=OFF`: glibc release, debug, ASan, UBSan (x86_64, aarch64) | supported; the only builds with the `rados` disk (D1, owner decision 2026-12-04) |
| MSan, TSan | not supported (uninstrumented `.so` produces false positives / missed races); RADOS code is tested in ASan |
| `USE_MUSL` (static-pie, the default Linux build) | not supported, and not planned: cannot load a glibc shared library; it keeps using Ceph through RGW with `type=s3` |
| macOS, FreeBSD | not supported |

In unsupported builds the disk type is registered but throws `SUPPORT_IS_DISABLED` at creation. Those builds can
still use Ceph through RGW with `type=s3`. The `rados` disk is therefore shipped as a separate glibc build
(`-DUSE_MUSL=OFF`) for nodes that use Ceph natively; CI has a glibc release build and a glibc ASan build for the
`rados` jobs, `amd_rados_release` with jemalloc and `amd_rados_asan_ubsan` without it, as in every ASan build
(`P1R.2`, `P3.3`).

Rules that follow from loading a foreign shared library into the process:

- **Allocators.** Although the binary is linked with `--no-export-dynamic`, a glibc build exports `malloc` and
  related functions on purpose (`src/Common/malloc.cpp`), so `librados.so` uses ClickHouse's jemalloc (the ASan
  allocator under ASan). Memory crosses the boundary only as caller-owned buffers (we pass our buffers to
  `rados_aio_write` / `rados_aio_read`). Every buffer returned by librados (`rados_getxattrs` iterators,
  operation outputs) is released with the matching librados function (`rados_getxattrs_end`, `rados_buffer_free`),
  never with `free`. Memory allocated inside librados is counted in the server total of `MemoryTracker`, but is never
  refused; it is bounded by the in-flight operation window. `RTLD_DEEPBIND` is not used.
- **Threads and callbacks.** librados completion callbacks run on librados' own finisher threads, which have no
  `ThreadStatus` and no `MemoryTracker`. Callbacks only record the completion time, mark the operation record
  complete and signal its condition variable, under the record's own mutex; they never allocate, call ClickHouse code,
  throw, or wait for anything but that mutex. The result (`rados_aio_get_return_value`), the profile events and the
  release happen on ClickHouse threads. (`P1R.6`: `RadosAioOperation` in `ObjectStorages/Rados/RadosAio.*`.) Every function handed to librados is `noexcept`: an exception that propagates into a librados C++ frame
  kills the process even with an updated unwinder cache, because the two unwinders do not mix.
- **Buffer lifetime and cancellation.** An aio operation may complete after the query that issued it was
  cancelled. Each in-flight operation's buffer is owned by an operation record on the ClickHouse side. The librados
  callback never releases it (that would free ClickHouse memory on a librados thread); it only marks the record
  complete and signals. The record is released on a ClickHouse thread: by the waiter, or, if the query was
  cancelled, by a reaper task that drains completed records of cancelled operations. Cancellation never frees
  buffers of in-flight operations. `rados_aio_cancel` is used where the linked Ceph version provides it (checked at
  load time).
  Implemented in `P1R.6`: each buffer keeps its operations in a window of at most `max_inflight_ops`, and an
  operation enters the window before it is started, so no started operation is ever without an owner. A wait for an
  operation checks every 100 ms whether the query of the thread was cancelled, because nothing else wakes it: a killed
  query ends at once even while an OSD does not answer, instead of after `op_timeout_ms`. When a buffer gives up its
  operations (a cancelled query, an error of another operation, a progress callback of `readBigAt` that stops the
  read, `WriteBuffer::cancel`, the destruction of an unfinalized write buffer), it cancels them and hands them to the
  reaper of the cluster handle (`RadosAioReaper`, one thread per handle, an intrusive queue so that handing over never
  allocates), which releases each one after its callback ran; the handle is shut down only after the reaper drained.
  Reads therefore go into the records' own buffers and are copied to the destination in order once complete (one
  copy, the price of never letting librados write into memory the caller may free). The head of a write is written
  asynchronously too, so that its wait can be interrupted. Metrics `RadosAioOperations` and
  `RadosAbandonedAioOperations`, profile event `RadosAbandonedOperations`.
- **Unwinder cache.** ClickHouse caches program headers and replaces `dl_iterate_phdr` with a cached version
  (`base/base/phdr_cache.h`). Unless `updatePHDRCache` is called after loading a shared library, ClickHouse's own
  unwinding (stack traces, the query profiler interrupting a thread inside a librados call, the fatal-signal handler)
  does not get past its frames, and LeakSanitizer reports false leaks. Therefore `updatePHDRCache` is called right
  after `dlopen`, and librados is never `dlclose`d (the cache does not support unloading). `libceph-common` loads
  plugins itself, so the cache is also refreshed after connecting.
- **Symbol index.** `SymbolIndex` is built once. It must learn the libraries loaded later (a reload, or loading
  librados before its first use), otherwise librados frames are not symbolized. Implemented as
  `SymbolIndex::reload`: a new index is built when the set of loaded objects changed and published atomically; the
  previous one is leaked and kept rooted in static storage for LeakSanitizer, because callers hold references to it (`P1R.5`, `P1R` exit). The index reads the dynamic symbols of a
  library from its `DT_GNU_HASH`; before `P1R.5` it lost the last `symoffset` of them, `rados_read` among them.
- **Filesystem isolation.** With `filesystem_isolation` (`best_effort` in the default configuration) the server
  sees only the paths it needs once it has started, and the disks are created after that. For a `rados` disk of the
  configuration the isolation therefore keeps the library directories the loader searches (`/lib`, `/lib64`,
  `/usr/lib`, `/usr/lib64`, `/usr/local/lib`, `/etc/ld.so.cache`; librados, its dependencies and the Ceph plugins
  are there), the directory of `ceph_conf` and the one of the keyring visible, read-only. Loading librados before the
  isolation was rejected: the isolation needs a single-threaded process, and the plugins and the configuration files
  are read later anyway. A `rados` disk created by a query needs the paths in `filesystem_isolation_paths`. When the
  filesystem is isolated, such a disk checks before it connects that the library loads and that `ceph_conf` and the
  keyring (or `/etc/ceph` without one) are visible, and otherwise throws `INVALID_CONFIG_PARAMETER` naming everything
  not visible and `filesystem_isolation_paths`, rather than `CANNOT_DLOPEN` or a failed read of `ceph_conf`.
  (`P1R.5`, `P1R.12`)
- **`dlopen` stub.** A non-musl `clickhouse` binary defines `dlopen`, `dlmopen`, `dlclose` and `dlerror` itself
  (`programs/main.cpp`, `programs/keeper/keeper_main.cpp`); `dlopen` returns null, so neither `librados` nor the
  plugins of `libceph-common` can load. Builds with the `rados` disk lift `dlopen`, `dlmopen` and `dlerror` while keeping `dlclose` a no-op (`return 0`) and refreshing `updatePHDRCache` on exit, so optional `dlopen` calls in bundled libraries (such as `aws-c-common` loading `libnuma.so.1`) never unmap program headers cached in `phdr_cache`. `checkHarmfulEnvironment` clears `LD_LIBRARY_PATH`, so `librados.so.2` is found through the default
  loader path or an absolute path (load-spike result, section 6.1).
- **Comments to update.** "The main clickhouse binary does not use dlopen" in `CMakeLists.txt` and "dlopen is
  forbidden in our code" in `base/base/phdr_cache.h` are amended to name this single exception, and the remark about
  thread-local objects from other libraries in `contrib/llvm-project/libcxxabi/src/cxa_thread_atexit.cpp`, whose
  `__cxa_thread_atexit_impl` the loaded `libstdc++` uses.
- **Load-time checks** (`P1R.1`, 2026-12-04, x86_64, `librados2` 18.2.7; `P1R` exit, 2026-12-30, aarch64, `librados2` 18.2.8 and 19.2.3; full results in
  `design/clickhouse-on-ceph-load-spike.md`): in glibc release and ASan builds `librados.so.2` loads, needs no static
  TLS and no tcmalloc, and signal-handler unwinding passes through its frames after `updatePHDRCache`. The expected
  "no exported `malloc`" does not hold (see Allocators); no problem was observed from sharing the allocator. In the
  default musl build `dlopen` fails.
- **Version skew.** A minimum tested Ceph release is fixed in P1R (initially Reef, 18.2). At load time, the
  presence of every required symbol is checked, and the disk fails to start with a clear exception listing missing
  ones.

Alternative considered: an out-of-process RADOS sidecar (local RPC over a Unix socket or shared memory). It
removes every in-process concern above and works with all builds, at the cost of one extra copy and a daemon to
operate. It is the fallback if P1R shows the in-process integration to be unstable; RGW S3 remains available
for unsupported builds in any case.

### 4.3 Pools

Two pools, as is standard for Ceph services:

- **meta pool** (replicated, never erasure-coded): part manifests, blobset journals (section 5.6), catalog
  snapshots, GC state. Small objects; manifests and journals use omap, which replicated pools support. The catalog
  reaches the meta pool through the meta store interface (section 5.15), not through `IObjectStorage`.
- **data pool** (replicated or erasure-coded): part file data. Every object is written once with
  `rados_write_full`, never partially overwritten or appended, so erasure-coded pools work without
  `allow_ec_overwrites`. The data pool does not use omap.

### 4.4 Object layout and striping

RADOS objects have a size limit (`osd_max_object_size`, 128 MiB by default), a per-write limit
(`osd_max_write_size`, 90 MiB by default), and perform best at a few MiB. One logical object (one `StoredObject`)
is striped over several RADOS objects:

- `<key>.<n>` for `n >= 1` — stripes 1..N-1, each written with one `rados_write_full` of at most `stripe_size`
  (default 4 MiB, must be below `osd_max_write_size`).
- `<key>` — the head object: stripe 0 plus four xattrs: `ch.size` (logical size), `ch.stripe` (stripe size),
  `ch.count` (number of stripes), `ch.id` (random object ID, the etag, section 4.9).

The head is written last, after all other stripes completed, as one compound `rados_write_op`:
`rados_write_op_create` (`LIBRADOS_CREATE_EXCLUSIVE`), `rados_write_op_write_full`,
`rados_write_op_setxattr` × 4 (including `ch.id`). An object either has a complete head or no head, so there is no
"incomplete object" state.

- **Retried writes.** A client-side timeout does not mean the OSD did not apply the write. If a retry of the
  exclusive head creation returns `-EEXIST`, the writer reads `ch.id`; if it equals the ID it generated, the earlier
  attempt succeeded and the write is complete; otherwise it is an exception (key collision, never expected with
  random keys).
- **Reads** take the logical size from the caller (the `StoredObject` size from the disk metadata, or the manifest),
  so mapping an offset range to stripes needs no xattr round trip. They issue parallel `rados_aio_read` calls, one per
  stripe the range touches, at most `max_inflight_ops` at once (`P1R.6`).
- **Removal** computes the stripe count from the logical size given by the caller, deletes stripes `1..N-1`, then the
  head. It needs no probing, and works for objects whose head is missing. (A caller without the size, which the local
  metadata never is, gets the count from `ch.count` of the head; without a head nothing is removed.)
- **The stripe size of a namespace is fixed.** Reads and removals compute stripes from the configured `stripe_size`,
  so a disk with another `stripe_size` would read wrong bytes and leak stripes. The first disk writes it to the object
  `.ch.layout` of its namespace (exclusive create, xattr `ch.stripe`); a disk whose `stripe_size` differs from the
  recorded one refuses to start. An existing layout is read, not rewritten. Keys of logical objects never start
  with a dot, so the object never collides with them. Listings of the namespace (`P1R.10`) skip it. (`P1R.5`)
- **Stripes of failed writes.** With the shared catalog, every stripe key is journaled in its blobset, so stripes of
  failed writes are removed by garbage collection (section 5.6). With `metadata_type = local` (plain `MergeTree` /
  `ReplicatedMergeTree` on a `rados` disk) there is no journal: stripes of writes that failed before their metadata
  was committed are leaked. This is accepted for that mode and documented; `clickhouse disks` gets a command that
  lists objects in the namespace not referenced by any local metadata, for manual cleanup.

`libradosstriper` is not used: it is effectively unmaintained and its per-object locking adds round trips not needed
for immutable objects.

### 4.5 Small files

A wide part has 2–3 files per column plus `checksums.txt`, `columns.txt`, `count.txt`, marks, and indices.
Mitigations, in order of preference:

1. Packed part storage (`DataPartStorageOnDiskPacked`, one `data.packed` archive per part,
   `max_bytes_to_buffer_for_packed_part`) for small and medium parts. Projections are stored outside the
   archive, so a part with projections has more objects.
2. Compact parts for fresh inserts (`min_bytes_for_wide_part`, `min_rows_for_wide_part`). `SharedCatalogMergeTree` has no packed parts, so its
   threshold is higher: `min_bytes_for_wide_part_in_shared_catalog`, 100 MiB by default (`P3.5`, [measurements](ceph-tuning/README.md)).
3. Large wide parts keep one object per file; those files are large, so striping applies.

Packed parts buffer the whole part in memory; the number of parts written concurrently by one insert is bounded
by the number of user partitions that it touches (section 7.1).

### 4.6 Listing

RADOS has no ordered prefix listing. Listing enumerates placement groups; a namespace is a filter, not a
partition, so listing one namespace still walks every PG of the pool. Therefore:

- `supportsPrefixListing` and `supportsDelimitedListing` keep their default `false`. `listObjects` / `iterate` are
  only used by the pool-wide orphan scan (section 5.6) and `clickhouse disks`.
- The orphan scan is one pool-wide scan for all tables (`LIBRADOS_ALL_NSPACES`), parallelized over PG slices with
  `rados_object_list_slice`, not a scan per table. (Verified in `P1R.4`: slicing honours `LIBRADOS_ALL_NSPACES`.) As done (`P3.2`): a
  walk is divided into slices of about `shared_catalog.gc.orphan_scan_objects_per_slice` objects (default 10,000), whatever is left of the
  budget of the round, and `orphan_scan_threads` slices (default 4) are listed at once. A scan walks the data pool once, and the meta pool
  twice: for the orphans of all its directories, and, after they were recorded, for the tombstones that expired. A scan that the budget of a round
  (`orphan_scan_objects_per_round`, default 100,000) did not finish goes on in the next round, which starts at once. Measured (`P3.5`): 98 s for
  12.7 million objects on one OSD.
- Metadata types that rely on listing (`plain`, `plain_rewritable`) are not supported with `rados`. Supported:
  `local` (for plain `MergeTree` / `ReplicatedMergeTree` on RADOS) and the shared catalog.
- Implemented in `P1R.7`. `RadosObjectLister` lists every RADOS object of one of `M` PG slices (`rados_object_list_slice`,
  then batches of `rados_object_list` between the slice cursors), in the namespace of the disk or in all namespaces;
  it is the primitive of the orphan scan and of `P1R.10`. `listObjects` / `iterate` return only logical objects
  (heads) with the key prefix, without metadata (a head needs a stat and xattr reads), in hash order; `iterate`
  refuses `start_after`, and `iterateSlice` lists one PG slice for parallel callers. A listing tells heads from
  stripes by the key: the key of a logical object must not be empty, start with a dot or end with `.<number>`, and
  `writeObject` refuses other keys (the key generators never produce them). `clickhouse disks list-objects` exposes
  all of it (`--prefix`, `--metadata`, `--slice`/`--slices`, `--raw`, `--all-namespaces`) for the conformance suite
  (`P1R.9`).

### 4.7 Timeouts, errors, full pool

- librados blocks indefinitely on an inactive PG or a full pool unless timeouts are set. The disk setting
  `op_timeout_ms` is applied through `rados_conf_set` as `rados_osd_op_timeout` and `rados_mon_op_timeout`
  **before** `rados_connect`; it applies to the whole cluster handle, not per operation. A timed out operation
  raises a retryable network exception.
- On a full pool or an exceeded quota, write operations block by default. Write operations are therefore issued
  with `LIBRADOS_OPERATION_FULL_TRY`, so that they fail with `-ENOSPC` / `-EDQUOT`, which map to
  `NOT_ENOUGH_SPACE`. Removals are issued with the same flag, otherwise garbage collection could not free a full
  pool. (Verified in `P1R.4`: writes with the flag fail fast with `-EDQUOT`, removals with it succeed on a full
  pool, and both block without it.) A pool quota is the way to cap a cluster's usage.
- Inserts are rejected early when the pool's used ratio exceeds a disk setting `max_pool_used_ratio`, so that
  merges, which need temporary headroom, can still finish. A background poll uses the monitor command
  `osd pool get-quota` for logical bytes and object counts against their configured quotas. Without a byte
  quota it estimates the byte ratio from `rados_ioctx_pool_stat` and `rados_cluster_stat` (pool allocation
  divided by raw cluster capacity). The maximum applicable ratio is used. Failed polls retain the last
  successful sample. Before the first successful poll, the early check does not reject inserts and the OSDs
  still enforce the hard quota. Set `max_pool_used_ratio` to 1 to leave admission entirely to Ceph
  and disable polling.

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

Also `tenant` (default `default`): the objects of the disk are in the namespace `<namespace_prefix>/<tenant>`
(section 4.10), or `<tenant>` without a prefix; `mon_host` instead of or after `ceph_conf`; `readonly`. Without
`ceph_conf` and `mon_host`, `/etc/ceph/ceph.conf` is read. `client_name` is the full cephx name (`client.<id>`).
`stripe_size` must be below `osd_max_write_size`.

One `rados_t` cluster handle per disk (thread-safe, multiplexes connections); one `rados_ioctx_t` per
(pool, namespace). One `rados` disk therefore spans both pools: its `IObjectStorage` reads and writes the data pool,
and its meta store (section 5.15) uses the meta pool. `meta_pool` is optional for plain `MergeTree` /
`ReplicatedMergeTree` use and required for the catalog engine.

### 4.9 Other `IObjectStorage` details

- `getType` → `Rados`; `isRemote` → `true`; `supportsCache` keeps its default `false`: it tells that the object
  storage *is* a filesystem cache (only `CachedObjectStorage` returns `true`), and a `cache` disk over a `rados` disk
  works without it, as over `s3` (corrected in `P1R.5`).
- `getObjectMetadata`: `ch.size` xattr; the etag is a random object ID `ch.id` written in the same compound
  operation as the head (section 4.4). Objects are immutable and never overwritten under the same key, so this
  identifies the generation without any RADOS version API (`rados_get_last_version` is per-`ioctx` state and would
  be racy with a shared `ioctx`). `supportsObjectGenerationComparison` keeps its default (`true`).
- `createKeyGenerator`: random keys, to spread objects over PGs. For catalog tables, keys are
  `<blobset_uuid>/<random>` (section 5.6).
- `copyObject` (pure virtual in `IObjectStorage`): a streaming read and write into a new key. Copies are rare
  (`ALTER ... FREEZE`, backups, `MOVE PARTITION`, cross-tenant or cross-Keeper `ATTACH PARTITION FROM`), so no
  server-side copy is needed.
- Throttling: the existing remote read/write throttlers and `IOSchedulingSettings`: every stripe read and write takes
  the workload's I/O resource for its bytes and then passes the server and query throttlers (`P1R.7`; `copyObject`
  goes through the same buffers).
- Profile events: `RadosReadRequests`, `RadosWriteRequests`, `RadosRemoveRequests`, `RadosReadBytes`,
  `RadosWriteBytes`, `RadosRequestErrors`, `RadosRequestMicroseconds`, `RadosTimeouts`, and (added in `P1R.7`)
  `RadosMetadataRequests` (stat and xattr reads) and `RadosListRequests` (`rados_object_list` batches). A missing
  object (`-ENOENT`) and an existing one on an exclusive creation (`-EEXIST`) are answers, not counted as errors.

### 4.10 Security

cephx users per role, with capabilities restricted to the ClickHouse pools:

| Role | data pool | meta pool | Notes |
|------|-----------|-----------|-------|
| read-only query node | read | read | cephx denies writes and deletes |
| insert node | read, write | read, write | tenant-scoped; writes new blobs, manifests and journals |
| merge node | read, write | read, write | tenant-scoped; same caps as the insert node |
| GC leader (on merge nodes) | read, write, delete | read, write, delete | separate pool-scoped key for the orphan scanner |

RADOS caps cannot separate writing from deleting an object (`w` covers both). A tenant writer key cannot
delete in another tenant's namespace, but can delete in its own if used outside ClickHouse. So within a tenant the
separation is enforced by the engine, not by Ceph: only GC performs physical deletion.

The disk settings `gc_client_name` and `gc_keyring` name the user of GC (`P3.2`). GC works on a `rados` disk through a connection of its own
with this user, for everything: reads, its state, the orphan scan of all tenants, and every deletion. It uses the
same pools and the same namespace as the disk. The meta store of all other code of a server refuses to remove an object (`ACCESS_DENIED`); only
`clickhouse disks`, a tool of the operator, removes with the ordinary user of the disk. (Every server also removes the probe file with which
it checks the access to a writable disk at startup; it is not an object of the catalog.) Without the credential GC
does not fall back to the ordinary user: it deletes nothing on that disk. A server that has the keyring can become the GC leader, one
without it cannot (section 5.16), so the keyring belongs on the merge nodes that are to collect garbage, and not on query nodes.
See the [cephx deployment notes](clickhouse-on-ceph-cephx.md) for exact caps and disk settings.

Namespaces are per **tenant** (`<namespace_prefix>/<tenant>`; one tenant by default),
not per table, which allows per-tenant caps (`namespace=` in `osd` caps). Blobs shared between tables
(`ATTACH PARTITION FROM`, `REPLACE PARTITION FROM`) stay in their tenant's namespace; sharing across tenants is not
allowed and copies the data instead (section 5.6). Every blob reference in a manifest carries its namespace: the data pool
and the RADOS namespace (`clickhouse-data/prod/default`), or the bucket on S3. The namespace is compared with that of the
table's disk when a part is committed and when its manifest is read. A difference is refused with `INVALID_CONFIG_PARAMETER`, because
all blobs are read through that disk: another namespace would give a wrong object, or none.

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

Databases containing such tables must be `Replicated` (section 5.12).

### 5.2 Keeper layout

```
/clickhouse/scmt/
    cluster_id            -- random ID of this catalog deployment, also stored in the meta pool (section 5.6)
    gc_generation         -- monotonic counter, mirrored to the meta pool (section 5.6)
    gc/clock              -- set by GC to read Keeper time from its mtime
    gc/latch              -- exists while GC deletion is stopped; an operator removes it (section 5.6)
    gc/released/<release_id>                -- blobsets whose references an owner released, for GC (section 5.6)
    leaders/gc/candidate-<seq>              -- ephemeral sequential: GC leader election (section 5.16)
    nodes/<node_id>       -- persistent: incarnation, process ID, heartbeat (mtime)
    nodes/<node_id>/attempts/<blobset_uuid> -- blobsets of the node that are writing, or abandoned and not yet deleted
    blobsets/<blobset_uuid>                 -- data: owner (node_id, incarnation, process ID, attempt), state
    blobsets/<blobset_uuid>/refs            -- reference container, created with the blobset (section 5.6)
    blobsets/<blobset_uuid>/refs/<ref_id>   -- references
    backups/<backup_id>/batches/<k>         -- in-place backups and the blobsets they reference (section 5.7)
    tables/<table_uuid>/
        metadata          -- full table metadata at the latest applied ALTER_METADATA (cache of the log)
        layout_version    -- bumped only by layout-changing ALTERs (section 9.2)
        mutation_fence    -- bumped by MUTATION groups and layout-changing ALTERs (section 9.3)
        log/entry-<seq>   -- the catalog log (section 5.4); only sequential children; `log/` is removed only by
                             the purge of a dropped table (section 5.12)
        snapshot          -- versioned pointer: latest validated snapshot position, truncated_below (section 5.8)
        gc_horizon        -- versioned: position below which GC may collect (section 5.9)
        parts/<part_uuid> -- record of each active or detached part; exists ⇒ the part's references exist
        fences/<partition_id>  -- created by the first range drop of that partition, bumped by later ones,
                                  never deleted (section 5.5)
        table_fence       -- bumped by TRUNCATE and other table-wide range drops
        patch_fences/<partition_id>  -- created by the first lightweight update of that partition, bumped by later
                                        ones, never deleted (section 9.3)
        dedup/<partition_id>/<hash>  -- insert deduplication (section 5.11)
        readers/<reader_id>    -- ephemeral, query nodes: pinned position, applied position, bucket-map
                                  epoch (section 5.9)
        ops/<op_id>       -- persistent: multi-step operation: owner, state, pinned position (section 5.7)
        ops/<op_id>/batches/<k>  -- blobsets referenced by the operation, per batch (section 5.7)
        bucket_map        -- see section 7
        merges/queue/assignment-<seq> -- see section 8
        leaders/scheduler/candidate-<seq>  -- ephemeral sequential: scheduler election (section 5.16)
        dropped           -- drop state after DROP TABLE (section 5.12)
```

The layout is frozen by the protocol specification (`design/clickhouse-on-ceph-protocol.md`, section 4), which
defines the data of every node, the meaning of its Keeper version, and the writes that create, change, and remove it.
The logical versions (`metadata`, `layout_version`, `mutation_fence`, `table_fence`, `fences/*`, `patch_fences/*`)
are the Keeper data versions of these nodes; a `parts/` record is at version 0 while active and 1 once detached.

There is no per-blobset heartbeat: liveness of an attempt is the liveness of its owner node (`nodes/<node_id>`,
one heartbeat per node, section 5.6).

### 5.3 Parts, manifests, and part storage

A **part manifest** is immutable once committed and contains everything needed to load a part: the file list with
blob keys (including namespace) and sizes (what `DiskObjectStorageMetadata` stores per file today); the small part
files `columns.txt`, `columns_substreams.txt`, `checksums.txt`, `count.txt`, `partition.dat`, the minmax index files, `ttl.txt`,
`serialization.json`, `metadata_version.txt`, `default_compression_codec.txt`, `uuid.txt`; and the list of
projections with their own file lists. It does not contain the part name, so a part is named at commit time
(section 5.4).

**Projections.** The files of a projection, small ones included, are blobs of the same blobset. A mutation that does not change a
projection lists the source's blobs again, so a part can refer to a blobset for a projection alone. A merge or mutation that
rebuilds a projection from more than one block (about a million rows each) writes a temporary projection per block and merges them.
The manifest lists only the result. The objects of the temporary ones stay in the blobset, without a reference, until GC
deletes the blobset with the part (I-BS2: an object is never deleted from a blobset that is in use).

The manifest is accessed through an interface `IPartManifestStore` with two layouts. Both are covered by one
manifest conformance test suite that runs against each layout.

**Manifests belong to blobsets.** A manifest is written by the attempt that creates the part, under the key
`manifests/<blobset_uuid>/<part_uuid>`, is journaled like a blob, and is deleted only together with its blobset
(section 5.6), never when its part is collected. A part always references the blobset holding its manifest (for a
mutated part that reuses every file, that blobset contains only the manifest). Consequently, whatever keeps a part's
blobsets alive — the part itself, a backup, an operation — also keeps its manifest alive, and the orphan scan can
attribute every manifest to a blobset by its key.

- **RADOS (meta pool, omap)** — decision D6. Object `manifests/<blobset_uuid>/<part_uuid>`:
  - omap key `f/<file name>` → blob key, namespace, size, for every file; `p/<projection>/<file name>` for
    projection files;
  - omap key `s/<file name>` → contents of each small part file up to `manifest_inline_value_max_bytes`
    (default 64 KiB). Larger small files (`checksums.txt` / `columns.txt` of very wide tables) are stored in the
    object's data payload, and the omap value holds their offset and length. This keeps RocksDB values on the OSDs
    small;
  - omap key `h` → format version, number of keys, checksum of all other keys. It is written **last**.

  The omap values are a persistent encoding. Integers are little-endian.
  - `s/<file>` is tag `I` followed by the contents, when the file is at most the inline limit; or tag `P`, then the
    offset and the length of the file in the object payload, each a `UInt64`.
  - `h` is the format version as `UInt32` (1), the number of other keys as `UInt32`, and a `UInt64` checksum. The
    checksum is 64-bit FNV-1a of every other key and value, each length-prefixed with a `UInt64`, and of the payload,
    also length-prefixed. `read` verifies it. `readSmallFiles` and `readFileList` do not.
  - The inline limit is the table setting `manifest_inline_value_max_bytes` (at most 4 MiB). It can be changed with `ALTER`,
    and applies to the manifests that are written after that: the tag of a value says how to read it.
  - The layout of a part's manifest is in its catalog record (`storage_type`: `RadosOmap` or `PlainObject`). A server whose disk
    keeps manifests in the other layout has the wrong disk, and refuses the part with `INVALID_CONFIG_PARAMETER`.

  A manifest with a few hundred keys is written with one `rados_write_op` (`rados_write_op_create` exclusive,
  `rados_write_op_write_full` for the payload, `rados_write_op_omap_set2`). Larger manifests are written with
  several operations, `h` in the last one; a manifest without a valid `h` is incomplete, and it cannot be
  referenced anyway because it is committed to the catalog only after it is complete. Reads use
  `rados_read_op_omap_get_vals2`, paginated (the OSD caps entries per request); loading only some files uses
  `rados_read_op_omap_get_vals_by_keys2`. The C API symbols are verified against the minimum Ceph release
  in `P1R.4`.

  Why omap rather than a plain object: atomic multi-key writes in one operation, reading only the keys needed
  (part loading needs `columns.txt`, `checksums.txt`, `count.txt`, the minmax index, and not the full file list of a
  wide part), and the same mechanism as the blobset journals. Accepted costs: two layouts to test (one conformance
  suite), and an omap-heavy meta pool, which should be on SSD/NVMe OSDs; its usage appears in `ceph df` as omap
  bytes, which operators must watch.
- **S3 / MinIO / `local_blob_storage`:** one plain object `manifests/<blobset_uuid>/<part_uuid>` with the same content as a binary
  document with a footer index. This is the layout used in P1, before the RADOS track lands.

The catalog log entry for an added part carries what the merge scheduler and query planning need without reading
the manifest: part UUID, partition ID, level, data version, metadata version, rows, bytes, TTL min/max
infos, projection names, creation time, manifest key and checksum. This is about 400–500 bytes per part. For tables with
a TTL it also carries the part's full TTL infos (the text of `ttl.txt`) and, with a `RECOMPRESS` TTL, the part's default
codec, so that the scheduler runs every TTL selector, recompression included, over the applied state (`P5.2`).

Part storage is implemented at the `IDataPartStorage` level, not as an `IMetadataStorage`:
`IMetadataStorage` models a filesystem (directories, `moveDirectory`, `createHardLink`, `replaceFile`; about 85
virtual methods in `IMetadataStorage.h`), and `MergeTreeData` discovers parts by scanning disks (`loadDataParts`)
and deletes outdated parts itself (`grabOldParts`). The new pieces:

- `DataPartStorageFromManifest` (a new `MergeTreeDataPartStorageType`): reads part files through the manifest and
  the object storage directly. A writer variant accumulates the manifest while writing blobs into the attempt's
  blobset; "renaming" a temporary part to its final name is a no-op because nothing in storage depends on the name.
- `SharedCatalogMergeTree::loadDataParts` builds the part set from the catalog (snapshot + log), not from disks. The
  working set follows the applied catalog state: every change of it loads the parts that became active from their
  manifests and moves the parts that are no longer active to `Outdated` (`syncWorkingSet`, `P1.8`).
- Local cleanup of outdated parts (`grabOldParts`, `clearOldPartsFromFilesystem`) and of temporary directories is
  disabled for the engine; garbage collection (section 5.6) replaces it. Outdated parts only leave memory. Therefore a write of a part never
  puts temporary files next to it: serialized data that does not fit in memory (`serialization_spill_*`) goes to the temporary storage
  of the server only, the write fails if that is full, and the setting `serialization_spill_to_part_disk_only` is refused.
- `format_version.txt` moves into the table metadata (the `data format version` line of the catalog's table metadata).
- `DETACH PART` / `ATTACH PART` become catalog operations: a detached part keeps its `parts/` record (state
  `detached`) and its blobset references, so it is not garbage-collected. `ATTACH` gives the part a new UUID and block
  number, and keeps its data and its manifest: the new catalog record has the UUID of the manifest key (protocol
  sections 5.2 and 7.4 to 7.6).

This is the largest piece of work in P1.

### 5.4 Catalog log and block numbers

All changes to a table's catalog are entries of a totally ordered **catalog log**: persistent sequential Keeper
nodes `log/entry-<seq>`, created in the same `multi` as the commit checks. Keeper applies a `multi` atomically and
serially, so the nodes created by one `multi` have consecutive sequence numbers, and every `create` in the `multi`
response returns its own `path_created`.

A commit is a **group** of consecutive log nodes:

- the **header** node: operation type (`CREATE_TABLE`, `ADD_PARTS`, `REPLACE_PARTS`, `DROP_RANGE`, `MUTATION`,
  `KILL_MUTATION`, `ALTER_METADATA`, `PATCH`, `DETACH`, `DROP_DETACHED`, `ATTACH`), the number of nodes in the group,
  a `commit_id` for resolving unknown outcomes, and operation data (source part UUIDs, drop range, new fence versions,
  mutation commands, new metadata, ...);
- one **part node** per part added by the operation, with the part's catalog record (section 5.3).

Every log starts with a `CREATE_TABLE` group at sequence number 0, created in the same `multi` as the table's nodes,
so position 0 is defined without a snapshot object.

**Block numbers are derived from log positions.** The block number of an inserted part is `2 · seq` of its own part
node. Parts added by one commit, including several parts in the same partition (for example
`ATTACH PARTITION FROM`), get distinct numbers. A merged part is named from its sources as today
(`min_block` of the first, `max_block` of the last, level + 1). A mutation's version is `2 · seq` of its header: it
applies to all parts whose data version is lower, in every partition. **Odd numbers are reserved for patch parts**
(section 9.3): a lightweight update linearized at position `P` uses version `2P + 1`, which is above every number
visible at `P` and below every number committed after `P`, and is known before commit.

Consequences:

- There are no in-flight block numbers, so an insert can never land inside a range that was already merged, and
  merge selection needs no committing-blocks check (unlike `ReplicatedMergeTree`, which allocates numbers through
  `EphemeralLockInZooKeeper` before commit and must avoid in-flight numbers in its merge predicate).
- There is no shared counter to compare-and-set, so concurrent inserts from many nodes do not retry against each
  other.
- Block numbers are unique per table, not only per partition. This is allowed by `MergeTreePartInfo`.

**Sequence width.** In this tree the Keeper sequence counter is 64-bit (`ephemeral_or_seq_num_or_ttl` is `int64_t`
in `src/Coordination/KeeperCommon.h`), so there are no epochs and no rollover. Two consequences for P0:

- With block numbers `2 · seq`, one log node per part passes the `Int32` maximum in weeks at high commit rates.
  `MergeTreePartInfo::MAX_BLOCK_NUMBER`, the "all blocks and mutation versions" bound of covering ranges, is
  therefore the `Int64` maximum, and part names carry a 64-bit mutation version. The `DROP_RANGE` names in the
  `ReplicatedMergeTree` log keep the old 32-bit value (`REPLICATED_DROP_RANGE_MUTATION`); this engine never uses it.
  Every use and the assumptions about block numbers are listed in `design/max-block-number-audit.md`.
- Keeper pads sequence numbers to 10 digits (`KeeperStorageImpl.cpp`); beyond 10^10 the names are longer, so
  lexicographic order of names stops matching numeric order. The engine always parses the sequence number and never
  sorts log node names as strings.

**Dependency on ClickHouse Keeper semantics.** Consecutive numbers within one `multi` hold because ClickHouse Keeper
preprocesses a `multi` serially against uncommitted state, and a failed `multi` consumes no numbers. The parent's
sequence counter is incremented by **every** child `create`, sequential or not, and is separate from `cversion`.
Therefore: nothing but the sequential log nodes is ever created under `log/`, and `log/` itself is never deleted
while the table exists (that would reset the counter); only the purge of a dropped table removes it, after which no
commit can succeed (section 5.12). The catalog requires ClickHouse Keeper; Apache ZooKeeper is not supported.

*Confirmed (P0.6).* The sequence counter is a separate `int64` (`KeeperNodeStats::ephemeral_or_seq_num_or_ttl`), so
crossing 10^10 or the `int32` range of `cversion` is safe. `Sync` has `isReadRequest() == false`, goes through Raft and
is answered after commit, so it is linearizable (comment in `KeeperStateMachine.cpp`). `CHECK_NOT_EXISTS` and
`CREATE_IF_NOT_EXISTS` are in `enabled_by_default_feature_flags` in `KeeperContext.cpp`. Tests:
`TestSequentialNumbersInMulti`, `TestFenceFeatureFlagsEnabledByDefault` (`gtest_coordination_storage.cpp`); they were
run in `unit_tests_dbms` (both the `Mem` and `LSMT` node storages). Also covered: the `int32` `cversion` wraps while the
sequence number stays correct (`TestSequentialNumbersAcrossCversionWrap`; the wrap is a signed overflow in Keeper
`++cversion`, harmless in a release build, reported by UBSan), `try_remove` returns `ZOK` without removing for a missing
node, a version mismatch or children (K8, `TestTryRemoveSemantics`), and an ephemeral node created by a late request
of a closed session is removed when the session is expired again (K11, `TestLateRequestOfClosedSession`).

`sync` path: the client request is not a read request, so `KeeperRequestDispatcher` sends it to Raft
(`KeeperServer::putRequestBatch`, `append_entries`), a follower forwards it to the leader, and the response is produced
in `KeeperStateMachine::commit` only after the entry is committed and applied in log order on the replica that answers;
a read issued after it on that replica therefore sees every write committed before the `sync`. This is established by
code reading; no multi-replica test was written.

**Tailing.** A node waits for the next entry with an `exists` watch on the exact name of the next expected node
(`log/entry-<applied + 1>`), not with a child watch on `log/`, which would return the whole child list on every
commit. After a watch fires, it reads forward until the first missing name. A gap cannot occur, because a group is
created atomically. It reads several entries with one request, more of them the further it is behind (4 at the tip, up to 512 entries or about 1 MB),
applies the complete groups before the first missing entry together, and then wakes the inserts that wait for them. So the
rate of the commits of a table does not depend on the time of one read, and a node that fell behind catches up with few
requests (protocol section 10.6). The end of a session fires all its watches, so the only event that can be missed is a watch lost by a bug.
Against that, a node without events reads the `Stat` of the nodes it watches with one multi-read every
`shared_catalog.watch_fallback_interval_ms` (60 s by default, jittered), and reads the log again only if one of them changed.

**Truncation detection.** A missing next entry looks the same whether the node is at the tip of the log or the
entries were truncated. Truncation is therefore always announced first: GC sets `truncated_below` in the `snapshot`
pointer (versioned `set`) **before** deleting any log node below it (section 5.8). Every node also watches the
`snapshot` pointer, and checks it after every Keeper session re-establishment. If `applied + 1 < truncated_below`,
the node stops serving the table and reloads from the snapshot. Because log retention also respects the applied
positions in `readers/*` (section 5.8), this happens only to a node whose reader node vanished (session loss).

**Lost-history detection.** Every read-ahead request also reads the last entry the node applied, when known, in the same
multi-read. Its `czxid` and `ctime` identify that entry and the whole prefix. If Keeper has no such entry or has another one,
Keeper was restored: the tailer reports `log_lost` before applying anything from the new history. Readers stop serving and
reload the published snapshot before registering again; operation owners cannot select sources from the old state. A snapshot
loader keeps the identity of the entry at its position when available, and a reconnect rejects an applied state with no identity.
The lost-watch fallback includes the same identity in its existing multi-read. This costs no request per query or per part.

**Applying.** A node applies whole groups only. The node's **applied position** is the sequence number of the last
node of the last applied group. Every node applies the same groups in the same order, so all views are prefixes of
one history.

### 5.5 Commit protocols

All commits are one Keeper `multi`. The exact operation lists, their order, and the reaction to every failure,
including the resolution of an unknown outcome, are in the protocol specification (sections 3 and 7). Conflicts
between operations are detected by three mechanisms only:

1. removing `parts/<uuid>` of a part the operation consumes, with expected version 0 (fails if another operation
   consumed or detached it);
2. **fences** of range drops, checked by merges and mutations;
3. the **layout version**, checked by inserts, merges, and mutations.

Inserts never bump anything that merges check, so continuous inserts do not abort merges.

**Fence and layout versions come from the log, never from Keeper reads.** A fence is bumped with a versioned `set`
(expected version `v`, new version `v + 1`) in the same `multi` as the `DROP_RANGE` header, and the header records
`v + 1`. Likewise the `ALTER_METADATA` header records the new layout version (section 9.2). Every node tracks, in its
applied catalog state, the current version of every fence and the current layout version. A scheduler or a writer
takes these versions **from its applied state at the same position as the part set it used**. If it lags behind a
drop, its recorded fence version is older than the real one, and its commit fails. Reading a fence directly from
Keeper is forbidden: a lagging scheduler could read the new fence version while still seeing the dropped parts.

**Fence lifecycle.** A fence is in one of two states in the applied catalog state: *absent* (no range drop ever
happened in the partition) or *present with version `v`*. Both are known from the log, because fences change only in
`DROP_RANGE` groups.

- The first range drop of a partition `create`s `fences/<partition_id>` (fails if a concurrent drop created it; the
  drop then re-reads the log and retries) and `set`s it with expected version 0, recording version 1 in its header.
  Later drops `set` it with expected version `v`.
- A commit that must check a fence uses `CHECK_NOT_EXISTS` if its applied state says *absent*, and a versioned
  `check` otherwise (both are ClickHouse Keeper operations, behind a feature flag).
- Fences are **never deleted**. Keeping one small znode per partition that ever had a range drop is cheap, and it
  avoids a version reset that nodes could not observe in the log.

**Insert.** Each insert **block** is committed atomically, up to `max_parts_per_commit` parts (below): all parts of
the block (one per user partition, section 7.1) in one `multi`. (Today
`ReplicatedMergeTree` commits a block part by part.) A multi-block `INSERT` or `INSERT SELECT` commits
block by block, so its parts become visible to merges and to `parts_to_throw_insert` progressively, as today. The
`multi` for a block:

1. `create` the dedup node(s), after creating the partition's dedup node if it is absent (fails → duplicate: the
   duplicated parts are dropped from the commit, and if nothing remains the owner abandons the attempt's blobset);
2. `check layout_version` (versioned `check` of the `layout_version` node) equals the layout version from the
   applied state when the block was written (fails →
   retryable exception to the client: the source block cannot be re-read. A flush of asynchronous inserts still has the rows of its
   clients, so the queue repeats it with the new structure, section 5.11);
3. `create parts/<part_uuid>` for every part;
4. for the attempt's blobset: versioned `set` of its state to `committed` and `create refs/<part_uuid>`;
5. `create` the header and part nodes of the `ADD_PARTS` group.

Each insert block uses its own blobset, so a blobset is always committed exactly once, by exactly one `multi`.
`max_request_size` of Keeper defaults to 0 (unlimited; the hard bound is the 256 MiB array limit of the protocol),
but large `multi`s hurt Keeper latency, so the engine caps a commit at `max_parts_per_commit` (default 1000) parts. A
block with more parts (the default of `max_partitions_per_insert_block` allows 100, so it must be raised for that) is committed in
several commits, each with its own blobset; a block is therefore atomic up to `max_parts_per_commit` parts.

**Size limits of a table** (`max_table_size_rows`, `max_table_size_bytes_*`). The rule is that of `MergeTree`: a part is refused if
the table, with the parts before it, is over a limit already, so the last part of a table can cross it. As a commit is atomic, all its
parts are refused then. The check is made before the first `multi` and is not a part of it: it counts the working set of the node and
the parts that other inserts and updates of the node are committing. Inserts on different nodes at the same time can each pass it, so the
limits are exact per node only. Duplicates add nothing: if there is no room for all parts, the hashes are read and the duplicates
dropped before an insert is refused. Lightweight updates (a patch adds bytes but no rows, so a table over the row limit can be updated;
`MergeTree` refuses that at the start of the update) and `RESTORE` use the same check, the `ATTACH` of detached parts too
(without counting its own parts for others), and the result of a merge or a mutation is refused only if it is larger than its source
parts and the table is over a limit.

**Merge / mutation result.**

1. `remove parts/<uuid>` of every source part, with expected version 0 (a concurrently detached part is at
   version 1, so a merge can never consume it);
2. `check fences/<partition_id>` and `table_fence` against the versions in the assignment (from the scheduler's
   applied state);
3. `check layout_version` against the assignment;
4. versioned `set` of the blobset state to `committed`, `create refs/<new_part_uuid>` on it; for mutations, also
   `create refs/<new_part_uuid>` on every source blobset whose files the new part reuses (allowed by the reference
   rule in section 5.6, because the same `multi` removes `parts/<source_uuid>`);
5. `remove` the assignment;
6. `create` the `REPLACE_PARTS` group.

**Range drops: `DROP PARTITION`, `REPLACE PARTITION`, `TRUNCATE`.** Commit a `DROP_RANGE` header, bump the affected
fences (or `table_fence`) with versioned `set`, and do **not** remove the `parts/` records in the same `multi`: a
table-wide drop would otherwise be a huge request. Records and references are removed asynchronously by GC.
`REPLACE PARTITION` is one group: the `DROP_RANGE` header (range: every block number below `2 · seq` of the header in
the target partitions, including patch versions) followed by the part nodes of the new parts, which are therefore numbered above the dropped
range. A range drop is never starved: it checks nothing that merges or inserts modify.

**Part-level drops and detaches: TTL drop of whole parts, `DROP PART`, `DETACH PART`.** These remove specific parts,
not ranges: a `REPLACE_PARTS` group with an empty result (or a `DETACH` group) that removes the parts'
`parts/<uuid>` records with expected version 0 (for `DETACH`, rewrites them to state `detached` with a `set` expecting
version 0, which makes the version 1). They **check** the partition fence and `table_fence` against the versions in
the committer's applied state, exactly like merges, but do **not** bump them, so in-flight merges of other parts in
the partition are not aborted. A committer that lags behind a range drop covering the part fails the fence check, even
though the part's record may still exist. If a merge already consumed the part, the record removal fails: `DROP PART`
raises an exception (dropping the merged part instead would drop rows that were not asked for), and TTL drops are
recomputed by the scheduler. `DROP DETACHED` and `ATTACH` from detached remove detached records with expected
version 1; an attached part gets a new UUID, so a record never returns to version 0.

**Rule: every commit that consumes parts checks fences.** Merges, mutations, part-level drops, detaches, and
lightweight updates (section 9.3) all check the fences of the partitions they touch, using versions from the
applied state that also provided their part set.

**Defense in depth.** When applying a `REPLACE_PARTS` or `DETACH` group, every node verifies that all source parts
are active in its view. By the rule above this cannot fail; a violation is a `LOGICAL_ERROR` exception, the group is
skipped identically on all nodes, and it is reported in `system.scmt_catalog`.

### 5.6 Blobsets: shared blobs and garbage collection

Blobs are shared between parts: `MutateTask` hardlinks files of columns it does not change
(`src/Storages/MergeTree/MutateTask.cpp`), `ATTACH PARTITION FROM` / `REPLACE PARTITION FROM` share parts across
tables, and detached parts and backups keep blobs alive. Blob lifetime is therefore tracked by reachability, at the
granularity of a **blobset**: the blobs written by one write attempt (one insert block, merge, or mutation
execution).

**Blobset state machine.** `blobsets/<uuid>` holds `owner = (node_id, incarnation, attempt)` and `state`; its
Keeper data version is the state version.

```
         create (before any blob)          versioned set by the owner's commit
  ∅ ──────────────────────────► writing ──────────────────────────────────► committed
                                   │                                            │ last ref removed
                                   │ versioned set by GC (owner dead),          ▼
                                   │ or by the owner (commit failed)         deleting ──► ∅
                                   └──────────────────────────► abandoned                 ▲
                                                                    │                     │
                                                                    └─────────────────────┘
                                                                     GC deletes blobs, journal, manifests, node
```

- **Intent.** The blobset node **and its empty `refs` container** are created (one `multi`) before any blob or
  manifest of the attempt is written, together with the entry `nodes/<node_id>/attempts/<blobset_uuid>`, through which
  GC finds unfinished and abandoned attempts without listing every blobset. Nothing else writes to the blobset node
  while it is `writing`, so the version the owner read at creation stays valid until its commit, its own abandonment,
  or GC's abandonment changes it. Exactly one of these versioned `set`s succeeds. The owner abandons its attempt when
  its commit fails definitively (a duplicate, a layout change, a fence conflict) and to make an unknown commit outcome
  definitive; the commit removes the attempt entry, and GC removes it with the node of an abandoned blobset.
- **Journal.** Every blob key of the attempt is `<blobset_uuid>/<random>`; manifests are
  `manifests/<blobset_uuid>/<part_uuid>` (section 5.3). Before writing a blob or a manifest, the writer records its
  key in the blobset journal `journals/<blobset_uuid>` in the meta pool: on RADOS, one omap key per object
  (`rados_write_op_omap_set2`; no read-modify-write, concurrent writers of one attempt
  are fine); on S3 and `local_blob_storage`, write-once journal chunks (section 5.15). Every object of an attempt — blobs,
  manifests, the journal — is therefore attributable to its blobset by its key.

  A write to the journal is a round trip to the meta store, so keys are recorded in **blocks**: the first request for a key records 8
  random blob keys together with the keys of the manifests of all parts of the attempt, and later files take their keys from the block.
  Each further block is twice as large, up to 512 keys (about 50 KB). A small part needs 1 write, a wide part of 100 columns (306
  objects) 6, a merge with 10,000 files 25. All parts and threads of an attempt share the blocks. When a write to the journal fails or its
  outcome is unknown, none of its keys is used. So the journal lists every object that exists, but also keys that were
  **never used** (fewer than the used ones, apart from the first block). They are harmless: GC deletes what the journal lists, and deleting a
  missing object is not an error; `objects_deleted` of `system.scmt_gc` counts them; the orphan scan starts from objects that
  exist, and reads of the journal only its catalog root.
- **Owner liveness.** Each node has a persistent `nodes/<node_id>` with an incarnation number (incremented at every
  start), a process ID (random, chosen at every start), and a heartbeat (its `mtime`, refreshed every few seconds by
  a versioned `set`). An owner is the node ID, incarnation, and process ID. An attempt's owner is dead if the
  heartbeat is older than `blobset_owner_timeout` — measured with Keeper time (the heartbeat's `mtime` against the
  `mtime` of `gc/clock`, which GC sets; both are the clocks of the Keeper servers that received the requests, so the
  timeout must exceed their offset), not with GC's local clock — or if the node's incarnation or process ID differs
  from the one recorded in the blobset (the node restarted and cannot continue the attempt). A Keeper session loss
  does **not** abandon attempts: merges that run for hours survive a brief disconnect. A process also abandons, from
  time to time, attempts of its own that it does not track (an intent whose response was lost and that applied
  later).

**Reference rules.** A reference is a node `blobsets/<uuid>/refs/<ref_id>`. Kinds: a part (`<part_uuid>`), a backup
(`backup-<id>`), a pending multi-step operation (`op-<op_id>`, section 5.7).

- **R1 (safety, enforced by Keeper).** GC leaves the states `committed` and `writing` only in a `multi` that also
  **removes the `refs` container**. Keeper refuses to remove a node with children (`ZNOTEMPTY`), so the transition
  fails if any reference exists; and after it, every attempt to create a reference fails with `ZNONODE`, because the
  container is gone. A reference can therefore never be added to a blobset that is `deleting` or `abandoned`, and a
  blobset with a reference can never become `deleting`. This holds regardless of what any committer believed, so a
  failed reference creation is always a clean commit failure, never a dangling reference.
- **R2 (invariant).** `parts/<uuid>` exists ⇒ all references of that part exist. Commits create a part's record and
  its references in the same `multi`; GC removes a part's record and all its references in the same `multi` (one
  part per `multi`, batched across parts in parallel).
- **R3 (liveness).** A committer creates a reference only when it knows the blobset is still referenced, so that by
  R1 the creation does not fail: in the `multi` that commits the blobset; or in a `multi` that removes or `check`s
  a `parts/<uuid>` record of a part referencing it (by R2 that part's reference still exists), as mutation results
  do; or, for multi-step operations, under the GC horizon protocol (section 5.7). A violation of R3 shows up as a
  failed commit, not as data loss.

**Garbage collection** runs on the GC leader (section 5.16), with its own cephx user (section 4.10). Every Keeper
`multi` it issues is fenced by its leadership (section 5.16), by the `gc_generation` version that the current round
wrote, and by the absence of the latch `gc/latch`, so that a latch or a Keeper restored to an older generation stops
even a round in progress. A GC-leader-eligible server (`shared_catalog.gc_leader_eligible`) holds its `CatalogNode`
until shutdown once started, and starts it in the background at startup when `R/cluster_id` already exists in Keeper,
so GC keeps collecting dropped tables, abandoned attempts, and release records after the last table is dropped and
after a restart without tables.

Steps 1 and 2 use a bounded pool of `shared_catalog.gc.collection_threads` workers (default 16), each with its own Keeper
session. These sessions belong to the round and close when it ends, including resignation and shutdown; they never belong
to global-pool threads. The first phase removes the records and references of independent parts in batches of at most
`shared_catalog.gc.remove_batch` (default 100). The second runs `M-GC-DELETE`, deletes the objects, journals and commit
records, and writes the tombstones of the union of their blobsets; the third removes those blobset nodes. Workers join
between phases, and each batch calls `sync` on the session from which it reads, so K9 covers every worker session. A blobset
shared by several parts is never deleted concurrently with itself. The steps within one blobset stay in the order above,
and every Keeper `multi` has `GC-FENCE`. A shared stop flag ends queued work after a latch, a lost fence or session, or a
round-ending error, and is checked before each blobset's object and metadata removal. An ordinary item failure leaves its
neighbours free to finish, and the item is not counted as collected.

A part leaves the pending-removal list only after every one of its blobsets was deleted or was found still referenced. One
pass over a table selects at most `shared_catalog.gc.max_parts_per_table` parts (default 10,000), including a table purge.
Selection rotates after the last selected UUID, so permanent failures cannot starve later candidates, and reads the distinct removal
entries of each bounded candidate chunk in one multi-read, preserving the `czxid` and `ctime` checks. The other tables still get their
turns. A pass that reached the limit starts the next background round immediately only if it collected a part; a fully failing pass waits
for `interval_ms`. GC uses the same batched `CatalogLogTailer` as inserts, with the same order and truncation checks. Horizon changes, snapshots, and
pending-removal bookkeeping stay on the leader thread after the workers joined. The protocol model already quantifies over parts and blobsets in its GC actions. An atomic batch is a
sequence of those actions with no other action in between, so its interleavings cover this pool without assuming one
collector thread or changing a rule.

1. **Removed parts.** A part removed from the catalog (consumed by a `REPLACE_PARTS`, covered by a `DROP_RANGE`, or
   carried in a snapshot's pending-removal list, section 5.8) is collectable when its removal position is below
   `gc_horizon` in the sense of section 5.9 (the group that removed it ends at or before the horizon). GC removes its
   record (if still present) and references together (R2). It does not delete the part's manifest: the manifest
   belongs to its blobset and goes with it in step 2.
2. **Unreferenced blobsets.** A `committed` blobset with no references: one `multi` with a versioned `set` to
   `deleting` and `remove refs` (R1; fails if a reference appeared in the meantime), then delete the objects listed in
   the journal (blobs and manifests), the journal, then the node. Before it removes the node, here and in step 3, it writes a
   **tombstone** of the blobset to the meta store, which step 4 needs. GC finds candidates through the parts it collects
   and through `gc/released/*`: an owner that removes references of an operation or a backup records the released
   blobsets there in the same `multi`, and GC removes the record after trying each of them.
3. **Abandoned attempts.** GC lists the attempts of every node. A `writing` blobset whose owner is dead: one `multi`
   with a versioned `set` to `abandoned` (with the version read when it was found `writing`) and `remove refs`. An
   `abandoned` blobset (by GC or by its owner): delete as in step 2, and remove the attempt entry with the node.
4. **Orphan scan (backstop).** Catches objects whose blobset node no longer exists: zombie writers that kept writing
   after their attempt was abandoned (including a zombie's omap write that recreates a deleted journal object), and
   journal writes lost in crashes. Every blob, manifest, and journal key names its blobset, the blobset node is
   created before the first object, and UUIDs are never reused; so an object whose blobset node is gone can never
   become referenced. Rules, because the scan starts from the *absence* of Keeper state:
   - **Proof of the deletion.** A Keeper restored from a backup has forgotten blobsets that are committed. So an object is
     an orphan only if the tombstone of its blobset exists. If neither the node nor the tombstone exists, and the journal of
     the blobset names this catalog root, then Keeper has forgotten the blobset, and the scan sets the latch. Any other object
     is counted (`orphan_objects_unattributed` in `system.scmt_gc`) and never deleted. Tombstones expire after
     `tombstone_lifetime` (default 7 days); a zombie that writes even later sets the latch, although nothing is lost, or, if it
     only used keys that it had recorded before GC deleted the journal, leaves objects that are counted as unattributed.
   - **Probes need no proof.** `probes/<uuid>` is the object with which the S3 meta store checks the storage (section 5.15). It
     holds no data, belongs to no blobset and lives for milliseconds, so one that is still there after `orphan_grace` was left
     by a process that was killed. It is recorded, counted for the latch and deleted after `orphan_grace` as every candidate is.
   - **Linearizable checks.** The scanner calls `sync` on its Keeper session after listing each batch and before
     the existence checks, so a blobset created just before the blob was listed is visible.
   - **One scan for all tenants on RADOS** (section 4.6). It covers the namespaces of the disks that the leader knows, and those in
     which `gc_state/<root>/cluster_id` is the `cluster_id` of this catalog, so also a tenant whose last table is gone. The objects of
     every other namespace belong to another catalog and are left alone: Keeper knows none of its blobsets. Candidates are recorded in the
     meta store of their tenant, and the fraction below is checked for each tenant.
   - **Stripes on RADOS.** The scan lists RADOS objects, not blobs: a writer that was killed before it wrote the head of a blob leaves
     stripes that no listing of blobs shows. Each of them names its blobset, and is deleted by its own name. The stripes of a
     blob count once for the fraction.
   - **Two-phase deletion.** Candidates are recorded (`orphans/<root>/<scan_id>` in the meta store), re-checked
     after `orphan_grace` (default 24 hours), and only then deleted.
   - **Fail-closed latch.** If candidates exceed `orphan_max_fraction` of the scanned objects (default 1%, applied above
     `orphan_fraction_min_count` = 1000 candidates, because one zombie exceeds any fraction of a small storage) or
     `orphan_max_count` (default 1 million), the scan deletes nothing, sets a latch in Keeper and alerts; an operator clears it.
   - **Keeper regression detection.** `cluster_id` and `gc_generation` exist in both Keeper and the meta pool
     (`gc_state` object, one per catalog root, named by configuration rather than by `cluster_id`, so that a replaced
     Keeper finds the old state). The GC leader increments `gc_generation` in Keeper, then writes it to the meta pool
     with a compare-and-write that only ever raises it (`rados_write_op_omap_cmp` on RADOS, write-once generation keys
     on S3, section 5.15), so a zombie GC leader cannot lower it. Before every GC round it checks: Keeper's `cluster_id`
     equals the meta pool's; Keeper's `gc_generation` is not lower than the meta pool's; and, for every table that is
     not being purged, the position of the latest snapshot object in the meta pool is not above Keeper's log tail (this
     catches a restore point taken after the last GC round, when the generations are equal, until new commits overtake
     that position; after that the missing tombstones show it). If any check fails, Keeper was restored from an older state or
     replaced: **all** deletion (steps 1–4) stops until an operator decides. Data written after the Keeper restore point
     is then recoverable from the object storage.
   - **Commit records.** A blobset that was `writing` at a restore point later than the last round, and that was committed after it, has a node
     again, which looks like a failed attempt. So a statement that adds data writes the object `commits/<blobset>` to the meta store after its commit applied
     and before it is acknowledged, and step 3 looks for it before it deletes an `abandoned` blobset. If it exists, Keeper was restored: the latch
     is set, and nothing is deleted. Step 2 deletes the record with the journal. Merges need no record: their sources are in the restored catalog, and
     step 1 collects only parts that were removed before the round began (protocol section 8.11).

**Safety argument, in one place.**

- A blob is deleted only (a) via a `deleting` or `abandoned` blobset, which by R1 has no references and can never
  get one, or (b) by the orphan scan, whose blobset is gone forever: its tombstone says that GC ended it by (a).
- A part's references are removed only by GC (step 1), and only for parts removed from the catalog below
  `gc_horizon`. The GC horizon protocol (section 5.9) guarantees that no registered reader — query node or
  multi-step operation — is pinned below `gc_horizon`, and that a reader serves nothing until it has applied the log
  up to its pin. So readers and multi-step operations are protected by a Keeper-ordered protocol, not by timing.
- Manifests are deleted only with their blobset, so a part, backup, or operation that keeps a blobset alive keeps
  the manifests in it alive.
- Time-based parameters (`old_parts_lifetime`, `orphan_grace`, `blobset_owner_timeout`,
  `session_loss_query_grace`) only bound how long garbage lives or protect against operational accidents; none is
  needed for safety in the protocol model. One assumption about time exists: Keeper cannot be restored within 1 s (commit
  records, protocol section 8.11).
- A blob missing on read nevertheless raises a retryable exception, never marks a part broken.

**Sharing scope.** Blobsets live in one Keeper cluster (`/clickhouse/scmt/blobsets/`). A server
serves the tables of one Keeper cluster (section 6), so all tables that one statement can name are on the same one, and
parts are never shared between Keeper clusters. Across tenants (section 4.10) `ATTACH PARTITION FROM` /
`REPLACE PARTITION FROM` copy the data.

**Trade-off of blobset granularity.** A mutated part keeps its source blobset alive, including files of columns it
rewrote, until no part references that blobset. Merges eventually rewrite data into new blobsets, so the overhead is
temporary; `system.scmt_blobsets` shows it.

### 5.7 Multi-step operations

Operations that cannot be one `multi` of bounded size — `ATTACH PARTITION FROM` / `REPLACE PARTITION FROM` with many
parts, `BACKUP` — use a **persistent** operation record `ops/<op_id>` with `owner = (node_id, incarnation)`, `state`,
and the operation's **pinned position**. Its Keeper data version is the **operation version**; GC abandons an
operation of a dead owner (section 5.6, owner liveness) by a versioned `set` of its state, which changes that
version. Because the record is persistent and liveness is the owner node's heartbeat, a brief Keeper session loss
does not affect a multi-hour operation.

1. **Pin.** Create `ops/<op_id>` with its pinned position `P` through the GC horizon protocol (section 5.9): in one
   `multi` with the versioned same-value `set` of `gc_horizon` and a `check` that the table's log exists (so that no
   operation starts on a table being purged after the purge listed its operations, section 5.12), with
   `P = max(applied position, gc_horizon)`. If
   `P` is above the node's applied position, the operation first applies the log up to `P`. The source parts are the
   parts visible at `P`, or at any later position of the node's applied state: a part visible there was removed after
   `P`, so the pin protects it too.
2. **Reference, in batches** of at most `max_parts_per_commit`. The operation keeps the set of blobsets it has already
   referenced and references each blobset once, even if several source parts in different batches use it. Each `multi`:
   `check ops/<op_id>` (operation version), `create ops/<op_id>/batches/<k>` listing the batch's blobsets (so that GC
   can find and remove the references of an abandoned operation), and `create blobsets/<b>/refs/op-<op_id>` for every
   new blobset `b` of the batch. After a `multi` with unknown outcome (session loss during the request), the retry uses
   `CREATE_IF_NOT_EXISTS` for the batch record and these references. There is **no** check of `parts/<source_uuid>`: a
   source part may be merged away concurrently, which is fine. It is visible at `P`, so its removal position is above
   `P`; the persistent pin keeps `gc_horizon <= P`, so it is not collectable; by R2 its references exist; so by R1 the
   creation succeeds (this is R3 for operations). A `ZNONODE` without a failed operation-version check is a protocol
   violation: the operation aborts with an exception (fail-closed).
3. **Final commit.**
   - `ATTACH`/`REPLACE PARTITION FROM`: the owner first writes a manifest for every new part into a blobset of its own; on
     the same disk the manifests refer to the source's objects, otherwise the data is copied into that blobset. Then one
     `multi`: a versioned `set` of `ops/<op_id>` to state `committed` (the operation-version check, which also records the
     commit), the commit of the own blobset, fence and `layout_version` checks of the target table,
     the target's `DROP_RANGE` (for `REPLACE`), records and part references of the new parts (R3: the
     operation's own references keep the source's blobsets alive), and
     the group. A changed layout fails the statement, because the new parts are written for the old one. Then the `op-<op_id>` references are removed in batches, and the operation record last (which
     releases the pin).
   - `MOVE PARTITION TO TABLE`: the same steps and the same `multi`, which also consumes the source parts in the source table, as a merge
     does: it removes their records, checks the range fence of the partition, bumps its patch fence, and appends a `MOVE` group to the log of the source. So the rows are
     in exactly one of the tables. If a source part was merged or dropped meanwhile, the operation goes on with the parts that
     took its place (protocol specification, `M-OP-COMMIT-MOVE`). Tables on two Keeper clusters are refused.
   - `BACKUP`: in-place backups convert the `op-<op_id>` references to `backup-<id>` references (each batch checks
     the operation version and records its blobsets under `backups/<backup_id>/batches/<k>`, which a backup deletion
     later releases); copying backups copy the blobs and manifests, then remove the references. The operation record
     is removed last.
   - Across Keeper clusters (not reachable from SQL, because a server serves one, section 6) one `multi` cannot cover
     both tables: the owner copies the data into a new blobset on the
     target's cluster and commits it there, guarded by an operation record of kind `copy` in the target table, so it
     cannot commit after GC of that cluster abandoned it (protocol specification, `M-ATTACH-COPY`). An in-place
     `RESTORE` is guarded the same way, by a `restore` record in the new table that every batch sets.
   - The source parts are taken from the state at the pin or later. As upstream `assertNoPatchesForParts` does, the
     operation is refused while a source partition has patch parts not yet applied to the source parts; patch parts
     themselves are never copied, referenced, or backed up as parts.
   - The owner remembers the `czxid` and `ctime` of the last entry of that source state. `M-OP-REF`, backup conversion
     and activation, and the same-cluster final commit check that entry with `CheckStat` in their existing `multi`
     (`SOURCE-CHECK`, protocol section 9.2). If Keeper was restored, the write fails atomically and the operation stops
     for a retry. This is needed because these operations do not consume their source parts, and a restored operation
     record can have the same version the owner remembers. Merges and mutations keep their existing source-part,
     fence, metadata and layout checks, which are sufficient when those checks pass.
   - When the operation fails or is cancelled while its owner is alive (a refused validation, a failed final commit,
     `KILL QUERY`), the owner sets it `abandoned` itself; GC then cleans it up as below.
4. **Zombie owner.** If the owner is declared dead, GC sets the operation `abandoned` (changing its version), then
   removes its references, found through the batch records and recorded in `gc/released/*`, and finally the record (an
   `abandoned` record no longer pins). The pin is also serialized with log truncation: the pinning `multi` does a
   same-value `set` of the `snapshot` pointer, as a reader's registration does (section 5.8). A partitioned owner that
   is still running fails at its next `multi`, because every `multi` of the operation checks the operation version. The
   final commit can therefore never apply after abandonment.

### 5.8 Durable truth and snapshots

Keeper holds the log only for a bounded window, so the **authoritative state** of a table's catalog is: the latest
validated snapshot plus the log after it.

- **Snapshot content.** The set of active and detached parts (their catalog records), fence versions, layout
  version and full metadata, pending mutations, the last finished mutations (for `system.mutations`), and the
  **pending-removal list**: parts removed from the catalog but
  not yet collected, with their removal positions. With that list, log truncation never loses information GC needs.
- **Format.** Per-partition snapshot objects in the meta pool
  (`snapshots/<table_uuid>/<position>-<gc_generation>/<partition_id>`), plus a root object (`root.bin` in the same directory)
  listing them with their checksums. The GC generation is new in every round, so each attempt to write a snapshot has its own
  directory, and the leftovers of an attempt that failed, or that a former leader still writes, never collide with it. A
  partition object is rewritten only if the partition changed since the previous
  snapshot; unchanged partitions are referenced from the new root. On RADOS, partition objects use omap, one key per
  part and per pending removal; the checksum in the root is that of the same canonical bytes as on S3, so it covers all of them. A snapshot of a table with 1 million parts therefore rewrites only changed partitions.
- **Validation.** The snapshotter (on the GC leader) builds snapshot `S2` from snapshot `S1` plus the log. Before
  publishing, it loads `S2` back and compares its state checksum with the state it computed by replay, and also the lists that
  the state checksum does not cover (pending removals, finished mutations). Only then is
  the `snapshot` pointer updated (versioned `set`). A snapshot is made once the log has
  `shared_catalog.gc.snapshot_min_log_entries` (default 1000) entries after the previous one. The last
  `shared_catalog.gc.snapshot_retention` (default 3) snapshots are kept.
- **Retention.** The root names the directories of the snapshots before it. After a publication, GC lists the objects of the
  table (`listKeys`, section 5.15) and deletes those at or below the position of the pointer that none of the kept snapshots uses:
  older snapshots and attempts that were not published. It never deletes an object above the position it published, so a
  former leader that continues cannot delete an object of a snapshot of its successor.
- **Log retention.** GC reads the `snapshot` pointer (version `w`), calls `sync`, lists `readers/*` and `ops/*`, and
  computes `T = min(latest validated snapshot position, minimum applied position over readers/*, minimum pinned position
  over non-abandoned ops/*)`. It then sets `truncated_below = T` in the `snapshot` pointer **with expected version
  `w`**, and only after that deletes log nodes below `T`. Query pins do not hold the log: removed parts are carried in
  the pending-removal list. For the hygiene of section 5.6, GC also keeps the entries that removed parts which still wait for
  `old_parts_lifetime`, because the age of a removal is the age of its entry in Keeper time.
- **Commits that a node overtook.** A node that loads a snapshot does not see the groups between its old position and the
  snapshot. If the outcome of one of its commits is unknown at that moment, the log can no longer tell it, and the commit ends
  with an unknown outcome (protocol section 3.6, step 5) instead of being issued again.
- **Starting node.** A node reads the `snapshot` pointer (position `S`, version `w`) and `gc_horizon` (value `H`,
  version `u`), then registers in one `multi`: `create readers/<reader_id>` with applied position `S` and pinned
  position `max(S, H)`, a same-value `set` of `gc_horizon` with expected version `u`, and a same-value `set` of the
  `snapshot` pointer with expected version `w`. Registration and truncation thus both do versioned `set`s of the
  `snapshot` pointer and are serialized: either GC's truncation sees the new reader, or the registration fails and the
  node starts over from the new snapshot. Once registered, the log above `S` cannot be truncated. Detection
  (section 5.4) remains as a second line of defense.
- **Running node after a new session.** A registration may reuse the applied position instead of loading `S` only when its
  last applied entry has the same identity in Keeper and the position is not truncated. `log_lost` always forces the snapshot
  reload, and the new reader node passes the serving gate before a query starts. An operation owner follows the same rule
  before taking sources.
- **Serving gate.** The node loads snapshot `S`, applies the log, and starts serving the table only when its applied
  position is at least its pinned position. Parts removed between `S` and `H` may already have been collected, but
  the node never reads them: by the time it serves, it has applied their removal.

### 5.9 Reader positions and the GC horizon

`readers/<reader_id>` (ephemeral, one per query node and table) contains the reader's **pinned position** (the
oldest catalog position used by any of its running queries), its **applied position** (for log retention,
section 5.8), and its oldest bucket-map epoch. Multi-step operations pin through their persistent `ops/<op_id>`
record instead (section 5.7). Merge nodes need no reader
position: their source parts stay in the catalog until their own commit, and if a range drop removes them, a read
fails with a retryable exception and the merge commit would fail anyway.

**GC horizon protocol.** `gc_horizon` holds a position `H`; GC collects only parts removed below `H`, that is, parts
whose removal position (the end of the group that removed them) is at or before `H`. A reader pinned at or above `H`
reads only states at positions `≥ H`, in which such a part is already removed. (A strict `<` would protect no reader,
and would never free the parts removed by the last group of a table that gets no further commit, such as a
`TRUNCATE` of an idle table, because `H` never exceeds GC's applied position.)

- **Advancing (GC).** Read `gc_horizon` (value `H`, version `u`); apply the log at least up to `H`; `sync`; list
  `readers/*` and `ops/*` and compute `M`, the minimum of the pinned positions of readers and non-abandoned operations
  and of GC's own applied position (so `H` never exceeds what GC can evaluate, and a new GC leader that lags behind its
  predecessor does not compute `M < H`). GC asserts `M >= H` (a lower value is a `LOGICAL_ERROR` exception and stops
  GC). Then `set gc_horizon = M` **with expected version `u`**. Only after that `set` succeeds does GC collect below
  `M`.
- **Registering (reader or operation).** Read `gc_horizon` (value `H`, version `u`); choose the pinned position
  `P = max(own applied position, H)`; then, in one `multi`: `create readers/<reader_id>` (or `ops/<op_id>`) with `P`,
  and `set gc_horizon = H` **with expected version `u`** (same value, new version). If the `multi` fails, re-read and
  retry with random jitter (many nodes registering at cluster start conflict with each other on `gc_horizon`). The
  reader serves nothing (the operation selects no source parts) until it has applied the log up to `P`
  (section 5.8, serving gate).
- **Why this is safe.** Both sides do a versioned `set` of the same node, so they are serialized. If a reader
  registers after GC read version `u`, GC's `set` fails and GC recomputes with the new reader included. If GC's `set`
  happens first, the reader's `set` fails and it re-reads the new horizon and pins at or above it. A reader is never
  pinned below a horizon that GC acts on.
- **Moving a pin.** A registered reader only ever raises its pinned position (queries finish; new queries pin the
  current applied position, which is above the old pin), which needs no coordination. Lowering is never allowed.
- **Session loss.** The ephemeral node disappears, and GC may advance past this reader. The node therefore stops
  starting queries on the table, cancels running ones after `session_loss_query_grace`, and re-registers (as a new
  reader with a new reader ID, with the same `multi` as a starting node, including the `snapshot` pointer, with
  pinned position `max(applied, H)` and the serving gate; if the log was truncated past its applied position it
  reloads from the snapshot first) before serving again. Queries that still read a collected blob get a retryable
  exception. The grace period and `old_parts_lifetime` are hygiene; `old_parts_lifetime` is measured with Keeper time
  (the `ctime` of log nodes against the `mtime` of `gc/clock`, which GC sets).

### 5.10 Read path and consistency

Every node keeps in memory the catalog index (part records from the log and snapshot) of every table, and every active part
with its columns, checksums and index granularity from the manifest (section 7.6). The primary index of a part is loaded when a query
first needs it.

Consistency, decided per query:

- **Default: per-bucket snapshot.** Each bucket is read by exactly one node at one catalog position. A shard reads
  at `max(initiator position, own applied position)` (it waits if it is behind the initiator). Results contain every
  part the initiator had applied when the query started, each bucket is internally consistent, and no row is read
  twice (section 7.2 has the conditions); but different buckets may be read at slightly different positions, so one insert block or one
  `REPLACE PARTITION`, whose rows are in several buckets, can be partly visible (as with `Distributed` today). In this mode a
  bucket is never split between replicas (no parallel replicas inside a bucket), because replicas at different
  positions could read a merge's sources and its result. No multi-version part set is needed.
- A node applies its own commit before acknowledging an insert, so a later query from the same connection through the
  same initiator sees it.
- **Optional, later (P5): global snapshot** (`scmt_snapshot_reads = 1`). All shards read at the initiator's exact
  position. This needs each node to keep, per part, `added_at` / `removed_at` positions and to retain removed parts
  in memory until `gc_horizon` passes them, and a visibility filter in
  `SharedCatalogMergeTree` (the existing versioned visibility of `MergeTreeData`, `getVisibleDataPartsVector` with a
  CSN, belongs to transactions, which are a non-goal). A position older than what a node retains raises a retryable
  exception.

Read-your-writes from a different client connection: the client passes the position returned by its insert
(`scmt_min_catalog_version`), forwarded to shards; nodes wait until they have applied it. The client reads that
position with `scmtCatalogPosition(database, table)` on the node of the insert (`P1.13`).

### 5.11 Deduplication

- Path: `dedup/<partition_id>/<hash>`.
- **Hash definition.** As in `ReplicatedMergeTree`, every part produced from an insert block has its own block ID,
  computed from that part's data (the rows of its user partition), or, with
  `insert_deduplication_token`, from the token and the part's partition ID. One insert block with rows of `k` partitions
  creates `k` dedup nodes, all in the same `multi`. A retry of the same block produces the same parts, so the
  same IDs, and the whole retry is detected as a duplicate atomically. Buckets have no part in this (section 7.1).
- Window: GC keeps a hash while it is among the last `replicated_deduplication_window` hashes of its partition **and** younger
  than `replicated_deduplication_window_seconds`, like `ReplicatedMergeTree` (`M-DEDUP-CLEANUP`, protocol section 11.6). The age is
  measured with the clock of Keeper; `ReplicatedMergeTree` measures it from the newest hash of the table instead, so there the
  hashes of an idle table do not expire. The settings are read from `T/metadata`, so any GC leader can clean a table that it
  does not have. The two windows `..._for_async_inserts` have no effect: all inserts have the same kind of hash.
- Range drops (`DROP PARTITION`, `TRUNCATE`, `REPLACE PARTITION`) and `DETACH PARTITION` clear the hashes of the
  affected partitions that were created before the drop (before the command started, for `DETACH PARTITION`, which leaves
  later inserts active), as `ReplicatedMergeTree` does
  (`StorageReplicatedMergeTree::clearBlocksInPartition`), so that the same data can be inserted again. Each dedup node
  names the blobset and part it committed.
- Async inserts: each flushed part carries the hashes of its sub-inserts; the commit creates one dedup node per
  hash. On conflict, the duplicated sub-inserts are filtered out and the part is rewritten and retried, as in the
  existing async insert deduplication of `ReplicatedMergeTree`. Work item `P1.10`:
  - The part is written again under a new part UUID into the same blobset. The objects of the previous version stay in the
    blobset until GC deletes it: after an unknown outcome, a late copy of the `multi` with the previous version can still apply,
    when the hash it conflicted with was removed meanwhile. The commit then reports the version that is in the catalog.
  - An attempt that found duplicates does not count against `insert_keeper_max_retries`.
  - **A flush that meets a layout-changing `ALTER`** is repeated by the queue of asynchronous inserts, not by the sink: only the whole
    pipeline of the `INSERT` can compute the defaults and the materialized columns of the new structure. The sink abandons its blobset,
    applies the log up to the `ALTER`, and reports in its exception (`InsertMetadataOutdatedException`) that nothing was written. The
    queue then runs the same query again with the new metadata, as a flush that starts after the `ALTER`: a new basis, a new blobset, a
    new `M-INSERT`. It converts the parsed rows of the clients to the new types by the names of the columns. If a column of the inserts was
    dropped or renamed, the flush fails like every insert that names it after the `ALTER`.
  - The repetition has the deduplication hashes of the first attempt. A changed type changes the hash of the same rows, and then a
    duplicate of an insert from before the `ALTER` would not be found.
    For the same reason, rows that a client sends again only after such an `ALTER` are not found, as with any insert from before it.
  - There are at most 5 attempts (`MAX_FLUSH_ATTEMPTS`). If each of them meets an `ALTER`, all clients get the retryable exception.
  - A flush is repeated only if the failure is definitive and none of its rows is in a table. So it is not repeated after an unknown outcome
    that cannot be resolved, if another commit of the same block (more than `max_parts_per_commit` parts) succeeded, or if the refused table is the target
    of a materialized view, because the source table has the rows by then. In these cases all clients get the exception, as before.
  - A client with `wait_for_async_insert = 0` is not told when a flush is not repeated or fails after the 5 attempts, and its rows that are not
    committed are lost, as before. A client that must know that its rows are in the table needs `wait_for_async_insert = 1`.
  - There is no cache of the hashes on the node, and `async_insert_use_deduplication_cache` has no effect. In
    `ReplicatedMergeTree` the cache saves a failed request, not the write of the part, and it can report a hash that a `DROP
    PARTITION` on another replica removed. Here Keeper alone decides, and a duplicate costs one failed `multi`.

### 5.12 DDL, dictionaries, functions

Stateless query nodes and merge nodes need the same table definitions, user-defined functions, dictionaries used in
`DEFAULT` / `TTL` expressions, and named collections.

- Databases with `SharedCatalogMergeTree` tables must be `Replicated`; the table UUID is stable across nodes.
  `CREATE`, `DROP`, `RENAME` of tables go through the `Replicated` database DDL log. **`ALTER` of a
  `SharedCatalogMergeTree` table does not:** the catalog log is authoritative for table metadata (section 9.2).
- `DatabaseReplicated` keeps its own copy of every table's `CREATE` statement in Keeper and on disk, updated by
  `commitAlterTable` and verified through the replica digest (`checkDigestValid`). For `SharedCatalogMergeTree`
  tables this copy is a **stub** that never changes after `CREATE`: `ATTACH TABLE _ UUID '<uuid>' ENGINE =
  SharedCatalogMergeTree(...)`, the engine with its arguments, without the column list, keys, indices, projections,
  TTL, settings, or comment that the catalog owns (`DatabaseReplicated::getTableDefinitionToStore`).
  - **The definition in the catalog.** `T/metadata` holds, after the table metadata and the columns that commits
    check, the **definition** of the table: its full statement without the database, the name, and the UUID, with
    every setting that `MergeTreeSettings::loadFromQuery` added, including `disk` and `storage_policy` (protocol
    appendix A). Any node composes the full statement of a stub from it (`SharedCatalog::TableDefinition`); the engine
    and its arguments must be the stub's (`METADATA_MISMATCH`). A catalog created before `P1.19` has no definition:
    its stub fails with `CORRUPTED_DATA` (fail closed), its full statement still attaches.
  - **Attaching a columnless statement.** `DatabaseOnDisk` already accepts a stored statement without a column list
    when the engine declares the `supports_schema_inference` storage feature (`DatabaseOnDisk.cpp`). The engine
    declares it, and its factory creates a table without columns from the definition
    (`createSharedCatalogTableFromStub`); a table without a UUID names no catalog (`SUPPORT_IS_DISABLED`).
  - **Local metadata cache.** Each node keeps a non-authoritative copy of the definition of every table it has, keyed
    by the table UUID: `shared_catalog/metadata_cache/<uuid>.sql` on the database disk, replaced atomically whenever
    the table is constructed (before the database stores the stub) and removed when the table is dropped on the
    node, and after every applied `ALTER_METADATA` (`P2.7`). The catalog always wins. Before its first `ALTER`
    (metadata version 0) a table compares its structure with `T/metadata` when it loads its parts, and fails with
    `METADATA_MISMATCH`; after it, the table takes the metadata of the catalog, whatever definition the node had.
  - **Loading order and dependencies.** `TablesLoader` and the databases compute loading order and referential
    dependencies from stored statements (`getLoadingDependenciesFromCreateQuery`). A stub has no `DEFAULT`, `TTL`, or
    index expressions, so a table using `dictGet` could load before its dictionary, and `DROP DICTIONARY` dependency
    checks would miss it. Therefore, when the database reads a stub of this engine at startup, it substitutes the full
    statement composed from the local metadata cache, without Keeper (`DatabaseOrdinary::loadTablesMetadata`). A node
    without a cached definition keeps the stub: the table has no dependencies until its definition is read from the
    catalog (below), which registers them. Until then `DROP DICTIONARY` does not see the table. A columnless `CREATE`
    and `recoverLostReplica` register the dependencies of the composed statement. After every applied
    `ALTER_METADATA`, the engine re-registers its loading and referential dependencies in `DatabaseCatalog` from the
    catalog metadata (`P2.7`). In a database that is not `Replicated` it also rewrites the stored statement.
    The query that runs the `ALTER` does both under its DDL guard; on the other nodes a background task does, which
    retries until it gets the guard.
  - **Startup without Keeper.** A table loaded from the server's metadata (`FORCE_ATTACH` at startup, `FORCE_RESTORE`
    by `UNDROP`) is constructed with the structure from the local metadata cache, and nothing on that path contacts
    Keeper, so dependent views, `Distributed` tables, `system.columns`, and `SHOW CREATE TABLE` work. The table is
    **activated** later (the catalog node, the bucket map, the log applier, the working set, the reader registration):
    by a background task that retries with a backoff from 0.5 s to 10 s, or by the first query that needs the catalog.
    Until then, queries that read or write data fail with the retryable `SCMT_TABLE_NOT_SERVED` (there is no part set
    without the catalog); once an activation failed, a query fails at once instead of waiting for Keeper.
    A table that a query creates or attaches needs Keeper in the query, which fails if the catalog does not exist.
  - **Startup without a cached definition.** If the node has only the stub (the cache file was removed, or the metadata
    was restored without it), the table is loaded as a stand-in, `StorageSharedCatalogTableStub`, also without Keeper
    and whatever `async_load_databases` is, so the server always starts. The stand-in knows the name, the UUID, and the
    engine of the table, and never guesses the rest: `system.tables` lists the table, `system.columns` has no columns of
    it, and a query that needs its structure or data fails with the retryable `SCMT_TABLE_NOT_SERVED`. A background task
    reads the definition from `T/metadata`, with the backoff of the activation, creates the table from it as from a cached
    definition, writes the cache, and registers the dependencies; the first query makes the attempt itself unless one
    failed already. The database then replaces the stand-in with the table, which is activated as above. `DROP TABLE`
    and the recovery of a lost replica (`recoverLostReplica`) need only the UUID, so they work on the stand-in, also if
    the catalog of the table no longer exists and its definition can never be read.
  - **`CREATE` replay.** The `Replicated` database DDL entry carries the statement as the query stated it, the full
    statement or a stub. Executing the entry is keyed by the table UUID: if `tables/<uuid>` does not exist, the first
    executing node initializes the catalog from the full statement (`create` fails if a concurrent node did it first);
    otherwise the node attaches to the existing catalog and never initializes it again. A stub, or a `CREATE TABLE ...
    UUID '<uuid>' ENGINE = SharedCatalogMergeTree` without columns in any database, attaches to the catalog of the UUID
    with its definition (`UNKNOWN_TABLE` if there is none). In all cases the database stores the stub (in
    `DatabaseOnDisk::createTable`, through `getTableDefinitionToStore`).
  - Because the stub never changes, `commitAlterTable` is never called for these tables, digests never diverge, and a
    new or recovering replica (`recoverLostReplica`) creates the table from the stub and the definition (from the
    cache, or from the catalog on a new replica). The recovery matches these tables by UUID, as it matches
    `ReplicatedMergeTree` and `KeeperMap` tables, so a renamed table is renamed; a table that is no longer in the
    database is dropped on the recovering replica alone, never moved to the broken-tables database, which would discard
    the UUID that names its catalog.
  - `SHOW CREATE TABLE` and `system.tables.create_table_query` are composed from the definition the storage was
    created with, not from the stored statement (`DatabaseOnDisk::getCreateTableQueryImpl`).
  - **`BACKUP` / `RESTORE` of the database.** The backup entry of the table contains the composed full statement, not
    the stub (`DatabaseReplicated::getTablesForBackup`). `RESTORE` into a `Replicated` database creates the table from
    the full statement, with a new UUID and a new catalog (section 5.14), and stores the stub; `RESTORE` into an `Atomic`
    database stores the full statement.
  - Since the database never stores catalog-owned metadata, the database itself can be on an auxiliary Keeper cluster
    (`Replicated('<name>:<path>', ...)`). The catalogs of its tables are still on the server's main one (section 6).
- UDFs use the Keeper-backed storage (`user_defined_zookeeper_path`); named collections use Keeper storage;
  dictionaries are created by DDL in `Replicated` databases.
- **Catalog attachments and drop ownership.** `T/attachments/<owner>` is a persistent record of each logical database
  that has the table attached. All replicas of one `Replicated` database share the owner derived from its Keeper name
  and path; another database has a different owner. Creating a table registers its owner, which stays while its server is
  offline; so does activating one, except in a `Replicated` database. The ephemeral `T/readers` registry keeps its existing role in the GC horizon protocol;
  it does not prove that no offline attachment exists. Registration, owner removal, and the decision that no owner
  remains serialize through the data version of `T/attachments` and the state of `T/dropped`, so an attachment cannot
  race a last-user drop into purging a live catalog. An owner that cannot be matched to the database metadata fails
  closed and keeps the catalog live. A `RENAME TABLE` or `EXCHANGE TABLES` between databases transfers the owner in
  one `multi`, creating the destination before removing the source, so a concurrent last-user drop cannot use a moment
  without an owner. The table is loaded and activated first, because both register the database it is in. Recovery of a
  lost replica instead drops a shared table locally, without moving it to the broken-tables database; the replicated
  database's shared owner remains. Catalogs created before the attachment
  registry have no `T/attachments`: an automatic last-replica database drop leaves them live, because their complete
  set of owners is unknown.
- **A table of a `Replicated` database whose replica was removed.** `SYSTEM DROP DATABASE REPLICA` can remove the last replica
  of a database while its server is stopped. When the server starts again, a table that the database has only checks that its
  owner is still registered, and never registers it: nothing would remove the owner again, and the catalog would never be
  dropped. If the owner is missing, the table is not activated. Queries fail with `SCMT_TABLE_NOT_SERVED` and the reason, and
  the table checks again in the background, at most every 10 seconds. The same holds for a server that has not executed the
  `DROP TABLE` of another replica yet. The ways out are `DROP DATABASE`, or `SYSTEM RESTORE DATABASE REPLICA`, which registers
  the owners of the tables again if their catalogs are still live. A table that was active when its replica was removed (the
  server had lost its Keeper session) goes on serving until its server restarts or the database is detached. It does not
  register the owner either, and it does not keep the catalog from being dropped, so its data can be purged. Registration
  checks the replica in the database's Keeper between its read and its write, and every drop changes the version that the
  write checks (protocol section 11.4).
- **A catalog without a table in the database.** `DETACH TABLE PERMANENTLY` keeps the owner, because the table can be attached
  again: the catalog lives as long as the database, and is dropped with its last replica. The same holds for the catalog of a
  `CREATE TABLE` that failed after it had registered the owner, and of a table that `CREATE OR REPLACE TABLE` replaced and did
  not drop. The database has no stub of these tables, so it records their catalogs in its own Keeper, before the owner is
  registered and in the transaction that removes the stub (protocol section 11.4). In a database without a DDL log, `DROP
  DATABASE` removes the owner for its detached tables, which it finds by their definitions on disk, and for the failed `CREATE
  TABLE` and `ATTACH TABLE` queries, which it finds by local records in `shared_catalog/uncommitted_tables/`. It does this before
  it removes the database, and fails if Keeper is not available: the database then stays, and can be dropped later.
- `DROP TABLE` removes the database's attachment and marks the table dropped in Keeper (`tables/<uuid>/dropped`) only
  when no other attachment remains. The state is tagged with the database log entry, so that a replica that executes an
  older `DROP` or `UNDROP` entry late does not undo a newer one. `InterpreterDropQuery` does this before the table is
  shut down: executed from a DDL entry of a `Replicated` database, or in a database without a DDL log (with an empty
  entry, which never replaces a tagged one). A drop local to one replica that is not the last, or the recovery of a lost
  replica, never writes the drop state and never removes the shared attachment. When the last replica of a `Replicated`
  database is dropped, `DatabaseReplicated::drop` and `dropReplica` atomically set the database root to `DROPPED`, remove
  its last `replicas` node and create the tombstone `<zookeeper_path>/tombstone-<random UUID>`, collect the UUIDs of its
  `SharedCatalogMergeTree` stubs from `<zookeeper_path>/metadata` and of the catalogs that it recorded without a stub, then remove the database's attachment from each catalog
  and mark only catalogs with no other attachment dropped, and at last remove the database's subtree.
  The `DROPPED` root prevents another database from being created at that Keeper path while cleanup is incomplete. A later
  `SYSTEM DROP DATABASE REPLICA` repeats the catalog cleanup and the removal without requiring the original
  replica node, also while the first cleanup still runs. Every write of a cleanup depends on the tombstone that it read,
  so a cleanup that is overtaken by another one, after which a new database is created at the same path, changes nothing
  in the new database (protocol section 11.4). Thus another database that has the same catalog by UUID keeps it live, even
  while that database's server is stopped. `TRUNCATE` of the table is not replicated through
  the DDL log: the replica that runs it truncates the shared catalog once, and a replica that executed the entry later
  would drop the parts inserted after it. Neither are mutations (`ALTER ... UPDATE / DELETE / MATERIALIZE`, `DELETE`,
  `P2.6`): each replica would commit the mutation again, and `UPDATE a = a + 1` would be applied once per replica.
  After `database_atomic_delay_before_drop_table_sec`, GC moves the table to `purging` (after which `UNDROP` fails),
  publishes a final snapshot at the log tip, removes the table's log (from then on no lagging node can commit into
  it or pin it for a multi-step operation, which checks the log, section 5.7), abandons its operations, then the
  records and references of all its parts (R2), which frees blobsets not shared with other tables, then the table's
  Keeper subtree and snapshots. Nodes watch `dropped` and stop serving the table when it is `purging`.
  `UNDROP` works until the table is `purging`.

### 5.13 System tables and logs

- `system.parts` shows all active parts of the catalog on every node (section 7.6).
- `system.part_log` entries are written by the node that performed the operation (a merge node for merges), and only by it.
  `RemovePart` is written once per part, when the commit that removes it from the catalog succeeds, by the node of that
  commit: the sources of a merge or mutation by the node that executed it, the parts of `DROP PART`, `DROP PARTITION` and
  `TRUNCATE` by the node that ran the query. A node that only forgets a part it
  has in memory, and GC, which deletes the blobs later, write nothing; `DROP TABLE` writes nothing either.
- New: `system.scmt_catalog` (applied position, snapshot, lag, skipped groups), `system.scmt_blobsets`,
  `system.merge_assignments`, `system.bucket_map`, `system.scmt_gc` (latch state and reason, last round,
  orphan scan with the candidates that wait for `orphan_grace`).
- `CHECK TABLE [db.]table [PARTITION ... | PART ...]` (`P5.8`) checks the data of the parts, and `SYSTEM CHECK SCMT CATALOG` below
  the catalog. It only reads: it never detaches, removes or rewrites a part, and commits nothing.
  - **What is checked.** The active parts, with projections and patch parts, of one state of the catalog: the log is applied to
    its tip after `sync`, a query pin is taken (section 5.9), and then the state. The pin lasts as long as the check, so merges,
    drops and GC meanwhile neither fail the check nor add parts to it. The parts come from the catalog records, not from the
    parts the node has in memory, so a part whose manifest is damaged, which no node can load, is checked too. `PARTITION` includes the patch parts that update the partition.
  - **How.** The manifest is read again and compared with `manifest_checksum` of the catalog record; every file is read from the
    object storage, not from a cache of the node, and compared with `checksums.txt`; of a blob that `checksums.txt` does not list,
    the existence and size are compared with the manifest.
  - **A failed part or an exception.** Damaged data, and a blob or manifest that is missing or has a wrong size, is a failed part
    (`is_passed = 0`). An error of the access to Keeper or to the object storage, a cancellation, or an error of the server says
    nothing about the data, and is an exception. A read can fail as an error of the access because the blob is truncated (S3
    refuses a range after its end), so after such an error the sizes of all blobs of the part are compared before the error is
    thrown. Without the reader node of its pin, the node cannot tell a lost blob from a collected one: a failed part is reported
    only if that reader node still exists after the failure (`ReaderRegistration::isPinProtected`); otherwise the query fails
    with the retryable `ABORTED`.
  - **On RADOS** the `errno` of librados decides (`RadosException`). `ENOENT`, `ENODATA` and `EIO` are errors of the data, so the part
    fails. `EIO` is one because the OSD repairs an object from an intact copy, or from enough shards, while it serves the read, and
    answers `EIO` only when there is none; the exception is a pool with the flag `eio`, which an operator sets by hand. A timeout,
    a lost connection, a client on the blocklist, missing capabilities, and a full pool are errors of the access, so the query fails.
- `SYSTEM CHECK SCMT CATALOG [db.]table` is the catalog invariant checker of the fault-injection test plan (section 2,
  item 3). It returns one row per violation, with the columns `invariant` (the name in protocol section 6, or
  `RULE-4.3-1`), `path` (the Keeper node), and `found`; no row means that every invariant it checks holds. A violation
  is a row, never an exception; a catalog it cannot read is an exception (no catalog, a table being purged, a published
  snapshot with a missing or damaged object, a record of an unsupported format version or that does not parse, a Keeper error). It needs the grant of
  `CHECK TABLE` (`SHOW TABLES` on the table). It is a `SYSTEM` statement rather than a system table because it reads
  the whole catalog of one table after `sync` and applies its log, which is not a scan to run for every table.

  It reads the tree after `sync`, builds an applied state of its own (`SharedCatalog::checkCatalog`), and compares. The state
  is that of the whole log `T/log`; if the log is truncated (`truncated_below > 0`), it is the state in the published snapshot
  (section 5.8) with the log after it. The comparisons of the tree with the applied state are bracketed by
  the child version of `T/log` and repeated when a group was committed or entries were deleted meanwhile, so they see one
  state. A snapshot that GC replaced and deleted while the checker loaded it is read again. The other
  checks read in an order in which a concurrent writer cannot produce a false row, and re-read before reporting. It
  checks:

  | Invariant | What a consistent read checks |
  |-----------|-------------------------------|
  | `I-LOG` | `T/log` exists while the table is not purged; it has only `entry-<seq>` children; the entries are consecutive from 0, or from `truncated_below` if the log is truncated, and reach the snapshot position; entry 0 and only entry 0 is `CREATE_TABLE`; every header is followed by exactly its `part_count` part nodes and no part node follows no header; no two headers share a `commit_id` (item 2 of the resolution oracle); no group is skipped by the defense-in-depth checks of protocol section 5.3 (a skipped group is reported under the invariant its reason breaks); `T/metadata` holds the applied metadata at the applied metadata version. |
  | `I-PART` | Every record `T/parts/<u>` is at data version 0 or 1, with the state in its data matching the version; at version 0 the part is active in the applied state, or removed by a range drop and not yet collected; at version 1 it is detached; every active and detached part of the applied state has its record; a record lists the blobsets of the part node. |
  | `I-FENCE` | `T/table_fence` and every `T/fences/<q>` are at the version the applied state has; no fence exists that no group bumped. |
  | `I-PATCH` | The same for `T/patch_fences/<q>`. |
  | `I-MUT` | `T/mutation_fence` is at the applied mutation fence version. |
  | `I-LAYOUT` | `T/layout_version` is at the applied layout version; no active or detached part has a layout above it. |
  | `R1` | For every blobset of the table and every blobset a record of the table lists: `refs` exists if and only if the blobset is `writing` or `committed`. |
  | `R2` | For every record `T/parts/<u>`, `R/blobsets/<b>/refs/<u>` exists for every `b` it lists. |
  | `I-BS1` | The data version of a blobset matches its state (0 `writing`, 1 `committed` or `abandoned`, 2 `deleting`); a `writing` blobset has its attempt entry `R/nodes/<n>/attempts/<b>`, a `committed` or `deleting` one has none; no attempt entry of the table is without its blobset. |
  | `I-H1` | Every reader `T/readers/<r>` and every pinning operation `T/ops/<o>` pins at least `H` of `T/gc_horizon`. |
  | `I-H2` | Every part removed at a position above `H` still has its references, and the record of one covered by a range drop. |
  | `I-T1` | `truncated_below` is at most the snapshot position, `applied + 1` of every reader, and `pinned + 1` of every pinning operation. The pointer `T/snapshot` names a snapshot with a checksum, or it is the one that `M-TABLE-CREATE` writes. If the log is truncated, the snapshot has the position and the checksum of the pointer, and its position is the end of a group. If the log is whole, the state that the log gives at the position of the pointer has the checksum of the pointer. |
  | `RULE-4.3-1` | `T` has no child that the frozen layout does not define (rule 1 of protocol section 4.3). |

  It cannot check, from one read of the tree: `I-BASIS`, `I-OP`, `I-GC`, `R3`, and the parts of `I-FENCE`, `I-LAYOUT`,
  `I-MUT` and `I-PATCH` that are about what a `multi` checks (these are properties of the writes, which the model of
  `P0.2`–`P0.4` and the fault-injection tests check); `I-BS2` (it needs the object store); `I-PART`'s "a record never
  returns to version 0" beyond the version values (the history of a node is not in the tree); the references of other
  tables' parts to the table's blobsets (another table's log is needed); and `I-BS1`'s "every attempt leaves `writing`
  eventually" (a liveness property). Of a truncated part of the log, only its result in the snapshot is checked: not the
  structure of its groups, its `commit_id`s, or the groups that every node skipped in it. While the log is whole, the checker does not read the objects
  of the snapshot, only its pointer.

  Two states are no violation. Entries below `truncated_below` can still exist: `M-TRUNCATE` announces the value, `M-LOG-DELETE`
  deletes them afterwards, and if the leader dies in between, a later leader does (protocol section 10.2). And
  `truncated_below` can be above `H`: a long query holds the GC horizon, not the log. The snapshot carries the parts that
  wait for GC, so `I-H2` holds for them although the groups that removed them are truncated.

### 5.14 Backup

`BACKUP TABLE` is a multi-step operation (section 5.7) at a pinned position: it references every blobset used at
that position, then either copies the blobs and drops the references, or (in-place backup within the same Ceph
cluster and Keeper cluster) keeps `backup-<id>` references until the backup is deleted.

- **Copying backup** (the default). The files of the parts are written to the destination in the layout of any `MergeTree`
  table, so `RESTORE` works in both directions between `SharedCatalogMergeTree` and `MergeTree` (with
  `allow_different_table_def`), and incremental backups work. The data is read from the objects of the table and written by
  the backup engine, so neither the disk of the table nor the destination has to be an S3 service. Every file of a part
  that is an object is a whole object, and its backup entry names it (`IBackupEntry::getSourceObject`): when the
  destination is on the same S3 service as the disk of the table, the backup writer copies it on the side of the storage
  (`CopyObject`, `UploadPartCopy`, `allow_s3_native_copy`), as for `MergeTree`; the files in the manifest are written from
  memory. The objects are protected by the references of the operation until all files are written, a native copy as any
  other read. A completion hook in
  `src/Backups/` (`IBackupCompletionHook`) commits and releases the operation when the files are written; if the backup
  fails or is cancelled, the operation is abandoned and GC releases the references.
- **In-place backup** (`BACKUP ... SETTINGS shared_catalog_in_place = 1`). The destination gets only the definition and the
  snapshot of the backed up parts (one file per table). The data stays where it is, protected by the references of
  `R/backups/<id>`, also when the table is dropped, until `SYSTEM DROP SCMT BACKUP '<backup ID or UUID>'` (grant
  `SYSTEM UNFREEZE`). Deleting the files at the destination does not release the data. It protects from logical errors, not
  from the loss of the storage or of Keeper. It is refused with `ON CLUSTER`.
- **What is refused**, because the backup would not have the data of the table: partitions with patch parts that are not
  applied, as for `ATTACH PARTITION FROM` (section 5.7), and a table whose parts an `ALTER` has not converted yet. An ordinary
  mutation that is not applied is written for information, as with `MergeTree`; `RESTORE` does not run it.
- **`RESTORE`** writes new parts: copied data, or, in place, new manifests that refer to the same objects (subject to R1–R3).
  A copied file that is an object goes to a key that the journal of the blobset of the batch allocates, as for any write,
  and the backup reader copies it there on the side of the storage when the backup is on the same S3 service.
  A restored part keeps its level only if that is valid for the target table, by the rule of `MergeTree` (protocol section
  5.1); otherwise `FINAL` would not collapse its rows.
  An in-place backup can be restored only to the disk that has its data. Every batch of a restore sets the `restore`
  operation record of the target table, checks the backup record of an in-place backup, and checks the target's
  `layout_version` and the fences of its partitions, so a batch is never committed twice or after the restore was abandoned,
  never with an outdated layout, and never after a `DROP PARTITION` that ran during the restore. A restore that fails keeps
  the batches it committed, as with `MergeTree`.
- **Broken parts in a `RESTORE`.** `restore_broken_parts_as_detached` is not supported. A part of the backup that cannot
  be loaded fails the `RESTORE`; with the setting, the error is `NOT_IMPLEMENTED` and says that it is not supported. The
  catalog has no write that adds a part as detached (protocol section 7.4: `M-DETACH` takes an active part), and such a
  write is not worth its protocol, model and test cost. The setting changes nothing while no part is broken. A transient
  failure to load a part keeps its own error. To get the other data of such a backup, restore the other partitions into a
  new table with the `PARTITIONS` clause, which works for both kinds of backup. From a copying backup, all parts that are not
  broken can be recovered: restore into a `MergeTree` table with the setting and `allow_different_table_def`, then copy the
  rows with `INSERT ... SELECT`.
- **The catalog of a restored table is always its own.** The table that `RESTORE` creates has a new UUID, so a new catalog:
  `RESTORE` never attaches the catalog of the source, also when the source was dropped, or is still there under the same
  name in another database. A restore into an existing table (`allow_non_empty_tables`, or an empty one) adds the parts to
  the catalog of that table.
- **`ON CLUSTER`.** The hosts serve the same table, so one host writes the data to the paths of all of them, and one host
  restores it; the others apply the log.

### 5.15 Meta store

Journals, manifests, GC state, orphan candidates, and snapshots need operations that `IObjectStorage` does not
offer: exclusive creation, keyed maps, and monotonic compare-and-write. They go through a separate interface,
`ICatalogMetaStore` (in `src/Storages/MergeTree/SharedCatalog/`). `createCatalogMetaStore` makes it from the object storage of the
table's disk: the RADOS layout for `rados` (`P1R.14`), otherwise the plain one, which needs `s3` or `local_blob_storage`.

| Operation | Used for | RADOS (meta pool) | S3 / MinIO | `local_blob_storage` |
|-----------|----------|-------------------|------------|----------------------|
| `putIfAbsent(key, bytes)` | snapshot objects, plain manifests, orphan candidate lists, tombstones, commit records | `rados_write_op_create` exclusive + `write_full` | `PutObject` with `If-None-Match: *` (already used by the Iceberg writer in this tree) | file created with `O_EXCL`, then `fsync` |
| `get`, `getRange`, `remove` | all; `remove` by GC only | read / remove | `GetObject` / `DeleteObject` | file read / unlink |
| `listKeys(directory)`, `listPage` (resumable pages, optionally with the time of the last change), `removeDirectory` | snapshot objects of one table, candidate lists, tombstones, the orphan scan; by GC only | an index per table for its snapshots, otherwise PG slices of the pool filtered by prefix (below) | `ListObjectsV2` with the prefix | list the directory recursively |
| `mapCreate(key, entries, payload)` | omap manifests, snapshot partitions | exclusive create + `omap_set2` + payload | not used (plain manifest instead) | not used |
| `mapAppend(key, entries)` | blobset journals; the value of an entry is the catalog root, so that the orphan scan knows whose blobset it is | `omap_set2` (no read-modify-write) | write-once chunk `key/<uuid>` | file per chunk in a directory |
| `mapRead(key, keys or all)` | journals, omap manifests, snapshot partitions | `omap_get_vals2` (paginated) / `omap_get_vals_by_keys2` | list `key/` + get chunks | list directory |
| `raiseMonotonic(key, value)` | `gc_state` (`cluster_id`, `gc_generation`; one key per catalog root, named by configuration) | `omap_cmp` (less than) + `omap_set2` of a 20-digit value in one operation | write-once object `key/<zero-padded value>` with `If-None-Match: *`; current value = largest key, so a lower value can never win | `O_EXCL` file per value |

Keys live under `<root>/meta/` in the same bucket for S3 and `local_blob_storage`, and in the meta pool (tenant
namespace) for RADOS. Whether the MinIO version used in CI honours `If-None-Match` on `PutObject` is verified in P1;
the S3 meta store refuses to start if a probe write shows it is ignored. The probe is the object `probes/<uuid>`, which is removed at
once; what a killed process leaves of it is deleted by the orphan scan (section 5.6).

**RADOS layout** (`P1R.14`). A key is the name of one RADOS object, without a prefix; the bytes are its payload, the entries of a map its
omap. Creation is one atomic operation (exclusive create, payload, omap, xattr `ch.id`). Three points differ from the plain layout:

- **Lost replies.** A write that times out is issued again, at most three times in total. If the retry of a creation finds an object,
  its `ch.id` tells whether the earlier attempt made it, so `putIfAbsent` answers "created" to exactly one caller. Appending to a
  map and raising a value can be repeated and can be applied late without harm. A late *removal* is harmless because keys are not
  used again: they contain a random UUID or a GC generation.
- **Listing.** RADOS lists only whole pools (section 4.6). `listPage` therefore walks one slice of the hash space per page; the cursor is
  `<slice>/<number of slices>`, which any process can continue, also after the number of PGs changed. The size of a page is kept
  on average only. One listing of a directory costs one walk over the meta pool, whatever its size, and the times of the
  last change cost one `stat` per object, so they are read only for the expiry of tombstones, once per orphan scan.
- **Index of snapshots.** GC lists the snapshot objects of a table after each of its snapshots, which must not walk the pool. The omap of
  the object `snapshots/<table_uuid>` has an entry for every object below it, written before the object and removed after it. An entry
  without an object is possible and harmless; an object without an entry is what a former GC leader can leave behind after the
  purge of the table, and the orphan scan, which does not use the index, finds it.

`clickhouse disks --query "catalog-meta-store <action> <key>"` reads and changes the meta store of a disk, for the runbook (`P6.3`).

### 5.16 Leader elections

Two leader roles:

- **GC leader** (one per Keeper cluster): garbage collection, the orphan scan, snapshots, and log truncation for all
  tables. Candidates under `/clickhouse/scmt/leaders/gc/`.
- **Scheduler leader** (one per table): merge scheduling (section 8.2), or the P1 interim merge path (section 8.1).
  Candidates under `tables/<table_uuid>/leaders/scheduler/`.

Mechanism: each eligible node creates an ephemeral sequential `candidate-<seq>`; the lowest sequence number is the
leader; every other candidate watches its predecessor. **Fencing:** every Keeper `multi` issued in a leader role
includes a `check` that the leader's own candidate node exists; the GC leader's also check the current round's
`gc_generation` version and the absence of `gc/latch` (section 5.6). After a session loss the node is gone, so a zombie
leader's Keeper writes fail. In `merges_executor = 'service'` (`P2.5`), a query node executing `OPTIMIZE` also writes
`M-ASSIGN` with `SCHED-FENCE` against the current `merge_worker` scheduler leader's candidate to ensure a live
merge-worker leader exists; any concurrent overlapping assignment is cancelled by `MergeScheduler` (`M-CANCEL`) or
rejected by `M-MERGE` (`remove T/parts/<uuid> v0`). This includes the merge commits of the P1 interim path, which the scheduler leader
issues in its role. A zombie GC leader's non-Keeper actions are harmless by construction: it deletes objects only of
blobsets whose `deleting` / `abandoned` transition already committed (idempotent deletes), the orphan scan's
second-phase re-check is a fenced Keeper `multi` per batch, and `gc_generation` can only be raised (section 5.15).
The protocol model includes a zombie leader as an adversary. (The existing `src/Storages/MergeTree/LeaderElection.h`
only cleans up legacy election nodes of `ReplicatedMergeTree`, so it is not reused.)

Eligibility: server settings `shared_catalog.gc_leader_eligible` and `shared_catalog.scheduler_eligible`, by default true on a server.
For the GC leader the default also follows the credential, not the role (`P3.2`): a server is a candidate only if it can read the
`gc_keyring` of every `rados` disk of its configuration that has a `meta_pool`. So all servers can have the same configuration, and the
keyring file decides which of them collect garbage. A server without the file is not a candidate, says so in its log and in
`eligible` of `system.scmt_gc`, and refuses `SYSTEM SCMT GC`. If `gc_leader_eligible` is set to true and the credential is missing, the server
reports `INVALID_CONFIG_PARAMETER`. A deployment without merge nodes (`merges_executor = 'local'`) needs the GC keyring on at least one
query node, which weakens the separation; production deployments should run at least one merge node. On other storages than RADOS there is
no second credential, and only the setting decides.

## 6. Keeper sizing

Per active part in steady state (log entries are truncated after snapshots):

| Item | Approximate size |
|------|------------------|
| `parts/<uuid>` record | ~150 B |
| blobset node with owner and state | ~250 B |
| `refs/` children (1–2 per part on average) | ~150 B each |
| dedup nodes (amortized over the window) | ~100–300 B |
| znode overhead (several nodes per part) | ~400 B |

Per table, partition, node, or operation (independent of the part count):

| Item | Approximate size | Count |
|------|------------------|-------|
| `readers/<reader_id>` | ~200 B | query nodes × tables |
| `ops/<op_id>` | ~300 B | running multi-step operations |
| `fences/<partition_id>`, `patch_fences/<partition_id>` | ~100 B each | partitions that ever had a range drop or lightweight update (never deleted) |
| `merges/queue/<id>` | ~500 B | pending assignments (bounded by scheduler settings) |
| `nodes/<node_id>`, leader candidates (section 5.16) | ~150 B each | nodes; eligible nodes × tables for the scheduler |
| table nodes (`metadata`, `layout_version`, `mutation_fence`, `snapshot`, `gc_horizon`, `table_fence`, `bucket_map`) | ~2–20 KB per table, dominated by `metadata` | tables |

The estimate was 1–1.5 KB per part; `P0.9` measured **about 2.2 KB per part** of resident memory (5 znodes with their
long paths), so 1 million active parts take about 2.2 GB of Keeper memory, plus the log window
(~0.9 KB per entry) and the per-table items above, which matter only with tens of thousands of tables or partitions. The target for one Keeper cluster is at most ~500 thousand active parts across its tables. `P0.9` also measured about 20 KB per table (4 KiB `metadata`, 32 partitions) and 0.57 KB per
`readers/<reader_id>` node, and 500 thousand parts with two log entries each in 2.1 GiB
(`design/keeper-capacity/report.md`).

**Measured at the target in `P1.25`** (`design/keeper-capacity/sizing.md`: one Keeper server on a dedicated machine, the engine's own
transactions):

- Memory: 2.1 KB per part, 2.7 KB with its deduplication hash, and 0.4 KB per log entry. 500 thousand parts, 10 thousand tables and the
  readers of 50 nodes take 2.4 GB together, 3.3 GB at the peak. A Keeper server gets 8 GB.
- The median commit takes 1.0 ms at 500 inserts per second, with no parts as with 1 million. The longest commits grow with the number of
  parts, to 0.5 s at 1 million: they wait for Keeper's own snapshots.
- Capacity: about 3,000 inserts per second with their merges, collection and log truncation; about 2,200 with three servers on one host.
- Idle tables: a node sends Keeper about 0.05 requests per second for a table without work, three small checks against lost watches per
  minute (0.054 with the GC rounds, measured over 4 minutes with 100 tables). 10 thousand tables on 50 nodes extrapolate to about 25
  thousand requests per second, 4% of what one server answers (0.65 million). Before the follow-up of `P1.25` it was 2.6 per second and
  table, 1.3 million together. In the 120 s of the `engine` scenario, which contain a complete GC pass of each new table (about 12 requests):
  0.14 per second and table with 100 tables, 0.06 with 500; before, 3.2 and 2.8 on the same machine.
- **Measured GC limit.** With the default 16 workers and batches of 100, three low-load repetitions on local NVMe sustained
  **340.9–366.5 parts/s**. Object deletion took 29.0–31.3 s of each 32.7–35.3 s continuation measurement. Moving only the object store
  to tmpfs raised the same real collector to **835.4 parts/s**, above the roughly 790 removed parts/s produced by the current 720 one-part
  inserts/s, but still below the 1,000 parts/s target. The remaining gap is therefore specific to local object deletion.
  On RADOS with one OSD (2026-12-31) the defaults sustained **702–770 parts/s** and 64 workers 1,001–1,036 when nothing else ran. Next to about 590 one-part
  inserts/s the defaults fell behind, and the backlog of removed parts grew; at 211 inserts/s it stayed bounded ([follow-up](orbit-task:35O4k7DtKIulzGncOznGk)). Phase timings and raw rows:
  `design/scmt-hot-paths/README.md`, sections "Concurrent GC and its measured limit" and "GC on RADOS".

Commit rate = insert blocks + merges + mutations + drops; the protocol specification (section 12.3) counts the
operations per commit: 12 for a one-part insert including its intent, `4 + 5k` for a `k`-part insert block, about 15
for a merge of five parts. Over its whole life, with its merge and its collection, an inserted part costs about 32 (`P1.25`).

**One Keeper cluster per server** (decision of 2026-12-24, section 13). A server serves the `SharedCatalogMergeTree`
tables of one Keeper cluster, its main one (`<zookeeper>`). A table does not choose its Keeper cluster: the engine takes
no Keeper path, and an engine argument that names an auxiliary ZooKeeper is refused, as is any path. Growth beyond one
Keeper cluster means a separate installation, with its own servers, Keeper cluster, and data location: the garbage
collection of an installation knows only the blobsets in its own Keeper cluster (section 5.6). Data moves between
installations by copying (`README.md`, "Copying data to another installation").

## 7. G2 — Elastic shards

### 7.1 Buckets are ranges of the hash of the sharding key

**Decision D3 (owner, 2026-12-29): logical ranges.** A table is divided between the shards by ranges of `sipHash64(<sharding key>)`; its
data is not divided. [`P4.1`](bucket-benchmark/README.md) compared this with 16 physical buckets: with them loads took 2.1 times as long,
merges 1.8 times, and the p99 of small inserts was 7 to 9 times as high, because every insert wrote 16 parts instead of one. So:

- an insert writes one part per user partition, and merges join the parts of a user partition, whatever the ranges are;
- partition IDs, partition commands, fences, deduplication hashes and the limits on parts work on user partitions: nothing is expanded;
- one part can have rows of every range. A range is only a condition on the rows that a node reads.

**The ranges.** The values of the hash are divided into `bucket_count` (`N`) equal ranges, called buckets: bucket `b` is
`[b · 2^64 / N, (b + 1) · 2^64 / N)`. The map of section 7.3 gives every bucket to a shard. A bucket has no parts, no files and no Keeper nodes;
`N` is only the size of the pieces in which a table moves between shards. More buckets therefore cost no parts any more, and the default is
**256** (it was 16), so that the shares of the shards are even for any small number of shards. Largest share / mean:

| Shards | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 10 | 12 | 16 |
|---|---|---|---|---|---|---|---|---|---|---|
| `N` = 16 | 1 | 1.125 | 1 | 1.25 | 1.125 | 1.31 | 1 | 1.25 | 1.5 | 1 |
| `N` = 64 | 1 | 1.031 | 1 | 1.016 | 1.031 | 1.094 | 1 | 1.094 | 1.125 | 1 |
| `N` = 256 | 1 | 1.008 | 1 | 1.016 | 1.008 | 1.012 | 1 | 1.016 | 1.031 | 1 |

With 256 it is at most 1.055 for up to 16 shards; 1024 would make that 1.012. Rows per key add a skew of their own. A bucket costs one byte
in the map node, 4 bytes of memory per map on each node, and a row of `system.bucket_map`. It costs nothing in a query: neighbouring buckets
are read as one range (section 7.4). `bucket_count` is a power of two up to 65536, fixed at `CREATE`. Nothing in the data depends on
it, so changing it later would be a change of the map only; out of scope.

The names stay (`bucket_count`, `shared_bucket_map`, `system.bucket_map`), and so do the Keeper records and `M-BUCKET-MAP`: a bucket is still
what the map gives to a shard, but it is a range of the hash now and not a partition.

**The sharding key** is the table setting `sharding_key`, a list of columns:

```sql
CREATE TABLE hits (...) ENGINE = SharedCatalogMergeTree
PARTITION BY toYYYYMM(EventDate) ORDER BY (sipHash64(UserID), CounterID, EventDate)
SETTINGS sharding_key = 'UserID'
```

- **Columns, not expressions.** All nodes must compute the same hash for a row, in every query. An expression would be computed by each read,
  and its value can depend on a setting (`session_timezone`), a dictionary or a user-defined function. An expression belongs into a
  `MATERIALIZED` or `DEFAULT` column, which the insert computes once. With several columns the hash is `sipHash64(a, b)`.
- **Checked at `CREATE`.** Every column exists, is stored (no `ALIAS`, `EPHEMERAL` or virtual column, no subcolumn) and is named once. Its type is an
  integer, `Decimal`, a date or time, `String`, `FixedString`, `UUID`, `IPv4`, `IPv6`, `Enum`, `Bool`, or `LowCardinality` of one of them. `Nullable`
  is refused because the hash of `NULL` is `NULL`, which is in no range; floating-point types because `0.0` and `-0.0` are equal and have different
  hashes; `SimpleAggregateFunction` because merges change its values.
- **Stored** like every setting, in the definition of the table in `T/metadata` (section 5.12), so there is no new Keeper record. It cannot be
  changed. A node whose own statement has another key than the catalog does not use the table (`METADATA_MISMATCH`). It is read from the statement of
  the table only: a default for it in the configuration of a server has no effect, because the nodes could have different ones.
- **Without a sharding key the table is not divided.** This is the default. The table has a map, which nothing uses, and the node that gets a query
  reads the whole table.

**The hash in the sorting key is the user's choice.** With `sipHash64(<sharding key>)` as its first expression a shard reads only the granules of
its ranges. Without it a shard reads the key columns of all rows to find its own; the results are the same, but ClickBench on 4 shards took
1.28 times as long. The prefix makes a table slower that one node reads (8.1 s against 5.6 s, `P4.1`), because the rest of the sorting key
prunes less behind it, so the engine never adds it.

### 7.2 Exact results

A row has one hash, which is in exactly one bucket, and one query takes the buckets of all shards from one snapshot of the map. So every bucket
is read by exactly one node. The nodes can read at different catalog positions, each at or after the position of the initiator (section 5.10). A
row that is in the table at all these positions is returned exactly once **if its bucket is the same at all of them**. Two things would break
this, so neither may ever be committed:

1. **A stored row gets another hash.** One node reads before the change and another one after it: both return the row, or neither does.
2. **A merge makes one row of rows from different buckets.** One node returns a source row, another one the result that includes it.

**The values of the key never change.** `D` is the set of the columns of the sharding key and of all columns they are computed from: those in the
expression of a `MATERIALIZED` column, also through other `MATERIALIZED` and `ALIAS` columns. The server computes a `MATERIALIZED` column again when a
column of its expression changes, in a mutation, a lightweight update, or a merge that applies a column `TTL`. It never does that with a
`DEFAULT` column.

| Statement | On a column of `D` |
|---|---|
| `ALTER TABLE ... UPDATE`, lightweight `UPDATE` | refused |
| `MATERIALIZE COLUMN`, `CLEAR COLUMN`, `DROP COLUMN`, `RENAME COLUMN` | refused |
| `TTL` of a column, also at `CREATE` | refused: a merge resets the values |
| `MODIFY COLUMN` with another type, for a column of the sharding key | refused, unless the stored values and their hash stay: new values of an `Enum` |
| Any `ALTER` that adds a column to `D` or takes one out of it: another `MATERIALIZED` or `ALIAS` expression, another kind of default | refused: an update of this column can be pending, or can be read with the older metadata |
| `MODIFY COLUMN` of anything else (another expression of the same columns, a `DEFAULT`, codec, comment) | allowed |
| `MODIFY SETTING sharding_key`, `RESET SETTING sharding_key` | refused for every table, unless the key stays as it is |

A part that comes from elsewhere (`ATTACH PARTITION`, `ATTACH PART`, `ATTACH PARTITION FROM`, `REPLACE PARTITION FROM`, `MOVE PARTITION TO TABLE`,
`RESTORE`) must store all columns of the sharding key. A column that a part does not store is computed by every read from its default expression,
and the next `ALTER` can change that. The error says what to do: `MATERIALIZE COLUMN` in the table that the part comes from.

**Rows that are combined have equal hashes.** Merges, `OPTIMIZE` and `FINAL` combine rows that are equal in a key:

| What combines rows | Requirement |
|---|---|
| The engines `Replacing`, `Summing`, `Aggregating`, `Coalescing`, `Collapsing` and `VersionedCollapsing` | the sorting key has every column of the sharding key as a column, or the expression `sipHash64(<sharding key>)` |
| `SharedCatalogGraphiteMergeTree` | the sharding key is the column of the path |
| `TTL ... GROUP BY` | as for the engines, for the key of the `GROUP BY`; `SET` assigns no column of `D` |

Then all rows that are combined are in one bucket: `FINAL` on one node sees all of them, and the result stays in the bucket of its sources.
`SharedCatalogMergeTree` itself combines nothing and has no requirement. `OPTIMIZE ... DEDUPLICATE` deletes rows and does not change those that stay.
The check is made at `CREATE`, and in every `ALTER` with the metadata that it would leave.

**What can be seen in part (D7).** A change that is committed while a query starts can be visible to some of its nodes. An insert block has rows of
many buckets, so this can be a part of the block; with physical buckets it was the same, as one block wrote parts in many of them. In a
`REPLACE PARTITION`, a mutation or a delete some buckets can be read before the change and others after it. Rows that do not change are exact in all these
cases, and a query that starts after the commit was applied sees all of it (section 5.10).

### 7.3 Bucket map

`bucket_map` (per table, or shared by tables with the same `bucket_count` so that co-located joins work) contains
`epoch` and an array `bucket → shard`. A shard is a named group of nodes; replicas in a shard read the same
buckets. Every node knows the whole map.

A table with the setting `shared_bucket_map = '<name>'` uses `R/bucket_maps/<name>`; its `T/bucket_map` only names it.
All tables of one shared map have the same `bucket_count`, and one `M-BUCKET-MAP` changes the map of all of them, so a
join of such tables reads both sides from one map snapshot and each bucket of both sides goes to the same shard. The
map `M-TABLE-CREATE` writes has epoch 1 and a single shard `all` without a replica list, served by every query node;
the first rebalance names the shards. On a node, the tables of one map share one in-memory copy; a query takes a lease
on the current snapshot, and the node publishes in `readers/*` the oldest epoch still leased (section 5.9). Formats and
writes are in the protocol specification (sections 11.4, 11.7, 11.8 and Appendix A).

The map is the authority for `bucket_count` and `shared_bucket_map`: the definition of a table has only the settings that its statement names. So a
node compares a setting with the map only if the statement names it, and a table that was created with an older default keeps its number of buckets.
`MODIFY SETTING` and `RESET SETTING` of the two are compared with the map as well, and refused if the value is another one.

`system.bucket_map` shows for every bucket its shard, the sharding key of the table, and the first and the last hash of the bucket (`hash_min`,
`hash_max`).

### 7.4 Reading a set of buckets, and distributed queries

**On one node** (`P4.2`). The query setting `scmt_read_buckets = {'<table>': '<buckets>'}`, for example `{'db.hits': '0-63,200'}`, restricts the reads of a
table to a set of its buckets. A table without a sharding key refuses it.

- The table adds the condition itself, as a filter step of the plan directly above the read of its parts. So no read of the table in the query
  goes around it: it is below joins, `WHERE` and aggregation with both analyzers, and also if the table is read through a view or a `Merge` table.
- The condition is `sipHash64(<sharding key>) >= lower AND ... < upper` for each run of neighbouring buckets, joined by `OR`. The primary key prunes by it
  if the hash is in the sorting key, and it moves to `PREWHERE` like any other filter. The plan optimizer sees it, so whatever ignores filters is not used; the
  trivial `count`, `min` and `max`, which are answered before there is a plan, are switched off for such a query.
- **A set that has no effect would be a wrong result**, because the query would read all buckets. So the name in the setting must be that of a
  table of the family, `table` of the current database or `database.table`, that the user can see. An alias, a view, a `Distributed` or `Merge` table and a
  misspelt name are refused (`UNKNOWN_TABLE`), and so are two entries for one table. The tables of the family check this when they are read, so a query
  that reads none of them ignores the setting. It is marked `IMPORTANT`: an older server refuses a query with it.
- For the same reason **no mutation of any engine is accepted with the setting**: mutations are executed in the background without the settings of the
  query, so a subquery would read all buckets, and the mutation would change other rows than the query asked for. An `UPDATE` of the named table itself is
  refused, because the setting is for reads. `INSERT ... SELECT` and statements that are executed at once apply it to the tables that they read.
- The setting tells in which bucket a row is, so the user needs `SELECT` on the columns of the key, as for a condition in `WHERE`. In a view with
  `SQL SECURITY DEFINER` or `NONE` the table refuses the setting: its user could otherwise get the results of the view for parts of the data.
- Table functions that show the internals of a table, such as `mergeTreeProjection`, do not read rows of the table and ignore the setting.
- `getCustomKeyFilterForParallelReplica`, which `P4.1` used, does not fit: it makes one of `n > 1` equal parts of the range, and the buckets of a
  shard can be several intervals of different length. The form of the condition is the same.

**On several nodes** (`P4.4`). The initiator takes a lease on the map and sends to each shard the list of its buckets, the UUID of the table and
its catalog position. A shard reads its buckets at the position defined in section 5.10. Because the lists come from one map snapshot, **each bucket is
read exactly once, even if the map changes during the query**. The map decides only which node does the work and whose cache is warm. The
initiator can re-route the buckets of an unavailable shard to another one, with cold cache reads. A table without a sharding key, or with one shard, is read
by the initiator alone. A user without a grant on the columns of the sharding key can read a divided table too, so the shards must get the list in
a way that the user cannot choose it.

- **Pruning of shards.** With `=` or `IN` on all columns of the sharding key, only the shards of the matching buckets are asked. The constants are
  converted to the types of the columns first: `sipHash64` of `5` is another value for `UInt32` than for `UInt64`.
- **Co-located joins.** A join on the sharding keys of two tables with one shared map runs on the shards if the key columns have the same types, for the same
  reason. Otherwise one side is read whole by every shard.

### 7.5 Rebalancing

`SYSTEM REBALANCE TABLE t` / `SYSTEM REBALANCE CLUSTER c` with a target list of shards (`P4.6`):

1. Compute a new map that moves the minimal number of buckets (each shard gets `bucket_count / shards`, rounded down or up) and gives each shard few
   intervals: an interval costs two comparisons per row.
2. Check that the nodes of the new map are registered as readers of the table. Such a node has the metadata of all parts in memory
   (section 7.6), so it can read any bucket at once. There is no phase of preparation and no readiness node in Keeper.
3. **Warm-up (optional, `rebalance_warmup = 1`):** the destination nodes load hot columns of their new buckets into the filesystem cache.
4. Commit the new map with `epoch + 1`. Every node takes it into use and publishes its epoch (section 5.9).

The old owners have nothing to drop: they keep the metadata of all parts, and their caches replace what is not read any more. No data is
copied or rewritten. Adding a shard: start the nodes, then rebalance. Removing a shard: rebalance away
from it, wait until the minimum bucket-map epoch over `readers/*` is at least the new epoch, then stop the nodes.
Inserts are unaffected because any node may insert any rows.

### 7.6 Every node has the metadata of all parts

A part can have rows of every bucket, so a node needs all active parts of a table to read any of its buckets. The lazy state of `P4.5`, a working
set with the parts of the served buckets only, has no purpose any more and is removed, with everything that made up for what it lacked (parts loaded
for one query, unknown totals, the column `bucket` of `system.parts`, the setting `scmt_system_parts_all_buckets`). The working set is again exactly the
active set of the catalog at the applied position, so a node cannot miss a part, and it can read the buckets of any other node at any time.

**The cost is memory.** Measured on 2026-12-30 on one node with a local disk (Release build of `a25cde7a34b1`), to which the map gives one of the two buckets
of the table. The node loaded all parts, and its queries over the whole table were exact. The numbers are `jemalloc.allocated` with the table attached minus the
same without it, after the caches were dropped, divided by the number of parts. KB is 1000 bytes. Two runs differed by at most 1 KB per part with
5 columns, and by up to 9 KB with 100 columns.

| Table | Parts | All parts loaded | After a query on the key |
|---|---|---|---|
| 5 columns, compact parts, 1 mark | 2000 | 10.7 KB | 12.0 KB |
| 5 columns, wide parts, 1 mark | 2000 | 12.9 KB | 13.8 KB |
| 5 columns, wide parts, 123 marks | 2000 | 13.0 KB | 18.8 KB |
| 100 columns, compact parts, 1 mark | 1000 | 75.4 KB | 74.6 KB |
| 100 columns, wide parts, 1 mark | 1000 | 159.8 KB | 166.6 KB |

- The number of columns decides: a compact part takes about 7 KB and 0.7 KB per column, a wide part about 5 KB and 1.6 KB per column.
- Every node pays this for every part, however many shards there are. At the target of 500 thousand active parts for one Keeper cluster (section 6)
  that is 5 to 9 GB with 5 columns, 38 GB with 100 columns in compact parts, and 83 GB with 100 columns in wide parts. More shards bring more CPU and
  cache, but no smaller metadata.
- With the lazy state a part of a bucket that the node did not serve took less than 1 KB (`30da52214f71`). That saving is lost.
- With physical buckets a node would keep only the parts of its own buckets. But they multiply the parts by up to 16, so with fewer than 16 shards this
  saves memory only for tables whose partitions have many parts of the maximum size.

## 8. G3 — Merge service

### 8.1 Merge nodes are a server role

A merge node is a regular `clickhouse-server` with `<merge_worker>1</merge_worker>`:

- no client query endpoints (only the interserver port and health checks), not part of any bucket map. `P2.1`: of
  the listeners it keeps the interserver ports (which answer `/ping` and `/replicas_status`), the introspection
  ports (read-only and `SYSTEM` queries only, for operators), and a metrics-only `prometheus.port`. `tcp_port` stays
  the identity of the node (the host ID of a database replica, the default catalog node ID) without being listened
  on;
- a replica of the `Replicated` databases, so it gets DDL, dictionaries, UDFs, named collections, and
  configuration through the normal paths, and has the full table objects needed by `MergeTask` / `MutateTask`
  (settings, `MergingParams`, codecs, TTL and skip-index expressions, projections). `P2.1`: it joins a database
  through `ON CLUSTER` DDL (or `startup_scripts`), and its replicas are in the replica group `merge_workers` unless
  `replica_group_name` is set, so the cluster of the database on query nodes, and the DDL waits there, exclude it;
- reads source parts without the filesystem cache, writes results through the same part storage as inserts. `P2.1`:
  the node reads nothing through the filesystem cache.

Query nodes run tables with `merges_executor = 'service'` and never select or execute merges. With
`merges_executor = 'local'` (single-node and test deployments) the same scheduler and worker code runs inside the
server, on the node that wins the table's scheduler election (section 5.16).

**P1 interim path.** The scheduler, assignments, and leases arrive in P2. Until then, `merges_executor = 'local'`
uses a minimal path: the scheduler election winner selects merges with the existing selectors over the catalog and
executes them itself, committing through the merge commit of section 5.5 (which already makes concurrent or
duplicate executions safe). P2 replaces this path by the scheduler and workers; the commit protocol does not change. A separate lightweight binary can be considered later if the server role proves too heavy.

`P2.2` replaced the interim path. The election winner runs a scheduler round (section 8.2) and then acts as the local
executor: it claims an assignment (`M-CLAIM`), merges, and commits `M-MERGE` with `SCHED-FENCE` (it still commits in
the leader role) and the removal of the assignment; a failed merge releases its claim (`M-RELEASE`). `OPTIMIZE` drains
the assignments queued for its partition, then assigns its own merge (`M-ASSIGN`), executes it, and cancels it
(`M-CANCEL`) if it fails.

`P2.3` added the worker of merge nodes (`SharedCatalog::MergeWorker`, `MergeExecutionRole`). With
`merges_executor = 'service'` the merge nodes elect the scheduler among themselves (`shared_catalog.scheduler_eligible`
still applies), and every merge node is a worker: it lists the queue, claims the claimable assignments in order of
priority (`M-CLAIM`), executes them with `MergeTask` through `MergeSharedCatalogTask`, and commits `M-MERGE` with the
removal of the assignment and without a leader fence. A merge node keeps a children watch on `T/merges/queue`
(`MergeQueueWatch`) that wakes its background job when an assignment arrives, so an idle worker does not wait out its
backoff. Query nodes neither run the election nor claim. With `'local'` only
the nodes that are not merge nodes take part, as before. `P2.5` routes `OPTIMIZE` of a table with `'service'` to the
merge service: the query node verifies a merge-worker scheduler leader exists, writes `M-ASSIGN` to `T/merges/queue`
with `SCHED-FENCE` on that leader's candidate (waking workers via `MergeQueueWatch`), and waits on Keeper for the
assignment to disappear before syncing its working set to the catalog tip. If the leader concurrently writes an
overlapping `M-ASSIGN`, `MergeScheduler::runRound` cancels the later unclaimed duplicate (`M-CANCEL`), and even if
both are claimed before the next round, `M-MERGE` removes each source part at version 0 so at most one commits.

### 8.2 Scheduler

One active scheduler (leader election among merge nodes). For every partition it runs the
existing selectors from `src/Storages/MergeTree/Compaction/` over `PartProperties` built from its applied catalog
state, with a parts collector and merge predicate for the catalog. The predicate forbids merging parts across a
pending mutation version, as `ReplicatedMergeTree` does. It writes assignments to `merges/queue/<id>`: type
(`MERGE`, `MUTATE`, `TTL`, and those that only remove parts: `DROP_PATCHES`, `DROP_EMPTY_PARTS`, `DROP_EXPIRED_PARTS`), source part UUIDs, the scheduler's applied position, the fence versions and layout
version **from its applied state at that position** (section 5.5), priority, estimated size.

`P2.2`: `SharedCatalog::MergeScheduler` (`src/Storages/MergeTree/SharedCatalog/MergeScheduler.{h,cpp}`) and the record
of `SharedCatalog::MergeAssignment` (`MergeAssignment.{h,cpp}`, a text record with a format version). A round lists the
queue and does nothing while an assignment's basis position is beyond the applied position (a lagging leader); it
cancels the assignments that a commit at the applied state would fail definitively (a source not active, a moved range
fence, `table_fence`, or layout version) and the unclaimed duplicates left by an unknown outcome of `M-ASSIGN`;
reassigns claims whose owner is dead by its node record (the node missing, or another incarnation or process); then
runs the selectors with the sources of the queue excluded and writes the new assignments in one `M-ASSIGN`, up to
`max_replicated_merges_in_queue` (bounded by the size of the merge pool) assignments in the queue and 4 new ones per
round. Every write of a round carries `SCHED-FENCE`.

`P2.6`: a round assigns `MUTATE` before the merge selectors run, and cancels the assignments of a killed mutation
(section 9.1).

A round that finds nothing to do sends nothing to Keeper (follow-up of `P1.25`). `MergeQueueWatch` remembers that the queue was
empty, with the version of `T/merges/queue`, until its children watch fires or the session changes; `CatalogLeaderElection`
remembers the result of the election in the same way, with watches on the own candidate and on its predecessor. The selectors
still run in every round over the applied state. What a round plans on remembered values is as safe as before: `M-ASSIGN` checks
the candidate and the version of the queue. Both are checked against a lost watch as in section 5.4.

### 8.3 Leases

A worker claims an assignment by writing `owner = (node_id, incarnation, attempt)` into it (versioned `set`).
Liveness is the owner node's heartbeat in `nodes/<node_id>` (section 5.6); leases are not ephemeral nodes, so a brief
Keeper session loss does not invalidate hours of merge work. The scheduler reassigns an assignment whose owner is
dead. Reassignment does not need to stop the old owner: both attempts remove the same source `parts/` records in
their commits, so at most one commits; the loser's blobset is abandoned and collected.

`P2.3`: the owner is dead by the verdict of protocol section 8.4, the heartbeat included: the scheduler reassigns a
claim whose owner's heartbeat is older than `shared_catalog.gc.blobset_owner_timeout_ms` against the Keeper time of the
last GC round (the `mtime` of `R/gc/clock`), the same verdict and timeout after which GC abandons the claim's blobset.
Without GC rounds the clock does not move and only the node record decides. A worker checks every few seconds while its
merge executes that the assignment still names its owner and blobset, and stops the merge early otherwise; this saves
work and decides nothing about safety. That check is between two steps of the merge, and one step can take minutes. So a node also
cancels its running merges and mutations, inside a step, when it applies a change that makes their assignment stale: a source was removed, or the
layout changed (`cancelStaleMerges`, with the rule by which the scheduler cancels an assignment).

### 8.4 Failure handling

- Worker crash: heartbeat stops (or incarnation changes on restart); reassignment; the crashed attempt's blobset is
  abandoned by GC (section 5.6).
- Scheduler failover: assignments are durable in Keeper; the new leader resumes after applying the log.
- Poison assignments: exponential backoff per assignment; `system.merge_assignments` shows the last exception; the
  partition is excluded after `max_merge_attempts`.

`P2.4`: after `M-RELEASE` the assignment's `not before` is `now + min(max, initial · 2^(attempts-1))` from
`merge_failure_backoff_initial_ms` and `merge_failure_backoff_max_ms`. A worker does not claim it before that time.
The next scheduler round `M-CANCEL`s an unclaimed assignment whose `attempts` reached `max_merge_attempts` and
excludes the partition from selection until its active part set changes. `system.merge_assignments` lists the queue
of every activated table; `CurrentMetrics::MergeQueueDepth` counts them on the scheduler leader (section 8.5).

### 8.5 Scheduling and scaling

- Small merges first per partition (they reduce part count fastest); large merges limited by per-worker memory and
  size budgets.
- `parts_to_delay_insert` / `parts_to_throw_insert` are evaluated on the catalog index, which every node has.
- The metrics `MergeQueueDepth` and `MergeQueueBytes` (the estimated size of the source parts) of `system.metrics` are the
  autoscaling signal for merge nodes. They count every assignment in the queue: waiting, executing, or in backoff.
  Only the scheduler leader of a table counts its queue, after each of its rounds, so the **sum over all nodes** is the
  backlog of the cluster, also when different nodes lead the schedulers of different tables. A node that does not lead, or runs no
  rounds (merges stopped, table read-only), counts 0. A leader that cannot reach Keeper keeps its last value, so that an outage does not
  look like an empty queue; until it notices that it lost the leadership, a table can be counted twice.

### 8.6 Health metrics (`P6.2`)

| Metric | Where | Meaning |
|--------|-------|---------|
| `MergeQueueDepth`, `MergeQueueBytes` | `system.metrics` | backlog of merges and mutations (section 8.5); sum over the nodes |
| `SharedCatalogMergeTreeMaxCatalogLagSeconds` | `system.asynchronous_metrics` | how long this node has been behind the catalog log, maximum over its tables |
| `SharedCatalogMergeTreeGCLatched` | `system.metrics` | 1 on the GC leader while GC is stopped by the latch (section 5.6); alert on the maximum over the nodes |
| `Rados*` | `system.events` | requests, bytes, errors, timeouts and time of the `rados` disks (section 4.9) |

- **Catalog lag is a time, measured without Keeper.** The applier notes when its background thread learns of a change, loses its session or
  stops applying (`truncated`, `log_lost`, `failed_closed`), and forgets it when a step finds the end of the log. So the metric also grows
  during a Keeper outage, when the number of missing entries cannot be known, and an idle table still sends nothing to Keeper
  (section 5.4). A change whose watch was lost is not counted until the fallback check finds it. The number of entries is in the
  column `lag` of `system.scmt_catalog`, which asks Keeper. A table that is not activated has no applier and is not counted.
- **The GC latch** is reported by the last GC round of the leader, so it follows the creation or removal of `gc/latch` within one
  `gc.interval_ms`. If no node leads GC, no node reports it; `system.scmt_gc` reads `gc/latch` itself on every node.

## 9. Mutations, `ALTER`, lightweight updates

Designed now because they shape the catalog schema and commit checks; they ship with the merge service (P2), since
a merge service that cannot coexist with `ALTER` is not deployable.

### 9.1 Mutations

`ALTER ... UPDATE/DELETE`, `MATERIALIZE ...`: commit a `MUTATION` group; `2 · seq` of its header is the
mutation version (section 5.4). The commit bumps `mutation_fence` and checks the version of the `metadata` node against
the applied state that the commands were validated against, so an `ALTER` committed in between forces a
re-validation. The scheduler creates `MUTATE` assignments for parts with a lower data version, executed with
`MutateTask`. The result reuses unchanged files of the source part (references to its blobsets, section 5.6).
`KILL MUTATION` commits a `KILL_MUTATION` group; applying it ends the pending mutation, and the scheduler cancels its
assignments. Parts mutated before stay mutated, as in `MergeTree`.

`P2.6`: `StorageSharedCatalogMergeTreeMutations.cpp` and `SharedCatalog::MutationCommit`.

- **Commands.** The group carries the commands with their partitions resolved to IDs, so no node evaluates a partition
  expression again, and the scope of the mutation (`P5.7`, protocol section 5.3): the partitions the commands name, those whose values
  can match the predicates (`optimize_mutations_with_partition_pruning`), or the whole table. `block_numbers` of `system.mutations` shows the resulting partitions, and parts of the others are not touched. Lightweight `DELETE` is the same group with the command that updates
  `_row_exists`.
- **Scheduling.** The scheduler of section 8.2 assigns mutations before merges, one part per assignment, in the order
  of partition and block number, up to `max_replicated_mutations_in_queue` and at most half of the queue. One
  assignment covers all mutations of the part that `StorageMergeTree` would also execute together; its
  `mutation_version` is the version of the last one, and the result's data version. An assignment whose mutation was
  killed is cancelled (`M-CANCEL`) and chosen again without it.
- **Failures.** A failed `MUTATE` assignment is released with the backoff of section 8.4 but never cancelled after
  `max_merge_attempts`: as in `MergeTree`, it is tried until it succeeds or is killed, and `system.mutations` shows its
  last exception on every node. It does not keep the partition from being merged.
- **Waiting.** `mutations_sync` of 1 and 2 mean the same, because the parts are shared: the query waits until no active
  part in the partitions of the mutation is older than it, and until the earlier mutations are done too, also those of other
  partitions, so that the next query sees the result of all of them (`P5.7`). It raises an exception when the mutation is killed,
  or an attempt of it or of an earlier one fails.
- **`system.mutations`.** Pending mutations come from the applied state, their progress and failures from the queue of
  assignments. Finished and killed ones are kept in memory, the last 100 of each table; a restarted node has them again
  from the log and from the snapshot (section 5.8). `finished_mutations_to_keep` selects how many of them are shown, and a `TRUNCATE`
  hides them (`P5.7`). `affected_rows` is counted by the worker that mutates a part and comes with the commit of the result. `parts_postpone_reasons` says why a part is not being mutated: its
  assignment is not claimed yet or waits for its next attempt, a merge or an earlier mutation has the part, or it has no
  assignment. Only the scheduler leader knows its own reasons for the last case (merges stopped, part too large, queue
  full, no free threads, no memory); the other nodes show that the scheduler has not assigned the part.
- **`Replicated` databases.** Mutations are not replicated through the DDL log (section 5.12).

### 9.2 `ALTER`

**The catalog log is the single authority for table metadata.**

- An `ALTER` on any node is executed by committing an `ALTER_METADATA` group whose header carries the **full new
  metadata**, its metadata version, and its layout version. The commit checks the current metadata version taken
  from the node's applied state (versioned `set` of the `metadata` cache node), so concurrent `ALTER`s serialize;
  the loser re-reads, re-validates, and retries.
- Nodes change the in-memory metadata of the table only when applying the `ALTER_METADATA` group, in log order, so
  a node never holds parts with a metadata version newer than its table object.
- `DatabaseReplicated` intercepts every `ALTER` by default (`DatabaseReplicated::shouldReplicateQuery`), and already
  exempts some kinds (`ATTACH`, `FETCH`, `DROP PARTITION`, `FREEZE`, `REPLACE PARTITION`, and `KeeperMap` tables).
  The engine is added to these exemptions for **all** `ALTER` kinds: an `ALTER` of a `SharedCatalogMergeTree` table
  is executed locally on the receiving node and replicated only through the catalog log. The database's stored
  statement is a stub that `ALTER` never touches (section 5.12).
- `ON CLUSTER` on such a table is rejected for `ALTER` of every kind (also mutations and drops), `DELETE` and `UPDATE`,
  with an exception that explains the change is already cluster-wide. The initiator rejects it, and so does a host that
  executes the query of an initiator without the table.
- `ALTER` returns when the local node uses the new metadata; other nodes apply it with their log lag. `alter_sync = 1`
  also waits for the conversion of the parts. With `alter_sync = 2`, the query waits until the applied position in every
  `readers/*` node of the table is at least the `ALTER`'s position (with the timeout
  `replication_wait_for_inactive_replica_timeout`, then `UNFINISHED`: the `ALTER` stays in effect). A node publishes a
  position only when it uses the metadata of that position (protocol section 10.4.1), so the wait covers the use of
  the metadata, not only its receipt. A node without a registration, for example one that is down, is not waited for: it
  takes the metadata of the catalog when it is activated.
- `SYSTEM SYNC REPLICA t` applies the log of the catalog to its tip, so the node sees everything that any node committed before
  the statement. It does not wait for merges or mutations, and `FROM` is refused: there are no source replicas.
- **Taking metadata into use.** A node installs the metadata of the newest applied position together with its parts, in this
  order: the pending mutations of the old and the new state, the settings, the metadata with its version, the parts, the
  pending mutations of the new state alone. So no query sees a part that its metadata, or the conversions it knows, do
  not cover. A query, an insert, a merge claim, or an update whose metadata has another layout version than the state
  it works on fails with a retryable error, or is repeated with the new metadata.
- **Waiting for mutations.** A `RENAME COLUMN` waits until no mutation is pending, and any other `ALTER`, but one of settings
  or comments, waits for a pending `RENAME COLUMN`, as in `MergeTree`. A mutation is executed with the metadata of the table:
  after the rename it would write a part without the column that still has the old name there, and lose its data. The wait is
  part of the planning, so a mutation committed after the basis changes `mutation_fence` and the commit fails.
- **Planning.** An `ALTER` is validated and planned on the applied state of each basis, also after a conflict. The plan
  fails if a node would build other metadata from its text than was planned (fail closed). Settings that identify the
  table (`disk`, `storage_policy`, `table_disk`, `sharding_key`, `bucket_count`, `shared_bucket_map`, `merges_executor`) cannot be changed.
  `session_loss_query_grace` is read at activation, so a change is in effect from the next start of a node.
- **`table_readonly`** (`P5.7`) is a setting in the catalog, so it makes the table read-only on every node. Every statement that writes is refused with
  `TABLE_IS_PERMANENTLY_READ_ONLY`, except an `ALTER` of nothing but settings. The setting changes the layout version, so an insert, a merge or a
  detach that started before it cannot commit after it. A drop does not check the layout version, so `TRUNCATE`, `DROP PARTITION` and the other
  partition commands, mutations and `OPTIMIZE` read the log to its tip before they check the setting: a node that lags does not write
  either. Only a drop that is concurrent with the `ALTER` can come after it in the log. While the setting is on, no merge and no mutation
  is assigned or claimed. GC goes on: it deletes only what the catalog removed before.
- **Sorting key.** If merges of the table collapse or combine rows (every engine variant except `SharedCatalogMergeTree`
  itself), `MODIFY ORDER BY` cannot remove columns from the sorting key: `FINAL` and merges trust a part with a non-zero
  level to have no rows with equal keys, which is not true for the shorter key (protocol section 5.1).
- **Sharding key.** An `ALTER` or a mutation that could move a stored row to another bucket, and one after which merges could combine rows of
  different buckets, is refused (section 7.2). `ALTER` checks it in the planning, so on the applied state of each basis.
- Layout-changing `ALTER`s bump `layout_version` (versioned `set`, new version recorded in the header) and
  `mutation_fence` (section 9.3) in the same `multi`.
- **Fail-closed classification.** Only an explicit allow-list of `ALTER` kinds is metadata-only: `COMMENT`,
  `MODIFY COMMENT`, `MODIFY SETTING` of settings marked safe, `MODIFY TTL` without materialization,
  `ADD INDEX` / `ADD PROJECTION` / `ADD STATISTICS` without materialization, `ADD CONSTRAINT` / `DROP CONSTRAINT`.
  `DROP INDEX`, `DROP PROJECTION` and `DROP STATISTICS` are not on it: they remove files of the parts, so they carry a
  conversion. Otherwise an index added later with the same name and another expression would read the old files.
  (`AlterCommands::isMetadataOnly`; the safe settings are listed in `StorageSharedCatalogMergeTreeAlter.cpp`.)
  Every other kind — including `ADD COLUMN`, `DROP COLUMN`, `MODIFY COLUMN`, `RENAME COLUMN`, `MODIFY ORDER BY`,
  `MODIFY SAMPLE BY`, and any kind added in the future — bumps `layout_version`, and those that need data
  conversion carry the conversion commands in the same `ALTER_METADATA` group, which is then also a mutation with
  version `2 · seq` of its header. It is one group, not an `ALTER_METADATA` group followed by a `MUTATION` group,
  so that no node applies the new layout without its conversion.
- Inserts and merges check `layout_version` (section 5.5): a part written with an older layout cannot be committed
  after a layout-changing `ALTER`, because it would get a higher block number than the conversion mutation and
  would never be converted. A failed check on insert is a retryable exception to the client.
- **`OPTIMIZE ... DEDUPLICATE`** resolves its columns when it starts. If the columns or the projections of the table change before its merge is
  assigned, it merges nothing (`CANNOT_ASSIGN_OPTIMIZE` with `optimize_throw_if_noop`): with the old columns it would
  remove rows that differ in a new one. After the assignment `layout_version` protects it. The comparison is made with the metadata of
  the state from which the merge is assigned.

### 9.3 Lightweight updates and patch parts

A lightweight update computes a patch against the catalog at position `P` (after syncing to the latest log
position, so every acknowledged insert is visible) and commits at position `Q > P`. Rule:

- The patch is **linearized at `P`**: it applies to rows of parts committed at or before `P`. Rows inserted
  between `P` and `Q` are ordered after the update and are not affected, which is a serializable outcome.
- **Patch version.** A patch part stores its data version physically: `buildPatchPartIndex` writes the version into
  the `_data_version` column before the part is committed (`PatchPartIndex.h`, `PatchPartIndex.cpp`), and merged
  patch parts keep per-row versions with a min/max index. The version must therefore be known **before** commit,
  which the numbering of section 5.4 allows: the patch uses version `2P + 1`. It is above every block number and
  mutation version visible at `P` (all of the form `2 · seq` with `seq <= P`) and below every number committed after
  `P`. No number is reserved in advance, so merges need no in-flight check, and the read path is unchanged. Two
  patches with the same `P` in the same partition cannot both commit (patch fence below); in different partitions
  they are distinct parts. The patch part's block range is `[2P + 1, 2P + 1]`.
- The commit of a lightweight update, in one `multi`:
  - `check`s and bumps `patch_fences/<partition_id>` of every touched partition against the versions in the updater's
    applied state at `P` (conflict with concurrent lightweight updates). Patch fences follow the same lifecycle as
    range fences (section 5.5): absent until the first lightweight update of the partition `create`s it, checked with
    `CHECK_NOT_EXISTS` while absent, never deleted;
  - `check`s `mutation_fence` against the version at `P`: every `MUTATION` group and every layout-changing `ALTER`
    bumps `mutation_fence` (versioned `set`, version recorded in the header). A patch computed from pre-mutation values
    and ordered after the mutation would otherwise undo the mutation's effect on the patched rows;
  - `check`s the range fences of the touched partitions (the rule of section 5.5).
  On any conflict the update is recomputed at a new `P`.
- Merges and inserts between `P` and `Q` need no check: patch rows address rows by part and offset (or block number
  and offset), so later inserts are unaffected, and a merge that did not apply the patch keeps a lower data version,
  so the patch still applies to the merged part.
- Short updates can starve a long one on the same partition through the patch fence; accepted. An update that conflicts gives
  up with an exception after `lock_acquire_timeout`, but not before ten attempts; the event
  `SharedCatalogLightweightUpdateConflicts` counts the attempts that were computed in vain.
- Range drops cover patch parts too: a `DROP_RANGE` on partition `p` also covers the patch partitions of `p`
  (`patch-<hash>-<partition_id>` partition IDs, `MergeTreePartInfo.h`), and bumps the same fence. Patch partitions
  have no range fences of their own: merges of patch parts check the fence of their base partition. The scheduler
  never merges patch parts into a patch whose data-version range spans the data version of a part of the base
  partition (upstream `findDataVersionInRange`); it also counts the versions of the mutations pending at its basis,
  because a `MUTATE` result committed later gets such a version.
- `DETACH PART` / `DETACH PARTITION` bump the patch fences of their partitions and are refused while a patch part of
  the partition is not yet applied to a detached part, as upstream `assertNoPatchesForParts` does: a re-attached part
  gets a block number above every patch version, so an update not yet applied to it would be lost. The same rule
  refuses `ATTACH` / `REPLACE PARTITION FROM` and `BACKUP` (sections 5.7, 5.14).
- Lightweight deletes are mutations of a special kind and follow section 9.1, or, with a `lightweight_delete_mode` that
  asks for it, updates of `_row_exists` through patch parts. Patch parts are applied by merges as today.

`P2.8`: `StorageSharedCatalogMergeTreeUpdates.cpp`, `SharedCatalogMergeTreeSinkPatch`, and `SharedCatalog::PatchCommit`.

- **Reading at `P`.** The update reads a snapshot of exactly the applied state whose position becomes `P`, also in its
  subqueries on the table, with the patch parts and the pending mutations applied: the patch replaces the values that they
  give to its rows. It runs on one node.
- **One commit.** The patch parts of all partitions are written after the last row was read and committed together, so an
  update changes at most `max_parts_per_commit` partitions.
- **Computing again.** `update_parallel_mode` tells how the updates of one node avoid conflicts: `auto` runs them in
  parallel, and one that conflicted runs alone, `sync` runs each alone, and `async` only relies on the commit. Updates of
  different nodes always meet in the commit.
- **Merges.** An assignment lists the patch parts that the merge applies, up to the first one that is being merged itself,
  and the data version of the result. A merge of regular parts that could not apply a patch to one of its sources that
  needs it, while the other one has it, is not selected. Which merges of patch parts are allowed, and why `M-ASSIGN` checks
  the version of the queue, is in protocol section 7.2.
- **Mutations** apply the patch parts whose version is between that of the part and that of the mutation, as of the claim.
  One assignment does not cover two mutations with a patch part between them.
- **Removal.** The scheduler drops patch parts that every part of the base partition has (`remove_unused_patch_parts`,
  a `DROP_PATCHES` assignment). `DROP PARTITION` of a patch partition is refused: it would undo acknowledged updates.

## 10. Verification strategy

- **Protocol model (P0).** A model (TLA+ or P) of: the catalog log with groups, block numbers, commits, fences and
  their derivation from applied state, blobset state machine and R1–R3, multi-step operations, snapshots and log
  truncation, reader positions, GC including the orphan scan. Invariants: no lost rows, no duplicated rows, no
  blob deleted while reachable or readable by a pinned reader, no commit after abandonment, no reference added to
  a `deleting` or `abandoned` blobset, no reader pinned below an acted-on `gc_horizon`,
  no multi-step operation commit after abandonment, no node serving a table below `truncated_below`. **Adversaries modelled explicitly:** a lagging scheduler; stale Keeper reads on followers
  (reads without `sync`); a zombie writer that continues after abandonment; Keeper session loss during a `multi`
  whose outcome is unknown; Keeper restored from an older snapshot; node restart during an attempt; a GC round that
  listed `readers/*` before a reader registered; a zombie owner of a multi-step operation; a node whose reader node
  vanished while it keeps tailing the log; a mutation committed between a lightweight update's `P` and `Q`; an
  operation whose owner's Keeper session blipped; a starting node whose snapshot is older than `gc_horizon`; a reader or
  operation owner that keeps its applied log in memory while Keeper is restored under it; GC
  truncating the log concurrently with a node registration; a zombie GC or scheduler leader after a session loss.
- **Fault injection.** `ZooKeeperWithFaultInjection` on all catalog paths; failpoints between blob writes,
  manifest write, and commit; Keeper session expiry during commit (the `multi` may have succeeded: commits are
  idempotent by blobset state and part UUID, and the node resolves the outcome by reading the log).
- **Stateless tests.** The existing suite through `--replace-replicated-with-shared` /
  `--replace-non-replicated-with-shared`, with an allow-list of unsupported features.
- **Conformance suites.** An object storage conformance suite (`clickhouse disks` + `.sh` tests) run against `s3`
  (MinIO), `local_blob_storage`, and `rados`; a manifest conformance suite for both manifest layouts.
- **Performance.** A baseline before engine code lands (ClickBench, a TPC-H subset, insert, merge, and startup
  throughput on `MergeTree` and `ReplicatedMergeTree` on `s3`), targets for the new engine recorded against it, a CI
  comparison of `tests/performance` for the shared code the fork changes, new performance tests for the engine's
  hot paths, and a final comparison before the soak (plan items `P0.11`, `P0.12`, `P1.26`, `P1.27`, `P6.6`). The
  targets are in plan section 7.
- **Integration tests** (few, module-scoped clusters): multi-node correctness under kill -9, Keeper session loss,
  rebalancing under load, merge service failover. Ceph tests use a single-host cluster in one container, bootstrapped
  the way `cephadm` does for one host from the official `quay.io/ceph/ceph` image (`clickhouse/ceph-single-host`,
  plan item `P1R.2`); `quay.io/ceph/demo` is no longer published and is not used.
- **Stateless tests on Ceph** (`P3.3`): the jobs `Stateless tests (amd_rados_*, SCMT, rados, ...)` of `MasterTests` run the
  whole suite with `SharedCatalogMergeTree` and a `rados` disk as the default of all tables, in the image
  `clickhouse/stateless-test-ceph`: the image of the other stateless jobs with the Ceph daemons, which `setup_ceph.sh`
  starts in the container of the job. A test that counts the RADOS operations of its server, or pauses Ceph, starts a
  server of its own (`rados_private_server.lib`), because the system logs of the main server are on Ceph too.

## 11. Phased plan

| Phase | Content | Depends on | Exit criteria |
|-------|---------|------------|---------------|
| P0 | Protocol specification and model (section 10); `MAX_BLOCK_NUMBER` audit; catalog schema final for mutations, `ALTER`, patches | — | model checked for the invariants with the listed adversaries; fault-injection test plan; decisions D1–D10 signed off |
| P1 | `SharedCatalogMergeTree` on S3/MinIO and `local_blob_storage`, multi-node from the start: catalog log with groups, snapshots with validation, meta store (§5.15), leader elections (§5.16), `DataPartStorageFromManifest`, inserts with dedup, per-bucket-snapshot reads, range drops and `DROP PART`, blobsets and GC (including orphan scan rules and Keeper regression latch), the multi-step operation framework (exercised by tests; its users `ATTACH`/`REPLACE PARTITION FROM` and `BACKUP` come in P5), the interim in-process merge path (§8.1), `Replicated` database integration, minimal `system.scmt_catalog`, `system.scmt_blobsets`, `system.scmt_gc` | P0 | stateless suite passes through `--replace-merge-tree-engine` with an allow-list in which every entry is tagged with the missing feature and the phase that delivers it, and no failure is unexplained (allow-list size reported; it must shrink at the P2 and P5 exits); 3-node test with concurrent inserts/selects/merges, kill -9, and Keeper session loss: no lost/duplicated rows; GC under a query longer than `old_parts_lifetime` does not break it; Keeper ops/s and memory measured at the target part count |
| P1R (parallel) | `RadosObjectStorage`: first the load-time checks of section 4.2 (`dlopen`, static TLS, tcmalloc, exported symbols, `updatePHDRCache`); then the C API integration, striping, two pools, timeouts, full-pool handling, cephx roles; omap manifest layout and omap journals; verification of the librados items marked "to be verified" | — | load-time checks pass on the minimum Ceph release (otherwise switch to the sidecar); object storage and manifest conformance suites pass on `rados`; `MergeTree` / `ReplicatedMergeTree` (full copies) smoke tests on a `rados` disk; full-pool and OSD-timeout tests; erasure-coded data pool test; throughput vs RGW S3 benchmark |
| P2 | Merge service: `merge_worker` role, scheduler, assignments, node-heartbeat leases, merge and mutation commits (replacing the P1 interim path); mutations, catalog-authoritative `ALTER` with fail-closed classification, lightweight updates; `system.merge_assignments` | P1 | allow-list contains only P4 and P5 features; kill -9 of workers and scheduler under load: part count stays bounded, no lost/duplicated rows; **continuous inserts into one partition while a merge longer than 10 minutes commits**; `ALTER` (layout-changing and metadata-only) during merges; mutation and lightweight update stateless tests pass |
| P3 | Catalog on RADOS: run P1/P2 test suites with `rados` (starts after P1 and P1R; the P2 suites run once P2 is done) | P1, P1R, P2 | the same exit criteria as P1/P2 on Ceph |
| P4 | G2: benchmark of logical hash ranges against physical buckets (D3: ranges, section 7.1); then the sharding key, the bucket map over ranges of its hash, distributed reads with bucket lists, `SYSTEM REBALANCE` | P1 | benchmark report and decision; rebalance 2 → 4 → 3 shards under continuous insert+select load with exact results; shard removal waits for old-epoch queries |
| P5 | Remaining features: projections, TTL, `DETACH PART`/`ATTACH PART`, `ATTACH`/`REPLACE PARTITION FROM`, backup/restore, global snapshot reads (section 5.10) | P2; P4 for global snapshot reads (observable only with several shards) | corresponding stateless tests pass; allow-list contains only the non-goals of section 1 |
| P6 | Operations: complete system tables (minimal versions arrive in P1 and P2), metrics, runbook (including the GC latch and Keeper restore procedure), autoscaling signal | P2, P3, P4, P5 | runbook reviewed |

P1R runs in parallel with P0–P2. P4 and P2 are independent once P1 is done. The detailed work breakdown, schedule,
and risks are in `design/clickhouse-on-ceph-plan.md`.

## 12. Decisions requested from reviewers

All ten are recorded as accepted (`P0.10`, signed off 2026-12-20); D1 was confirmed at the `P1R` exit on 2026-12-30, D3 was decided again at its gate on 2026-12-29, and D6 is final since `P3.5` (2027-01-02). Status and evidence of each: plan section 7, "Decision record".

- D1: **accepted by the owner, 2026-12-04**: keep the in-process librados C API loaded with `dlopen` (section 4.2) and
  ship the `rados` disk only in a separate glibc build (`-DUSE_MUSL=OFF`). The default static musl binary does not get
  the `rados` disk and keeps using Ceph through RGW S3. The out-of-process sidecar is not pursued. Confirmed at the `P1R` exit (2026-12-30) by the aarch64 load-time checks and the clean `glibc` ASan + LeakSanitizer run of the RADOS tests (`design/clickhouse-on-ceph-load-spike.md` sections 7 and 9).
- D2 (**accepted**): a new engine with a shared catalog log (section 5) instead of extending `ReplicatedMergeTree` + zero-copy.
- D3 (**decided by the owner, 2026-12-29: "Ranges, one bucket per table"**): a table is divided between shards by ranges of
  `sipHash64(<sharding key>)`, and its data has one partition per user partition (section 7.1). The proposal was a bucket as an implicit
  partition-key component, with `bucket_count = 16`; the benchmark `P4.1` did not support it. The owner was also offered physical buckets as an option
  of a table, and 16 buckets by default, and chose neither.
- D4 (**accepted**): merge nodes as a `clickhouse-server` role (section 8.1).
- D5 (**accepted**): blob sharing tracked by blobset references with rules R1–R3 (section 5.6), instead of forbidding sharing
  (which would make every mutation copy the whole part).
- D6 (**accepted**, final since `P3.5`, 2027-01-02: [omap per part and latency](ceph-tuning/README.md#omap)): on RADOS, part manifests and blobset journals use omap in the replicated meta pool (section 5.3), with a
  plain-object manifest layout for S3; large small-files go to the manifest payload instead of omap values.
- D7 (**accepted**): default read consistency is a per-bucket snapshot; global snapshot reads are an option added in P5
  (section 5.10).
- D8 (**accepted**): `ALTER` of `SharedCatalogMergeTree` tables bypasses the `Replicated` database; the database stores a stub
  statement (sections 5.12, 9.2).
- D9 (**accepted**): the catalog requires ClickHouse Keeper (not Apache ZooKeeper), because it relies on its sequence-number and
  `multi` semantics (section 5.4).
- D10 (**accepted**): block numbers and mutation versions are `2 · seq`; odd numbers `2P + 1` are patch versions, known before
  commit (sections 5.4, 9.3).

## 13. Changes

### Small files and caches on Ceph (`P3.5`, 2027-01-02)

Report: [`design/ceph-tuning`](ceph-tuning/README.md), measured on one machine with one OSD and no network in between.

- **Fix: one object per column of statistics.** Every `SharedCatalogMergeTree` part had a file of statistics per column. They are one file now, and
  `columns_substreams.txt` is in the manifest: a small compact part of 105 columns is 4 objects instead of 109, and takes 6.3 KB of omap on the OSD
  instead of 20.0 KB. Parts written before are still read with their
  statistics; a server of the older version reads the new parts without statistics.
- **Fix: reads of compact parts.** A seek in a `rados` object is free, but readers took it for expensive and read the gaps between columns up to 4 MiB.
  Merging 20 parts of 50,000 rows into a wide part read 11.7 GB, and now 0.22 GB.
- **Fix: pauses of the orphan scan.** An unfinished scan waited for the next GC round (30 s) after every 100,000 objects. It goes on at once now. The grace
  times, the two phases with tombstones, and the checks before a deletion are unchanged.
- **New default:** `min_bytes_for_wide_part_in_shared_catalog` = 100 MiB (section 4.5). Inserts of 50,000 rows with merges write a sixth of the objects.
- **D6 is final:** manifests stay in omap (section 12).
- **Recommended cache:** the page cache of the server. No default changed.
- **No check was weakened.** Commit checks, fences, the `refs` rule (R1), and the GC horizon protocol are unchanged.

### The multi-node tests on MinIO and on Ceph (`P3.4`, 2027-01-02)

- **One cluster per storage.** `test_shared_catalog` and `test_scmt_replicated_database` run each test on `s3` disks in MinIO and on `rados` disks in
  Ceph, and `test_shared_catalog_keeper_restore` on a local and on a `rados` disk. `helpers/shared_catalog_storage.py` has what differs. A build
  without the `rados` disk skips the Ceph part, except in the jobs of the `rados` builds, where it is an error.
- **No S3 service on Ceph.** The servers of the `rados` configuration have no S3 disk and no S3 endpoint, and the Ceph cluster starts without the RADOS
  Gateway unless a test asks for it (`with_ceph_gateway`; only `test_rados_disk` does). The tests check that no S3 request was counted.
- **Fix in the product: the commit record of a move to another disk.** `MOVE PARTITION ... TO TABLE` wrote `commits/<blobset>` (section 5.6, protocol
  section 8.11) to the disk of the source, but the blobset is on the disk of the target, where GC looks for the record and removes it. So the record
  stayed forever, and after a restore of Keeper to a point before the move, GC could have deleted acknowledged rows instead of setting the latch. Any
  storage was affected, and only moves between two disks. Records that such moves left are not deleted: the orphan scan cannot attribute them.
  Found by `test_orphan_scan` after the new `test_move_partition`; `06540_scmt_move_partition_commit_record` fails without the fix.
- **New tests.** `test_move_partition`: moves on one disk and between two disks next to inserts, with a server killed before and after the commit, and the
  acknowledged rows counted over all tables. `test_merge_worker_executes_scmt_merges` also covers projections (a merge, a mutation, a deduplicating
  merge of more than 1.05 million rows).
- **Runs** (2027-01-02, on a development machine and not on CI hosts): release build, `rados` 48 of 48 with the script of the CI job, MinIO and local
  disk 36 of 36. Each of five deliberate breaks of the code or of a test's setup made the test that covers it fail. ASan build, `rados`: each of the 48
  tests passed and no sanitizer report, but not in one run: 9 tests failed when the machine ran out of memory, and passed in four smaller runs.
- **The containers of `test_shared_catalog` with ASan reached the limit of 17 GB** of these runs. On a CI host the same limit is about 40 GB.
- **No check was weakened.** Commit checks, fences, the `refs` rule (R1), and the GC horizon protocol are unchanged.

### The stateless suite on `rados` as a CI job (`P3.3`, 2027-01-01)

- **Builds.** `amd_rados_release` (jemalloc on) and `amd_rados_asan_ubsan` (jemalloc off, as in every ASan build) are glibc builds with
  `-DUSE_MUSL=OFF -DENABLE_RADOS=1`. They run in `MasterCI` only.
- **Jobs.** For each build: the whole stateless suite with `SharedCatalogMergeTree` and a `rados` disk as the default of all tables (two
  parallel batches and a sequential job), and `test_rados_disk` with `test_shared_catalog_rados`.
- **Image.** `clickhouse/stateless-test-ceph` is the image of the other stateless jobs plus the Ceph daemons, so `setup_ceph.sh` needs no Docker.
- **Fix in the product: small write buffers.** The `rados` and the local object storage ignored `use_adaptive_write_buffer`. An `INSERT` into a
  wide table took a full buffer for every stream, 1 MiB or a stripe of 4 MiB, where `s3` starts with 16 KiB. Found by `03770`, `04933` and `05568`.
- **Fix in the product: programs in `PATH`.** In a glibc build with ASan, `posix_spawnp` of `base/glibc-compatibility` did not search `PATH`: the
  sanitizer passed the call to glibc, which ignores the field that asks for the search. Found by `06037`.
- **Tests that share the server with Ceph tables.** The system logs of the job are on `rados` too. A test that counts RADOS operations, pauses
  Ceph, or sets a failpoint of the disk starts a server of its own (`rados_private_server.lib`).
- **Skipped in the job:** `05971` and `05975` need mounts that the AppArmor profile of Docker forbids. They say so, and pass in a container without it.
- **The allow-list has 1,567 entries, and before this change 1,545.** Of the 22 new ones, most are tests of the latest upstream merges: in six
  the engine is in a variable or an argument of a script, five need replicas of `ReplicatedMergeTree`, three attach a part with an older layout,
  one uses `UNIQUE KEY`, one the disk of `clickhouse-local`, and one waits for a reader that `DETACH` cancels. Five count opened files, and no file is opened on `rados`.
- **Runs** (2027-01-02, with the scripts of the jobs, on a development machine and not on CI hosts): release 22,410 tests passed, ASan 22,502, without
  a sanitizer report or a server that died. These local builds had no Rust; 298 tests that failed in the release run were run again with Rust, and 295
  passed. The ASan build was not made with Rust. `test_rados_disk` with `test_shared_catalog_rados`: 12 of 12 in both builds.
- **An ASan job needs about 24 GB for a batch of 1,500 tests.** The server grows by about 0.4 GB per minute, with the `rados` disk and without it.
- **No check was weakened.** Commit checks, fences, the `refs` rule (R1), and the GC horizon protocol are unchanged.

### GC throughput on RADOS, measured (follow-up of `P1.25`, 2026-12-31)

- **Measurements only**: no product code, commit check, fence, `refs` rule, GC horizon rule, tombstone order or durability rule changed.
- **Alone**, on one OSD without replication: 702–770 removed parts/s with the defaults, less than the 790 that 720 one-part inserts/s
  produce and than the goal of 1,000; 1,001–1,036 with `shared_catalog.gc.collection_threads = 64`. Object deletion is the limiting phase.
- **Next to inserts**: the backlog stays bounded at 211 inserts/s on one table, and grows at about 590 inserts/s on eight tables with the defaults. With 64 workers it stopped
  growing in one run, whose insert rate was falling.
- **Causes**: the commits of the one OSD are shared with inserts and merges; the steps of a blobset run one after the other, with an extra read of an xattr per
  key; the leader deletes the blobsets of abandoned attempts one by one; GC waits a whole interval after a round that was not full. The [follow-up](orbit-task:35O4k7DtKIulzGncOznGk) covers them.
- Numbers and raw rows: `design/scmt-hot-paths/README.md`, section "GC on RADOS".

### GC on RADOS (`P3.2`, 2026-12-31)

- **GC has its own cephx user**: the disk settings `gc_client_name` and `gc_keyring` (section 4.10). Every deletion of the catalog engine on a `rados`
  disk goes through its connection, and the meta store of the other code refuses to remove anything.
- **Which server can lead GC follows the keyring file** (section 5.16), not the role. An installation on a `rados` disk with a `meta_pool`
  that is upgraded needs both settings and the file on at least one server; until then nothing is deleted.
- **The orphan scan covers the data pool**, with one walk for the tables of all tenants (sections 4.6 and 5.6). It finds blobs without a journal and
  stripes without a head, which `P3.1` left in the pool.
- **The number of slices no longer depends on the rest of the budget.** A walk that began at the end of a round was divided by what was left of
  the budget, in the worst case into one slice per object of the pool, each a request, and an empty slice did not count for the round. The size of a slice
  is a setting now, and an empty slice counts as one object. All directories of the meta pool are classified in one walk instead of five.
- **An error is not an absence.** Only `ENOENT` says that an object is gone. After `EIO`, or any other error of a listing, of a tombstone or of a
  removal, the round counts an error and tries again later.
- **Limit:** a tenant that this catalog used before and that no disk of the leader names is found when a leader starts, not later.
- **Tests:** `CatalogOrphanScanPools.*`, `06526_scmt_rados_orphan_scan`, `06527_scmt_rados_gc_credential`,
  `test_shared_catalog_rados`.
- **No check was weakened.** Commit checks, fences, the `refs` rule (R1), and the GC horizon protocol are unchanged. The Keeper operations of
  `M-GC-ORPHAN-RECHECK` are the same, so the model has no new configuration.

### `P1R` exit: aarch64 load-time checks, ASan run of the RADOS tests, and D1 confirmation (2026-12-30)

- **D1 is confirmed** (no longer provisional; section 12, plan section 7): `utils/librados-spike/run.sh` passes all 61
  load-time checks (0 failed) natively on `aarch64` against both Reef `18.2.8` (`librados2-18.2.8-0.el9.aarch64`) and
  Squid `19.2.3` (`librados2` `19.2.3-0ubuntu0.24.04.3`), and all `P1R` exit criteria in plan section 2 are checked
  off (`design/clickhouse-on-ceph-load-spike.md` sections 7 and 9).
- **Fixed: `SymbolIndex::reload` leaked superseded indices under LeakSanitizer** (section 4.2). A second reload (when
  `rados_connect` loads Ceph plugins after `dlopen("librados.so.2")`) overwrote `initialized_instance` and left the
  intermediate `SymbolIndex` unreachable; superseded pointers are now kept rooted in a static linked list. Test:
  `SymbolIndexDeathTest.ReloadTwiceKeepsSupersededIndexReachable`.
- **Fixed: `dlclose` in `USE_RADOS` builds unmapped objects cached in `phdr_cache`** (section 4.2). Lifting the
  `dlopen` stub in `programs/main.cpp` and `programs/keeper/keeper_main.cpp` also enabled real `dlclose`, allowing
  `aws-c-common` (`S3::ClientFactory`) to `dlclose("libnuma.so.1")` at shutdown and fault LeakSanitizer or the
  unwinder on dangling `dlpi_phdr` entries. `USE_RADOS` builds now keep `dlclose` a no-op and refresh
  `updatePHDRCache` on exit (`SCOPE_EXIT` in `main` and before `__lsan_do_leak_check` in `safeExit`). Test:
  `06525_rados_s3_dlclose_phdr_cache`.
- **ASan verification:** `tests/integration/test_rados_disk` (11/11), object storage conformance `05977`–`05979` (x3,
  randomized settings), all 21 `P1R` and `P3.1` `rados` stateless tests (x3, randomized settings, with Ceph Squid CLI
  adjustments in `06512_scmt_rados_check_table`), `SymbolIndex` stateless tests, `src/Common` gtests (1,064 passed),
  and `SIGTERM` server shutdown under LeakSanitizer all pass cleanly.
- **No commit check, fence, `refs` rule (R1), or GC horizon rule was changed.**

### Tables detached `PERMANENTLY` in a `Replicated` database (2026-12-30)

- **`DROP DATABASE` of a `Replicated` database drops its detached tables too**, for every engine: it releases the UUID, removes the replica of a
  `Replicated*MergeTree` table from Keeper, and moves a local data directory to `trash/`. Before, the server could not join the database again if another
  replica had attached the table. The catalog of a `SharedCatalogMergeTree` table keeps its owner, as before (section 5.12).
- **A lost replica attaches such a table** if the database has it again; its recovery failed forever before.

### `CHECK_STAT` at start, and `OPTIMIZE` that notices changes and cancellation (follow-up of the merge of 5c034c374b94, 2026-12-30)

- **A catalog node refuses to start without the Keeper feature `CHECK_STAT`**, as without `CHECK_NOT_EXISTS` and `CREATE_IF_NOT_EXISTS`, and the
  message names all missing features at once (protocol section 2 lists which write needs which). Before, a server started, and then no dropped
  table was purged, so its data stayed forever, and `REPLACE`, `ATTACH ... FROM` and `MOVE PARTITION` between tables failed. GC of live tables
  does not need it. ClickHouse Keeper has the three features on by default; a Keeper where `CHECK_STAT` was turned off must turn it on before the upgrade.
- **`OPTIMIZE ... DEDUPLICATE` could lose rows** (section 9.2). If a column was added while it started or waited for another merge, it compared rows by
  the old columns and removed rows that differ only in the new one. With a new projection the merge failed with an exception. Now it is
  refused, as `MergeTree` does since https://github.com/ClickHouse/ClickHouse/commit/576be5e727e6. An `OPTIMIZE` that
  meets an `ALTER` of another node can be refused too, and can be repeated.
- **A cancelled `OPTIMIZE ... FINAL`** does not start the merge of the next partition, and does not wait for other merges any longer.
- **A merge or mutation whose assignment became stale stops inside its step** (section 8.3), for example after `REPLACE PARTITION`, `DROP PARTITION` or `TRUNCATE`.
- **Accepted limit** (owner, 2026-12-29): `serialization-spill-part-disk` (6 entries of the allow-list) is in the list of section 1.
- **The allow-list has 1,545 entries, and before this change 1,547.** `05816_optimize_final_cancelled_stops_partition_merges` and
  `05355_mutation_in_set_build_and_wait_observe_cancellation` pass.
- **Tests:** `06522_scmt_optimize_deduplicate_concurrent_alter`, `06523_scmt_drop_stops_running_mutation_step`,
  `06524_scmt_optimize_cancelled_while_waiting`, and `CatalogKeeperFeatures.*`.
- **No commit check, fence, `refs` rule (R1), or GC horizon rule was changed.** No operation list changed, so the model does not change.

### Logical hash ranges (`P4.2`, 2026-12-30)

- **D3 is decided** by the owner (2026-12-29T23:09:11Z): a table is divided between shards by ranges of the hash of a sharding key, its data is not. Section 7
  is rewritten for it. The implicit `_bucket` partition component is dropped, with the expansion of partition commands and the deduplication hash per
  bucket.
- **A bucket is a range of the hash now** (section 7.1). The bucket map, its epochs and leases, `M-BUCKET-MAP` and the Keeper records are
  unchanged. The default of `bucket_count` is 256 instead of 16.
- **New table setting `sharding_key`** (section 7.1), and the statements that it rules out (section 7.2).
- **New query setting `scmt_read_buckets`** (section 7.4): the filter of a set of buckets on one node. Sending it to the shards is `P4.4`.
- **`bucket_count` and `shared_bucket_map` are checked against the bucket map** and only if the statement of a table names them (section 7.3). Before, a
  server with another default refused a table whose statement did not name them.
- **The lazy state of `P4.5` is removed** (section 7.6): every node has all parts, as a part can have rows of every bucket. With it go the column `bucket` of
  `system.parts` and `system.merge_assignments`, the setting `scmt_system_parts_all_buckets`, and the tests `05995` and `06336`; `06515` has the case of `06336`
  that is left, a drop of a part that the node has not loaded. The field `bucket` of the part record and of the merge assignment is reserved now: it is always 0.
- **Limits.** The metadata of all parts is in the memory of every node (section 7.6). The key is chosen at `CREATE` and cannot be added or changed
  later. Until `P4.4` nothing divides a query between the nodes: each of them has to get its own `scmt_read_buckets`.
- **Tests:** `06516` (every row once for 1 to 4 shards, pruning, one part per partition, `DROP PARTITION`), `06517` (the key and the refused statements),
  `06518` (30 forms of queries), `06519` (names, privileges, mutations), `06520` (two nodes that each read half of the buckets), `06521` (parts from
  elsewhere), and `BucketMap.HashRanges`.
- **`P4.4`, `P4.6` and `P4.7` are redefined in the plan**, and nothing is left of `P4.8`. A rebalance needs no phase of preparation (section 7.5).
- **No commit check, fence, `refs` rule (R1), or GC horizon rule was changed.**

### Parallel uploads of one `INSERT` on a `rados` disk (follow-up of `P5.7`, 2026-12-30)

- **`RadosObjectStorage::supportParallelWrite` returns true.** `WriteBufferFromRados` already wrote in the background: the stripes as they
  fill up, and after `preFinalize` the rest and the head, on the writer pool. So one `INSERT` uploads several parts at the same
  time, up to `max_insert_delayed_streams_for_parallel_write` (default 100) open streams. The same answer applies to `MergeTree` and
  `ReplicatedMergeTree` on such a disk, and to vertical merges (`max_merge_delayed_streams_for_parallel_write`).
- **Memory.** `preFinalize` now releases the buffer of the file (up to 1 MiB), as `WriteBufferFromS3` does. What a delayed file still holds is its head
  and at most `max_inflight_ops` stripes in flight, and each is released when its write completes. With the default settings that is up to 260 MiB
  for one large file, about as much as an S3 upload may hold, so a vertical merge that is faster than Ceph can hold that for every delayed column.
- **Measured:** one block of 1,000,000 rows and 10 columns into 100 partitions, one OSD on an NVMe disk shared with other work, 10 rounds with the
  old and the new binary in turn. Medians; single runs were up to ten times slower when the disk was busy:

  | Parts | Time before | Time after | Peak memory before | Peak memory after |
  | --- | --- | --- | --- | --- |
  | Compact | 2.10 s | 1.30 s | 530 MB | 526 MB |
  | Wide | 2.21 s | 1.79 s | 595 MB | 658 MB |

  Without the release of the buffers the parallel uploads need 738 MB and 764 MB.
- **What is still sequential.** With the OSD in memory and 2 or 5 ms added to each of its answers, the time does not change measurably: 100,000 rows take 3.2 s
  before and 3.1 s after at 5 ms. A profile of that insert (3.05 s) has 2.3 s in `syncWorkingSet`, which loads the 100 committed parts one after
  another, and 0.6 s in the manifests, which are sealed one after another. The wait for the uploads was already hidden behind the
  manifest of the part before. So the change helps where uploads take longer than a manifest, and those two steps are the next to improve.
- **Test:** `06514_scmt_rados_parallel_insert` stops an insert at its first manifest: the files of all 8 parts are uploaded by then, and of 2 with
  `max_insert_delayed_streams_for_parallel_write = 0`.
- **No check was weakened.** The manifest of a part is still sealed after all its files are written, and the commit follows all manifests. The commit checks,
  fences, the `refs` rule (R1), and the GC horizon protocol are unchanged.

### Parallel manifest seals and working-set loads (follow-up of `P5.7`, 2027-01-02)

- The `SharedCatalogMergeTree` sink finishes each part's file uploads before scheduling its manifest seal. Up to 16 seals
  run at a time, including on storage without asynchronous data uploads. An explicit
  `max_insert_delayed_streams_for_parallel_write = 0` keeps the serial finish path. The sink joins the seals before
  `M-INSERT` or, on error, before cancelling unfinished uploads and issuing `M-ABANDON-OWN`. The operation lists in
  protocol sections 7.1, 8.2 and 8.3 still apply to `M-INSERT`, `M-INTENT` and `M-ABANDON-OWN`, respectively.
- The node loads missing parts from the applied catalog state using the active-parts loading pool and the calling thread.
  Failed reads or manifest checks leave the active parts and the working-set position as they were. The catalog checks, fences,
  `refs` rule (R1) and GC horizon continue to apply.
- **Measured:** one block of 100,000 rows into 100 partitions on a `rados` disk, with one compact part per partition.
  Release builds ran in before/after/after/before order on the same single-OSD Ceph Squid 19.2.3 cluster. Linux `netem`
  delayed packets sent by the OSD. Each build and delay has ten measured inserts into fresh tables, after warm-up.
  Each insert produced 100 active parts and the expected rows and values. Time and peak query memory are medians from `system.query_log`.

  | Added OSD delay | Insert before | Insert after | Peak memory before | Peak memory after |
  | --- | ---: | ---: | ---: | ---: |
  | 0 ms | 612 ms | 209 ms | 164,618,218 bytes | 164,606,138 bytes |
  | 5 ms | 4,407.5 ms | 276 ms | 164,618,254 bytes | 164,606,854 bytes |

  Both builds recorded 808 RADOS write requests per insert. The extra 5 ms per response added 3.80 s to the baseline median and
  67 ms to the parallel median.

### Flushes that meet a layout-changing `ALTER` (follow-up of `P1.10`, 2026-12-30)

- **The queue of asynchronous inserts repeats such a flush** from its buffer, at most 5 attempts in all (sections 5.5, 5.11; protocol section 7.1).
  Before, all its clients got a retryable exception, and with `wait_for_async_insert = 0` nobody saw it and the rows were lost.
- **The rows are converted, the hashes are not computed again**, so duplicates are found also if the `ALTER` changed the type of a column.
- **Not repeated:** a synchronous insert (nobody has its rows), and a flush of which something is committed or can be committed. Section 5.11 lists
  the cases. A flush into a table with the `Alias` engine, or directly into a materialized view, is not repeated either: the
  queue keeps the rows only if the table named in the `INSERT` is a `SharedCatalogMergeTree` table.
- **The rows of a repeated flush are counted twice** in the quotas for written rows and in `written_rows` of the query log, because every
  attempt passes them through the pipeline. New profile event `AsyncInsertFlushRepeated`.
- **No commit check, fence, `refs` rule (R1), or GC horizon rule was changed.** The operation lists of `M-INTENT`, `M-INSERT` and `M-ABANDON-OWN` are
  the same. For the model a repetition is a new insert after an abandoned one (`utils/scmt-model/README.md`), so it has no new configuration.
- **Test:** `06513_scmt_async_insert_flush_meets_alter`, with the new failpoint `scmt_insert_pause_before_commit`.

### Changes in `P4.1` (benchmark for D3, 2026-12-29)

- **Logical ranges against 16 physical buckets** on ClickBench, TPC-H, loads, merges and inserts, on a `rados` disk ([report](bucket-benchmark/README.md)).
  By the rule written before the measurement the buckets do not win. Section 7.1 has the result, section 12 the decision of the owner (D3).
- **No engine change.** The default of `bucket_count` stays 16 until the owner confirms the outcome.

### The engine on a `rados` disk (`P3.1`, 2026-12-30)

- **`SharedCatalogMergeTree` runs on a `rados` disk.** Blobs are in the data pool; manifests, journals, snapshots and the GC state are
  in the meta pool, which the disk must have (`meta_pool`). A server with only a `rados` disk creates, fills, mutates, merges, reads and
  checks a table without one S3 request. One factory, `createPartManifestStore`, selects the manifest layout for the engine and for
  `clickhouse disks`.
- **The namespace of a blob reference is checked** (section 4.10) when a part is committed and when a manifest is read, on every storage.
  The manifest layout in the catalog record is checked too (section 5.3).
- **New table setting `manifest_inline_value_max_bytes`** (section 5.3).
- **Errors of the access to Ceph are told from errors of the data** (section 5.13), in `CHECK TABLE` and in `isRetryableException`, which
  also decides whether a part of a plain `MergeTree` table is broken. `EIO` is an error of the data. Before, every RADOS error was
  taken for a damaged part.
- **`CHECK TABLE` on a server whose disk is another pool or namespace** fails with `INVALID_CONFIG_PARAMETER`; it does not call healthy parts
  damaged.
- **The orphan scan does not list the blobs of a `rados` disk until `P3.2`** (done, see above), which scans the pool for all tables with the GC user. It would
  list the RADOS objects of all tenants for every table. It lists the meta pool as before. Until then, blobs whose journal is
  gone stay in the data pool, and so do the stripes `<key>.<n>` of a write that was killed before it wrote the head `<key>`. Nothing is
  deleted by mistake.
- **Tests:** `06510_scmt_rados_table`, `06511_scmt_rados_manifest_inline_values`, `06512_scmt_rados_check_table`, and
  `install.sh --scmt --rados`, which makes a `rados` disk the default of all tables for the full suite (`P3.3`).
- **No check was weakened.** Commit checks, fences, the `refs` rule (R1), and the GC horizon protocol are unchanged.
### Changes in `P5.4` follow-up (`MOVE PARTITION ... TO TABLE`, 2026-12-29)

- **New write `M-OP-COMMIT-MOVE`** (section 5.7; protocol section 9.9): the final commit of an operation of the new kind `move`. One `multi` adds the
  new parts to the target and removes the source parts at version 0, with one group in the log of each table. It is the first `multi` with two groups.
- **New log group `MOVE`** for the source table, and the operation kind `'M'`. A server without this change refuses both, so it stops working with
  a table that has them.
- **Checks on the source** are those of `M-DETACH`: the records at version 0, `FENCE-CHECK`, and `PATCH-FENCE-BUMP`. No commit check, fence, the
  `refs` rule (R1), or GC horizon rule was changed for another write.
- **Decisions.** A conflict on the source does not end the statement: it chooses the parts again. Rows inserted after the start of the statement stay in
  the source. A pending mutation of the source does not follow the parts, as in `MergeTree`; pending lightweight updates and conversions of
  an `ALTER` refuse the statement. Tables on two Keeper clusters are refused, because two commits have a moment with the rows in both or in neither.
- **Known limit.** A query that reads both tables takes the state of each on its own, and another node can have applied one log further than the other. Such a query
  can see the rows twice or not at all, as with `ReplicatedMergeTree`; in the catalog they are always in exactly one table.
- **The allow-list has 1,547 entries, and before this change 1,564.** Of the 29 tests that waited for this statement (two came with the merge of
  upstream 5c034c374b94), 17 pass and are removed. The others were run and fail for other reasons: the Keeper nodes of `ReplicatedMergeTree` (3),
  transactions (2), part names (2), a failpoint of `MergeTree` (2), an `ALTER` that a `Replicated` database does not log (2), and the engine in a shell
  variable (1).
- **Tests:** `06397` to `06399` (`scmt_move_partition_to_table*`), and the gtests `SharedCatalogMoveCommit.*` and `CatalogState.MoveGroup`. Each check, the new choice, the clearing of
  the hashes, and the entries of `system.part_log` were removed one at a time, and a test failed each time.
- **The model** has 15 new configurations, 8 mutants, and 7 witnesses (`utils/scmt-model/README.md`, "Moves between tables"). In the complete run all 360
  configurations gave the expected result, and those that were there before have the same number of states as before.

### Merge of upstream `master` 5c034c374b94 (2026-12-29)

- **The project branch contains upstream `5c034c374b94174266b0459164a505c97976daca`** (2026-12-29; before: `390c1bf55d2b`), merged
  through the fork's `master` f93067bdf1e2. 15 files had conflicts; the message of the merge commit says how each was resolved.
- **`P6.6` must measure plain upstream 5c034c374b94 as well.** Its comparison with the `P0.11` baseline now also contains
  upstream's own changes since the baseline commit, and only a run of plain upstream tells them apart from ours.
- **`DROP DATABASE` of a `Replicated` database** has the checks of both sides (protocol section 11.4): upstream now drops only the local
  database if the replica is gone or belongs to another database; the cleanup after the last replica is repeated on that path too.
- **Upstream's leader election for `MergeTree` on shared storage** (https://github.com/ClickHouse/ClickHouse/pull/144646) does not affect this engine.
  It lets one server write a table whose metadata is on a shared disk. Here every node writes, and the catalog orders the
  commits (section 5.5). The setting `leader_election` is refused, as before (section 1).
- **Upstream's `EXCHANGE DATABASES`** keeps the owners of the catalogs, which are databases by UUID (section 5.12). A table looks its database
  up by its own UUID now, because the names of the databases change before those of their tables (`06508_scmt_exchange_databases`).
- **Upstream's spill of serialized data to the disk of the part** is not used (section 5.3; `06507_scmt_serialization_spill`).
- **Upstream's check of `SimpleAggregateFunction` when a detached part is attached** is made here too (`06509_scmt_attach_simple_aggregate_function`).
- **The allow-list has 1,564 entries, and before this change 1,472.** Of the 92 added entries, 80 are for tests that are
  new in upstream, 5 for tests that upstream changed, and 7 for tests that failed only now, some of them only with some of the randomized settings.
  17 of the 92 are scheduled: parallel replicas (`P4`, 15) and `MOVE PARTITION TO TABLE` (2). 67 belong to groups that section 1 names already,
  or test the internals of the other engines. The owner had not accepted these three groups (8 entries); the follow-up of 2026-12-30 settles them:
  - `serialization-spill-part-disk` (6): the spill uses only the temporary storage of the server, so a part whose serialized data does not
    fit there cannot be written; `MergeTree` can use the disk of the part;
  - `optimize-cancel-between-partitions` (1): `OPTIMIZE ... FINAL` that was cancelled goes on with the next partition;
  - `cancelled-assignment-between-steps` (1): a merge whose assignment `REPLACE PARTITION` cancelled notices it between two steps, not
    inside one. Its commit is refused in any case.
- **Found, and older than this merge:** GC needs the Keeper feature `CHECK_STAT`, but a server starts without it, and then GC never purges a dropped
  table. The integration tests switch Keeper features at random and require only the other two, so tests that wait for that sometimes fail.
  (Fixed in the follow-up of 2026-12-30.)
- **No commit check, fence, `refs` rule (R1), or GC horizon rule was changed.**

### Async insert deduplication (`P1.10`, 2026-12-29)

- **A flush with several sub-inserts is committed** (section 5.11, protocol section 7.1); before, it failed with
  `NOT_IMPLEMENTED`. Duplicated sub-inserts are filtered out, and the part is written again into the same blobset.
- **The deduplication window is enforced** (`M-DEDUP-CLEANUP`, protocol section 11.6), by GC at the end of the pass over a table. The
  rule is stated precisely now: a hash must be inside both windows to stay. New column `dedup_hashes_expired` in `system.scmt_gc`.
- **No commit check, fence, `refs` rule (R1), or GC horizon rule was changed.** The operation list of `M-INSERT` is the same.
- **Not done:** a flush that meets a layout-changing `ALTER` fails for all its clients with a retryable exception. Section 5.5 and section 7.1 of the
  protocol said that it is written again from its buffer; now they say what the code does. (Done in the follow-up of 2026-12-30.)
- **The allow-list has 1,472 entries, and before this change 1,490.** Of the 33 tests that waited for `P1.10`, 18 pass and are removed. The
  others stay for other reasons: blocks are deduplicated by default, unlike in `MergeTree` (9; they pass with `replicated_deduplication_window = 0`),
  part names (2), the engine in a shell variable (2), the Keeper nodes of `ReplicatedMergeTree` (1; `06396_scmt_deduplication_window` tests the cleanup here), and
  parallel distributed `INSERT SELECT` (1, `P4`).
- **The model** has `M-DEDUP-CLEANUP` already. New are the configuration `dedup_cleanup_async` and the witness `w_dedup_old_copy`: a
  copy of the `multi` from before the rewrite applies after the hash it conflicted with was removed.

### Changes in `P6.2` (metrics and autoscaling signal, 2026-12-29)

- **New metrics** (section 8.6): `MergeQueueBytes`, `SharedCatalogMergeTreeGCLatched`, and the asynchronous metric
  `SharedCatalogMergeTreeMaxCatalogLagSeconds`. The `Rados*` profile events of section 4.9 were complete since `P1R.7`.
- **`MergeQueueDepth` is counted by the scheduler leader only** (section 8.5). Before, every merge node counted the whole queue, and so did
  any node on which someone read `system.merge_assignments`, which then kept the old value: neither the sum nor the maximum over
  the nodes was the backlog. Reading the system table does not change the metric any more.
- **No protocol change.** No Keeper request was added or changed, and no commit check, fence, `refs` rule (R1), or GC horizon rule.
- **Verification** by the existing tests, with a check of each new metric added: `06304_06256_scmt_merge_failure_handling` (queue),
  `06363_scmt_snapshot_lagging_node` (lag), `06368_scmt_gc_keeper_regression` (latch).

### Omap manifest encoding (`P1R.13`, 2026-12-29)

- **Section 5.3 records the persistent omap encoding.** Small-file values use tags `I` and `P`; a `P` value holds the
  offset and length of the file in the object payload. Header `h` holds the format version, the number of other keys,
  and a checksum of those keys and of the payload. `read` verifies the checksum; `readSmallFiles` and `readFileList`
  do not. The inline limit is a constructor argument until `P3.1`.

### A purge that continues after `UNDROP` in a restored Keeper (follow-up of `P1.16`, 2026-12-29)

- **A table purge stops when Keeper no longer has the `T/dropped` modification that its step 1 wrote** (section 5.12; protocol sections
  3.4 and 11.4). A backup taken before that step can be restored in the same GC round, and `UNDROP TABLE` can then make the table live
  while the old round still remembers the purge. Every later `multi` of the purge now has `PURGE-CHECK`, a `CheckStat` of the version,
  `mzxid`, and `mtime` returned by step 1 or read when a later round resumes the purge.
- **A numeric version check is insufficient.** The restored `UNDROP` can be the same number of writes after the backup as the lost step 1,
  reproducing both its version and `mzxid`; its `mtime` distinguishes it. Worker rounds copy the identity, so part and blobset batches have
  the same guard without another read.
- **Model:** `restore_b_purge_undrop` retains the decision across the restore and passes; `mut_purge_no_drop_check` and
  `mut_purge_checks_version_only` violate `InvR1R2`. Existing purge configurations keep their expected results.
- **Verification:** `CatalogSnapshotGc.RestoreBeforePurgePointFollowedByUndrop` restores `TestKeeper` between the point of no return and
  the next purge write, executes `UNDROP`, and checks that no table record or object is removed; deliberately dropping the guard makes the
  test fail on those assertions.
- **Cost:** one operation in each existing `multi`, with no additional Keeper round trip per purged part. No commit check, fence, the `refs`
  rule (R1), or the GC horizon protocol was weakened.

### Size limits of a table at every commit (follow-up of `P5.7`, 2026-12-28)

- **Fixed:** `max_table_size_rows` and `max_table_size_bytes_*` were checked only when an `INSERT` started, so one `INSERT` of several
  partitions, blocks or threads could pass them by any amount. Now every commit that adds parts is checked (section 5.5), also
  lightweight updates, merges and mutations, the `ATTACH` of detached parts, and `RESTORE`, which had no check at all.
- **Remaining difference** (section 1): `05229_max_table_size_rows_multiple_parts` expects the 5 rows of the first part, and the table has none.
- **No Keeper operation changed.** The check comes before the first `multi`, so no commit check, fence or rule (R1) is involved.
- Tests: `06390_scmt_max_table_size`, `06391_scmt_max_table_size_concurrent_inserts`.

### Objects that stay after the fault tests (follow-up of `P1.16`, 2026-12-28)

- **What stays after the fault tests of `test_shared_catalog`**, with the whole bucket listed after every test, once all tables and
  blobsets were purged. Mostly nothing. Two kinds of objects were found:
  - **A late writer**, as step 4 of section 5.6 expects. In the run that repeated the first report, the Keeper session of a node was closed
    during an insert, GC abandoned its blobset, deleted it and wrote the tombstone, and the insert wrote 17 more objects (8 blobs, 8 journal
    chunks, a manifest) in the 0.1 s before its commit failed. The orphan scan deletes them after `orphan_grace`.
  - **A probe of the S3 meta store** (`probes/<uuid>`), in one of five repetitions of the `kill -9` tests: the server was killed between the
    write and the removal. This is a defect.
- **The defect.** No blobset, journal or tombstone leads to a probe, and the orphan scan did not list `probes`, so it stayed forever. The
  scan now lists it, and treats every probe as a candidate (section 5.6, step 4; protocol section 8.9): recorded, checked with
  `GC-FENCE`, and deleted after the unchanged `orphan_grace`. The rules for all other objects are the same. On RADOS there are no probes, and
  the scan does not list them. A GC leader without this change refuses a recorded list of candidates that names a probe.
- **By design:** `test_zombie_node_after_last_table_drop` deletes a whole catalog root in Keeper, so the objects of its blobsets have neither
  a node nor a tombstone, and the scan never deletes them.
- **Not of the catalog:** at the start of a server every object storage disk checks its access with an object under a random key, which it
  removes at once. A `kill -9` in between leaves these 4 bytes, for every table engine. The orphan scan does not know the object and leaves it.
- **A new GC leader** scans only the disks that it met through a table or a blobset. Orphans on a disk that no table uses wait until one does.
- **Verification:** `06389_scmt_orphan_probe`; `test_shared_catalog::test_orphan_scan`, which finds nothing left of the tests before it, makes a late
  writer and a killed probe, and shows that the scan finds exactly their objects and that the storage is empty afterwards. Both fail without the listing.
- **No commit check, fence, the `refs` rule (R1), the GC horizon protocol or the grace period was weakened.**

### Nodes that keep running across a Keeper restore (follow-up of `P1.16`, 2026-12-27)

- **Readers no longer re-register an applied state from a log that Keeper lost** (sections 5.4 and 5.8; protocol sections 10.3
  and 10.6). The tailer compares the `czxid` and `ctime` of its last applied entry in the same multi-read that reads ahead,
  enters `log_lost` on a mismatch, and forces a published-snapshot reload and a new serving gate. Snapshot loads preserve the
  entry identity where available, and the lost-watch fallback checks it too.
- **Operation owners check the source history in their existing writes** (section 5.7; protocol sections 9.2–9.4 and 9.7).
  `SOURCE-CHECK` is a `CheckStat` of the entry whose state supplied the sources, in every reference batch, backup conversion
  and activation, and same-cluster final attach/replace commit. A restore makes that `multi` fail atomically. Existing merge
  and mutation source-part and fence checks stay unchanged.
- **Cost:** one read in an existing tailer multi-read and one operation in an existing operation `multi`; no Keeper round trip
  per query or per part.
- **Model:** `restore_live_reader` and `restore_live_op` keep memory across `KRestore` and pass; the mutants without the check
  violate `InvNoLostState`. The previous simplification that excluded a running node from the restore model is removed.
- **Verification:** gtests with `TestKeeper::restoreBackup` cover a shorter and a replaced log, reader reload and query gating,
  and an owner's later reference and final commit; each has a deliberately broken negative control.
- **No commit check, fence, the `refs` rule (R1), or the GC horizon protocol was weakened.**

### Engine variants and the last engine gaps (`P5.7`, 2026-12-27)

- **The engine variants** `Replacing`, `Aggregating`, `Summing`, `Collapsing`, `VersionedCollapsing` and `Coalescing` give the
  results of their `MergeTree` counterparts for `FINAL`, `OPTIMIZE ... FINAL [CLEANUP]` and the modes of the merge (`06380_scmt_engine_variants`).
- **The partitions of a mutation** (section 9.1; protocol section 5.3): a mutation touches the partitions that its commands name or that its
  predicates can match, not every part of the table. The committer decides by the value of the partition key and the applying node adds the partitions the committer had
  not seen, so no part is missed.
  A mutation can so be done before an earlier one; `mutations_sync` and `alter_sync` wait for both, as in
  `MergeTree` and `ReplicatedMergeTree`, where mutations finish in their order (`06387_scmt_mutations_sync_order`).
- **`table_readonly`** (section 9.2) is accepted. Statements whose commit does not check the layout version read the log to its tip first.
- **Parts without rows** are removed by a new assignment, `DROP_EMPTY_PARTS`, after `empty_parts_lifetime`; whole-part TTL drops are the assignment
  `DROP_EXPIRED_PARTS`. Both remove parts through `M-PART-DROP` with its unchanged checks. The assignment format is version 3.
- **`system.mutations`**: `affected_rows`, `finished_mutations_to_keep`, and no history from before a `TRUNCATE`.
- **GC and a disk that cannot be written** (section 5.6; protocol section 8.5): one table on a read-only disk ended every GC round of the
  deployment at the step that records the generation of the round, so nothing was collected anywhere. `CREATE TABLE` on a read-only disk
  is refused now, and a meta store that cannot be written is skipped with its tables and blobsets, as one that cannot be read.
- **The number of existing rows** of a part with a lightweight delete is in its catalog record, for `exclude_deleted_rows_for_part_size_in_merge`.
- **Inserts** upload up to `max_insert_delayed_streams_for_parallel_write` parts at the same time. On a `rados` disk
  too since the follow-up of 2026-12-30.
- **Fixed: the serialization hints of a table** were never set, so sparse columns were not used in `Tuple` and other
  subcolumns from the first insert on, and `system.columns` did not show the hints. **Fixed: the counter of snapshots** of a table without parts.
- **Fixed: a vertical merge of a table with `Nested`** whose result has no rows, or whose granularity is not adaptive, created the file with the
  shared offsets once for every subcolumn. A manifest part accepts no second file of the same name while the first is uploaded, so on S3 the merge
  threw a logical error (`06386_scmt_vertical_merge_nested_offsets`). The writer is shared, so `MergeTree` does not write the file again either.
- **Fixed: `DROP DATABASE` of an external database** (`PostgreSQL`, `MySQL`, `Remote`, `DataLakeCatalog`) failed while its server was not reachable,
  because the step of `P1.19` for tables that are not loaded asked every database if it is empty. Only an `Atomic` database is asked now.
- **Accepted: a session time zone in `ALTER`.** A `DateTime` column without a time zone keeps the zone of the thread that created its type. After
  an `ALTER` in a session with another `session_timezone`, dates read from the table can be shifted. `ReplicatedMergeTree` has
  the same behaviour (it always does it; here it depends on which thread applies the `ALTER`), so this change does not alter it.
- **The allow-list has 1,490 entries, and before this change 1,546.** Every entry was run, and its reason compared with the failure. By what a user
  can see:
  - *Scheduled* (146): asynchronous inserts (`P1.10`, 33), parallel replicas and distributed inserts (`P4`, 86), `MOVE PARTITION TO TABLE` (27, a
    follow-up of this item).
  - *Non-goals named before the decision* (156): storage policies with several volumes, local disks and `FREEZE` (101), transactions (55).
  - *Differences a user can see* (412; 411 accepted by the owner on 2026-12-27; all named in section 1):
    - `STREAM` queries are refused (61);
    - `Ordinary` and `Memory` databases are refused: the table needs a UUID (52);
    - `UNIQUE KEY` is refused (40);
    - refreshable materialized views without `APPEND` in a database that is not `Replicated`, as for `ReplicatedMergeTree` (35);
    - incremental refreshable materialized views are refused (17);
    - temporary tables are refused (33);
    - `ATTACH` of a part detached before an `ALTER` that converts the data is refused (protocol section 7.6) (25);
    - `ON CLUSTER` is refused for `ALTER`, `UPDATE` and `DELETE` (20);
    - `KILL MUTATION` of the conversion of an `ALTER` is refused (17);
    - a statement at the same time as an `ALTER` or a `DROP` ends with a retryable error or an unknown outcome (10);
    - a disk on Azure Blob Storage is refused (section 5.15) (15);
    - identical inserts are deduplicated by default (6);
    - `ATTACH TABLE` without a catalog, and tables or disks that another server writes as directories (`table_disk`, `plain_rewritable`) (31);
    - `FETCH PARTITION`, `FORGET PARTITION`, the conversion of the engine, the setting `leader_election`, `SYSTEM SCHEDULE MERGE` (22);
    - statements on a partition of patch parts, or on the parts of a table with unapplied patches (3);
    - `CREATE TABLE ... AS SELECT` in a `Replicated` database, and `MODIFY ORDER BY` that removes a column of an engine that collapses rows (3);
    - `DROP TABLE` cancels the running reads; `DROP DATABASE ... SYNC` does not wait for the deletion of the data; a table that is not loaded is
      loaded to move it between databases (5);
    - `system.parts` shows fewer inactive and empty parts, and the limits on inactive parts do not fire (16);
    - an `INSERT` refused by `max_table_size_*` adds nothing, where `MergeTree` keeps the parts before the limit (1, added on 2026-12-28).
  - *Part names* (266; accepted, section 1): `all_1_1_0` has other numbers here, because block numbers come from the log. The names are visible in the system tables,
    `_part` and the names of mutations; the data is the same.
  - *The test itself* (510; accepted, section 1): it checks something that only the other engine has, and queries give the same data: the replication queue, the replicas
    and the Keeper nodes of `ReplicatedMergeTree` (267), the files of a part on a local disk (55), the read pipeline and the counters of a local disk
    (tag `no-object-storage`) (54), the name of the engine in the output (39), failpoints in the code of the other engines (39), and others (56).
- **The owner accepted these groups** as permanent limits on 2026-12-27, and section 1 names them. A follow-up corrected
  four reasons whose entries it checked on a server: `01709` (no inactive parts stay), `03254` (part names), `05840` (the
  UUID of a dropped table is refused), and `05979` (the writer's primary index is not kept; `P4.5` is done).
- **No commit check, fence, the `refs` rule (R1), or the GC horizon protocol was changed.**

### Projections (`P5.1`, 2026-12-27)

- **Projections work as on `MergeTree`** in inserts, merges, mutations, lightweight deletes and updates, and the partition operations. The file
  lists and the temporary projections were there since `P1` and `P2`; `P5.1` tested them (`06378_scmt_projections`,
  `06379_scmt_projections_gc`, gtests `ManifestWriterTest.TemporaryProjections` and `UnfinishedTemporaryProjection`) and fixed two defects.
- **Fixed: the name of the disk.** `disk_name` of the system tables of parts and `_disk_name` had the kind of the object storage (`S3`, `Local`).
- **Fixed: the size of a part whose checksums are not used** (`calculateTotalSizeOnDisk`) did not include its projections.
- **Accepted: space of temporary projections** (section 5.3). Measured with a part of 10 million rows and 346 MB, 178 MB of them in the projection: after a merge or a
  mutation that rebuilds the projection, its blobset has 520 MB, one more copy of the projection. A merge of ready projections leaves nothing.
  Above about 10 million rows the merge has one more level, and so one more copy.
  Deleting them early would need an exception from I-BS2, which this change does not make.
- **Allow-list**: of the 19 entries of phase `P5.1`, 5 tests pass and 14 are `non-goal`: they fail on part names (9), transactions (2), incremental
  refresh (2) and the name of the engine in a text (1). None fails on projections.
- **No commit check, fence, the `refs` rule (R1), or the GC horizon protocol was changed.**

### GC rounds that go on in a restored Keeper (follow-up of `P1.16`, 2026-12-27)

- **A GC round no longer acts on what it read of a table before a restore of Keeper** (section 5.9; protocol sections 3.4, 8.5, 10.2 and 10.5). The
  generation does not show a restore to a point inside the round. The round went on with the horizon, the list of readers and the `truncated_below`
  that it remembered, and could delete objects that a reader of the restored catalog needs.
- **New: the pass over a table.** GC raises the version of the existing node `T/readers`, which nothing else writes, before it lists the readers and
  whenever it moves `gc_horizon` or `truncated_below`; every other `multi` of the pass checks it. A failed check ends the round. The version of
  `T/gc_horizon` would not do, because registrations raise it too.
- **GC checks that Keeper still has the last log entry that it applied**, by the `czxid` and the `ctime`. A restore followed by enough new commits replaced
  the log without a sign, and GC could then collect a part that is active again. Now it latches with the reason `log_entry`.
- **Cost**: one more operation per `multi`, no further request per collected part, and at most one more request per pass over a table.
- **No new node and no change of a format.** A GC process of an earlier build does not raise the version; it is as unprotected as before.
- **Model**: `restore_b_stale_horizon` passes, with `restore_b_horizon_reader`, `_horizon_op`, `_trunc` and `_lost_removal`; eight mutants fail.
- **Verification**: gtests `CatalogSnapshotGc.Restore*`, which restore a Keeper in the middle of a round. New failpoints
  `scmt_m_gc_pass_before` and `scmt_m_gc_pass_after`.
- **No commit check, fence, the `refs` rule (R1), or the GC horizon protocol was weakened.**

### Changes in the `P1.25` follow-up (concurrent garbage collection, 2026-12-26)

- **Independent parts and blobsets are collected concurrently and in batches** (section 5.6):
  `shared_catalog.gc.collection_threads` defaults to 16. Every batch calls `sync` on its own reading session; the sessions
  belong to the round, are reused by its phases, and close when it ends. GC first removes part records and references in
  batches of at most `shared_catalog.gc.remove_batch` (default 100), then deduplicates the blobsets of those parts and
  deletes each once with the same bound. Workers join between phases. GC uses the same batched `CatalogLogTailer` as
  inserts. A shared stop flag prevents queued or paused workers from
  deleting after a latch. Ordinary failures are isolated by part or blobset, while round-ending errors stop the whole round.
  `shared_catalog.gc.max_parts_per_table` defaults to 10,000; selection rotates so permanent failures cannot starve later
  candidates, and the next background round starts immediately after a capped pass.
- **The safety rules are unchanged.** Every `multi` leads with `GC-FENCE`; each worker captures its table's `PASS-CHECK` version
  after the last `PASS-MOVE` before the pool starts, and the leader joins the pool before horizon or truncation moves. Global release
  and attempt processing uses the same per-table checks, with one check per live table in a multi-table release. A failed check ends
  the round like a failed `GC-FENCE`. `M-GC-DELETE` still removes the `refs`
  container with a plain `remove` (R1); the order of the transition, object, journal and commit-record removals, tombstone,
  and node removal within one blobset is unchanged. A part leaves the pending-removal list only after all its blobsets finished or
  were found still referenced. The existing model already chooses any part in `GCCollect` and any candidate blobset in
  `GCDelete` / `GCDestroy`; an atomic batch is a sequence of those actions with no interleaving, so it covers the workers
  without a one-collector assumption or a weakened check.
- The `P1.27` GC harness has `GC_THREADS`, `GC_REMOVE_BATCH` and `GC_MAX_PARTS_PER_TABLE` inputs. Gtests cover independent
  progress, a `sync` on every worker session, bounded live sessions over many rounds, ordinary and purge round bounds,
  isolation of invalid part records and permanent journal failures, fair rotation, stopping other workers after a latch, a restore between
  concurrent batches, and the request count per collected part. Negative controls deliberately break each property and make its assertion fail.
- **Measured limit and storage attribution (updated 2026-12-28):** three low-load repetitions on the dedicated machine sustained
  **340.9, 365.5 and 366.5 parts/s** on local NVMe. Object deletion took 31,308, 29,008 and 29,110 ms of the respective 35,205,
  32,829 and 32,739 ms continuation measurements; the other phases were small. Moving only the object store to tmpfs collected the same
  12,000 continuation parts in 14,365 ms, **835.4 parts/s**, above the roughly 790 removals/s of the current insert path. The default
  configuration still misses the 1,000 parts/s target. The comparison isolates the gap to local object deletion; RADOS was
  measured on 2026-12-31 (entry above). Phase timings and raw rows are in
  `design/scmt-hot-paths/README.md`, section "Concurrent GC and its measured limit"; `design/keeper-capacity/sizing.md` records the result.
- **No commit check, fence, `refs` container rule or GC horizon rule was weakened for these fixes.** Batched candidate reads retain both
  removal-position identity checks, and an immediate retry now requires both a capped pass and actual progress.

### Changes in the tailing of the catalog log (follow-up of `P1.27`, 2026-12-26)

- **`CatalogLogTailer` reads several log entries with one request** (section 5.4; protocol section 10.6), instead of two requests for every
  group, and applies the complete groups under one lock, with one notification. One table got about 160 inserts per second over all nodes; now 720 with 32 clients, and
  a node applies 10,000 entries in less than 0.1 s instead of 2.5 s (`design/scmt-hot-paths/README.md`, section "Reading the catalog log ahead").
- **An idle table and a single insert cost no more requests**: the window has 4 entries at the tip, which covers an insert into one partition.
- **The semantics are unchanged**: groups are applied whole and in order, nothing after a missing entry is used, a gap leads to the same checks in the same session, and
  the only watch on the log is on the next entry. The new property K14 of the protocol says what a multi-read guarantees and that tailing needs less.
- **No commit check, fence, the `refs` rule (R1), or the GC horizon protocol was changed.**

### Commit records (follow-up of `P1.16`, 2026-12-26)

- **Decision of the owner: protect commits that were in flight at the restore point of a Keeper backup automatically.** The options and the measured
  cost are in the protocol specification, section 14: about 0 ms of about 22 ms (MinIO) and 96 ms (Ceph RGW) of the smallest insert.
- **New: the commit record** `commits/<blobset>` in the meta store (section 5.6; protocol section 8.11). `INSERT`, lightweight `UPDATE`,
  `ATTACH` / `REPLACE PARTITION FROM` and `RESTORE` write it after the commit applied and before the acknowledgement. Before GC deletes an `abandoned`
  blobset, it looks for the record; if there is one, Keeper was restored, and GC sets the latch with the reason `lost_commit`.
- **A writer that survives the restore does not acknowledge**: if the commit and the record took more than 1 s, it reads the blobset again.
- **A deduplicated insert writes the record of the insert that it repeats**, whose writer may have failed before it did.
- **GC collects only parts that were removed before the round began.** Otherwise a restore to a point inside the round could undo a merge
  whose sources the round had deleted, and the generation would not show it. This adds a check. With `old_parts_lifetime` above 0 it changes nothing.
- **Failure of the write**: the statement ends with an unknown outcome (`UNKNOWN_STATUS_OF_INSERT`, `UNKNOWN_STATUS_OF_TRANSACTION`), as when the
  node cannot apply its own commit. A repetition of the insert is deduplicated.
- **Not kept**: commits that were never acknowledged. The runbook rule (`P6.3`: the latch before a restored Keeper serves requests) stays as a
  second protection.
- **Model**: `restore_b_open` passes, with `restore_b_open_orphan`, `_dedup`, `_merge`, `_update` and `commit_record`; five mutants fail. It also found
  a gap that is older than this change (`restore_b_stale_horizon`), which the next change closes.
- **Verification**: `test_shared_catalog_keeper_restore::test_insert_in_flight_at_the_restore_point`, `06377_scmt_commit_record`, gtests
  `CatalogCommitRecord`. New failpoints `scmt_commit_record_before_write` and `scmt_commit_record_write_error`.
- **No commit check, fence, the `refs` rule (R1), or the GC horizon protocol was weakened.**

### Changes in the batching of the blobset journal (follow-up of `P1.27`, 2026-12-26)

- **The keys of new objects are recorded in blocks** (section 5.6, "Journal"): `BlobsetJournal` wrote one record per blob and one for the
  manifest, each a synchronous round trip to the meta store, so an insert of two columns waited for 7 of them and a wide part of 100
  columns for 306. Now the first write has 8 blob keys and the keys of all manifests of the attempt, and the blocks double up
  to 512 keys. The parts of one insert, lightweight update, `ATTACH` / `REPLACE PARTITION FROM` or batch of a `RESTORE` share a journal.
- **The invariant did not change**: a key is durable in the journal before its object is written, on every path, because the only
  source of keys is the journal. New is that the journal can list keys that were never used. The protocol (section 8.2 there) and the model
  never relied on the contrary: deletion of a missing object was always allowed, and the model has no journal of single objects.
- **New profile events** `SharedCatalogJournalWrites` and `SharedCatalogJournalKeys`; new failpoint `scmt_insert_pause_before_blob_write`, with which
  `06376_scmt_journal_batching` kills a process between the two writes.
- **Measurements** before and after: `design/scmt-hot-paths/README.md`, section "Batched journal writes".
- **No check was weakened.** Commit checks, fences, the `refs` rule (R1), and the GC horizon protocol are unchanged.

### Changes in the `P1.25` follow-up (requests of idle tables, 2026-12-26)

- A table without work sends Keeper about 0.05 requests per second and node instead of 2.6 (section 6). Its rounds and its log applier
  rely on their watches. The end of a session fires all of them; a watch lost by a bug is found by a check of the watched nodes once per
  `shared_catalog.watch_fallback_interval_ms` (new, default 60000; 5 s before, for the log applier only).
- `CatalogLogTailer`: the check is one multi-read of four nodes instead of the whole step (section 5.4).
- `CatalogLeaderElection::refreshIfChanged` and `MergeQueueWatch::knownEmpty`: background rounds neither repeat the election nor list an
  empty queue while nothing changed (section 8.2). `OPTIMIZE` and GC still do a complete refresh of the election.
- Background GC rounds leave out tables without changes (protocol section 8.5). The regression checks still cover every table in every
  round. `SYSTEM SCMT GC` leaves nothing out.
- No commit check, fence, reference rule or part of the horizon protocol changed.
- New failpoint `scmt_merge_queue_drop_watch`; `test_shared_catalog/test.py::test_lost_watches`.

### Changes in `P1R.14` (meta pool primitives on RADOS, 2026-12-26)

- **The meta store has a RADOS layout** (section 5.15): blobset journals, `gc_state`, tombstones, orphan candidates and snapshots are in the
  meta pool. `RadosMetaObjects` has the primitives (atomic creation with an omap, paginated omap reads, atomic "raise"), and
  `CatalogMetaStoreRados` the layout.
- **`IDisk::getCatalogMetaStore` is dropped.** The meta store is made from the object storage by `createCatalogMetaStore`, as the engine
  already did, so `IDisk` does not have to know the catalog.
- **`listPage` has an opaque cursor** instead of the last key, because RADOS has no order of keys. A page also says how many objects
  the store walked, and the orphan scan counts these against its budget per round: a round over a meta pool with few matching objects
  is bounded too.
- **Snapshot partitions are omaps on RADOS** (section 5.8; protocol, appendix A), so their size is not bounded by `osd_max_write_size`.
  The checksum in the root did not change.
- **The orphan scan knows objects without a sub-key**: `journals/<blobset_uuid>` and the index `snapshots/<table_uuid>`. Without that, a journal
  that a zombie recreates on RADOS would never be collected.
- **New command `catalog-meta-store` of `clickhouse disks`**, with which one conformance suite runs on `local_blob_storage`, `s3` and `rados`.
- **Several processes on one local meta store.** The suite runs concurrent writers in several processes, which found three errors of the plain
  layout on `local_blob_storage`: a removal, or the resolution of a path, failed when another process had just removed the file,
  and `raiseMonotonic` failed when its listing saw no value. An object that is already gone is not an error now, as on S3 and RADOS.
- **Not reachable from a table yet.** The engine still refuses a `rados` disk until manifests have their omap layout (`P1R.13`) and the
  engine is enabled there (`P3.1`). The orphan scan lists the blobs of a `rados` disk from `P3.2` on.
- **No check was weakened.** Commit checks, fences, the `refs` rule (R1), and the GC horizon protocol are unchanged.

### Changes in `P1.27` (hot-path performance tests and benchmarks, 2026-12-26)

- **Added three `tests/performance` suites** using `scmt_local_disk` (`tests/performance/scripts/config/config.d/scmt_disk.xml`):
  `tests/performance/scmt_many_small_parts.xml` (512 wide parts, `MergeTree` vs `SharedCatalogMergeTree`),
  `tests/performance/scmt_catalog_log_apply.xml` (~2,016 log entries, 10 active parts on `ATTACH`), and
  `tests/performance/scmt_snapshot_load_parts.xml` (1,100 parts loaded from a published snapshot on `ATTACH`).
- **Published hot-path benchmark report** in `design/scmt-hot-paths/README.md` (`run_benchmarks.sh`, `summarize.py`, raw TSVs
  in `design/scmt-hot-paths/results/2026-12-26-workstation/`): 1-node and 3-node insert commit latency under concurrency
  (`async_insert = 0`, `FileSync` breakdown), `SYSTEM SCMT GC` throughput, and orphan-scan throughput (including a
  100,012-object scan) on `local_blob_storage`.

### Changes in GC after the last table is dropped (2026-12-26)

- **`CatalogNode` lifetime on GC-leader-eligible servers** (section 5.6): `CatalogNode` was previously held only by a
  `weak_ptr` and destroyed when a server's last `SharedCatalogMergeTree` table was dropped, leaving no GC leader to
  purge the dropped table after `drop_delay_sec` (nor after a restart without tables). Now `Context` holds `CatalogNode`
  until `Context::shutdown()` (released after `DatabaseCatalog::shutdown` and before disk, Keeper, and schedule-pool
  teardown) whenever `shared_catalog.gc_leader_eligible` is true on a `SERVER` (`clickhouse-local` stays ineligible).
  At server startup, a background task on `SchedulePool` checks whether Keeper is configured and `R/cluster_id` exists
  in Keeper, and starts `CatalogNode` if so; servers without Keeper or without a catalog root do not open catalog state
  or fail startup. If a held `CatalogNode` becomes a zombie while no table uses it, `Context` drops its reference
  outside the node's own background tasks so a new node can start (while a zombie still used by tables stays a zombie).
  Because `DROP ... SYNC` on the last table no longer destroys `CatalogNode`, it does not wait for a GC round.
- **No check was weakened.** Commit checks, fences, the `refs` rule (R1), and the GC horizon protocol are unchanged.

### Changes in the Debug and sanitizer follow-up (2026-12-25)

- **The snapshot data is exactly `MergeTreeData::SnapshotData` again.** `SharedCatalogSnapshotData` derived from it, and every
  `assert_cast<const MergeTreeData::SnapshotData &>` in shared read and trivial-`count()` code therefore raised `LOGICAL_ERROR`
  in Debug and sanitizer builds. The base snapshot now has an engine-specific `keepalive`; the engine stores its reader pin and
  bucket-map lease there, with the same lifetime as before. The trivial `count()` optimization stays enabled and is checked by
  `05988_scmt_load_parts_from_catalog`.
- **Catalog-loaded parts initialize their version metadata.** `loadPartFromCatalog` did not call `loadAndUpdateMetadata`, leaving
  `creation_tid = EmptyTID`. That made an ordinary catalog part look involved in a transaction in Release too. Debug destruction
  then tried to validate the in-memory state against `txn_version.txt`, which a sealed manifest does not contain, and logged
  `CANNOT_OPEN_FILE` during `UNDROP TABLE`. Loading now initializes the non-transactional state, without writing to the manifest.
- **The manifest checksum states its intentional wrapping arithmetic.** Its 64-bit FNV-1a multiplication now uses
  `common::mulIgnoreOverflow`, so a UBSan run does not stop on the defined modulo-2^64 arithmetic. The checksum and manifest
  bytes are unchanged.
- **Empty in-memory files skip their zero-length copy.** `ReadBufferFromMemoryFileBase` no longer passes the null data pointer of an
  empty `std::string_view` to `memcpy`. The existing empty manifest file gtest covers this case under UBSan.
- **Expected `LOGICAL_ERROR` exceptions in gtests are checked in Release.** Their assertions are guarded by
  `DEBUG_OR_SANITIZER_BUILD`, as in the other repository tests; the surrounding positive checks still run in every build.

### Changes in `P1.24` (3-node correctness test, 2026-12-25)

- **`tests/integration/test_shared_catalog`** has a third query node and three tests, in which the query nodes insert, read and merge
  all the time. Every read is checked: whole blocks, no row twice, no wrong value, nothing missing that the node acknowledged or
  returned before. At the end the rows are exact on every node, `SYSTEM CHECK SCMT CATALOG` and `CHECK TABLE` find nothing, and no
  server logged a `LOGICAL_ERROR` or `SCMT_BLOB_MISSING`.
  - `kill -9` of a node after `M-INTENT`, between the commit and the acknowledgement of an insert, after a claimed merge, and of the
    GC leader between `deleting` and the deletion of the objects. The clients repeat the block on another node.
  - The loss of the Keeper session: a node without network to Keeper, closed sessions, every Keeper server hanging in turn (the leader
    too), and `kill -9` of the Keeper leader.
  - A query six times longer than `old_parts_lifetime`, whose parts were merged away: GC collects what was removed before the query
    and in another table, and keeps the parts of the query until it ends.
- **A defect it found: a node that cannot reach Keeper went on serving after it had lost its session** (section 5.9). Upkeep asked for a
  new session, which waits for a connection, before it looked at the old one, and the cancellation after `session_loss_query_grace` ran on
  the same thread. For as long as Keeper was unreachable, new queries read a stale state without protection from GC. Now a query checks
  the session of the registration itself, and a second thread of `ReaderRegistry` detects the loss and cancels without Keeper
  (`ReaderRegistration::runLocalUpkeep`). No commit check, fence, `refs` rule (R1), or GC horizon rule changed.
- **`scmt_m_insert_late` end to end** needs only one server, so it is a stateless test: `06370_scmt_insert_late_copy_of_closed_session`.
- **Verification.** The module, `06370`, and the gtest `ReaderRegistry.SessionLossWhileKeeperIsUnreachable`.

### Changes in the `P1.17` follow-up (`SYSTEM CHECK SCMT CATALOG` on a truncated log, 2026-12-25)

- **The checker starts from the snapshot.** On a truncated log it was `NOT_IMPLEMENTED`. It loads the published snapshot and applies
  the log after it (section 5.13). A snapshot that cannot be read is an exception, a pointer that disagrees with its snapshot or
  with the log is a row of `I-T1`, and a missing entry at or above `truncated_below` is a row of `I-LOG`.
- **No violation:** entries below `truncated_below` that are not deleted yet, and a `truncated_below` above the GC horizon.
- **Verification.** `06369_scmt_catalog_check_snapshot`, and the gtests `CatalogSnapshotCheck` for a truncation in progress and for a
  snapshot that GC replaces while the checker loads it.

### Changes in `P1.25` (Keeper sizing at 500 thousand parts, 2026-12-25)

- **Measured** (section 6, `design/keeper-capacity/sizing.md`): memory, commit latency and capacity of one Keeper at 500 thousand parts,
  10 thousand tables and 50 nodes, and at 1 million parts. Risk R3 is confirmed for memory (2.1 KB per part). The median commit latency does
  not grow with the number of parts; the pauses during Keeper snapshots do.
- **One Keeper cluster is enough for the memory and the writes of the 10-thousand-table, 50-node deployment.** The 60 s interval of the reader updates
  stays (protocol section 10.4.1).
- **Two limits of the implementation, with follow-up tasks.** Idle tables read Keeper all the time, which such a deployment does not
  survive, and the single GC thread falls behind above about 155 one-part inserts per second.
- **Tool.** `utils/keeper-bench/scmt/sizing.py` with `scmt_keeper_bench`, which runs the engine's commit code against Keeper. No code of the server changed.

### Changes in `P1.16` (orphan scan and Keeper regression detection, 2026-12-25)

- **Step 4 of section 5.6 exists.** The GC leader scans the blobs, manifests, journals and snapshots of its disks in pages over
  several rounds, records the orphans, checks them again after `orphan_grace` with `M-GC-ORPHAN-RECHECK`, and deletes them.
  Settings: `shared_catalog.gc.orphan_*` and `tombstone_lifetime_ms`.
- **Regression checks before every round.** `cluster_id`, `gc_generation` and the positions of the published snapshots. A failed
  check creates `R/gc/latch` with the reason (`M-GC-LATCH`), and all deletion stops until an operator removes it.
- **New: tombstones.** The design deleted what Keeper does not know. A Keeper restored to a point after the last GC round passes
  every regression check and does not know the blobsets committed since, so the scan would have deleted live data unless the
  operator set the latch first. GC now writes a tombstone before it removes the node of a blobset or of a purged table, and the
  scan deletes only what has one. A forgotten blobset sets the latch. The cost is one small object per ended blobset; a commit
  pays nothing. Model: `restore_b` and `restore_b_idle` pass without the runbook rule.
- **Open, for the owner** (decided and closed on 2026-12-26, see "Commit records" above). A blobset that was `writing` at such a restore point and was committed after it (`restore_b_open`). Keeper and
  the meta store look as after a failed attempt. A defence is a durable object per commit, written before the commit
  is acknowledged. The runbook (`P6.3`) must set the latch before a restored Keeper serves requests.
- **`orphan_fraction_min_count`.** The fraction latch applies only above this number of candidates.
- **Journals name their catalog root.** Two catalogs can share a bucket. Objects whose journal is missing, names another root, or
  was written before this change are counted, not deleted, and do not set the latch.
- **`system.scmt_gc`** has `latch_data` and the counters of the scan.
- **Limits.** The scan covers the disks that have a table, and those that this GC process used since it started. So on a disk whose
  last table was dropped, `gc_state` and the last tombstones stay. Azure and RADOS have no meta store yet (RADOS: since `P1R.14`).
- **No commit check, fence, the `refs` rule (R1), or the GC horizon protocol changed.**
- **Verification.** `06367_scmt_orphan_scan`, `06368_scmt_gc_keeper_regression`, `test_shared_catalog_keeper_restore`.

### Changes in the fifth `P1.19` follow-up (detached tables of an `Atomic` database, 2026-12-25)

- **`DROP DATABASE` of a database without a DDL log finds every catalog of the database.** It removed the owner only for the
  loaded tables. For a detached table, `PERMANENTLY` or not, the owner stayed, and the catalog was never dropped. Now it also
  takes the tables whose definitions are left in the metadata directory of the database (section 5.12, protocol section 11.4).
- **A `CREATE TABLE` or `ATTACH TABLE` that fails after it registered the owner** leaves a local record, and `DROP DATABASE` finds
  the catalog by it. The query does not drop the catalog itself: with an explicit UUID the catalog can be older than the query,
  and a drop could purge its data. So the empty catalog of a failed `CREATE TABLE` lives as long as the database, as in a
  `Replicated` database.
- **Keeper is needed** to drop a database that has such catalogs. Without it the statement fails and the database stays.
- **Not covered.** Owners that were left by databases dropped before this change stay, and nothing on the server names them.
- **No protocol change.** The operations of `M-TABLE-CREATE` and `M-TABLE-DROP` are the same, so the model did not change. No
  commit check, fence, the `refs` rule (R1), or the GC horizon protocol changed.
- **Verification.** `06365_scmt_drop_database_detached_table` and `06366_scmt_drop_database_failed_create` (failpoint
  `database_atomic_fail_before_table_commit`).

### Changes in `P1.17` (snapshots and log truncation, 2026-12-25)

- **Snapshots.** The GC leader writes a snapshot of each table once its log has `shared_catalog.gc.snapshot_min_log_entries` (1000)
  entries after the previous one, loads it back, compares, publishes the pointer (`M-SNAPSHOT-PUBLISH`), announces the truncation
  (`M-TRUNCATE`), and only then deletes entries (`M-LOG-DELETE`). Encodings: appendix A of the protocol specification.
- **One directory per attempt.** The keys have the GC generation next to the position. With the position alone, a failed attempt and
  the next leader would write different bytes to the same write-once key: a detached part or a pending removal that GC has
  already collected can differ at the same position.
- **Retention needs a listing.** `ICatalogMetaStore` gets `listKeys` (section 5.15), because the objects of unpublished attempts are
  named nowhere. GC deletes nothing above the position it published.
- **Removals that wait for `old_parts_lifetime` hold the log.** The age of a removal comes from the `ctime` of its log entry.
- **`M-DEDUP-CLEAR` without its header.** The bound of the hashes that a range drop removes was the `mzxid` of the header. Once the
  header is truncated, it is the `mzxid` of the newer of the two fences of the partition (protocol section 11.6).
- **The purge publishes first.** `M-TABLE-PURGE` deleted the log without a snapshot, and found the parts in `T/parts` only. It now
  publishes the final snapshot before it deletes entries, so a purge that stops between any two steps still knows every blobset.
- **Commits that a snapshot overtook.** A node that loaded a snapshot answered "not applied" for its own commit among the
  replaced log entries, so a commit with a lost response could be issued twice. Such an outcome is now unknown
  (protocol section 3.6, step 5).
- **Damaged or missing snapshots.** The node does not serve the table and tries again, at startup and in the background (a damaged
  record in Keeper stops the table for good, a snapshot object does not); there is no way around the snapshot. A purge
  whose snapshot objects are lost does not finish: GC reports an error in every round and deletes nothing that it cannot name.
- **`system.scmt_catalog`** takes the truncation from `T/snapshot` in Keeper, so `lag` is right for a node that the truncation overtook.
  `system.scmt_gc` has four new columns: snapshots published, logs truncated, entries deleted, snapshot objects deleted.
- **Not carried by a snapshot.** The list of skipped log groups in `system.scmt_catalog` starts anew. It is a diagnostic of the node.
- **Limits.** `SYSTEM CHECK SCMT CATALOG` refuses a truncated log (done in the follow-up above). Partition objects are loaded one after another.
  Objects that a former leader writes after the purge of the table stay until the orphan scan (`P1.16`).

### Changes in the `P5.3` follow-up (`restore_broken_parts_as_detached`, 2026-12-25)

- **Decided: not supported.** A restore that meets a broken part with the setting fails with a final error that says what to
  do instead (section 5.14). No protocol, model, or catalog write changed.
- **Transient failures.** A retryable failure to load a restored part (network, timeout, memory) was reported as a broken
  part when the setting was on. It now keeps its own error. Failpoint `scmt_restore_load_part_network_error`.
- **Verification.** `06360_scmt_restore_broken_part`.

### Decision: one Keeper cluster per server (2026-12-24, follow-up of `P5.4`)

- **Decision of the account owner.** One server serves the `SharedCatalogMergeTree` tables of one Keeper cluster. Several
  catalog clusters per server are not part of this project; they can be added later. Growth beyond one Keeper cluster
  means a separate installation (section 6).
- **Reason.** The planned limit of about 500 thousand active parts per Keeper cluster is not measured yet; `P1.25`
  measures it. Until then nothing shows that an installation needs a second cluster.
- **Corrected.** Section 6 said that tables can be assigned to several Keeper clusters, and that the Keeper path of a
  table can name an auxiliary ZooKeeper. Neither was ever implemented: `CatalogNode` is one object per server and uses
  the server's main Keeper cluster. Sections 5.6, 5.7 and 5.12, the protocol specification, and the plan are corrected too.
- **An auxiliary ZooKeeper today.** All engines of the family refuse `'<name>:<path>'` in the engine arguments, and
  create nothing. A `Replicated` database on an auxiliary Keeper works, with the catalogs of its tables on the main one.
  `CatalogNode::rootFromConfig` validates `shared_catalog.root` and refuses empty values, paths not starting with `/`
  (such as `<name>:<path>`), and paths ending with `/` with `BAD_ARGUMENTS`.
- **Kept.** The copy between Keeper clusters (`M-ATTACH-COPY`, protocol section 9.4) and its tests stay. SQL reaches it
  only with the failpoint `scmt_attach_from_another_cluster`.

### Changes in `P5.4` (`ATTACH` and `REPLACE PARTITION FROM`, 2026-12-24)

- **Statements.** `ATTACH PARTITION ... FROM`, `ATTACH PARTITION ALL FROM`, `REPLACE PARTITION ... FROM`, and with them
  `CREATE TABLE ... CLONE AS`, are multi-step operations in the source table (section 5.7). The source must be a table of the
  same engine family. As in upstream, `ATTACH` accepts a source with a more granular partition key.
- **Every new part has its own manifest.** The specification let a new part use the manifest of its source part. It cannot:
  the new part has its own UUID, `metadata_version.txt`, list of invalidated columns, and maybe `partition.dat`. The owner
  writes the manifests to a blobset of its own, and the final commit also commits that blobset (protocol section 9.4). This
  adds a check to the commit, and removes none.
- **Conflicts.** A fence conflict is retried on a new basis. A layout conflict fails the statement, where the specification
  retried it: the parts are already written for the old layout, and no `ALTER` converts a part that is not in the catalog.
- **Unknown outcome after an abandonment.** GC abandons committed operations of an owner that looks dead too, so the record of
  an abandoned operation does not tell its owner whether the commit applied. The log of the target table does.
- **Copies.** Tables on different disks or tenants copy the data. A server serves one Keeper cluster (section 6), so tables on different
  Keeper clusters cannot meet in one statement; the copy between clusters (`M-ATTACH-COPY`) is implemented, reached from
  SQL with the failpoint `scmt_attach_from_another_cluster`, and tested on two clusters by
  `SharedCatalogOperationCommit.CopyAcrossKeeperClusters`.
- **Pending lightweight updates.** The statement is refused while the source partition has patch parts that are not applied
  (section 5.7), as upstream `assertNoPatchesForParts` does.
- **Allow-list.** Of the 101 entries of `P5.4`, 49 pass and are removed. The others have the reason of their own failure: 27
  wait for `P5.7` (26 of them need `MOVE PARTITION ... TO TABLE`), and 25 are non-goals.
- **Not done.** `MOVE PARTITION ... TO TABLE` (the specification has no write that removes parts of one table and adds them to
  another), and `ATTACH PARTITION ... FROM` a path.
- **No check was weakened.** The commit checks, fences, the `refs` rule (R1), and the GC horizon rule are as before.
- **Verification.** Stateless tests `06353` to `06356`; gtests `SharedCatalogOperationCommit.*`; the TLA+ model with the
  configurations `op_attach_blobset`, `op_fence`, and `op_copy_replace` and a mutant for each new check.

### Changes in the `P1.19` follow-up (moves of tables that are not loaded, 2026-12-24)

- **No table is loaded under a database mutex to find out its engine.** The stand-in of `lazy_load_tables` keeps the engine
  of its `CREATE` query. Before, `RENAME TABLE` and `EXCHANGE TABLES` of any lazy table with a subquery in its `TTL` hung.
- **A table is loaded and activated before its owner moves to another database.** Both register the source database, and
  did so after the move too: the catalog kept two owners and outlived the last `DROP TABLE`. A table that cannot be
  activated is not moved: the query fails with the retryable `SCMT_TABLE_NOT_SERVED`, and the owner stays.

### Changes in `P5.3` (`DETACH` and `ATTACH`, 2026-12-24)

- **Statements.** `DETACH PART | PARTITION | PARTITION ALL`, `ATTACH PART | PARTITION` from detached, and
  `DROP DETACHED PART | PARTITION` are commits of the catalog (`SharedCatalog::DetachCommit`, protocol sections 7.4 to 7.6).
  They work on every node, for the parts of every bucket. `system.detached_parts` lists the detached parts of the catalog;
  its `modification_time` is the creation time of the part.
- **Manifest of an attached part.** An attached part has a new UUID but the manifest of the detached one. The specification
  derived the manifest key from the part UUID; the record now has the UUID of the key, behind a new flag bit, only for such
  parts (protocol section 5.2, Appendix A).
- **Deduplication.** `DETACH PARTITION` clears only the hashes created before its first basis. With the bound of range drops,
  the header of the group, a retry of an insert that the command left active would insert its rows twice
  (protocol section 11.6; model configurations `detach_dedup` and `mut_detach_dedup_header`).
- **Level.** An attached part keeps its level only in a table that collapses nothing (protocol section 5.1).
- **Not done.** `ATTACH PARTITION ... FROM` a path, and `RESTORE` with `restore_broken_parts_as_detached`: the
  protocol has no write that adds a part as detached, so it stays refused.
- **No check was weakened.** The commit checks, fences, the `refs` rule (R1), and the GC horizon rule are as before.
- **Verification.** Gtests `CatalogPartRecord.*`, `CatalogState.*`, `ScmtFaultInjection.*`; stateless tests `06341` to `06347`;
  the TLA+ model with its new configurations.

### Changes in `P5.8` (`CHECK TABLE`, 2026-12-23)

- **`CHECK TABLE`, `CHECK TABLE ... PARTITION`, `CHECK TABLE ... PART` and `CHECK ALL TABLES`** work for the engine (section 5.13).
  Before, they were refused with `NOT_IMPLEMENTED`. The semantics differ from `MergeTree` in three points: the parts are those of
  one pinned catalog state, on any node and for every bucket; nothing is repaired (`MergeTree` writes a missing `checksums.txt`);
  and caches of the node are not read.
- **All `MergeTree` engines.** A query that is cancelled, or reaches `max_execution_time`, while `CHECK TABLE` reads a part fails with
  that error. Before, the part, or its projection, could be reported as broken.
- **No protocol change.** The check adds no write to Keeper but the query pin that every query has. No commit check, fence, `refs`
  rule (R1), or GC horizon rule was changed.

### Changes in `P6.1` (system tables and `system.part_log`, 2026-12-23)

- **`RemovePart` is written by one node** (section 5.13). Before, every node that had the part in memory wrote the event when it
  forgot the part, also when it only stopped serving the bucket, and a node that dropped parts of a bucket it does not
  serve wrote none. Now the node that commits the removal writes it. For a drop, the parts come from the application of the
  commit's own group (`CatalogLogTailer::recordRemovedParts`), so they include parts that other nodes committed just before it.
- **`system.mutations`** (section 9.1): `parts_postpone_reasons` is filled, and the data of a snapshot has the finished mutations, so
  that a node that starts from a snapshot keeps the history. `P1.17` serializes them.
- **Other events of `system.part_log`.** `NewPart` has the committed name of a part whose bucket the node does not serve (before, the
  temporary one); `MutatePart` has the times of the mutation; the removal of applied patch parts is no longer logged as a
  merge, only as `RemovePart`. The entries of `P6.1` are gone from the allow-list: two tests pass, one asserts part names.
- **Left out.** The orphan candidates of `system.scmt_gc`: the orphan scan is `P1.16`. The other tables of section 5.13 were
  complete.
- **No protocol change.** No commit check, fence, `refs` rule (R1), or GC horizon rule was changed. The finished mutations are, like
  the pending-removal list, not part of the shared state or its checksum (protocol section 5.4).
- **Verification.** `06335_scmt_part_log_executing_node`, `06336_scmt_part_log_unserved_bucket`,
  `06337_scmt_mutations_postpone_reasons`; the gtests `CatalogState.FinishedMutationsSurviveSnapshot` and
  `CatalogLogTailer.RecordsRemovedParts`.

### Changes in the `P1.19` follow-up (drop of the last database replica, 2026-12-23)

- **Persistent attachment owners close the catalog leak without reviving the `P1.19` hazard.** New catalogs have a
  `T/attachments` registry with one persistent owner per logical database. Replicas of a `Replicated` database share an
  owner derived from its Keeper name and path; a columnless `CREATE` of the same table UUID in another database registers
  a different owner. Registrations survive server shutdown, unlike reader nodes, whose GC-horizon semantics are unchanged.
- **The last user owns `M-TABLE-DROP`.** `DROP TABLE` removes its database's owner before deciding whether to mark the
  catalog. The last `DROP DATABASE` replica, and the last removal through `dropReplica`, collect the table UUIDs from the
  database's Keeper stubs before deleting the subtree and do the same. A catalog with another owner stays live, including
  when that owner's server is stopped. A same-value `set` of `T/attachments` serializes owner changes, while a check of
  `T/dropped` prevents a new attachment after the final drop. Existing entry ordering, commit checks, fences, R1 and the GC
  horizon protocol are unchanged. Legacy catalogs without the registry are not marked by automatic database-drop cleanup.
- **Owners follow table transfers.** `RENAME TABLE` and `EXCHANGE TABLES` between databases move the attachment in one
  `multi`, with no ownerless interval. The same rule applies to `recoverLostReplica`: it drops a shared table locally,
  so no broken-tables owner replaces the replicated database's owner. Last-replica cleanup writes a database tombstone
  before dropping catalogs, which makes `SYSTEM DROP DATABASE REPLICA` repeatable and prevents same-path recreation
  from being mistaken for the old owner. Legacy catalogs still leak because their complete owner set is unknown.
- **Model and failure coverage.** `SCMT.tla` now models registration, removal and final-owner drops, with
  `InvAttachments` and mutants that remove the attachment version and drop-state checks. Integration covers rename and
  exchange with a restart, injected failure after the last `replicas` removal and its retry, offline second attachments,
  and recovery. The columnless attachment checks compare the stub and full statement, force a catalog definition read,
  and insert through the second attachment. `06335_scmt_attachment_rename` failed before the owner-move fix.
- **Verification.** `test_drop_last_database_replica` checks a non-last replica drop, the final `T/dropped` mark and GC
  purge. `test_drop_last_database_replica_with_another_attachment` stops the server of a second `Replicated` attachment
  before the last replica drops the `Replicated` database, then verifies that GC keeps the catalog and the attachment
  still reads its rows after restart. `CatalogAttachments` covers owner registration, removal, moves and legacy
  fail-closed behavior.

### Changes in the second `P1.19` follow-up (concurrent cleanups of a dropped database, 2026-12-24)

- **A cleanup acts only on the database that it saw dropped.** Since the cleanup after the last replica can be repeated, two
  can run at once. The slower one removed the Keeper subtree of a database that was created at the same path after the
  faster one had finished, and that database's attachments; the new test reproduced it. The tombstone is now a node with a
  unique name, and each removal below the database root checks it in the same `multi`. The catalogs can be in another
  Keeper, so an attachment is removed only if the tombstone still exists after the read of the version of
  `T/attachments` that the removal checks.
- **A slow `DROP DATABASE` does not remove the replica of a new database.** It removed `<zookeeper_path>/replicas/<replica>`
  whatever database that path belonged to by then. It now compares the `czxid` of the node that it marked `DROPPED`, and of
  the database root.
- **The cleanup leaves no owner behind.** It removes the owner also from a catalog that stays live by the entry of an
  `UNDROP TABLE`. No SQL statement reaches this case: `UNDROP TABLE` is refused in a `Replicated` database.
- **Model.** `SCMT.tla` has the move of an attachment (configuration `attach_move`) and the invariant `InvLastOwner`.
- **Verification.** `06348_scmt_concurrent_database_cleanups` pauses a cleanup, finishes another one and creates a new database
  at the same path; it also leaves the tombstone of that database for a repeated cleanup, and pauses a `DROP DATABASE` before
  it removes its replica. The gtest `CatalogAttachments.DatabaseCleanupKeepsOwnerOfNewDatabase` puts the other cleanup
  between the check of the tombstone and the write.

### Changes in the third `P1.19` follow-up (tables of a removed database replica, 2026-12-24)

- **A server whose database replica was removed does not attach its tables again.** If the last replica of a `Replicated`
  database was removed while its server was stopped, or the database was detached, the server registered the database as an
  owner of the catalogs at the next start. If another database had kept a catalog live, nothing removed this owner, and the
  catalog was never dropped. Now a table that a `Replicated` database already has only checks that the owner is registered, and
  is not served if it is not (section 5.12).
- **Registration checks the database.** The initial `CREATE TABLE` or `ATTACH TABLE` query registers the owner only if its
  replica exists, asked after the read of `T/attachments`. An `M-TABLE-DROP` that finds its owner absent and leaves the catalog
  live now writes the version of `T/attachments`, so that a registration cannot pass a cleanup (protocol section 11.4). No
  other check, fence, the `refs` rule (R1), or the GC horizon protocol changed.
- **`SYSTEM RESTORE DATABASE REPLICA` registers the owners again.** Before, a table that stayed active over the removal and
  the restore had no owner, and a `DROP TABLE` in another database would have purged its catalog.
- **`ATTACH DATABASE` with a catalog that was dropped** succeeds, and the table is not served, as after a server start. Before,
  the statement failed.
- **Model.** Configurations `attach_dbremove` and `attach_dbremove_undrop`, the invariant `InvRemovedDatabase`, and four mutants.
- **Verification.** `06349_scmt_removed_database_replica` detaches the database, and also removes the replica of an active table;
  `test_start_after_removal_of_database_replica` stops the server; `test_restore_of_database_with_two_replicas` restores two
  replicas. The gtests `CatalogAttachments.DatabaseCleanupStopsRegistrationInFlight` and `DropStopsRegistrationInFlight` put the
  drop between the check and the write; `CheckOfAttachmentDoesNotRegister` covers the check of a loaded table.

### Changes in the fourth `P1.19` follow-up (owners without a table in the database, 2026-12-25)

- **The cleanup after the last replica finds every catalog of the database.** It took the catalogs from the stubs in
  `<zookeeper_path>/metadata`. A table that was detached `PERMANENTLY`, a table whose `CREATE` failed after it had registered the
  owner, and a table that `CREATE OR REPLACE` replaced and did not drop have none, so their owners stayed and their catalogs
  were never dropped. The database now records them in `<zookeeper_path>/catalogs_without_stub` (protocol section 11.4). No
  commit check, fence, the `refs` rule (R1), or the GC horizon protocol changed.
- **`DETACH TABLE PERMANENTLY` keeps the owner** until the database is dropped (section 5.12).
- **A query that another replica has given up does not register the owner**: a later query could have dropped the table.
- **`CREATE OR REPLACE TABLE` whose commit has an unknown outcome does not drop the catalog of the new table.** Before, it did,
  although the database could have the table.
- **Model.** Configurations `db_catalogs` and `db_given_up`, four mutants and three witnesses.
- **Verification.** `06357_scmt_owners_without_table_in_database` (the cleanup, with failpoints before and after the commit of
  the metadata transaction), `06358_scmt_restore_database_detached_table`, and `06359_scmt_owner_of_cancelled_query`.

### Changes in `P2.11` (allow-list burn-down for mutations, `ALTER` and lightweight updates, 2026-12-22)

- **1,179 tests left the allow-list**, and the phases `P2.6`, `P2.7`, and `P2.8` are gone. The run of the whole suite found 86
  tests, most of them from the upstream merges, that fail only with this engine and were not listed: 2,770 entries before, 1,677 after.
  Every remaining entry of these phases failed in a run and has the reason of its own failure: a phase that will make it pass,
  or a difference that stays (part names and block numbers, two replicas of one Keeper path, failpoints of `MergeTree`).
- **The new phase `P5.7`** has the gaps found here that no other item owns: `table_readonly`, pruning of the partitions of a
  mutation, `affected_rows` of `system.mutations`, empty parts, times of the last TTL merges, cleanup of finished mutations,
  prewarming of the mark cache at startup, the finalization of the parts of an `INSERT` one by one (slow with many partitions
  on object storage), and a few single tests.
- **An `ALTER` waits for the mutations that it cannot overtake** (section 9.2). Before, `RENAME COLUMN` over a pending mutation
  of another column lost the values of the renamed column, and `RENAME`, `DROP` and `ADD` of one name left a mutation that
  never finished.
- **Other defects fixed:** the finished conversion of an `ALTER` of a table without parts was not recorded; the codec of a
  subcolumn was taken for the codec of the column when an `ALTER` was planned again; trivial `distinctJSONPaths` ignored
  pending changes. `SYSTEM SYNC REPLICA` is supported (section 9.2).
- **The harness** no longer takes a tag, a comment about a `Replicated` database, `OPTIMIZE ... DEDUPLICATE` or a test name for
  a sign that the test needs insert deduplication.
- **Known defect, not fixed:** the mutation of `RENAME a TO b, DROP b, RENAME c TO b` in one `ALTER` never finishes, in `MergeTree` too.
- **No protocol change.** No commit check, fence, `refs` rule (R1), or GC horizon rule was changed.
- **Verification.** The stateless suite with `--replace-merge-tree-engine=SharedCatalogMergeTree`; the new tests
  `06330_scmt_alter_empty_table`, `06331_scmt_sync_replica`, `06332_scmt_distinct_json_paths_pending_changes`,
  `06333_scmt_alter_waits_for_rename`, and `06334_scmt_alter_subcolumn_codec`; the gtest `CatalogState.ConversionWithoutParts`.

### Changes in `P2.9` (model and fault injection of the P2 commits, 2026-12-22)

- **The model covers the P2 commits as they are implemented** (`utils/scmt-model/`): merges of patch parts, `M-ASSIGN` with
  the version of `T/merges/queue` and planning in steps, assignments that only remove parts (`TTL`, `DROP_PATCHES`), TTL
  merges without rows, the local executor, every reason of `M-CANCEL`, and the check of `mutation_fence` in a metadata-only
  `M-ALTER`. Its new invariant `InvPatchSpan` is the rule of protocol section 7.2: no patch part spans the data version of an
  active part. No invariant is violated.
- **Every planning rule of `P2.8` is needed**: without any one of them the model finds a merged patch part that spans the
  version of a part, or rows that lose an update. The check of the applied patch parts in `M-MERGE` is not needed on top of
  them; it stays as a second line of defence (protocol section 7.2).
- **The README of the model maps every Keeper write of the implementation** to the action that models it. Ten writes have an
  identifier but no code yet (`P1.10`, `P1.16`, `P1.17`, `P5.3`, `P5.4`).
- **Fault injection.** New failpoints `scmt_m_mutation_late`, `scmt_m_alter_late`, and `scmt_m_part_drop_late` send a late copy
  of the commit after its outcome was resolved. The unknown outcomes of `M-ASSIGN`, `M-CLAIM`, `M-RELEASE`, `M-REASSIGN`, and
  `M-CANCEL` are tested now.
- **No protocol change, and no defect found.** No commit check, fence, `refs` rule (R1), or GC horizon rule was changed.
- **Verification.** The full run of `utils/scmt-model/run.sh`; the gtests `SharedCatalogMergeScheduler.UnknownOutcomesOfQueueWrites`,
  `SharedCatalogMergeTtl.PartDropLateCopy`, `SharedCatalogMergeMutations.MutationCommitAndUnknownOutcome`, and
  `SharedCatalogAlterCommit.UnknownOutcome`; the stateless tests `06330_scmt_late_commits` and
  `06331_scmt_merge_queue_keeper_faults`.

### Changes in the `P2.7` follow-up (`MODIFY ORDER BY` that removes columns, 2026-12-22)

- **`ALTER ... MODIFY ORDER BY` that removes a column of the sorting key is refused** for the engine variants whose merges
  collapse or combine rows. Before, a part merged with the longer key kept its non-zero level, so `FINAL` and
  `OPTIMIZE ... FINAL` left rows with the same new key uncollapsed. The way out is a new table with the wanted key and
  `INSERT SELECT`. `SharedCatalogMergeTree` itself still allows it, and adding columns is allowed for all variants.
- **Fail closed, no protocol change.** Trusting the level only of parts written after the last change of the key would need
  a version of the sorting key in the part record; the refusal can be relaxed later.
- **The upstream engines are unchanged.** They have the same defect, which is known upstream and open:
  https://github.com/ClickHouse/ClickHouse/issues/136284 (also https://github.com/ClickHouse/ClickHouse/issues/70667).
- **Verification.** The stateless test `06329_scmt_modify_order_by_remove_column`.

### Changes in the `P5.5` follow-up (level of restored parts, 2026-12-22)

- **The level of a restored part is reset to 0** when the target table merges parts, and either `RESTORE` did not check that
  its definition is the same as in the backup (`allow_different_table_def`) or it is a `Graphite` table. Before, the level
  was always kept, so `FINAL` with `do_not_merge_across_partitions_select_final` returned rows that are duplicates in the
  target table. The rule is that of `MergeTreeData::restorePartsFromBackup`, for copying and in-place backups.
- **No protocol change.** A part node of an `ATTACH` group from a backup always carried its level; protocol section 5.1 now
  says who decides it, also for the other sources, which `P5.3` and `P5.4` implement.
- **Verification.** The stateless test `06328_scmt_restore_part_level`.

### Changes in `P2.10` (merge service test, 2026-12-22)

- **`tests/integration/test_shared_catalog`**: two query nodes and two merge workers on MinIO, with background GC that takes
  the claims and blobsets of an owner after 30 s without a heartbeat. The design did not change; `P1.24` adds its tests to
  the same cluster, and `P3.4` runs the module on Ceph.
- **`kill -9`** (section 8.4): of the scheduler leader, of the other worker, and of both, each with a claimed merge and under
  inserts. The surviving worker leads the scheduler, reassigns the claims of the dead one while that is still down, and
  commits the same assignments.
- **A merge longer than 10 minutes** (sections 5.5 and 8.3), slowed down with `max_merges_bandwidth_for_server`: it commits in
  its first attempt although inserts into its partition, merges of the inserted parts, and GC rounds never stop.
- **`ALTER` during merges** (section 9.2): a metadata-only one leaves the claimed merge alone; a layout-changing one cancels it
  and does not wait for it, and `alter_sync = 2` waits for merge workers as for query nodes.
- **An observation, not a defect.** The scheduler leader plans nothing for the parts that its own process still merges. If a
  layout-changing `ALTER` cancels a merge of the leader itself, the conversion of these parts starts when that merge notices the
  lost lease: at its next step after the check interval of 5 s.
- **A defect it found: the drop of a node's last table waited for a whole GC round.** The long merge holds `gc_horizon`, so the
  round after it collects the parts of 10 minutes at once, which took more than 3 minutes. The last table of a node destroys its
  `CatalogNode`, whose destructor waited for that round: `DROP DATABASE ... SYNC` timed out. Now `GarbageCollector::requestStop`
  ends the round before its next write, as a lost fence does, and the next leader resumes it. No check or fence changed.
- **Verification.** Each test failed on its own assertion with a deliberate break: no heartbeats of the long merge's worker, no
  `M-REASSIGN`, inserts that bump `table_fence`, metadata-only `ALTER`s that change the layout, and `alter_sync = 2` without
  the wait. The stop of a round is covered by the unit test `CatalogGarbageCollector.StopEndsTheRoundAndTheNextLeaderResumes`.

### Changes in the `P5.5` follow-up (lost Keeper answers in `MultiStepOperation`, 2026-12-22)

- **The implementation follows the corrected rules** of protocol sections 3.7, 9.2, 9.4 and 9.7, which the model in the entry
  below found:
  - `MultiStepOperation::activateBackup` reads the backup's record if GC abandoned the operation: `active` means that the
    `BACKUP` succeeded.
  - `start` and `pin` never write new values with an operation ID whose write may have applied. They continue with a new ID,
    which is tracked before it is sent, and ask for a self-cleanup, which abandons the record of the old one. The pin of an
    in-place backup, whose record is named after the `BACKUP` query, fails with the retryable `ABORTED` instead.
  - `activateBackup` releases the batches that a late copy of `M-OP-REF` created again, and then finishes the operation.
- **One more bug**, found by reading the code: such a batch also made `convertToBackup` use up its retries when the answer of
  `M-OP-BACKUP-CONVERT` was lost. The batch of the backup now tells whether the conversion applied (protocol section 3.7).
- **No check was weakened.** Commit checks, fences, the `refs` rule (R1), and the GC horizon are unchanged.
- **Verification.** Gtests `LostOperationAnswers.*` lose the answer of each write and let GC abandon the operation, or a copy
  of the write apply late, before the owner looks.

### Changes in the `P5.5` follow-up (model of the restore commit and of in-place backups, 2026-12-22)

- **Model.** `utils/scmt-model/SCMTBackup.tla` covers the Keeper writes of `P5.5`; protocol section 9.8 maps its actions to
  the operation lists.
- **Four rules of the protocol were wrong** and are corrected in protocol sections 3.7, 9.2, 9.4 and 9.7: an operation ID is
  never written again after an unknown outcome (`M-OP-START`, and `M-OP-PIN` whose re-issue failed on `gc_horizon`); a lost
  `M-BACKUP-ACTIVATE` is resolved by the backup's record when GC abandoned the operation; and batches that a late `M-OP-REF`
  created again are released before `M-OP-FINISH`. Protocol section 14 has the scenarios.
- **No check was weakened.** The corrections change what an owner does after a lost answer. Commit checks, fences, the
  `refs` rule (R1) and the GC horizon are unchanged.

### Changes in the `P5.5` follow-up (server-side copy of backups on S3, 2026-12-22)

- **Native copy.** A copying backup of a table on an `s3` disk to the same S3 service copies the objects of the parts with
  `CopyObject` instead of reading them through the server, and `RESTORE` copies them into new objects of its blobsets the
  same way (section 5.14). New are `IBackupEntry::getSourceObject`, which `BackupImpl` passes to
  `IBackupWriter::copyFileFromBlobPath`, and `DataPartStorageFromManifest::writeFileUsingBlobWritingFunction`.
- **No check was weakened.** A native copy is a read of an object referenced by the operation of the backup, or a write of a
  key of a `writing` blobset of the restore; commit checks, fences, the `refs` rule (R1) and the GC horizon are unchanged.

### Changes in `P5.5` (`BACKUP` and `RESTORE`, 2026-12-22)

- **Both kinds of backup.** Section 5.14 says how: a copying backup in the layout of `MergeTree`, and an in-place backup with
  the new `BACKUP` setting `shared_catalog_in_place` and the new statement `SYSTEM DROP SCMT BACKUP`. New are what a backup
  refuses, and that a restored table always has a catalog of its own.
- **In-place restore writes manifests.** Section 5.14 said that the parts of the new table reference the same blobsets. A
  restored part has a new UUID and metadata version, which its files record, so each batch writes new manifests into a
  blobset of its own, and `M-RESTORE-ATTACH` commits that blobset too (protocol section 9.7). No data is copied.
- **Fences.** `M-RESTORE-ATTACH` and `M-ATTACH-COPY` of a restore check the fences of their partitions against the state at the
  start of the `RESTORE`, for all batches. This adds a check; the protocol had it only for a copy.
- **GC** continues interrupted deletions of backups in every round (`backups_deleted` in `system.scmt_gc`), and does not
  delete an `active` backup when it cleans up the operation that made it.
- **Record of a backup.** It has the UUID and the ID of the `BACKUP` query, by which the user names it, instead of the
  destination, which can hold credentials.
- **No check was weakened.** The commit checks, fences, the `refs` rule (R1), and the GC horizon rule are as before.
- **Verification.** Gtests `CatalogBackup.*` and `SharedCatalogAttachCommit.*`; the stateless tests `06325_scmt_backup_restore`,
  `06319_scmt_backup_restore_replicated_database`, `06320_scmt_backup_refused`, `06321_scmt_backup_in_place`,
  `06322_scmt_backup_restore_keeper_faults`, `06323_scmt_backup_restore_concurrency`, which write to a
  `local_blob_storage` disk. The `Backup` database engine reads a copying backup.
  The TLA+ models did not cover the new writes, and backups to S3 copied through the server; both are done in the `P5.5`
  follow-ups above. The restore of broken parts as detached ones is left to `P5.3`.

### Changes in `P2.7` (catalog-authoritative `ALTER`, 2026-12-21)

- **`ALTER`.** `M-ALTER` (`SharedCatalog::AlterCommit`), the planning on each basis, and the installation of the catalog's
  metadata on every node. Section 9.2 says how. The strict comparison of `P1.8` stays for tables that were never altered.
- **Allow-list.** `DROP INDEX`, `DROP PROJECTION` (which the design had on the list) and `DROP STATISTICS` change the layout,
  because they convert the parts. A setting that is not marked safe changes the layout.
- **Metadata-only `M-ALTER` checks `T/mutation_fence`** (protocol section 7.10). Its header records the version of the
  fence, which the applier checks, so without the `check` a mutation committed after the basis of the `ALTER` made every
  applier skip the group while `T/metadata` had the new metadata. A metadata-only `ALTER` therefore retries after a
  concurrent mutation; inserts and merges still do not disturb it.
- **`alter_sync = 2`** waits until the metadata is in use, not only applied to the log state: the published `applied` of a
  reader stays below an `ALTER_METADATA` that the table does not use yet (protocol section 10.4.1, rule 4). `pinned`, which
  the GC horizon is computed from, does not depend on it.
- **Mutations after a concurrent `ALTER`** are validated again on the metadata of the new basis (protocol section 7.8).
  `P2.6` refused them with `CANNOT_ASSIGN_ALTER`, which was not reachable before `ALTER` existed. A pending mutation runs
  with the metadata that is in effect when the part is mutated, as with `MergeTree`.
- **`ON CLUSTER`** is rejected also for mutations, drops, lightweight `DELETE` and `UPDATE`.
- **`Replicated` databases.** No `ALTER` of such a table enters the DDL log, so one `ALTER` may change settings, the comment
  and columns together. Metadata commands and mutations in one statement stay refused.
- **After a restart.** Until a table is activated, a node that missed an `ALTER` shows its old definition, and a query can
  fail once with the retryable `SCMT_TABLE_NOT_SERVED`.
- **No check was weakened.** The commit checks, fences, the `refs` rule (R1), and the GC horizon rule are as before; the
  layout version is now also checked before work that would fail on it at the commit.
- **Verification.** Gtests `SharedCatalogAlterCommit.*` and `ReaderRegistration.AppliedWaitsForTheMetadataInUse`; the stateless
  tests `06314_scmt_alter`, `06315_scmt_alter_concurrency`, `06316_scmt_alter_keeper_faults`,
  `06317_scmt_alter_replicated_database`; `test_alter` and `test_alter_on_cluster_is_refused_by_hosts` in
  `test_scmt_replicated_database`. The model of `M-ALTER` as implemented: `P2.9`.

### Changes in `P2.8` (lightweight updates, 2026-12-20)

- **Lightweight updates.** `UPDATE`, `ALTER ... UPDATE` and `DELETE` through patch parts: `M-PATCH`
  (`SharedCatalog::PatchCommit`), the sink `SharedCatalogMergeTreeSinkPatch`, and the repeated computation after a
  conflict. Section 9.3 says how; new are the limit of `max_parts_per_commit` partitions, the end of the attempts, and that
  a starving update is visible in a profile event instead of `system.mutations`.
- **Merges with patch parts.** The commit checks did not cover every case: a merge that applies a patch part and commits
  after the basis of a merge of that patch part with a later one creates a data version inside the range of the merged patch.
  Protocol section 7.2 said that nothing else can fall inside the range. Assignments now record the patch parts they apply and
  the data version of the result (format version 2 of the assignment), `M-MERGE` checks the applied patch parts, `M-ASSIGN`
  requires the version of `T/merges/queue` of its plan, and a table with patch parts is planned at the tip of the log.
  Protocol sections 4.2, 7.2, 11.5. No check, fence, `refs` rule (R1), or GC horizon rule was removed or weakened.
- **Removal of patch parts.** `DROP_PATCHES` assignments, committed by `M-PART-DROP` (protocol section 7.3).
- **Mutations** apply patch parts and do not cross them (section 9.3). `KILL MUTATION`: protocol section 7.9 said that an
  update reads without the pending mutations; it reads with them.
- **`system.merge_assignments`** has the column `applied_patches`.
- **Range drops** cover patch parts since the applier of `P1.4`; tested on the engine now.
- **For `P2.9`.** The model did not have merges of patch parts (protocol section 14); `P2.9` added them.
- **Verification.** Gtests `SharedCatalogPatchCommit.*` and `SharedCatalogPatchMerges.*`; the stateless tests
  `06310_scmt_lightweight_updates`, `06311_scmt_lightweight_updates_conflicts`, `06312_scmt_lightweight_updates_merges`,
  `06313_scmt_lightweight_updates_keeper_faults`; `utils/lightweight_updates_stress.py --engine SharedCatalogMergeTree`.

### Changes in the `P1.19` follow-up (startup without a cached definition, 2026-12-20)

- **The server starts, and the table recovers.** Before, the load job of a stub without a definition in the node's
  metadata cache read `T/metadata` itself. While Keeper was unreachable the job failed and was not retried: the table
  stayed unavailable (`ASYNC_LOAD_WAIT_FAILED`) after Keeper was back, every query over all tables (`system.columns`)
  failed with it, and with `async_load_databases = false` the server did not start. Now the job attaches a stand-in
  without Keeper, and the table is created in the background with the definition of the catalog, the only source of it.
  Section 5.12, "Startup without a cached definition".
- **Always deferred.** The load does not try Keeper first, also when it is reachable: with an unreachable one, each such
  table would hold up the startup for the connection timeout. The stand-in derives from `StorageTableProxy`
  (`lazy_load_tables`), so the code that looks through a lazy table, and the replacement by the loaded table, apply to it.
- **DDL without the definition.** `DROP TABLE` (`M-TABLE-DROP`), `UNDROP TABLE` (`M-TABLE-UNDROP`), and the recovery of a
  lost replica work on the stand-in by UUID. Before, they waited for a load that cannot succeed when the catalog was
  purged meanwhile, so the DDL log of the replica could not pass the entry that drops the table.
- **Left as is.** A query that attaches such a table (`ATTACH TABLE`, `ATTACH DATABASE`) reads the definition in the
  query and fails without Keeper. The referential and loading dependencies are unknown until the definition is read.
- **Verification.** `test_start_without_keeper_and_cached_definition` in `test_scmt_replicated_database`, with
  `async_load_databases` on and off.

### Changes in `P2.6` (mutations, 2026-12-20)

- **Mutations.** `M-MUTATION` and `M-KILL-MUTATION` (`SharedCatalog::MutationCommit`), `MUTATE` assignments in the
  scheduler, `MutateTask` in `MergeSharedCatalogTask`, lightweight `DELETE`, `apply_mutations_on_fly`,
  `system.mutations`, `KILL MUTATION`. Sections 8.2 and 9.1 say how; new are the unlimited attempts of a failed
  mutation, the meaning of `mutations_sync`, and that finished mutations are kept in memory only. A mutation that waits
  for a failing earlier one of the same part reports its failure in `system.mutations` and to `mutations_sync`, until the
  failing one is killed.
- **Reused files.** `DataPartStorageFromManifest` implements `createHardLinkFrom` and `copyFileFrom` by a reference in
  the manifest to the blob of the source part, and the record of the result lists the blobsets of these blobs
  (`{b} ∪ R`, protocol section 7.2). The commit raises an exception if one is not in the record of the source, whose
  references keep it from garbage collection until then. Section 5.6.
- **Applied state.** `CatalogState::applyGroup` also checks a `REPLACE_PARTS` group of kind `mutate` (one source, the
  same block range and level, a higher data version), in addition to the checks of the commit.
- **`Replicated` databases.** `ALTER` with mutation commands alone, `DELETE` and `UPDATE` of these tables are not
  replicated through the DDL log. Section 5.12. `ON CLUSTER` outside of a `Replicated` database still runs the
  statement on each host, each of which commits a mutation; rejecting `ON CLUSTER` belongs to `P2.7` (section 9.2).
- **Left out.** Lightweight `UPDATE` is refused until `P2.8`. `system.mutations.parts_postpone_reasons` is empty.
- **Verification.** Gtests `SharedCatalogMergeMutations.*`, `CatalogState.MutationResults`,
  `ManifestWriterTest.ReusesBlobsOfAnotherPart`; the stateless tests `06305_scmt_mutations`,
  `06306_scmt_mutations_kill_and_failure`, `06307_scmt_mutations_reused_blobsets_gc`,
  `06308_scmt_mutations_keeper_faults`, `06309_scmt_mutations_replicated_database`; `test_mutations_are_applied_once` in
  `tests/integration/test_scmt_replicated_database`. No commit check, fence, `refs` rule (R1), or GC horizon rule
  changed.

### Changes in `P2.4` (failure handling and signals, 2026-12-20)

- **Backoff and `max_merge_attempts`.** A failed merge writes `M-RELEASE` with an exponential `not before` time.
  After `max_merge_attempts` the scheduler cancels the assignment and excludes the partition until its parts change.
  Settings: `max_merge_attempts`, `merge_failure_backoff_initial_ms`, `merge_failure_backoff_max_ms`. Section 8.4.
- **Signals.** `system.merge_assignments` (section 5.13) and `CurrentMetrics::MergeQueueDepth` (section 8.5).
- **Verification.** Gtests `SharedCatalogMergeScheduler.FailureBackoff` and
  `SharedCatalogMergeScheduler.CancelsAfterMaxMergeAttempts`; the stateless test
  `06304_06256_scmt_merge_failure_handling` with the failpoint `scmt_merge_execute_fail`.

### Changes in the `P0.9` follow-up (default of the reader position update interval, 2026-12-20)

- The server default of `shared_catalog.reader_position_update_interval_ms` is 60000 instead of 30000 (revision 8,
  protocol specification 10.4.1). The entries of `P1.12` and `P1.13` below describe the earlier default.

### Changes in `P0.10` (decision record, 2026-12-20)

- Section 12: D1-D10 are recorded as accepted, D1, D3, and D6 provisionally. No decision changes the design. The
  record, with the evidence of each decision, is in plan section 7.

### Changes in `P0.12` (performance targets, 2026-12-20)

- Plan section 7 records the targets T1-T7. The measured system is the engine on a `rados` disk, the delivered
  configuration; the engine on `s3` is a diagnostic, and RGW appears only in the cold-read comparison. The insert default "one Keeper round trip plus the object write" became
  "p99 no worse than `ReplicatedMergeTree`, two Keeper writes per block": the blobset intent of section 5.6 is a
  Keeper write of its own.
- The `sync_*` insert workloads of `P0.11` were batched by the server (`async_insert` is on by default). An unbatched
  baseline was measured on the same machine and binary.

### Changes in `P1.23` (stateless suite on `SharedCatalogMergeTree`, 2026-12-19)

- **Engine-replacement enforcement.** Added session setting `scmt_forbid_non_replaced_merge_tree`, throwing
  `SCMT_ENGINE_NOT_REPLACED` (`Code: 1515`) whenever a non-replaced `*MergeTree` table is created while enabled;
  extended `tests/clickhouse-test` to rewrite multi-line engine definitions, `TABLE ENGINE ON` grants, and sourced
  `.lib`/`.data`/`.sql`/`.python` helpers, preserve SQL literal lines in reference files, skip rewriting
  `clickhouse-local`-only scripts, handle `.gen` allow-list/blacklist lookups, and run a post-test `system.tables`
  backstop that fails the run if any non-replaced `*MergeTree` table slips through (catching `0` tests across all
  10 shards; negative control caught `1` test). Added a pre-sequential `SYSTEM SCMT GC` flush in
  `tests/clickhouse-test` when running `SharedCatalogMergeTree` with both parallel and sequential phases.
- **Fail-closed allow-list.** Added `tests/scmt_allowlist.txt` (`2,873` entries, validated fail-closed by
  `load_scmt_allowlist` with `--scmt-allowlist-mode=skip|check` and startup burn-down counts printed per phase and
  feature): `871` `non-goal` entries plus `2,002` scheduled phase items (`P1.10`: `36`, `P2.6`: `424`, `P2.7`: `991`,
  `P2.8`: `145`, `P4`: `87`, `P5.1`: `19`, `P5.2`: `18`, `P5.3`: `61`, `P5.4`: `66`, `P5.5`: `112`, `P5.6`: `43`;
  `23` entries added for new upstream tests from the `f5392dc` sync in `ee0b1b037428`, `3` `non-goal`
  transaction tests, `1` `P4` parallel-replicas test, and `04411_ttl_drop_not_vertical` under `P5.2` after merging
  `P5.2`). Zero `*scmt*` entries are allow-listed.
- **CI jobs and test configs.** Added 6 `JobConfigs.functional_tests_scmt_jobs` entries (`amd_release` and
  `amd_asan_ubsan`, `parallel 1/2`, `2/2`, and `sequential` over `s3` storage) in `ci/defs/job_configs.py`, wired in
  `ci/workflows/master.py` (`master_test_jobs`), `ci/workflows/master_tests.py` (`.github/workflows/master_tests.yml`
  after merging `ee0b1b037428`), `ci/jobs/functional_tests.py` (`"SCMT": "--scmt"`), and
  `ci/jobs/scripts/workflow_hooks/filter_job.py` (`tests/scmt_allowlist.txt`), plus `tests/config/users.d/scmt.xml`,
  `tests/config/config.d/scmt_local_storage_policy_by_default.xml`, and `tests/config/install.sh` support.
- **Catalog format version rationale (Point 1).** `CATALOG_FORMAT_VERSION` remains `1` even though
  `CatalogPartRecord::serialize` and `CatalogPartRecord::parse` now store `level` when `has_explicit_range` is `0`
  (growing the sample part node in `05965_scmt_catalog_format_check` from `122` to `123` bytes), because the engine is
  unreleased on this private fork with no persisted catalogs in the pre-`bed5202d8f7f` encoding and every catalog in
  CI and tests is created fresh. `design/clickhouse-on-ceph-protocol.md` section 5.2 and appendix A match this layout.
- **Burn-down fixes in `src/` (one line each; no safety rules weakened).**
  - `src/Common/ErrorCodes.cpp`, `src/Core/Settings.cpp`, `src/Storages/MergeTree/registerStorageMergeTree.cpp`:
    add `scmt_forbid_non_replaced_merge_tree` and `SCMT_ENGINE_NOT_REPLACED` (`1515`) to reject non-replaced
    `*MergeTree` tables outside `system` during engine-replacement runs.
  - `src/Core/SettingsEnums.h`, `src/Storages/TimeSeries/normalizeTimeSeriesDefinitionImpl.cpp`:
    add `DefaultTableEngine::SharedCatalogMergeTree` and `SharedCatalogReplacingMergeTree` and skip non-`MergeTree`
    inner engines (such as `Memory`) so `TimeSeries` resolves `SharedCatalog*` inner engines under
    `default_table_engine`.
  - `src/Common/FailPoint.cpp`:
    change `scmt_catalog_tailer_pause_background_apply` from `PAUSEABLE_ONCE` to `PAUSEABLE` so idle `tpch`
    `SharedCatalogMergeTree` tailers cannot consume the single pause slot before `06000_scmt_gc_horizon_above_node`'s
    target table.
  - `src/Databases/DatabaseReplicated.cpp`, `src/Interpreters/InterpreterDropQuery.cpp`:
    use `resolveStorageProxyLoading` with `DeferredTable::Skip` so `DROP` and `recoverLostReplica` unwrap lazy
    `StorageTableProxy` tables without executing inaccessible external `StorageTableFunctionProxy` endpoints.
  - `src/Interpreters/IInterpreter.cpp`:
    check `storage->isMergeTree` in `checkStorageSupportsTransactionsIfNeeded` so `INSERT` inside `BEGIN TRANSACTION`
    on `SharedCatalogMergeTree` is refused even when `throw_on_unsupported_query_inside_transaction = 0` (matching
    `MergeTree` and `ReplicatedMergeTree`).
  - `src/Disks/DiskObjectStorage/ObjectStorages/Cached/CachedObjectStorage.cpp`:
    preserve an outer `storage` decorator (such as `FaultInjectingObjectStorage`) across
    `CachedObjectStorage::prepareRead` and guard null `global_context` so unit tests and `SCMT_BLOB_MISSING`
    translation work beneath the filesystem cache.
  - `src/Storages/ColumnsDescription.cpp`:
    parenthesize aliased `DEFAULT` and `TTL` expressions (`need_parens = true` for `ASTWithAlias` with a non-empty
    alias) in `ColumnDescription::writeText` so `ColumnsDescription::parse` round-trips during metadata checks.
  - `src/Storages/MergeTree/DataPartStorageFromManifest.{h,cpp}`, `src/Storages/MergeTree/IDataPartStorage.h`,
    `src/Storages/MergeTree/IMergeTreeDataPart.{h,cpp}` (`getSyntheticProjection`, `PartDirIntent::Synthetic`):
    return a read-only non-persisted handle for synthetic projections (`EXPLAIN WHATIF`) without invoking
    `requireWritable` on loaded manifests.
  - `src/Storages/MergeTree/DataPartStorageFromManifest.cpp` (`prepareRead`):
    delegate reads through `object_storage->prepareRead` with `needGather`, `needLongConnectionLimit`,
    `needMemoryCache`, `needAsyncPrefetch`, and cache-friendly buffer sizing to match `DiskObjectStorage::prepareRead`.
  - `src/Storages/MergeTree/MergeTreeDataPartWriterOnDisk.cpp`:
    disable `skp_idx.packed` packing on `MergeTreeDataPartStorageType::FromManifest` parts because manifest storage
    already packs part files into blobsets without `DataPartStorageOnDiskBase`'s `skp_idx.packed` overlay.
  - `src/Storages/MergeTree/MergeTreeDataWriter.{h,cpp}`, `src/Storages/MergeTree/IMergeTreeDataPart.{h,cpp}`
    (`prewarmCachesForPart`, `moveIndexToCacheForPart`):
    prewarm marks, index marks, primary index, and statistics under the catalog-loaded active part's cache keys
    instead of the temporary `tmp_insert_...` part.
  - `src/Storages/MergeTree/MergeSharedCatalogTask.cpp`:
    mark committed merge result parts (and their projections) `is_duplicate = true` so their destruction does not
    evict the active part's caches, and prewarm caches into the active working-set part after `syncWorkingSet`.
  - `src/Storages/MergeTree/MergeTreeData.cpp` (`grabOldParts`),
    `src/Storages/MergeTree/StorageSharedCatalogMergeTree.cpp` (`syncWorkingSet`):
    skip `VersionMetadata::canBeRemoved` when `!removesPartsFromDisks` (explicit transactions are refused and
    `removePartsFromWorkingSet` writes no on-disk removal TIDs) and call `removeOldPartsFromMemory(/*force=*/ true)`
    after `syncWorkingSet` removals so `TRUNCATE`, `DROP`, and merges evict outdated parts and caches immediately.
  - `src/Storages/MergeTree/StorageSharedCatalogMergeTree.cpp` (`checkCatalogTableMetadata`):
    short-circuit `ColumnsDescription::parse` when `text.columns == metadata_snapshot->getColumns().toString(true)` to
    avoid re-parsing verbatim-equal column metadata.
  - `src/Storages/MergeTree/SharedCatalog/CatalogLogEntry.cpp`,
    `src/Storages/MergeTree/SharedCatalog/CatalogState.cpp`:
    serialize and parse `level` for non-explicit-range records and pass `resolved.level` in `ADD_PARTS` and
    `DROP_RANGE` groups (`optimize_on_insert = 1` and replacement parts).
  - `src/Storages/MergeTree/SharedCatalog/CatalogNode.cpp`,
    `src/Storages/MergeTree/StorageSharedCatalogMergeTree.cpp`:
    refuse encrypted object-storage disks (`SUPPORT_IS_DISABLED` at `CREATE`, `BAD_ARGUMENTS` in GC
    `resolve_storage`) and pass `unwrapUnderlyingObjectStorage` to `createPlainCatalogMetaStore` so `scmt/` manifests
    and journals bypass `CachedObjectStorage` and delete directly on the backing object storage.
  - `src/Storages/MergeTree/SharedCatalog/FaultInjectingObjectStorage.{h,cpp}`:
    forward `use_external_buffer`/`supportsExternalBufferMode`, `prepareRead`, `patchSettings`,
    `getFileOffsetOfBufferEnd`, `setReadUntilPosition`/`setReadUntilEnd`, and cache/seek probes on
    `MissingBlobCheckingReadBuffer`; walk `getUnderlying` on removal so deletes reach the backing store; and expose
    `unwrapUnderlyingObjectStorage`.
  - `src/Storages/MergeTree/SharedCatalogMergeTreeSink.cpp`:
    honor `replicated_deduplication_window = 0`, set `record.level = part->info.level`, emit `PartLog::addNewPart`
    (for committed and `INSERT_WAS_DEDUPLICATED` parts), increment `DuplicatedInsertedBlocks`,
    `DuplicatedAsyncInserts`, and inserted-part profile events, and call `prewarmCachesForPart`.
  - `src/Storages/MergeTree/MergeTreeDataPartTTLInfo.cpp`:
    parse signed `time_t` `min`/`max` bounds with `JSON::getInt` instead of `JSON::getUInt` in
    `MergeTreeDataPartTTLInfos::read` so pre-1970 `Date32`/`DateTime64` TTL timestamps round-trip when
    `loadPartFromCatalog` loads `ttl.txt` from catalog records.
- **Test fixes (no GC error suppression).** Filtered probabilistic `zookeeper.*` `CLIENT` spans in
  `02417_opentelemetry_insert_on_distributed_table.sh` (`328ba1806922`, emitted by
  `ZooKeeper::sampleForOpenTelemetryTracing`), unblocked `06000_scmt_gc_horizon_above_node.sh` directly via
  `SYSTEM DISABLE FAILPOINT` (`e1fb93733949`), kept `clickhouse-local` alive with an interruptible `sleepEachRow`
  loop in `05991_scmt_read_path_pin_and_missing_blob.sh` (`2f33913ec9ac`), reverted `--send_logs_level=fatal` on
  `SYSTEM SCMT GC` in `06008_scmt_catalog_check.sh` and `06213_scmt_catalog_check_merges.sh`, and added
  `06302_scmt_transactions_refused` (renumbered from `06300` after merging `P5.2`'s `06300_scmt_ttl`) and `06301_scmt_encrypted_disk_refused`.
- **Verification.** Verified on the final merged HEAD (with `system.build_options` `GIT_HASH` matching `HEAD`) by the
  full 10-shard randomized MinIO stateless suite under `--replace-merge-tree-engine SharedCatalogMergeTree`,
  SharedCatalog and module `unit_tests_dbms` gtests (including `CatalogPartRecord.NonExplicitRangeNonZeroLevelRoundTrip`
  and `CatalogState.PreservesNonZeroLevelWithoutExplicitRange`), `*scmt*` and settings-history stateless tests with
  `--test-runs 3 --long-test-runs-ratio 1` both with and without `zookeeper_auth.xml`, `local_blob_storage` SCMT
  tests, and style/CI/allow-list/negative controls (`A1`, `A2`, `B`, `C`). Exact job IDs, counts, and the
  fix-to-test matrix are attached in the `P1.23` completion evidence. RADOS and ASan suite execution remain open for
  `P3.3`, and scheduled allow-list burn-down remains open for `P1.10`, `P2.11`, and `P5.7`.

### Changes in `P5.2` (TTL, 2026-12-19)

- **TTL infos in the catalog record.** A part node of a table with a TTL carries the part's full TTL infos (the text of
  `ttl.txt`) and, with a `RECOMPRESS` TTL, its default codec, behind a TTL flags byte that replaces the presence byte of
  the TTL bounds (protocol Appendix A; a node written before reads the same). `SharedCatalogPartsCollector` builds the
  same `PartProperties` from them as `buildPartProperties` does from a loaded part, so the scheduler runs every TTL
  selector over the applied state, recompression included (before, recompression TTL was never selected, and `WHERE`,
  `GROUP BY` and column TTLs were judged by the table TTL bounds only). Section 5.3. Records of tables without a TTL do
  not grow. A part loaded from the catalog takes its TTL infos from the record (`loadColumnsChecksumsIndexes` does not
  read `ttl.txt` from a sealed manifest, which is read-only storage), so a merge sees the bounds the scheduler selected
  on: the rows a TTL merge removes and the codec of a `RECOMPRESS` result.
- **Whole-part TTL drops.** A `TTLDrop` choice of the selectors becomes a `TTL` assignment of merge type `TTLDrop` only
  when every source's rows TTL has expired and the table has only an unconditional rows TTL (where `MergeTask` drops
  every row without reading it); otherwise it is executed as a `TTLDelete` merge. Such an assignment writes no data: it
  is claimed without a blobset (`M-CLAIM` without `M-INTENT`; `M-RELEASE` is operation 1 alone), and the worker commits
  `M-PART-DROP` with the removal of the assignment and kind `ttl` (`DropCommit` with an assignment), with the fences of
  the assignment's basis checked and not bumped; every failure is definitive and the scheduler cancels and recomputes.
  The local executor adds `SCHED-FENCE`, as for `M-MERGE` (protocol section 7.3 now allows operation 0 for it). Section
  5.5; protocol sections 7.3, 11.5.
- **Empty TTL merge results.** A TTL merge whose result has no rows commits `M-PART-DROP` of its sources (kind `ttl`)
  instead of adding an empty part, then abandons its blobset (`M-ABANDON-OWN`); upstream adds the empty part and removes
  it later (`clearEmptyParts`), which the catalog has no equivalent of.
- **Verification.** Gtests `SharedCatalogMergeTtl.*` (record fields, assignment record rules, the commit and its
  failures: range drop after the basis, cancelled assignment, lost leadership, consumed part; release and self-cleanup
  of a claim without a blobset; the TTL infos text round trip); the stateless test `06300_scmt_ttl` (whole-part drop without a blobset, TTL delete
  merge, empty TTL result, `RECOMPRESS` TTL, `ttl_only_drop_parts`). No commit check, fence, `refs` rule (R1), or GC
  horizon rule changed: a TTL drop removes its sources at version 0 and checks the fences of its basis like `DROP PART`.

### Changes in `P2.5` (`merges_executor` setting and `OPTIMIZE` routing, 2026-12-20)

- **`OPTIMIZE` on the merge service.** Removed the `NOT_IMPLEMENTED` guard in `StorageSharedCatalogMergeTree::optimize`
  for `merges_executor = 'service'`. When `merges_executor = 'service'`, `optimize` and `merge` check that a
  `merge_worker` scheduler leader exists in `T/leaders/scheduler/`, drain any queued assignments for the partition,
  write `M-ASSIGN` with `SCHED-FENCE` on the worker leader's candidate, wait on Keeper (`existsWatch`) for a worker to
  claim, execute, and commit the assignment, and sync the query node's working set to the catalog tip. Both `'local'`
  and `'service'` share `MergeScheduler`, `MergeAssignment`, and `MergeSharedCatalogTask`. Section 8.1.
- **Documentation.** Updated `MergeTreeSettings.cpp` (`merges_executor`) and `README.md` (added "Deploying merge
  workers" and updated Architecture, Status, and Known limits).
- **Verification.** Stateless test `06303_scmt_merges_executor_optimize` (and updated `06255_scmt_merge_worker_leases`)
  and `test_merge_worker_executes_scmt_merges` (including `OPTIMIZE TABLE ... FINAL`) in
  `tests/integration/test_scmt_replicated_database`. No commit check, fence, `refs` rule (R1), or GC horizon rule
  changed.

### Changes in `P2.3` (merge worker and heartbeat leases, 2026-12-19)

- **Worker of merge nodes.** `SharedCatalog::MergeWorker` (`src/Storages/MergeTree/SharedCatalog/MergeWorker.{h,cpp}`)
  and `MergeExecutionRole`: `merges_executor = 'service'` is accepted; the merge nodes (server setting `merge_worker`)
  elect the scheduler and claim, execute, and commit assignments without `SCHED-FENCE`, and query nodes take no part;
  with `'local'` merge nodes take no part; a watch on `T/merges/queue` (`MergeQueueWatch`) wakes idle workers.
  `OPTIMIZE` with `'service'` raises `NOT_IMPLEMENTED` until `P2.5`. Sections 8.1, 8.3.
- **Heartbeat leases.** `M-REASSIGN` uses the full owner verdict of protocol section 8.4 (the heartbeat against the
  `mtime` of `R/gc/clock`, with `blobset_owner_timeout_ms`), not only the node record; a worker whose lease is gone stops
  its merge (`MergeSharedCatalogTask::checkLease`). Section 8.3; protocol section 11.5. No commit check, fence, `refs`
  rule (R1), or GC horizon rule changed: the commit of a merge is still guarded by `COMMIT-BLOBSET` and the removal of its
  sources at version 0.
- **Verification.** Gtests `SharedCatalogMergeScheduler.ReassignsOnHeartbeatTimeout`, `SharedCatalogMergeWorker.*`; the
  stateless test `06255_scmt_merge_worker_leases` (with the failpoint `scmt_node_heartbeat_skip`, which stops the
  heartbeat of the node); `test_merge_worker_executes_scmt_merges` in `tests/integration/test_scmt_replicated_database`.

### Changes in `P2.2` (merge scheduler, 2026-12-18)

- **Scheduler and assignments.** `MergeScheduler` writes `T/merges/queue/assignment-<seq>` (`M-ASSIGN`) with the basis
  (position, range fence, `table_fence`, layout version) of the leader's applied state, cancels stale and duplicate
  assignments (`M-CANCEL`), and reassigns claims of owners dead by their node record (`M-REASSIGN`); sections 8.1, 8.2.
  Reassignment on heartbeat timeout stays with `P2.3`.
- **Local executor.** With `merges_executor = 'local'` (a new MergeTree setting; `'service'` is refused until `P2.5`)
  the leader claims assignments (`M-CLAIM`, which carries the `M-INTENT` of the result blobset), merges, and commits
  `M-MERGE` with both operation 0 (`SCHED-FENCE`) and operation 5 (the removal of the assignment); protocol section 7.2
  now allows operation 0 for this executor. A failed merge issues `M-RELEASE` once; if that fails too, the claim is
  untracked and the self-cleanup releases it. `MUTATE` assignments are left to `P2.6`.
- **Self-cleanup of claims.** `OwnRecordTracker` tracks a claim from before its `M-CLAIM`; `OwnerSelfCleanup` releases
  (`M-RELEASE`, protocol section 8.3) the claims of this node, incarnation, and process that it does not track.
- **Predicate.** `SharedCatalogMergePredicate` adds the versions of pending mutations to the data versions that a merge
  of patch parts must not span (protocol section 7.2).
- **Verification.** Gtests `SharedCatalogMergeScheduler.*` and `OwnerSelfCleanup.ReleasesUntrackedClaims`; the
  stateless test `06254_scmt_merge_scheduler`.

### Changes in the `P1.18` follow-up (`SYSTEM CHECK SCMT CATALOG` after merges, 2026-12-17)

- **Merges covered by the catalog checker.** The stateless test `06213_scmt_catalog_check_merges` runs
  `SYSTEM CHECK SCMT CATALOG` on a healthy catalog after inserts, `OPTIMIZE TABLE ... FINAL`, GC rounds, and after a
  merge whose source parts a range drop removed meanwhile (the `scmt_m_merge_leader_lost` race of `06211`), and shows
  no rows; its negative control removes the reference `refs/<u>` of a merged result part through Keeper and shows the
  `R2` row, and no row after the repair. The checker needed no change: `CatalogState::applyGroup` applies
  `REPLACE_PARTS` groups since `P1.18`, so the merge group kind and its record states were already known to it, and
  `06211_scmt_merges_fault_injection` already runs the statement after its faults. The list of checked invariants of
  section 5.13 does not change.

### Changes in `P1.18` (in-process merges, 2026-12-16)

- **Catalog-driven merge selection and predicate.** Added `SharedCatalogMergePredicate`
  (`src/Storages/MergeTree/Compaction/MergePredicates/SharedCatalogMergePredicate.{h,cpp}`) and
  `SharedCatalogPartsCollector` (`src/Storages/MergeTree/Compaction/PartsCollectors/SharedCatalogPartsCollector.{h,cpp}`)
  operating purely over a pinned `CatalogState` snapshot with zero object-storage manifest reads: splits ranges on
  `currently_merging_parts` and `(partition_id, bucket)` boundaries so merges never cross buckets, computes
  `PartitionStatistics` across all active parts before range splitting, compares projection sets, and evaluates
  `pendingMutations` and TTL info from catalog records. `catalogPartInfoFromRecord` preserves unmutated merge names
  without a `_<mutation>` suffix (`data_version == min_block` maps to `mutation = 0`).
- **`M-MERGE` (`REPLACE_PARTS`) commit.** Added `SharedCatalog::MergeCommit` (`src/Storages/MergeTree/SharedCatalog/MergeCommit.{h,cpp}`)
  following protocol sections 7.2 and 11.2 (`P1` interim `SCHED-FENCE` op 0 on `T/leaders/scheduler/candidate-*`,
  `COMMIT-BLOBSET`, `FENCE-CHECK`, `LAYOUT-CHECK`, `remove T/parts/<s_i> v0`, optional assignment removal, `ADD-PART`,
  and `GROUP(REPLACE_PARTS; r)`). Unknown outcomes resolve via `readGuard` and `commit_id` lookup in `CatalogLogTailer`
  with the `lost_scheduler_leadership` guard stopping infinite retries when leadership disappears after an unknown
  outcome (`scmt_m_merge_before`, `scmt_m_merge_after`, `scmt_m_merge_late`, `scmt_m_merge_leader_lost`); definitive
  conflicts abandon the blobset with `M-ABANDON-OWN`. Updated `KeeperDispatcher` so `scmt_m_merge_late` matches
  `i == 0 || i == 1` for `/blobsets/`.
- **Manifest merge storage & `MergeTask`.** Extended `DataPartStorageFromManifest` with `WriteKind::Merge`
  (`scmt_merge_after_blob_write`, `scmt_merge_after_manifest_write`) and `.tmp_proj` temporary projection support
  (`State::tmp_projection_files`, moved to `manifest.projection_files` on `rename` to `*.proj`), and adapted
  `MergeTask` / `MergeTreeDataMergerMutator` with `MergeTask::PartStorageFactory` and null `space_reservation` handling
  for wide parts, vertical merges, and projection merges/rebuilds.
- **In-process merge scheduler, `OPTIMIZE`, and catalog-index backpressure.** Added `MergeSharedCatalogTask`
  (`src/Storages/MergeTree/MergeSharedCatalogTask.{h,cpp}`) writing `record.data_version = new_part->info.getDataVersion()`
  and wiring background merges, `OPTIMIZE` (`FINAL`, `PARTITION`, `DEDUPLICATE`, `DEDUPLICATE BY`, `CLEANUP`), `SYSTEM STOP/START [TTL] MERGES`, `T/leaders/scheduler` election, and `shared_catalog.scheduler_eligible` in
  `StorageSharedCatalogMergeTree` and `CatalogNode`. `StorageSharedCatalogMergeTree::{getActivePartsCount,getMaxPartsCountAndSizeForPartition}`
  now read `CatalogState::activeParts` (`CatalogLogTailer::{activePartsCount,maxActivePartsCountAndSizeForPartition}`)
  and `SharedCatalogMergeTreeSink` enforces `parts_to_delay_insert` / `parts_to_throw_insert` on `onStart` / `consume`,
  keeping thresholds active even for unserved buckets.
- **Verification and safety invariants.** Verified with `gtest_shared_catalog_merge` (`SharedCatalogMerge.*`),
  stateless tests `06210_scmt_in_process_merges` and `06211_scmt_merges_fault_injection` (including
  `SYSTEM CHECK SCMT CATALOG`, R1/IBS1 checks, GC collection of merged source parts and abandoned merge blobsets), and
  negative controls. No commit check, fence, `refs` container rule (`R1`), or GC horizon rule was weakened.

### Delivered system without S3 (2026-12-16)

- The owner stated on 2026-12-16 that the delivered system works without S3 and that all its shared-storage I/O goes
  directly through librados. Goal G1 (section 1) and the overview of section 2 now say so: part data in the data
  pool, and manifests, journals, snapshots, and GC state in the meta pool (sections 4.3, 5.3, 5.15), with no RADOS
  Gateway, MinIO, or `s3` disk. Query nodes read, insert and merge nodes also write, and only the GC leader deletes
  (section 4.10).
- The `s3` and `local_blob_storage` backends stay supported, as an option and for tests; the catalog is still built
  on them first. No protocol, decision, or interface changes.
- Plan item `P6.7` proves it: the whole engine on a Ceph cluster without any S3 service, with zero S3 requests.

### Changes in the check of optional Keeper features (2026-12-15)

- The protocol specification (section 2) requires `CHECK_NOT_EXISTS` and `CREATE_IF_NOT_EXISTS`, but the engine checked
  them only in `FENCE-CHECK` and in the re-issued `M-OP-REF`. On a Keeper without them, `M-INSERT` and every GC round lost
  the session on each attempt: an insert failed after 21 attempts with an unknown outcome, and GC never ran.
- `CatalogNode::bootstrap` refuses such a Keeper (`SUPPORT_IS_DISABLED`, which names the feature): a table is not created,
  a table loaded at startup is not activated and gives the reason in `SCMT_TABLE_NOT_SERVED`, and `SYSTEM SCMT GC` fails.
- `catalogTryMulti` and `catalogMulti` check every request that needs an optional feature (`CREATE_IF_NOT_EXISTS`,
  `CHECK_NOT_EXISTS`, `CHECK_STAT`, `TRY_REMOVE`, `REMOVE_RECURSIVE`) before they send a `multi`, for a session that moved
  to another Keeper after the node started. `M-INSERT` then abandons its blobset, which also settles an earlier attempt
  with an unknown outcome. Reads need no check: the Keeper client uses single reads without `MULTI_READ`.
- No operation list, commit check or fence changes, so the model does not change.

### Changes in `P2.1` (`merge_worker` server role, 2026-12-12)

- **Listeners.** The server setting `merge_worker` (read once at startup) makes `Server::createServers` skip every
  client listener: the native, HTTP(S), MySQL, PostgreSQL, gRPC, Arrow Flight, SSH and Iceberg REST catalog ports and
  the non-introspection `protocols` endpoints, also on `SYSTEM START LISTEN` and config reload. Section 8.1 said
  "only the interserver port and health checks"; the role also keeps the introspection ports, which refuse DDL and
  data-modifying queries, so that operators and tests can read `system` tables and run `SYSTEM` queries on the node,
  and a `prometheus.port` without `prometheus.handlers`, which only exposes metrics (the autoscaling signal of
  `P6.2`). The interserver port is required.
- **Database replica.** A merge worker joins a `Replicated` database through `ON CLUSTER` DDL, executed by its DDL
  worker, and gets the replica group `merge_workers` by default (`DatabaseReplicated::MERGE_WORKER_REPLICA_GROUP`),
  so query nodes neither route queries to it nor wait for it in DDL; it applies the DDL of the database
  asynchronously. `alter_sync = 2` on applied positions remains `P2.7`.
- **Sources without the filesystem cache.** On a merge worker `Context::getReadSettings` turns
  `enable_filesystem_cache` off for every read of the node, whatever the profile or
  `force_read_through_cache_for_merges` says. A rule in `MergeTreeSequentialSource` alone was not enough: the
  integration test showed a merge reading the `statistics.packed` files of its source parts through the cache, with
  the read settings of the part. The node serves no queries, so nothing else loses the cache.

### Changes in the `P1.19` follow-up (`SYSTEM CHECK SCMT CATALOG`, 2026-12-14)

- **New statement** `SYSTEM CHECK SCMT CATALOG [db.]table` (section 5.13): the checker that item 3 of section 2 of
  `design/fault-injection-test-plan.md` names, and that the `P1.21` entry below assigned to `P1.19`; the plan row of
  `P1.19` did not have it. The syntax is the one the test plan uses. Section 5.13 lists the invariants of protocol
  section 6 it checks and those a read of the tree cannot check. The code is `SharedCatalog::checkCatalog`
  (`src/Storages/MergeTree/SharedCatalog/CatalogChecker.cpp`); it writes nothing.
- **Owner of the resolution oracle's item 3.** The fault-injection stateless tests `05985`, `05986`, `05987` and
  `05994` run the statement after their faults, beside their own walkers; `06008_scmt_catalog_check` shows no row for
  a healthy catalog after inserts, part and range drops, `TRUNCATE`, GC rounds, `DROP TABLE` and `UNDROP TABLE`, and a
  row of `R2`, `I-FENCE` and `I-H2` for a catalog the test breaks through Keeper. Merges are covered by `P1.18`
  (`06210_scmt_in_process_merges`, `06211_scmt_merges_fault_injection`, and `gtest_shared_catalog_merge`).
- **Limit.** The checker applies the log from entry 0. A truncated log is an exception until `P1.17` loads snapshots;
  `P1.17` then extends the checker to start from the latest validated snapshot.

### Changes in `P1.19` (`Replicated` database integration, 2026-12-12)

- **The catalog keeps the definition of the table.** `T/metadata` gets a third section after the table metadata and
  the columns: `definition:` and the full statement of the table without the database, the name, and the UUID, with
  every engine setting (`SharedCatalog::TableDefinition::fromCreateQuery`; protocol section 11.4 and appendix A). The
  first attempt of `P1.19` found that a setting such as `disk`, and so the storage policy, existed only in the
  statement of the database, so the database could not keep a stub alone. The check of a node's structure against the
  catalog (`checkCatalogTableMetadata`, `METADATA_MISMATCH` and `INCOMPATIBLE_COLUMNS`) still compares the table
  metadata and the columns; the definition is the statement they were computed from. The stub of a catalog created
  before has no definition to compose (`CORRUPTED_DATA`).
- **Stub.** A `Replicated` database stores `ATTACH TABLE _ UUID '<uuid>' ENGINE = <engine>(<arguments>)` for these
  tables, in Keeper and on disk, through a new virtual `DatabaseOnDisk::getTableDefinitionToStore` that `createTable`
  calls, not in `commitCreateTable` as section 5.12 had it: the stub is also the statement on disk and in the digest.
  The DDL entry carries the query as stated.
- **Columnless `CREATE`.** The factory composes a columnless table from the definition of the catalog of its UUID
  (`createSharedCatalogTableFromStub`): from the node's metadata cache, or from `T/metadata` after `sync`. The
  `NOT_IMPLEMENTED` of `P1.1` is gone. `InterpreterCreateQuery::addColumnsDescriptionToCreateQueryIfNecessary`
  expands the query, so the dependencies and the stored statement follow the definition.
- **Local metadata cache** at `shared_catalog/metadata_cache/<uuid>.sql` on the database disk, not next to the table's
  metadata as section 5.12 had it: the copy is keyed by the UUID that names the catalog, and a stub has no file that
  could hold it. The constructor of the table writes it, which is before the database stores the stub; `drop` removes
  it.
- **Startup without Keeper.** The constructor contacts Keeper only for a table that a query creates or attaches. A
  table loaded from the server's metadata (`FORCE_ATTACH`, `FORCE_RESTORE`) is activated later, in the background or
  by the first query (`getTailer`, `activateForQuery`); the startup path that reads stubs uses the cache alone. The
  first attempt of `P1.19` saw `system.columns` fail with `ASYNC_LOAD_WAIT_FAILED` after a restart without Keeper,
  because the constructor loaded the bucket map. `system.bucket_map` skips a table that is not activated.
- **`DROP TABLE` marks the catalog explicitly.** `M-TABLE-DROP` moves from `shutdown(is_drop = true)` (`P1.15`) to
  `InterpreterDropQuery`, before the table is shut down, tagged with the DDL entry `query-<seq>` in a `Replicated`
  database and with an empty entry in other databases. A drop local to a replica (`DROP DATABASE` of one replica, the
  recovery of a lost replica) never writes the catalog. Before, such a drop marked a table that other replicas serve
  `dropped` with an empty entry, which `entryIsNewer` let win over a recorded entry, so GC could purge a live table.
  The order is now fail-closed: an empty or unparsable entry never replaces an entry of a DDL log, a `DROP` that is
  not newer leaves the state alone, and an `UNDROP` that cannot be ordered fails with `UNKNOWN_TABLE` (protocol
  section 11.4; gtest suite `CatalogTableLifecycle`).
- **`TRUNCATE` is not replicated** through the DDL log for these tables (`DatabaseReplicated::shouldReplicateQuery`),
  as for `KeeperMap`: the catalog is shared, and a replica that executed the entry later would also drop the parts
  inserted after the `TRUNCATE`.
- **`recoverLostReplica`** matches the tables by UUID and drops a table that left the database on the replica alone
  (section 5.12).
- **Tests.** Stateless `06002_scmt_replicated_database`: the stub in Keeper, `SHOW CREATE TABLE`, `system.columns`,
  the dependencies of a table with `dictGet` loaded from the cache, `TRUNCATE`, and `DROP TABLE` tagged with its entry.
  Integration `test_scmt_replicated_database`: a columnless `CREATE` by UUID in another database (reads the catalog once),
  `DROP DATABASE` leaving the catalog live while another database has it attached, a new replica, lost-replica recovery
  that keeps the catalog of a table that left the database live through a GC round, and a restart without Keeper.
- Not done here: the catalog of a table whose `Replicated` database is dropped on its last replica stays live (no
  node knows it is the last); `ALTER` must rewrite the definition in `T/metadata` and the cache, and re-register the
  dependencies (`P2.7`); the replication of `DELETE`, `UPDATE`, and `ALTER` of these tables (`P2.6`, `P2.7`);
  `RESTORE` of these tables.

### Changes in the `P1.9` follow-up (owner self-cleanup of untracked attempts and operations, 2026-12-12)

- Protocol section 8.3, "Self-cleanup", is implemented for blobset attempts and operation records. New
  `SharedCatalog/OwnRecordTracker.*`: the records of one process identity that are in use, held by its `NodeRegistry`
  (`ownRecords`). A record is tracked from before the write that creates it is sent until the last copy of its handle
  is destroyed: `Blobset::create` (the hook of `P1.7`) tracks the attempt before `M-INTENT`, and the `Blobset` handle
  and its copies (the sink, `InsertCommit`) keep it tracked; `MultiStepOperation::pin` tracks the operation before
  `M-OP-PIN` (the new required `PinRequest::own_records`) until the `MultiStepOperation` is destroyed.
- New `SharedCatalog/OwnerSelfCleanup.*`: a pass lists `R/nodes/<n>/attempts/` of its node and issues `M-ABANDON-OWN`
  (reason `self-cleanup: untracked by its owner`) for every `writing` blobset whose owner is this process (node ID,
  incarnation and process ID all equal) and that it does not track; then it lists `T/ops/` of every table in which the
  process created an operation and issues `M-OP-ABANDON-OWN` for every `running` or `committed` record of this process
  that it does not track. A record of another incarnation or process, even of the same node, is never touched: GC
  decides on those by liveness. Every abandonment is a versioned `set` from the version read (`v0`, `w`), so it fails
  if a lost commit or GC changed the record first, and a lost commit that comes later fails on it (I-BS1, I-OP). A
  listed record was created by a write sent after it was tracked, so an untracked one is one its writer is done with.
- `CatalogNode` runs a pass every `shared_catalog.self_cleanup_interval_ms` (default 60000; 0: no periodic pass) on a
  background task, and at once after every unknown outcome of `M-INTENT` and of `M-OP-PIN` of the process
  (`OwnRecordTracker::notifyUnknownOutcome`; the protocol asks it after `M-INTENT` only, the pin is the same case). A
  zombie runs none. New `SYSTEM SCMT SELF CLEANUP` (grant `SYSTEM WAIT BLOBS CLEANUP`, as `SYSTEM SCMT GC`) runs a pass
  at once and fails if a record could not be processed.
- Extension point for `P2.2`: the claimed assignments `T/merges/queue/*` (`M-CLAIM`, ended by `M-RELEASE`, which also
  abandons the claim's blobset) do not exist yet; `P2.2` introduces the assignments and `P2.3` the worker's claims. `P2.2` adds `OwnRecordTracker::trackClaim` (tracked before `M-CLAIM`
  is sent) and step 3 of `OwnerSelfCleanup::run`, which releases untracked claims of this process in every table where
  it claimed one; both places are marked in the code, and the plan row of `P2.2` names it.
- New pauseable failpoint `scmt_intent_after_multi`: `M-INTENT` applied, the handle not returned to the writer yet.
- Verification: the stateless test `06007_scmt_owner_self_cleanup` (a lost `M-INTENT` through `scmt_m_intent_after`
  ends `abandoned` by the triggered pass while the server lives, and GC then deletes it; attempts paused at
  `scmt_intent_after_multi` and `scmt_insert_after_intent` survive `SYSTEM SCMT SELF CLEANUP`), and the gtests
  `OwnerSelfCleanup.*` in `gtest_multi_step_operation.cpp` for operations, which SQL does not reach before `P5.4` (a lost
  `M-OP-PIN`, a pass during a concurrent `M-INTENT`, another incarnation and another process of the same node).
- No commit check, fence, rule R1 or horizon rule changed: the abandonment is `M-ABANDON-OWN` and `M-OP-ABANDON-OWN` as
  specified, with `refs` removed in the same `multi`.

### Changes in `P1.20` (multi-step operation framework, 2026-12-12)

- `SharedCatalog/MultiStepOperation.*` is the owner's side of section 5.7 (protocol sections 9.2, 9.3, 9.5):
  `MultiStepOperation::pin` (`M-OP-PIN`: the record `T/ops/<o>` with `P = max(A, H)`, its `batches` container, the
  versioned same-value `set`s of `gc_horizon` and `snapshot` and `check T/log` in one `multi`, retried with random
  jitter after a conflict on either, as section 5.9 says; `SCMT_TABLE_NOT_SERVED` if `A + 1 < truncated_below`),
  `reference` (`M-OP-REF`: each blobset once, in batches of `max_blobsets_per_batch`, each `multi` with the
  operation-version `check`, the batch record and the `op-<o>` references; after an unknown outcome the creates are
  re-issued with `CREATE_IF_NOT_EXISTS`, and a Keeper without the feature fails with `NOT_IMPLEMENTED` rather than
  guess), `commitGuard` / `commitApplied` / `resolveCommitGuard` (operation 1 of every `M-OP-COMMIT-*`, for `P5.4`),
  `markDone` (`M-OP-DONE`), `releaseAndFinish` (`M-OP-RELEASE` per batch, then `M-OP-FINISH`) and `abandon`
  (`M-OP-ABANDON-OWN`; the destructor abandons an unfinished operation). A failed operation-version check throws the
  new error `SCMT_OPERATION_ABANDONED` (1514); a `ZNONODE` on a reference (R3 broken) or a foreign record under our
  operation ID is a `LOGICAL_ERROR` exception. Unknown outcomes are resolved by reading the record (protocol section
  3.7), in any session, since the record is persistent.
- GC (`GarbageCollector`): every round, before `M-HORIZON-ADVANCE` of a table, `M-GC-OP-ABANDON` for each operation
  whose owner is dead in Keeper time (`NodeRegistry::isOwnerDead`, as for attempts), then `M-GC-OP-CLEANUP` of every
  `abandoned` record: per batch one `multi` with `check` of the abandoned version, removal of the `op-<o>` references
  still present, removal of the batch record and `create R/gc/released/<o>-<k>`; then the record. A committed
  operation of a dead owner is abandoned and cleaned up the same way, so its references reach GC.
  `advanceGcHorizon` gets `parseOperationPin`, which counts the pin of every pinning operation (`attach`, `replace`,
  `backup`) that is not `abandoned`; a record that does not parse stops the advance (fail closed).
- `M-GC-RELEASED` (protocol section 8.7), deferred by `P1.15`: after step 3 of a round, every `R/gc/released/<id>`
  runs step 2 for its blobsets, and the record is removed only after each blobset is still referenced or deleted
  completely. An error keeps the record for a later round.
- `M-TABLE-PURGE` step 3: the purge no longer refuses (`NOT_IMPLEMENTED`) while `T/ops` has children. After the log is
  removed, it abandons every operation of the table, whatever the liveness of its owner (reason `table purged`), and
  cleans them up as above; an error stops the purge for this round.
- Record encodings in protocol Appendix A: `T/ops/<o>`, and the blobset lists of `T/ops/<o>/batches/<k>`,
  `R/gc/released/<id>` and (later) `R/backups/<id>/batches/<k>`.
- Failpoints used (fault-injection test plan section 3.4): `scmt_op_after_pin`, `scmt_op_after_ref_batch_k` (the batch
  is the setting `pause_after_ref_batch`), `scmt_op_between_release_steps`, and the automatic `scmt_m_op_*` and
  `scmt_m_gc_op_*` of `catalogTryMulti`. `scmt_op_before_final_commit` and `scmt_op_after_final_commit` belong to the
  final commits of `P5.4`.
- Verification: the owner's side has no SQL user before `P5.4`, so it is covered by
  `src/Storages/MergeTree/tests/gtest_multi_step_operation.cpp` against `TestKeeper` (unknown outcomes, kill at every
  pause point, zombie owners, the destructor, a missing `refs` container), as the plan allows for code that SQL does not
  reach. The GC side is covered by the stateless test `06001_scmt_gc_multi_step_operations`, which writes the records
  of `M-OP-PIN` and `M-OP-REF` through `system.zookeeper`.
- Deferred: `M-OP-START` (`restore`, `copy`) and the final commits (`P5.4`), backup records and `M-BACKUP-*` (`P5.5`),
  `M-TRUNCATE` with operation pins (`P1.17`; the same `parseOperationPin`), and the self-cleanup of untracked operations
  of a live process (protocol section 8.3, the `P1.9` follow-up task): an operation whose `M-OP-PIN` outcome the owner
  gave up on stays pinned until its process ends.
- No commit check, fence, rule R1 or horizon rule changed.

### Changes in `P1.15` (GC leader, steps 1-3, `DROP TABLE` and `UNDROP`, 2026-12-12)

- `SharedCatalog/LeaderElection.*` implements section 5.16 for the GC election under `R/leaders/gc`
  (`M-LEADER-CANDIDATE`): the lowest sequence number wins, the others watch their predecessor, and the fence of the
  leader is a `check` of its own candidate by path. An unknown outcome of the `create` is resolved by listing the
  candidates for our node, incarnation and process ID and removing the extras; a new session creates a new candidate.
  The existing `src/Storages/MergeTree/LeaderElection.h` is unrelated (it only cleans up legacy nodes).
- `SharedCatalog/GarbageCollector.*` runs a round on the leader: `M-GC-GENERATION` (sets `w_gen`), `M-GC-CLOCK` (its
  `mtime` is the round's Keeper time), then per table `M-HORIZON-ADVANCE` (the `advanceGcHorizon` primitive of `P1.12`,
  with `GC-FENCE`; GC applies the log itself to the tip after `sync`), step 1 (`M-GC-COLLECT-PART` for each pending
  removal whose removing group ends at or below the horizon, then the part leaves the pending-removal list), step 2
  (`M-GC-DELETE`, the objects named in the journal, the manifests, the journal, `M-GC-REMOVE-BLOBSET`; `ZNOTEMPTY` on
  `refs` means still referenced), and step 3 (`M-GC-ABANDON` when `NodeRegistry::isOwnerDead` judges the owner dead in
  Keeper time; an `abandoned` blobset is deleted as in step 2 together with its attempt entry). Every `multi` leads with
  `GC-FENCE`; a failed fence ends the round (`ABORTED`). A journal key that does not name the blobset fails closed
  (`CORRUPTED_DATA`), and so does a blobset whose `storage` is not an object storage disk of this node or whose
  namespace differs. `old_parts_lifetime` is measured from the `ctime` of the removing group's log entry against the
  round's clock.
- `M-DEDUP-CLEAR` by GC (section 11.6): when GC collects parts covered by a `DROP_RANGE`, it clears the deduplication
  hashes of their partitions created before that group (with `GC-FENCE`), so a range drop whose issuer failed to clear
  them is completed. A drop of a partition without parts leaves no trace for GC: its issuer's clear is the only one.
- The deletion worker is not `BlobKillerThread` (`src/Disks/DiskObjectStorage/Replication/`): it consumes the dead-blob
  queue of an `IMetadataStorage` through `ObjectStorageRouter`, while GC must delete per blobset in a fixed order
  (journal-listed objects, manifests, journal, then the fenced Keeper removal). GC deletes in batches with
  `removeObjectsIfExist` on the table disk's object storage and the plain meta store (`ICatalogMetaStore::mapRemove`
  removes a journal).
- `DROP TABLE` writes `M-TABLE-DROP` in `shutdown(is_drop = true)` before anything stops, so a failure leaves the
  table attached; `UNDROP TABLE` writes `M-TABLE-UNDROP` in `DatabaseCatalog::undropTable` under its lock and before
  the metadata file moves back, and fails with `UNKNOWN_TABLE` once `T/dropped` is `purging` or gone
  (`SharedCatalog/TableLifecycle.*`). Other nodes keep serving the table until the purge. The `entry` of `T/dropped` is
  empty for now: the `Replicated` database integration (`P1.19`) passes the DDL entry. After a restart the server
  loads the storage of a table that is still in the dropped queue from its metadata, so `UNDROP` writes
  `M-TABLE-UNDROP` as before; when that load fails, the server removes the table's metadata at once and `UNDROP`
  fails with `UNKNOWN_TABLE`, while GC purges the catalog that stays `dropped`.
- The purge (`M-TABLE-PURGE`): step 1 sets `purging` (versioned on the `dropped` state GC read, after `drop_delay` in
  Keeper time); then the parts named by the log and by `T/parts` are collected with their blobsets, the log entries are
  removed (`M-LOG-DELETE`) and then `T/log` (`ZNOTEMPTY` restarts the loop), and the rest of the subtree bottom-up in
  fenced batches; a later round resumes a purge that stopped. Without snapshots (`P1.17`) no final snapshot is written,
  and a log entry is removed only after every part it names is collected. The purge refuses (`NOT_IMPLEMENTED`) while
  `T/ops` has children, until `P1.20` defines their abandonment. A blobset whose disk the leader does not know (a
  table-level `disk(...)` definition is gone after a restart) fails closed: nothing of it is deleted, and the purge of
  its table stops at that blobset in every round until an operator acts. The failpoint
  `scmt_table_purge_between_steps` is `REGULAR`, not `ONCE`, so that a test holds its own table in `purging` whatever
  other catalogs, purgeable or not, the round meets first.
- Configuration: `shared_catalog.gc_leader_eligible` (default true on a server, false in `clickhouse-local`),
  `shared_catalog.gc.interval_ms` (30 s; 0 runs GC only on `SYSTEM SCMT GC`), `blobset_owner_timeout_ms` (10 minutes,
  the default of the engine setting `blobset_owner_timeout` of `P1.1`, which GC does not read: a round judges the
  owners of all tables of a root alike; it must exceed the heartbeat interval), `old_parts_lifetime_ms` (8 minutes),
  `drop_delay_sec` (default `database_atomic_delay_before_drop_table_sec`). `SYSTEM SCMT GC` runs one round on the leader
  (`NOT_A_LEADER` elsewhere, `SUPPORT_IS_DISABLED` on a node that is not eligible) and needs the grant of
  `SYSTEM WAIT BLOBS CLEANUP`. The stateless test configuration disables background rounds.
- Deferred: `gc/released/*` (its producers come with `P1.20`), the `gc_state` mirror in the meta pool and the regression
  checks before a round (`P1.16`), pruning the pending-removal lists in snapshots (`P1.17`).
- No commit check, fence, rule R1 or horizon rule changed.

### Changes in `P4.5` (lazy state per served bucket, 2026-12-11)

- A node serves a bucket when the bucket's shard in the current map names the node (its `shared_catalog.node_id`) as a
  replica, or has no replica list (the shard `all` of the initial map) (`BucketMap::servedBuckets`).
- The working set of `SharedCatalogMergeTree` (`P1.8`) holds the active parts of the served buckets only, so manifests,
  marks and primary indexes are loaded only for them (marks and primary indexes on first use, as before); the catalog
  index keeps every record. `syncWorkingSet` follows the applied position and the map epoch: parts of buckets no longer
  served become `Outdated` (a query that captured them keeps them, so they leave memory when the last query of the old
  map ends, section 7.5 step 5), parts of newly served buckets are loaded. A new epoch schedules the sync. A record
  whose bucket is not below `bucket_count` is `CORRUPTED_DATA` (fail closed).
- Reads stay exact on any node (section 7.4: the map decides who does the work and whose cache is warm). A query
  captures the working set together with the set of buckets it holds; the active parts of the other buckets are loaded
  from their manifests for that query alone, from the applied state at a position at least the working set's and so at
  least the pin. Each bucket is read once, from one state; merges never cross buckets, so each is consistent (per-bucket
  snapshot). Until the initiator sends bucket lists (`P4.4`), every query reads all buckets this way. A working set
  change that failed half way (a manifest that cannot be read after the removals) is never captured: the query fails
  with the retryable `SCMT_TABLE_NOT_SERVED` until a sync completes.
- The trivial `count`, `total_rows` and `total_bytes` are not answered from a working set that lacks a bucket.
- `system.parts` has the column `bucket` (`Nullable(UInt64)`, `NULL` for other engines) and shows the working set; the
  query setting `scmt_system_parts_all_buckets` (default 0) adds the active parts of the other buckets, loaded under a
  query pin (section 5.13).
- The mandatory prepare of a rebalance (section 7.5 step 2) is `P4.6`; until `P4.2` every part is in bucket 0.
- No protocol write changed. No commit check, fence, rule R1 or horizon rule changed.

### Changes in `P1.14` (range drops and part-level drops, 2026-12-11)

- `DROP PARTITION`, `TRUNCATE` and `DROP PARTITION ALL` are `M-DROP-RANGE` (protocol section 7.7), `DROP PART` is
  `M-PART-DROP` (section 7.3), both in `SharedCatalog/DropCommit.*`, issued by `StorageSharedCatalogMergeTree`. The
  `multi`s follow the operation lists exactly: `M-DROP-RANGE` is `FENCE-BUMP(Q)` (`create T/fences/<q>` and
  `set ... v0` for an absent fence, `set ... v<v>` for a present one) or `set T/table_fence v<t>`, then
  `GROUP(DROP_RANGE)`; `M-PART-DROP` is `remove T/parts/<s_i> v0` per part, `FENCE-CHECK(Q)` (`CHECK_NOT_EXISTS` for an
  absent fence, a versioned `check` for a present one, then `check T/table_fence v<t>`), then
  `GROUP(REPLACE_PARTS {kind: drop_part})`, without `SCHED-FENCE` and without an assignment (it is issued by
  `ALTER TABLE ... DROP PART`, not by the scheduler). `M-DEDUP-CLEAR` (section 11.6) follows every range drop. Every
  version comes from the applied state (`CatalogCommitBasis`); nothing is read from Keeper to build a commit.
- `FENCE-CHECK` and `FENCE-BUMP` are reusable fragments (`appendFenceCheck`, `appendFenceBump`) for the later commits
  that consume parts (`M-MERGE` of `P1.18`, `M-DETACH` of `P5.3`). `FENCE-CHECK` throws `SUPPORT_IS_DISABLED` when the
  Keeper client lacks the `CHECK_NOT_EXISTS` feature flag: the `create` + `remove` fallback of
  `zkutil::addCheckNotExistsRequest` is not used for a fence.
- The issuer takes its basis after `sync` and applying the log to its tip, and the working set is brought to the same
  position before `MergeTreeData` checks the part or partition (`checkPartCanBeDropped`), so `DROP PART` finds a part
  committed by another node. The range itself does not depend on the basis: a `DROP_RANGE` group covers every part of
  its partitions below `2 · s` of its header (protocol section 5.3). A drop of a partition without parts commits too
  and creates the fence. `DROP PARTITION ALL` is a table-wide drop, like `TRUNCATE`. A user partition is one catalog
  partition until `P4.2` adds buckets and expands it to its bucket partitions (section 7.1).
- Conflicts (protocol 7.3, 7.7): a fence `create` failing with `ZNODEEXISTS`, a `set` or `check` with `ZBADVERSION`,
  `CHECK_NOT_EXISTS` with `ZNODEEXISTS`, or `table_fence` with `ZBADVERSION` rebuild the commit on a new basis; for
  `M-PART-DROP` the covered part is no longer active there, which raises `NO_SUCH_DATA_PART`. A failed record removal
  (`ZNONODE`, `ZBADVERSION`) raises `NO_SUCH_DATA_PART` and never drops a merged part instead. `ZNONODE` on
  `T/table_fence` or `T/log` means the table is being purged (`ABORTED`); a missing fence that the basis says exists is
  a `LOGICAL_ERROR` exception (fences are never deleted).
- Unknown outcomes follow section 3.6 with the `commit_id` registered with the applier before the first `multi`: read the
  guard after `sync` (the first fence operation, `table_fence`, or the first part record); unchanged re-issues the
  identical `multi`; changed asks the applier, after `sync` and applying the log to the tip, whether a header with the
  `commit_id` was applied. A conflict that follows an earlier unknown outcome is checked against the log the same way
  before it is taken as a conflict, because it may be the lost copy's own effect. When the attempts
  (`insert_keeper_max_retries`) run out with the outcome still unknown, the query fails with
  `UNKNOWN_STATUS_OF_TRANSACTION`. The query returns once this node applied the drop and its working set no longer
  contains the dropped parts.
- `M-DEDUP-CLEAR` runs after the commit, compares the `czxid` of each hash with that of the drop's header, and removes
  in batches of 100. If it fails, the query fails with a message saying that the drop was committed and that identical
  inserts are deduplicated until the hashes are gone (GC does it as well, `P1.15`). The records and references of
  covered parts stay until `M-GC-COLLECT-PART` (`P1.15`); `M-PART-DROP` removes the records itself.
- `DETACH PART` and `DETACH PARTITION` still throw `NOT_IMPLEMENTED` (`P5.3`).
- Failpoints added for the tests (fault-injection test plan, section 3.2): `scmt_drop_after_basis` and
  `scmt_drop_range_before_late_copy`; `scmt_m_drop_range_late` is now used. Tests: `05993_scmt_range_and_part_drops`,
  `05994_scmt_drops_fault_injection`.
- No commit check, fence, rule R1 or horizon rule changed.

### Changes in `P1.13` (read path, per-bucket snapshot with `bucket_count = 1`, 2026-12-11)

- Every table registers its node as a reader at `startup` (`ReaderRegistration` of `P1.12`, up to 10 attempts, then
  in the background) and removes the reader node at `shutdown` (`M-READER-UNREGISTER`). The node's single
  `ReaderRegistry` lives in `CatalogNode`; its interval is the server setting
  `shared_catalog.reader_position_update_interval_ms` (default 30000). `ReaderRegistry::remove` now waits for the
  worker's round in progress, because the registration refers to the table's applier, which the table destroys next.
  The registration publishes `BucketMapHolder::oldestEpochInUse` as `bucket_map_epoch`, and an epoch listener writes a
  new epoch at once (`flushUrgent`, rule 4 of protocol section 10.4.1).
- Per-query pin (section 5.9): `StorageSharedCatalogMergeTree::getStorageSnapshot` waits until the node applied
  `scmt_min_catalog_version`, takes the query pin (`acquireQueryPin`), brings the working set to at least the pinned
  position, and only then captures its parts. The pin and a bucket map lease are held by the storage snapshot and by
  the query plan's resources until the pipeline is destroyed. A query whose table is not served (not registered, behind
  the serving gate, after a session loss) fails with the retryable `SCMT_TABLE_NOT_SERVED` at once instead of waiting.
  When `session_loss_query_grace` expires after a loss, the pin's cancel callback cancels the query with
  `SCMT_TABLE_NOT_SERVED`. The snapshot is taken under the same rules as `MergeTreeData::getStorageSnapshot` (pinned
  snapshots of `CREATE MATERIALIZED VIEW ... POPULATE`, the snapshot shared within a query), but never reuses an
  unpinned one; `read` pins a snapshot it gets without a pin (for example one without data).
- Read-your-writes (section 5.10): query settings `scmt_min_catalog_version` (0: no bound) and
  `scmt_min_catalog_version_timeout_ms` (default 60000; on expiry the retryable `TIMEOUT_EXCEEDED`). An insert does
  not return a value to the client in the native protocol, so the position is read with the new function
  `scmtCatalogPosition(database, table)`: the node's applied position, which an insert raises to at least its own
  position before it is acknowledged (section 5.10), so it is a valid lower bound for any node.
- Missing blobs (section 5.6): the engine's object storage wrapper (`FaultInjectingObjectStorage`) checks, when opening
  or reading an object fails, whether the object exists; if not, the read fails with the new retryable error
  `SCMT_BLOB_MISSING` (code 1513), whatever the backend reported. `reportBrokenPart` does nothing for the engine, so a
  read error never marks a part broken.
- Parallel replicas are refused on a follower (`SUPPORT_IS_DISABLED`): with the per-bucket snapshot, a bucket is read by
  one node at one position. Initiator-side forwarding of the initiator's position to shards is `P4.4`.
- No protocol write changed. No commit check, fence, rule R1 or horizon rule changed.

### Changes in `P1.8` (`loadDataParts` from the catalog, 2026-12-11)

- `MergeTreeData::removesPartsFromDisks` (virtual, `false` for `SharedCatalogMergeTree`) disables the local cleanup:
  `clearOldTemporaryDirectories` and `clearEmptyParts` do nothing; `loadDataParts`, `initializeDirectoriesAndFormatVersion`,
  `clearPartsFromFilesystem*` and `tryRemovePartImmediately` throw a `LOGICAL_ERROR` exception, because calling them for
  the engine is a bug; `IMergeTreeDataPart::removeIfNeeded` rolls back the manifest transaction of a temporary part and
  removes nothing (its objects belong to the attempt's blobset, which GC removes). `removeOldPartsFromMemory` takes
  the place of `grabOldParts` + `clearPartsFromFilesystem`: outdated parts that no query uses leave memory, never storage.
  `addLoadedPartsToWorkingSet` adds loaded parts as `Active` like `loadDataParts` does, all or none, without the
  version metadata a `MergeTreeData::Transaction` writes into the part; `removePartsFromWorkingSet` writes no removal
  metadata into the part either (the engine has no transactions; the catalog records the removal).
- The working set is built from the applied catalog state, never from the sink or a disk.
  `StorageSharedCatalogMergeTree::syncWorkingSet` compares the active parts of the state (by part UUID) with the
  working set, loads the new ones from their manifests (`DataPartStorageFromManifest`, `P1.6`) under the name of their
  record (protocol 3.1: block range, level, data version as the mutation version when it differs from the minimum
  block), checks the rows and the UUID of the manifest against the record (`CORRUPTED_DATA` otherwise), and applies
  removals and additions under one hold of the parts lock. The applier calls a new `CatalogLogTailer` applied
  callback after every applied group and after `resetFromState`; it schedules the sync on the schedule pool.
- `startup` is the table's `loadDataParts`: the applier catches up with the log (`syncAndApplyToTip`) and the working
  set is built before the table is used. If Keeper is not available, the table still starts and the background task
  or the first query builds the working set. A query brings the working set to the applied position and fails with
  `TABLE_IS_READ_ONLY` while the applier is not running. The sink acknowledges an insert after the working set has
  loaded its parts, like the parts of any other node (this replaces the local add of `P1.9`). The working set task is
  activated only after this startup load.
- `totalRows`, `totalBytes` and `totalBytesUncompressed` are the totals of the working set (`system.tables`, the
  trivial `count`). `totalRows` is unknown while the table does not serve, so a trivial `count` reads and fails like
  any query; `ServerAsynchronousMetrics` skips a table with unknown totals instead of throwing for every table.
- Snapshots: the applier starts at entry 0. A table whose log is truncated (`truncated_below > 0`) does not serve
  (`Truncated`) until the start from a snapshot of `P1.17` loads the snapshot and calls `resetFromState`; the working
  set then follows like for any other change of the applied state.
- The format version is checked against the `data format version` of the catalog's table metadata at the first build
  of the working set (fail closed with `CORRUPTED_DATA`); there is no `format_version.txt`. The same check compares the
  whole local definition with the catalog's metadata and columns, like `ReplicatedMergeTree` does with Keeper
  (`checkEquals`: sorting key and its directions, partition key, granularity, indices, projections, TTL, merging mode;
  `METADATA_MISMATCH` or `INCOMPATIBLE_COLUMNS`): a node with another definition would commit parts that the other
  nodes read wrong. An insert builds the working set before it writes a part, so such a node commits nothing. While
  `ALTER` is not implemented the definitions must be equal; the work item adding `ALTER` must take the metadata from
  the catalog instead (section 9.2). The deprecated syntax with a
  date column (format version 0) is refused with `SUPPORT_IS_DISABLED`, its part names need dates that are not in the
  catalog. Patch parts (`P2.8`) and omap manifests (`P1R.13`) are refused with `NOT_IMPLEMENTED` when loaded.
- No protocol write changed. No commit check, fence, rule R1 or horizon rule changed.

### Changes in `P1.21` (fault injection, 2026-12-11)

- Single catalog write wrapper `SharedCatalog/CatalogWriteId.h` and `SharedCatalog/CatalogKeeper.{h,cpp}` (`catalogTryMulti`,
  `catalogMulti`, `catalogTryCreate`, `catalogTrySet`, `catalogTryRemove`, `makeCatalogZooKeeper`). `APPLY_FOR_SCMT_PROTOCOL_WRITES`
  enumerates all 66 `M-*` writes of `design/clickhouse-on-ceph-protocol.md` sections 7–11 and generates 132 `ONCE` failpoints
  (`scmt_m_<name>_before` throwing `ZCONNECTIONLOSS` before the Keeper call, Class B, and `scmt_m_<name>_after` throwing
  `ZOPERATIONTIMEOUT` after `ZOK`, Class A) in `src/Common/FailPoint.cpp`. Every existing catalog write site routes through
  `CatalogKeeper`: `M-BOOTSTRAP` (`CatalogNode::bootstrap`), `M-TABLE-CREATE` (`StorageSharedCatalogMergeTree::createCatalogIfNotExists`),
  `M-NODE-START`/`M-NODE-HEARTBEAT`/`M-NODE-REMOVE` (`NodeRegistry`), `M-INTENT` (`Blobset::create`), `M-INSERT`/`M-ABANDON-OWN`
  (`InsertCommit`), `M-READER-REGISTER`/`M-READER-UPDATE`/`M-READER-UNREGISTER`/`M-HORIZON-ADVANCE` (`ReaderRegistration`), and
  `M-BUCKET-MAP`/`M-BUCKET-MAP-SHARED-CREATE` (`BucketMap`). No commit check, fence, `refs` container rule (R1), or GC horizon rule changed.
- `ci/jobs/check_style.py` adds `check_scmt_catalog_writes`: verifies that `CatalogWriteId.h`, `design/clickhouse-on-ceph-protocol.md`,
  and `src/Common/FailPoint.cpp` define the same set of `M-*` writes and that no `SharedCatalog` or `StorageSharedCatalogMergeTree`
  source file bypasses `CatalogKeeper` with a raw `multi` or `tryMulti` call.
- `ZooKeeperWithFaultInjection` (`src/Common/ZooKeeper/ZooKeeperWithFaultInjection.{h,cpp}`) extended with
  `RandomFaultInjection::Mode` (`BeforeAndAfter`, `BeforeOnly`, `AfterOnly`), `setFaultMode`, and `existsWatch`. New query
  settings `scmt_keeper_fault_injection_probability`, `scmt_keeper_fault_injection_seed`, and `scmt_insert_blob_write_fail_after_n`
  in `src/Core/Settings.cpp`. `ZooKeeperWithFaultInjection` now wraps every catalog Keeper path: `CatalogNode::bootstrap`,
  `NodeRegistry` (`start`, `heartbeat`, `remove`, `isOwnerDead`), `StorageSharedCatalogMergeTree::createCatalogIfNotExists`,
  `StorageSharedCatalogMergeTree::loadBucketMap`, `BucketMap`, `CatalogLogTailer`, `Blobset::create` (`M-INTENT`),
  `InsertCommit`, and `ReaderRegistration`/`ReaderRegistry`.
- All named failpoints of `design/fault-injection-test-plan.md` (`P0.8`) sections 3.1–3.5, 5, and 7 are registered in
  `src/Common/FailPoint.cpp`. Failpoints for currently implemented paths are wired in `SharedCatalogMergeTreeSink.cpp`
  (`scmt_insert_before_intent`, `scmt_insert_after_intent`, `scmt_insert_before_ack`), `DataPartStorageFromManifest.cpp`
  (`scmt_insert_before_blob_write`, `scmt_insert_after_blob_write`, `scmt_insert_blob_write_fail_after_n`,
  `scmt_insert_between_blobs_and_manifest`, `scmt_insert_after_manifest_write`), `InsertCommit.cpp` (`scmt_insert_dedup_conflict`),
  and `NodeRegistry.cpp` (`scmt_node_zombie`). Failpoints for downstream work items not yet implemented (`P1.14`–`P1.20`,
  `P2.*`, `P5.*`) are registered in `FailPoint.cpp` ready for those items to wire.
- Keeper server-side Class L (`_late`) pause failpoints added in `src/Coordination/KeeperDispatcher.cpp` (`KeeperDispatcher::putRequest`):
  `keeper_dispatcher_pause_multi_request`, `keeper_dispatcher_pause_ephemeral_create`, `scmt_m_insert_late`, `scmt_m_merge_late`,
  and `scmt_m_drop_range_late`. Pausing inside `putRequest` blocks only the issuing session's handler thread while other sessions
  continue to commit; releasing the failpoint delivers the stale request late, including K11 late ephemeral create after close
  (`P0.8` section 4.2).
- Object-store fault paths (`P0.8` section 5): new `SharedCatalog/FaultInjectingObjectStorage.{h,cpp}` wrapping `StorageSharedCatalogMergeTree`'s
  `IObjectStorage` with `scmt_object_storage_write_error`, `scmt_object_storage_write_lost_reply` (persists blob then throws),
  `scmt_object_storage_read_error`, `scmt_object_storage_delete_error`, and `scmt_object_storage_list_omit_recent` (eventual listing).
- Defects found and fixed during fault-injection wiring:
  1. `CatalogNode::bootstrap` previously checked `Coordination::isHardwareError` on the return value of `tryMulti`, but `tryMulti`
     throws `Coordination::Exception` on hardware errors, bypassing the `sync` + `exists(cluster_id)` resolution. Fixed with
     `try`/`catch` and a fresh session.
  2. `NodeRegistry::start` and `NodeRegistry::heartbeat` similarly did not catch thrown `Coordination::Exception` hardware errors
     on `tryMulti`/`trySet` to resolve via `readAfterSync`. Fixed via `ZooKeeperGetter` overloads.
  3. `SharedCatalogMergeTreeSink::consume` previously called `Blobset::create` (`M-INTENT`) on the raw Keeper session before
     constructing `ZooKeeperWithFaultInjection`. Now `M-INTENT` runs through `ZooKeeperWithFaultInjection` and retries hardware
     errors with a fresh blobset UUID per protocol section 3.7.
- Verification: `gtest_scmt_fault_injection` (`ScmtFaultInjection.*`), `KeeperDispatcher.ClassLPauseFailpointsInPutRequest`
  (plus the full `src/Coordination` gtest suite), stateless tests `05962`–`05987` including
  `05985_scmt_fault_injection_keeper_probabilistic` (exercising `insert_keeper_fault_injection_probability` and
  `scmt_keeper_fault_injection_probability` with the section 2 resolution oracle), `05986_scmt_fault_injection_object_storage`,
  and `05987_scmt_fault_injection_failpoints`, plus negative controls proving each new gtest, stateless test, and style check
  fails on its own assertion when its target fault mechanism is broken.
- Coverage map against `design/fault-injection-test-plan.md` (`P0.8`):

  | `P0.8` section / row | Status in `P1.21` | Test or owning follow-up |
  |---|---|---|
  | §1 Wrapper (`scmt_m_*_before`/`_after` for all 66 `M-*` writes; style check) | Covered (infrastructure + all implemented writes) | `ScmtFaultInjection.AllProtocolWritesRegisteredAndUnique`, `check_scmt_catalog_writes`, `05987` |
  | §2 Resolution oracle (`outcome truth`, `at most once`, invariants, no leak/loss) | Covered inline in tests; item 3 also by `SYSTEM CHECK SCMT CATALOG` (`P1.19` follow-up, section 5.13) | `05985`, `05986`, `05987`, `05994`, `06008`, `ScmtFaultInjection.InsertCommitFaultClassesAndResolutionOracle` |
  | §3.1 Insert path `sh` rows (`before_intent`, `m_intent_before`/`_after`, `after_intent` (P), `before_blob_write`, `after_blob_write`, `blob_write_fail_after_n`, `between_blobs_and_manifest`, `after_manifest_write`, `m_insert_before`/`_after`, `m_abandon_own_before`/`_after`, `dedup_conflict`, `before_ack` (P)) | Covered | `05987_scmt_fault_injection_failpoints`, `ScmtFaultInjection.InsertCommitFaultClassesAndResolutionOracle` |
  | §3.1 Insert path `int` rows (`scmt_m_insert_late` end-to-end, `scmt_m_insert_after_unresolvable` with `M-TRUNCATE`, `scmt_insert_after_intent` (X kill + restart/GC), `scmt_insert_before_ack` (X kill)) | Covered | `KeeperDispatcher.ClassLPauseFailpointsInPutRequest`; `P1.24`: `06370`, `test_shared_catalog::test_kill_query_nodes`; `P1.17`: `CatalogSnapshotGc.CommitOvertakenByASnapshotHasAnUnknownOutcome` |
  | §3.1 Other blobset writers (`M-MERGE`, `M-PATCH`, `M-ATTACH-COPY`/`M-OP-REF`, `M-RESTORE-ATTACH`) | `M-MERGE` covered (`P1.18`: `gtest_shared_catalog_merge`, `06211`); `M-ATTACH-COPY` and `M-RESTORE-ATTACH` of a `RESTORE` covered (`P5.5`: `SharedCatalogAttachCommit.*`, `06322`, `06323`); `M-PATCH` covered (`P2.8`: `SharedCatalogPatchCommit.*`, `06313`); `M-MERGE` of patch parts covered (`P2.9`: `06330`); `M-OP-REF` and `M-ATTACH-COPY` of `PARTITION FROM` covered (`P5.4`: `06353`, `06354`) | — |
  | §3.2 Commits without blobset (`M-PART-DROP`, `M-DROP-RANGE`, `M-DETACH`/`M-DROP-DETACHED`/`M-ATTACH-DETACHED`, `M-MUTATION`/`M-KILL-MUTATION`, `M-ALTER`, `M-OP-COMMIT-*`, `scmt_m_merge_leader_lost`) | `M-PART-DROP`, `M-DROP-RANGE`, and `scmt_m_merge_leader_lost` covered (`P1.14`: `05994`; `P1.18`: `gtest_shared_catalog_merge`, `06211`); `M-MUTATION`, `M-KILL-MUTATION`, `M-ALTER` covered (`P2.6`: `06308`; `P2.7`: `06316`; late copies, also of `M-PART-DROP`, `P2.9`: `06330`, `SharedCatalogMergeMutations.*`, `SharedCatalogAlterCommit.*`, `SharedCatalogMergeTtl.PartDropLateCopy`); the commits of `DETACH`/`ATTACH` covered (`P5.3`); `M-OP-COMMIT-*` covered (`P5.4`: `06353`) | — |
  | §3.3 Garbage collection (`M-HORIZON-ADVANCE` covered; `M-GC-*`, orphan scan/latch, GC leader fence, `M-LOG-DELETE`/`M-TRUNCATE` not yet implemented) | `M-HORIZON-ADVANCE` covered (`ScmtFaultInjection.ReaderRegistrationAndHorizonFaultPaths`); remaining GC failpoints registered | `P1.15`, `P1.16`, `P1.17` |
  | §3.4 Multi-step operations (`scmt_op_*`, `M-OP-*`, `M-BACKUP-*`, `M-RESTORE-ATTACH`) | Covered for backups and restores (`P1.20`, `P5.5`: `MultiStepOperation.*`, `CatalogBackup.*`, `06322`, `06323`) and for `PARTITION FROM` (`P5.4`: `06353`, `06354`) | — |
  | §3.5 Supporting — implemented paths (`M-READER-*`, `M-NODE-*`, `scmt_node_zombie`, `M-BOOTSTRAP`, `M-TABLE-CREATE`, `M-BUCKET-MAP`, `M-BUCKET-MAP-SHARED-CREATE`) | Covered | `ScmtFaultInjection.NodeRegistryAndBootstrapFaultResolution`, `ScmtFaultInjection.ReaderRegistrationAndHorizonFaultPaths`, `BucketMap.*`, `05985`, `05987` |
  | §3.5 Supporting — merge queue (`M-ASSIGN`/`M-CLAIM`/`M-RELEASE`/`M-CANCEL`/`M-REASSIGN`) | Covered | `P2.9`: `06331_scmt_merge_queue_keeper_faults`, `SharedCatalogMergeScheduler.UnknownOutcomesOfQueueWrites`, `SharedCatalogMergeScheduler.ClaimUnknownOutcome` |
  | §3.5 Supporting — not yet implemented in `P1.21` (`M-SNAPSHOT-PUBLISH`, `M-LEADER-CANDIDATE`, `M-TABLE-DROP`/`UNDROP`/`PURGE`, `M-DEDUP-CLEANUP`/`CLEAR`) | Failpoints registered | `P1.17`, `P1.15`, `P1.19` |
  | §4.1 `ZooKeeperWithFaultInjection` on all catalog paths (`insert_keeper_fault_injection_probability`, `scmt_keeper_fault_injection_probability`) | Covered for insert, drop, and merge paths | `05983`, `05985`, `05994`, `06211`, `ScmtFaultInjection.ZooKeeperWithFaultInjectionBeforeAndAfterModes` |
  | §4.2–4.6 Keeper-level integration scenarios (K11 live session close for leader/node registration, Keeper restart/leader change, stale follower reads, Keeper snapshot restore + GC latch, slow Keeper timeout) | K11 at the dispatcher in `KeeperDispatcher.ClassLPauseFailpointsInPutRequest`, and closed sessions, restart, leader change and hanging servers under load in `P1.24`: `test_shared_catalog::test_keeper_session_loss`; restore in `P1.16`: `test_shared_catalog_keeper_restore` | the drills in `P6.5` |
  | §5 Object-store fault paths (write error, lost write reply, read error, delete error, eventual listing; RADOS striped partial write) | Covered on `local_blob_storage`; RADOS/MinIO integration deferred | `05986`, `ScmtFaultInjection.ObjectStorageFaultPaths`; RADOS/MinIO in `P3.4` |

### Changes in `P4.3` (bucket map, 2026-12-10)

- New `src/Storages/MergeTree/SharedCatalog/BucketMap.{h,cpp}`. Writes, by the identifiers of the protocol
  specification: step 7 of `M-TABLE-CREATE` (11.4) is `bucketMapCreateRequests`; `M-BUCKET-MAP` (11.7) is
  `commitBucketMap`; the new `M-BUCKET-MAP-SHARED-CREATE` (11.8) is `ensureSharedBucketMap`. No commit check, fence,
  rule R1 or horizon rule changed.
- Shared maps defined (section 7.3, protocol 4.1 rule 6): `R/bucket_maps/<name>` holds the map, `T/bucket_map` a
  reference with the table's `bucket_count`, which a reader checks against the map (fail closed). Shared maps are never
  removed, so a reference never dangles. New table setting `shared_bucket_map`; `CREATE` refuses another
  `bucket_count` for an existing shared map.
- Byte encodings of the map and the reference added to protocol Appendix A. The map carries a random `change_id` per
  `M-BUCKET-MAP`, so an unknown outcome is decided by the map it writes (protocol 3.7), as the model's `Decide` for
  `rebalance` already does (`utils/scmt-model/SCMT.tla`, `InvBucketMap`); no model change. A write proven not applied is
  reported as `NotApplied` and never re-issued.
- The initial map has the single shard `all` with no replica list; a shard is a name and the node IDs of its replicas,
  and a node is a replica of at most one shard.
- `BucketMapHolder` is a node's copy of one map, shared by the node's tables that use it (`SharedBucketMapRegistry`
  for shared maps). `oldestEpochInUse` (the minimum epoch of live query leases, or the current epoch) is the
  `BucketMapEpochGetter` of `ReaderRegistration` (`P1.12`), so it reaches `readers/*`; an epoch listener triggers the
  urgent `M-READER-UPDATE`. `listReaderBucketMapEpochs` / `minReaderBucketMapEpoch` read it back for the shard-removal
  wait of `P4.6`. `acquireColocated` gives the tables of one map a single lease.
- `system.bucket_map`: one row per bucket of every `SharedCatalog*MergeTree` table, with `map_path`, `shared_map`,
  `epoch`, `oldest_epoch_in_use`, `shard` and `shard_replicas`. The storage writes step 7 in its `M-TABLE-CREATE`
  (`P1.9`), runs `M-BUCKET-MAP-SHARED-CREATE` first for a shared map, and loads the map from the catalog at `CREATE`
  and `ATTACH`; a map that does not match the table's `bucket_count` and `shared_bucket_map` fails closed. The storage
  does not register readers yet (`P1.13`), so the published epoch reaches `readers/*` only in the gtest.
- Verification: `tests/queries/0_stateless/05984_scmt_bucket_map.sql` (SQL side) and
  `src/Storages/MergeTree/tests/gtest_bucket_map.cpp` against `TestKeeper` (Keeper writes, unknown outcomes, the epoch
  published through `ReaderRegistry`).

### Changes in `P1.9` (insert commit, 2026-12-10)

- New `SharedCatalogMergeTreeSink.{h,cpp}` and `SharedCatalog/InsertCommit.{h,cpp}`. Writes, by the identifiers of the
  protocol specification: `M-INSERT` (7.1) is `InsertCommit::run`, its operations in the order of 7.1 (`COMMIT-BLOBSET`,
  the `T/dedup/<q>` container and hash nodes, `LAYOUT-CHECK`, `ADD-PART`, `GROUP(ADD_PARTS)`); `M-ABANDON-OWN` (8.3) is
  `InsertCommit::abandonOwn`; `M-INTENT` (8.2) is `P1.7`'s `Blobset::create`. No commit check, fence, rule R1 or horizon
  rule changed.
- The reactions to failures follow 7.1. Operation 1 `ZBADVERSION` reads the guard. A `ZNODEEXISTS` on a dedup node
  drops the parts whose hashes all exist and retries with the same blobset; if nothing remains, the blobset is
  abandoned and the block is reported as deduplicated. `LAYOUT-CHECK` `ZBADVERSION` and a purged table are definitive
  (the blobset is abandoned, retryable `ABORTED`). A `ZNODEEXISTS` on a part record or a `ZNONODE` on a reference is a
  `LOGICAL_ERROR` exception (a violation).
- An unknown outcome is resolved as in 3.6: `sync`, then read the blobset. Version 0 sends the identical `multi` again;
  `committed` or `deleting` means applied, and the block numbers come from the log applier through the registered
  `commit_id` (`P1.4`); `abandoned` means not applied. When `insert_keeper_max_retries` runs out, `M-ABANDON-OWN`
  makes the outcome definitive (8.3): the insert was not applied (`ABORTED`), or its blobset is `committed` and the
  applier resolves it. If even the abandonment cannot complete, the result is `UNKNOWN_STATUS_OF_INSERT`. The block number of
  a part is `2 · seq` of its part node, taken from `path_created`, or from the applied group after an unknown outcome.
- Before it acknowledges, the sink waits until the tailer has applied the insert's position, then adds the parts
  locally under their catalog names. An insert block is split into commits of at most `max_parts_per_commit` parts
  (new engine setting, default 1000), each with its own blobset (I-BS1). The split follows the order of the partitions.
- Catalog runtime, the minimum the commit needs. `SharedCatalog/CatalogNode.{h,cpp}` is one per process: `M-BOOTSTRAP`
  (11.3), `M-NODE-START` and `M-NODE-HEARTBEAT` (11.1); a lost registration fails new inserts closed with `ABORTED`.
  The configuration keys are `shared_catalog.root` (default `/clickhouse/scmt`) and `shared_catalog.node_id`.
  `StorageSharedCatalogMergeTree` writes `M-TABLE-CREATE` (11.4) without `T/bucket_map` (`P4.3`), runs the log tailer,
  and reads the local working set. Parts of other nodes and loading at startup are `P1.8` and `P1.13`.
- The engine requires a single object storage disk (`s3` or `local_blob_storage`, not encrypted). Other disks are
  rejected with `SUPPORT_IS_DISABLED`. A part with several deduplication hashes (the sub-inserts of an asynchronous
  insert, also an `INSERT SELECT` under `async_insert = 1` whose blocks were squashed) is rejected with
  `NOT_IMPLEMENTED` until `P1.10`; a part with one hash commits as a synchronous insert.
- Defect found and fixed: a `SharedCatalogMergeTree` table had an empty data path (`P1.1`), so its parts were at
  `<part name>`, and the parts of two tables with the same name shared entries of the mark, uncompressed and primary
  key caches (a `LOGICAL_ERROR` exception or wrong results on read). The table now keeps the data path its
  database gives (`store/<prefix>/<uuid>/`); no directory is created there, the path only names the parts.
- `MergeTreeDataWriter::writeTempPartToStorage` writes a temporary part into storage made by a factory, here
  `DataPartStorageFromManifest` (`P1.7`), with no reservation and no volume.
- Byte encodings of the blobset record states, `attempts/<b>`, `T/dedup/<q>/<h>`, `cluster_id`, `gc_generation`, `T`
  and `T/metadata` added to protocol Appendix A. The `T/metadata` text is provisional until `P2.7`.
- Failpoints added: `scmt_insert_commit_before_multi` (a connection loss before the `multi` is sent) and
  `scmt_insert_commit_lose_response` (the `multi` applies and its response is lost).
- Verification: stateless tests `05982_scmt_insert_commit` (SQL, failpoints, the layout check through
  `system.zookeeper`) and `05983_scmt_insert_commit_keeper_faults` (`insert_keeper_fault_injection_probability`,
  exactly-once per deduplication token).

### Changes in the `P1R.9` follow-up (`clickhouse disks --query` exit code, 2026-12-10)

- `clickhouse disks --query` exits with the error code of the last failed command (`1` if the code is a multiple of
  256), and with 0 if every command succeeded; the interactive mode only reports errors. The conformance suite of
  `P1R.9` recognises failures by the exit code instead of its `Error:` line (`05980` tests the exit codes).
- Defect found and fixed: on `plain_rewritable`, `DiskObjectStorage::removeSharedRecursiveWithLimit` (`remove -r` of
  `clickhouse disks`, and the cleanup of `KeeperContext` at startup) failed with `DIRECTORY_DOESNT_EXIST` and removed
  nothing when a directory had virtual ancestors (as after `mkdir --parents`), because a virtual directory disappears
  with its last subdirectory. The removal of such a directory is now a no-op in the same transaction and in a later
  batch (`05981`).
- Tests that ran failing commands without noticing are fixed: `04812`, `test_disks_app_func` (a write to a missing
  directory and the removal of the root of the disk), `test_replicated_table_structure_alter` (it removed nothing,
  as it read `metadata_path` after detaching the database).

### Changes in `P1.12` (reader registration and GC horizon protocol, 2026-12-10)

- New `src/Storages/MergeTree/SharedCatalog/ReaderRegistration.{h,cpp}`. Writes, by the identifiers of the protocol
  specification: `M-READER-REGISTER` (10.3) is `ReaderRegistration::tryRegisterOnce`; `M-READER-UPDATE` (10.4, 10.4.1)
  is `ReaderRegistry::flush` and `ReaderRegistry::flushUrgent`; `M-READER-UNREGISTER` is `ReaderRegistration::unregister`;
  `M-HORIZON-ADVANCE` (10.5) is `advanceGcHorizon`. No commit check, fence, rule R1 or horizon rule changed.
- Byte encodings of `T/gc_horizon` and `T/readers/<reader_id>` added to protocol Appendix A. `M-TABLE-CREATE` writes the
  encoded `{position: 0}` to `gc_horizon`.
- Per table and node, `ReaderRegistration` registers with `P = max(A, H)` and the versioned same-value `set`s of
  `gc_horizon` and `snapshot`; `A` is the tailer's applied position (`P1.4`) when `A + 1 >= truncated_below`, otherwise
  the snapshot that a `SnapshotLoader` callback loads (`P1.17` supplies it). The serving gate is checked at query
  admission (`acquireQueryPin`) and by `waitUntilServing`. A query pin is taken under the same mutex that computes the
  published `pinned`, which is what rule 3 of 10.4.1 needs. Unknown outcomes follow 10.3: in a live session,
  `sync` and read, then adopt the node or retry with the same reader ID (a late `ZNODEEXISTS` is adopted); in a lost
  session, use a new ID. Retries use jittered exponential backoff.
- Session loss is detected from the expired registered session, from a new session handed out by the node, from the
  reader node's `exists` watch (vanished node), from `ZNONODE` on an update, and from the tailer's `Truncated` status.
  On loss, new queries get the retryable `SCMT_TABLE_NOT_SERVED` (new error code 1512); pins of the lost registration
  are cancelled after `session_loss_query_grace`; the node registers again at once with a new ID; and the old pins never
  hold back the new registration's `pinned`. After a truncation, a reader node that still exists is removed before the
  new registration. `Purging` and `FailedClosed` stop the table and cancel its pins at once.
- Per node, `ReaderRegistry` is the single flusher thread of the `P0.7` decision: one `multi` per tick, chunks of at most
  100 `set`s, only changed tables, ticks jittered by ±20%, an urgent single `set`, and values that never decrease (a
  decrease is a `LOGICAL_ERROR` exception and nothing is written). The same thread runs registration upkeep. The
  interval (`reader_position_update_interval`, default 30 s) is a constructor setting; its server setting comes with the
  wiring into the storage (`P1.8`, `P1.13`).
- `advanceGcHorizon` is the reusable `M-HORIZON-ADVANCE` primitive. `P1.15` adds the leader loop and passes its
  `GC-FENCE`. Pins of `ops/*` come through a parser callback (record format of `P1.20`). If operations exist and no
  parser is given, GC does not advance (fail closed). An unknown outcome is resolved by a re-read in a live session; in a
  lost one it is reported as unknown, and GC does not collect.
- Failpoints added (`P0.8` section 3.5): `scmt_m_reader_register_before`, `scmt_m_reader_register_after`,
  `scmt_m_reader_update_after`, `scmt_reader_node_vanished`, `scmt_node_start_before_snapshot_read` (pauseable),
  `scmt_gc_after_listing_readers` (pauseable), `scmt_gc_before_horizon_advance`, `scmt_m_horizon_advance_after`.
- Verification: `src/Storages/MergeTree/tests/gtest_reader_registration.cpp` runs against `TestKeeper`, with sessions
  expired independently, failpoints and `ZooKeeperWithFaultInjection`. The `sh` coverage of the plan row moves to `P1.13`,
  the first item that reaches registration from SQL; the multi-node part is `P1.24`.

### Changes in `P1R.9` (object storage conformance suite, 2026-12-10)

- Section 10: the object storage conformance suite is `tests/queries/0_stateless/object_storage_conformance.lib`, run by
  `05977_object_storage_conformance_s3` (MinIO), `05978_object_storage_conformance_local_blob_storage` and
  `05979_object_storage_conformance_rados` with one and the same reference. Through `clickhouse disks` on a disk with
  `local` metadata it checks round trips around stripe and part boundaries, the objects of every file against their
  metadata (`getObjectMetadata` sizes) and against the listing of the storage after every step (no missing and no
  leaked object), ranged reads by seek and by `readBigAt`, append, overwrite, copies inside the disk and across disks,
  move, hard links, concurrent writers, recursive removal, and the read and removal of a file whose objects are gone;
  at the end, every object of the storage below the logical ones is gone too (on `rados` the raw listing, so a
  leaked stripe is found).
- `clickhouse disks`: `read --offset/--length/--read-at`; `list-objects --file` (the objects that the metadata of a file
  references); a `list-objects` prefix is now relative to the common key prefix of the storage, so that it lists only
  the objects of the disk on `s3` and `local_blob_storage` too (nothing changes on `rados`). A failed command of
  `--query` still exits with 0 (existing tests rely on it), so the suite recognises a failure by its `Error:` line.
- Defect found and fixed: on `local_blob_storage`, a cancelled object write left its file behind. `DiskObjectStorage`
  cancels the blob of an empty file, which its metadata does not record, so every empty file leaked an object. A
  cancelled write now removes its file, as a remote object storage creates nothing for an upload that is not completed.
  `s3` and `rados` passed the suite unchanged.
- `05972_rados_disk_listing` waits for the server's asynchronous blob removal (`disk_transaction_wait_for_blob_removal`
  is off in `tests/config`), which it read too early. `clickhouse disks --query` exiting with 0 after a failed command
  is a separate follow-up task.

### Changes in `P1R.12` (smoke tests, 2026-12-07)

- Section 4.2: a `rados` disk defined in a query (or loaded from the metadata of such a table) in an isolated
  filesystem reports the paths it cannot see - the library, `ceph_conf`, the keyring - in one
  `INVALID_CONFIG_PARAMETER` exception naming `filesystem_isolation_paths`. A disk of the configuration gets its
  paths from the isolation itself and is not checked. `RadosAPI::tryInstance` returns the `dlopen` failure instead of
  throwing it, so that the factory can explain it.
- `tests/integration/test_rados_disk` has the smoke tests of sections 4.3 and 4.5: `MergeTree` with full (wide,
  multi-stripe) and packed parts, `ReplicatedMergeTree` with two replicas on two `rados` disks (full copies in two
  namespaces, fetches, a replicated merge and mutation), both part storage types on an erasure-coded data pool
  (k = 2, m = 1, without `allow_ec_overwrites`, on two OSDs added by the test under a CRUSH root of their own). The
  replicas use ZooKeeper, so the glibc `rados` builds need not include Keeper. The exception above, and the working
  configuration it asks for, are tested by the stateless `05975_rados_query_disk_filesystem_isolation.sh` (it starts
  its own isolated servers, as `05971` does): integration-test containers run under the AppArmor profile of Docker,
  which refuses the mounts of the isolation.

### Changes in `P1R.11` (cephx roles and tenant namespaces, 2026-12-07)

- Section 4.10 distinguishes the cephx-enforced read-only role from the write-capable tenant role. The latter
  cannot delete across tenants, but within its namespace deletion is restricted by the catalog engine's GC
  path, not by cephx. The separate pool-scoped GC identity supports the all-namespace scan of `P3.2`.
- The deployment notes give the cap and keyring setup. The Ceph integration test checks both kinds of
  delete denial and confirms that the GC identity can delete in both tenant namespaces.
- Section 4.4: disk startup reads an existing `.ch.layout` before attempting exclusive creation. The
  ClickHouse integration test disables the startup access probe only on its deliberately misconfigured
  disk so it can verify the OSD permission exception from physical part removal. With local metadata,
  the blob remover reports that exception after the SQL command commits the local metadata change.

### Changes in `P1R.6` (`ReadBufferFromRados` and `WriteBufferFromRados`, 2026-12-06)

- Sections 4.1, 4.2 and 4.4 are implemented: `ReadBufferFromRados` (sequential reads, seeks, right-bounded and
  external-buffer reads, and `readBigAt`, used by the userspace page cache and `ParallelReadBuffer`) and
  `WriteBufferFromRados` replace the synchronous buffers of `P1R.5`. Both run asynchronous operations
  (`rados_aio_read`, `rados_aio_write_op_operate` with `LIBRADOS_OPERATION_FULL_TRY`) in operation records owned on
  the ClickHouse side, with at most `max_inflight_ops` in flight per buffer (per call of `readBigAt`); a write buffer
  holds the head, the stripe it fills and up to `max_inflight_ops` stripes, and writes the head last, after all other
  stripes completed. `RadosAPI` gains the aio functions; `rados_aio_cancel` is optional.
- Refined in section 4.2: callbacks signal a condition variable of the record instead of a `std::promise` / eventfd;
  waits check query cancellation every 100 ms; the reaper is a thread of the cluster handle; reads copy from the
  records' buffers. The head write became asynchronous, and its `-EEXIST` + `ch.id` rule is unchanged.
- Tests: `05973_rados_disk_async_buffers` (stripes and windows, reads into the external buffers of the page cache) and
  `05974_rados_disk_query_cancellation` (a `SELECT` and an `INSERT` killed while their operations wait for placement
  groups made inactive by requiring two replicas of the data pool on the single OSD, with and without
  `rados_aio_cancel`, failpoint `rados_aio_skip_cancel`, and the window bound: with nothing completing, a killed query
  started at most `max_inflight_ops` requests per file). Other ways to pause the cluster do not work for such a test:
  `ceph osd pause` is enforced only by a client that has the new OSD map, which keeps sending until it gets it; after
  SIGSTOP and SIGCONT of the only OSD its placement groups stayed `laggy` (expired read leases), with all operations
  waiting for good; and an OSD marked down more than `osd_max_markdown_count` times in 10 minutes shuts down. `05970_rados_disk_librados_symbols` now looks for `rados_aio_read` in the samples of reading queries,
  repeated until one sample is there: a reading thread is inside librados only while it starts a read.
- Not covered: `readBigAt` from SQL. It shares `readRange` with sequential reads, but the caller that a query on a
  `rados` disk reaches, the SST probe of UNIQUE KEY, needs RocksDB, which the builds of this item lack (they are built
  without the optional libraries); temporary data, whose reader also uses it, must be on a local disk.
- Not covered: a cancelled `INSERT` returns only after the cleanup of its transaction removed the objects it wrote, and
  removals (`removeObjects`) are still synchronous requests, so while the cluster is unavailable each waits up to
  `op_timeout_ms`. The buffers themselves no longer wait. Bounding that wait is left to the timeout work of `P1R.8`.

### Changes in `P1R.7` (remaining `IObjectStorage` surface, 2026-12-06)

- Section 4.6 is implemented: `RadosObjectLister` over PG slices (`rados_object_list_slice` into pre-created cursors,
  the batched `rados_object_list` idiom of `P1R.4`), in one namespace or all; `listObjects`, `iterate` and
  `iterateSlice` of logical objects. New: the keys of logical objects must not end with `.<number>` (nor be empty
  or start with a dot), enforced by `writeObject`, so that a listing tells heads from stripes without a request per
  object; `start_after` is refused, because RADOS lists in hash order.
- Section 4.9: profile events and throttlers are implemented; two profile events are added to the list,
  `RadosMetadataRequests` and `RadosListRequests`. `getObjectMetadata`, `copyObject` and the key generator stay as
  in `P1R.5`; `copyObject` is now throttled, because `writeObject` applies the write settings it was given.
- `clickhouse disks list-objects` lists the objects of a disk's object storage (on `rados` also by PG slice, raw,
  and over all namespaces), for the conformance suite of `P1R.9` and the unreferenced-object listing of `P1R.10`.
  Test `05972_rados_disk_listing`.

### Changes in `P1R.5` (`RadosObjectStorage` core, 2026-12-06)

- Sections 4.1, 4.4 and 4.8 are implemented in `ObjectStorages/Rados/RadosObjectStorage.*`: `RadosCluster` (one
  `rados_t` per disk, configured and connected in the constructor, one `rados_ioctx_t` per (pool, namespace) created on
  first use), `RadosStripedObjects` (stripes `<key>.<n>`, the head written last as one compound operation with
  `LIBRADOS_CREATE_EXCLUSIVE`, `write_full` and the four `ch.*` xattrs, the `-EEXIST` + `ch.id` rule on a retried head
  write, removal of stripes `N-1..1` and then the head, with `N` from the caller's size), and the object storage type
  `rados` of `ObjectStorageFactory`, registered in every build (`SUPPORT_IS_DISABLED` without `USE_RADOS`).
  `ObjectStorageType::Rados` exists in every build; `plain` and `plain_rewritable` metadata are refused with it.
- Additions to the design, recorded in sections 4.2, 4.4 and 4.8: the stripe size of a namespace is recorded in the
  object `.ch.layout` and a disk with another one refuses to start (otherwise reads and size-based removals would use
  the wrong stripes); the setting `tenant` (default `default`) completes the namespace `<namespace_prefix>/<tenant>`
  of section 4.10; a timed out write (`-ETIMEDOUT` with `op_timeout_ms`) is retried up to 3 times, which is what makes
  the `ch.id` rule necessary; writes and removals use `LIBRADOS_OPERATION_FULL_TRY` and `-ENOSPC` / `-EDQUOT` map to
  `NOT_ENOUGH_SPACE`, `-ETIMEDOUT` to `SOCKET_TIMEOUT`, other errors to the new `RADOS_ERROR` (1501); `op_timeout_ms`
  is applied before `rados_connect` (also as `client_mount_timeout`). `P1R.8` keeps its tests and the pool usage poller.
- The read and write buffers of this item are synchronous, one stripe per request (`readBigAt` included);
  `P1R.6` replaces them by the asynchronous `ReadBufferFromRados` and `WriteBufferFromRados`. `getObjectMetadata`
  (`ch.size`, `ch.id` as the etag), `copyObject` (a streaming copy) and the key generator (`[a-z]{3}/[a-z]{29}`) are
  minimal; listing, profile events and throttlers stay with `P1R.7`.
- Section 4.9 is corrected: `supportsCache` stays `false`, because in `IObjectStorage` it means that the storage is a
  filesystem cache itself; with `true`, `system.disks` and `system.remote_data_paths` failed with `NOT_IMPLEMENTED`.
- Load-spike section 4, items 3 and 4: `SymbolIndex::reload` builds a new index when the number of loaded objects
  changed and publishes it to later `instance` calls; the old index is leaked on purpose, because callers keep
  references to it. `RadosAPI::refreshLoadedObjects` (`updatePHDRCache` and the reload) runs after the `dlopen` and
  after every connect, when `libceph-common` loads its plugins. The count of dynamic symbols taken from
  `DT_GNU_HASH` in `collectSymbolsFromProgramHeaders` was short by `symoffset`, which dropped 388 of the 894 defined
  symbols of librados on Reef, `rados_read` among them; fixed.
- Filesystem isolation (finding of `P1R.3`): the isolation keeps the library directories, the loader cache, and the
  directories of `ceph_conf` and of the keyring visible for every `rados` disk of the configuration (section 4.2).
- The stateless `rados` configuration (`tests/config/config.d/rados.xml`) has the disks `rados` and
  `rados_small_stripes` (1000-byte stripes, its own tenant) and their storage policies.

### Changes in `P1R.4` (verification of open librados items, 2026-12-06)

- All four open librados items verified against the `P1R.2` Reef 18.2.8 cluster with the in-tree harness
  `utils/rados-verify` (113 checks passed, 0 failed); the written result is section 8 of
  `design/clickhouse-on-ceph-load-spike.md`. No design change resulted; the notes "to be verified in P1R" of
  sections 4.6 and 4.7 and the verification table below are updated to the results.
- New facts for later items: a removal without `LIBRADOS_OPERATION_FULL_TRY` blocks on a full pool just like a
  write (section 4.7 stands as written); the OSD quota statistics lag a few seconds, so `P1R.8` should expect both
  `-EDQUOT` and `-ENOSPC` and transient overshoot; `rados_object_list_slice` requires pre-allocated output cursors
  and the batched `rados_object_list` idiom iterates a slice correctly (`P1R.7`); `rados_omap_get_next2` returns
  borrowed pointers valid only until `rados_omap_get_end` (`P1R.13`, `P1R.14`); `rados_aio_cancel` is present on
  Reef and cancels a blocked operation (`P1R.6`).

### Changes in `P1R.2` (Ceph in CI, 2026-12-05)

- Section 10: the Ceph test cluster is `clickhouse/ceph-single-host` (`ci/docker/integration/ceph`): one container with
  a monitor, a manager, one BlueStore OSD on a sparse file and a RADOS Gateway, bootstrapped by `start_ceph.sh` from
  the official `quay.io/ceph/ceph:v18.2.8` image (Reef, the minimum release; another release with the build argument
  `CEPH_IMAGE`). It creates the pools of section 4.3 (`clickhouse-data`, `clickhouse-meta`, one replica) and the
  `clickhouse-query` and `clickhouse-gc` users of section 4.10, with the same caps for now (`P1R.11` refines them).
- Written result for `quay.io/ceph/demo`: not maintained. Its newest tags (`latest-*-devel`) were pushed on
  2024-12-10 and `latest-reef` on 2024-12-02 (quay.io API, checked 2026-12-05); the `ceph-container` project no longer
  publishes it, while `quay.io/ceph/ceph` has Reef point releases up to `v18.2.8` (2026-03). MicroCeph needs snapd and
  `cephadm bootstrap` starts its daemons as containers of its own, so neither runs as a compose service.
- Integration tests: `add_instance(..., with_ceph=True)` (`docker_compose_ceph.yml`) mounts the cluster's `ceph.conf`
  and keyrings at `/etc/ceph`; `clickhouse/integration-test` has `librados2` for glibc builds with the `rados` disk.
  The cluster is ready in about 40-70 seconds and uses about 240 MiB.
- Stateless tests: the optional `rados` configuration (`tests/config/install.sh --rados`, `clickhouse-test --rados`,
  the job option `rados`) with `ci/jobs/scripts/functional_tests/setup_ceph.sh`; tests tagged `rados` run only there.
  The `rados` disk joins `tests/config/config.d/rados.xml` in `P1R.5`; the CI jobs (glibc release and ASan builds,
  the stateless-test image with the Ceph daemons or Docker) are `P3.3`.

### Changes in `P0.11` (performance baseline, 2026-12-06)

- Section 10 "Performance": the baseline exists in `design/perf-baseline/` (report, harness `run_baseline.sh`,
  raw results). It is the code of the fork base (`f13004719`) on `MergeTree` (local disk) and `ReplicatedMergeTree`
  on `s3` (MinIO, filesystem cache), measured in a 4-core, 16 GiB gVisor sandbox rather than on dedicated NVMe
  hardware; `P0.12` targets should be stated as ratios against it until the re-run on fixed hardware and on Ceph
  through RGW.
- Finding for the startup target: the server answers before its tables are loaded, and DDL in a database whose
  table of 10,000 parts is still loading waits for it (more than 5 minutes in the sandbox, the client's receive
  timeout); the report gives "ready", "all tables loaded" and the per-table load time separately.

### Changes in `P1R.3` (`RadosAPI` function table, 2026-12-05)

- Section 4.2 is implemented as: build option `ENABLE_RADOS` (default off, refused with `USE_MUSL`, `cmake/rados.cmake`)
  defining `USE_RADOS`; `RadosAPI` (`ObjectStorages/Rados/RadosAPI.*`) loads `librados.so.2` with `dlopen`, calls
  `updatePHDRCache`, never `dlclose`, and resolves a function table from the vendored C header
  (`contrib/librados-headers`), naming all missing symbols in one `CANNOT_DLSYM`. Builds without `USE_RADOS` throw
  `SUPPORT_IS_DISABLED`.
- `USE_RADOS` lifts the `dlopen` stub of `programs/main.cpp` and `programs/keeper/keeper_main.cpp`; every other build keeps it.
- `ObjectStorageType::Rados` is not added yet (`P1R.5`); `radosLibraryVersion` is the probe that loads librados in the server.
- Finding: `programs/server/config.xml` enables `filesystem_isolation` (`best_effort`), and the isolated server cannot `dlopen` librados
  (`CANNOT_DLOPEN`, `ENOENT`) unless the library directory is listed in `filesystem_isolation_paths`. The `rados` disk needs the library
  directory, the Ceph plugin directory and the directory of `ceph.conf` there; the sample configuration says so.
- Tested against the distribution `librados2` 18.2.7+ds-1+deb13u1 (Reef), x86_64, glibc; `rados_version` reports the API version 3.0.0.
- Requirements of the `P1R.1` result, section 4: item 1 (glibc only) by `ENABLE_RADOS`; item 2 (`updatePHDRCache`, no `dlclose`, no
  `RTLD_DEEPBIND`) by `RadosAPI`; item 3 (`SymbolIndex` after a late load) and item 4 (objects loaded after connect) are moved to `P1R.5`,
  where the first connect exists; item 5 (`noexcept` callbacks) is the rule in `RadosAPI.h`, enforced when `P1R.5`/`P1R.6` add callbacks;
  item 6: comments amended in `CMakeLists.txt` and `base/base/phdr_cache.h`; `cxa_thread_atexit.cpp` is in the `contrib/llvm-project`
  submodule and is not edited (its ignoring of the library handle is acceptable, load-spike section 3).

### Changes in `P1R.1` follow-up (decision D1 recorded, 2026-12-04)

- Section 12: D1 is recorded as decided by the owner on 2026-12-04: in-process C API, `rados` disk only in a separate
  `-DUSE_MUSL=OFF` glibc build; the default musl binary uses Ceph through RGW S3; no sidecar.
- Section 4.2: the build matrix says the `rados` disk is supported only in `-DUSE_MUSL=OFF` builds, and that CI needs
  a glibc release and a glibc ASan build for it (`P1R.2`, `P3.3`). The sidecar fallback of the risk table (R1) is
  no longer the plan.
- The export list of a full `-DUSE_MUSL=OFF` `clickhouse` binary is compared with the harness in
  `design/clickhouse-on-ceph-load-spike.md` section 6: the allocator exports match the harness, but the real binary
  overrides `dlopen` with a stub, so builds with the `rados` disk must disable it (section 4.2, `P1R.3`). The aarch64
  run is still open (section 7 there).

### Changes in `P1R.1` (librados load-time spike, 2026-12-04)

- Section 4.2: the default Linux build is static musl and cannot `dlopen`; `rados` needs a `-DUSE_MUSL=OFF` build.
- Section 4.2: a glibc build exports `malloc`, so librados shares ClickHouse's allocator and its memory is counted.
- Section 4.2: added the `noexcept` rule for functions handed to librados, the `SymbolIndex` and plugin-loading
  requirements, and the measured load-time results. Section 12: D1 needs an owner decision about the build.
- Full result: `design/clickhouse-on-ceph-load-spike.md`.

### Changes in `P1.3` (catalog schema library, 2026-12-04)

- No change to the design or the frozen protocol. The byte encodings that protocol section 4.3 rule 4 delegated to
  `P1.3` are defined in appendix A of `design/clickhouse-on-ceph-protocol.md` and implemented in
  `src/Storages/MergeTree/SharedCatalog/CatalogPaths.*` (Keeper paths of the frozen layout, sequential names with
  the sequence number parsed, never string order) and `CatalogLogEntry.*` (group headers, part nodes, the
  `parts/<u>` record; format version first, fail closed on an unsupported version). Compact encodings (unsigned
  varints, length-prefixed strings, 16-byte UUIDs, manifest blobset instead of the manifest key) keep a part node at
  about 120 bytes plus variable parts, inside the 400–500 bytes estimate of section 5.3. The debug system table
  `system.scmt_catalog_format_check` verifies serialization from SQL; the full commit round trip is covered by
  `P1.9` tests.

### Changes in `P0.4` (protocol model, part 3, 2026-12-02)

- The model (`utils/scmt-model`) now covers every write of the protocol specification: also leader elections with
  their fences, GC rounds with the generation, latch, clock, and regression check, the node registry, merge
  assignments, `M-BOOTSTRAP`, the table lifecycle, `M-DEDUP-CLEANUP`, `M-BUCKET-MAP`, and operations across tables and
  Keeper clusters. In its bounded configurations every invariant of section 10 holds under all 14 adversaries listed
  there, adversary 5 (Keeper restored from an older snapshot) with the runbook rule. The Keeper writes of the
  implementation (the node registry) map to actions of the model.
- `M-OP-PIN` checks that the source table's log exists (5.7, 5.12; protocol specification 9.2, 11.4). Without it a
  lagging node could pin a table after the purge removed the log, escape the purge's abandonment of operations, and
  take parts whose blobs the purge deletes. This adds a check; nothing is relaxed.
- Keeper restored to a point after the last `gc_generation` bump (5.6; protocol specification 14): the model shows
  that the orphan scan deletes data written after the restore point unless the operator sets the GC latch in the
  restored Keeper before GC starts (runbook, `P6.3`) or `P1.16` adds a defence that detects the restore; a restore
  point before the last bump is safe as designed.
- Protocol specification 3.6: after a re-issued commit of the P1 interim path fails on `SCHED-FENCE`, a committing
  blobset that is still `writing` means "not applied"; 11.2: the leader's check names its candidate by path, never
  another candidate of the same process.

### Changes in `P0.3` (protocol model, part 2, 2026-12-02)

- The model (`utils/scmt-model`) now covers the blobset state machine and R1–R3 under GC, GC steps 1–4, the GC
  horizon protocol, snapshots and log truncation, reader registration and the serving gate, and the multi-step
  operations with in-place backups and restores. In its bounded configurations the invariants of section 10 hold for
  these writes under adversaries 3, 7, 8, 9, 11, 12, and 13 (part 1 covers 1, 2, 4, and 10); 5, 6, and 14 are
  `P0.4`'s. No change to the Keeper layout, to a check, or to the horizon rule.
- Protocol specification 9.5: `M-OP-FINISH` gets its failure handling. GC may abandon an operation after its final
  commit and remove its batches and record before the owner finishes; the owner then reads the record and stops,
  instead of reporting a violation.
- Protocol specification 14: operation pins do not need to hold the log back (5.7, 5.8). The model checks both the
  rule as written and the rule without the operations; the specification keeps them in the bound for now, and leaving
  them out (together with the same-value `set` of `snapshot` in `M-OP-PIN`) is a permitted simplification.
- Plan: `P0.4` also takes the writes that the model does not cover yet (node registry, leader election and fencing,
  merge assignments, `M-BOOTSTRAP`, the GC latch, generation, and clock, the table lifecycle, `M-DEDUP-CLEANUP`,
  `M-ATTACH-COPY`, `M-OP-DONE`, `M-BUCKET-MAP`).

### Changes in `P1.1` (engine skeleton, 2026-12-02)

- `StorageSharedCatalogMergeTree` (`src/Storages/MergeTree/StorageSharedCatalogMergeTree.{h,cpp}`) derives from `MergeTreeData`;
  the engines `SharedCatalog{,Replacing,Aggregating,Summing,Coalescing,Graphite,Collapsing,VersionedCollapsing}MergeTree`
  are registered with `supports_schema_inference`. Only the extended syntax is accepted; the engine takes no arguments of
  its own (the catalog root comes from the server configuration, a later item).
- Rejected: a storage policy with several volumes, `FREEZE` and `UNFREEZE`, `UNIQUE KEY`, transactions
  (`supportsTransactions` is false). Everything that needs the catalog throws `NOT_IMPLEMENTED` until its work item lands.
- Engine settings added to `MergeTreeSettings`, defaults chosen here (the protocol fixes no values): `bucket_count` (16, a
  power of two, checked at `CREATE`), `orphan_grace` (24 hours), `blobset_owner_timeout` (10 minutes),
  `session_loss_query_grace` (30 seconds).

### Changes in `P0.8` (fault-injection test plan, 2026-12-02)

- New document `design/fault-injection-test-plan.md`: fault classes (before, after = applied with the response lost, late, crash, pause), failpoints between blob write, manifest write, and commit, for GC, multi-step operations, and supporting writes, Keeper and object-store fault paths. No change to the protocol; §10 "Fault injection" is now backed by it.

### Changes in `P0.5` (block number audit, 2026-12-01)

- `MergeTreePartInfo::MAX_BLOCK_NUMBER` raised to the `Int64` maximum; part names parse a 64-bit mutation version;
  `ReplicatedMergeTree` keeps the 32-bit value in its replication log (5.4).
- New audit document `design/max-block-number-audit.md`: no code in the reused paths breaks with `2 · seq` and
  `2P + 1`, so D10 needs no alternative numbering. The engine must not use
  `MergeTreePartInfo::areAllBlockNumbersCovered`, which requires adjacent numbers.

### Changes from revision 7

From the Keeper capacity prototype (`P0.9`, `design/keeper-capacity/report.md`):

- Keeper memory per active part is about 2.2 KB, not 1–1.5 KB; per-table and per-reader sizes measured (6).
- The default `reader_position_update_interval` is 60 s instead of 30 s, by the rule of protocol specification
  10.4.1.

### Changes from revision 6

- `readers/*` write rate (`P0.7`): the position nodes stay per table (5.9); each node writes them in one batched
  `multi` per interval (default 30 s, since revision 8 60 s; jittered, only changed tables), with immediate writes for `ALTER` and bucket-map
  epoch changes. Per-node aggregation rejected (protocol specification 10.4.1).

From the protocol specification (`design/clickhouse-on-ceph-protocol.md`, work item `P0.1`); its section 13 gives the
reason for each item:

- Keeper layout frozen, with `gc/clock`, `gc/latch`, the leader candidates of section 5.16,
  `nodes/<node_id>/attempts/<blobset_uuid>`, `backups/<backup_id>/batches/<k>`, `ops/<op_id>/batches/<k>`, and
  `tables/<uuid>/dropped` added; the logical versions are the Keeper data versions of their nodes (5.2).
- Part records are consumed with expected version 0 and detached with a `set` expecting version 0, so a merge can no
  longer consume a part detached concurrently; `DROP PART` of a part merged meanwhile raises an exception instead of
  dropping the merged part (5.5).
- Group types `CREATE_TABLE` (always the entry at sequence number 0), `KILL_MUTATION`, and `DROP_DETACHED`; a
  `commit_id` in every header for resolving unknown outcomes (5.4).
- The owner abandons its own attempt when its commit fails definitively; GC finds attempts through the per-node
  attempt index instead of listing all blobsets; GC `multi`s are also fenced by the round's `gc_generation` version and
  the absence of the latch (5.6, 5.16).
- Multi-step operations record their reference batches, and in-place backups their references, so that GC can release
  them; the final commit sets the operation to `committed`; copies across Keeper clusters commit on the target
  without the operation's guard (5.7).
- The GC horizon includes GC's own applied position, and GC applies the log up to the horizon before advancing it;
  re-registration after a session loss uses the starting node's `multi`, with a new reader ID (5.9).
- Insert blocks above `max_parts_per_commit` are split into commits with their own blobsets (5.5); range drops clear
  the dedup hashes of the dropped partitions (5.11); `DROP TABLE` / `UNDROP TABLE` state tagged with the database log
  entry, and an ordered purge (5.12).
- `MUTATION` checks the `metadata` version it was validated against (9.1); the conversion commands of a
  layout-changing `ALTER` are part of its `ALTER_METADATA` group (9.2).
- Keeper time is the clock of the Keeper server that received the request; it is used only for hygiene (5.6).
- Dedup nodes name the blobset and part that committed them, and their partition node is created in the insert's
  `multi` (5.11); `gc_state` is named per catalog root by configuration, not by `cluster_id` (5.6, 5.15).

After the review of the specification (its section 15):

- In every commit the one-shot guard (the committing blobset's versioned `set`, the consumed record's versioned
  `remove` or `set`, the first version bump) comes first, and every `multi` has a defined resolution of an unknown
  outcome; otherwise a re-issued `MUTATION` could be committed twice (5.5).
- Owners are identified by node ID, incarnation, and a process ID chosen at every start; a process abandons its own
  untracked attempts, and an owner never moves an attempt to a new blobset while the old one is `writing` (5.6).
- `gc/released/<release_id>` hands blobsets released by operations and backups to GC (5.2, 5.6, 5.7).
- A live owner can abandon its own operation; restores and copies across Keeper clusters are guarded by operation
  records in the target table; the operation pin also does a same-value `set` of the `snapshot` pointer (5.7, 5.14).
- `DETACH`, `ATTACH` / `REPLACE PARTITION FROM`, and `BACKUP` are refused while patches are unapplied, and `DETACH`
  bumps the patch fences; the patch-merge predicate counts pending mutation versions (9.3).
- Revision 6 is kept, not relaxed, where the first draft of the specification had relaxed it: the merge commits of the
  P1 interim path stay fenced by the scheduler election (5.16), and committed operations pin until their record is
  removed (5.7).
- "Removed below `H`" is defined as "removed by a group that ends at or before `H`": the same reader guarantee, stated
  for positions that are group ends, so that the last removal of an idle table is freed (5.6, 5.9).

### Changes from revision 5

Gaps found while writing the project plan:

- Meta store interface `ICatalogMetaStore` with RADOS, S3, and `local_blob_storage` implementations; one `rados` disk
  spans the data and meta pools; write-once keys replace compare-and-set on S3 (4.3, 4.8, 5.15).
- Leader elections for GC and the scheduler, with fencing of leader `multi`s and eligibility rules for clusters
  without merge nodes (5.16, 5.6, 8.1).
- P1 interim in-process merge path, replaced in P2 without changing the commit protocol (8.1).
- Phase plan: multi-step framework in P1, its users in P5; `DROP PART` in P1, `DETACH PART` in P5; allow-list rules
  for P1, P2, P5 exits; P3 depends on P2; P5 global snapshot reads depend on P4; minimal system tables pulled into P1
  and P2; P6 depends on all (11).
- Deduplication hash per bucket part, consistent with `ReplicatedMergeTree` block IDs (5.11).
- Test harness: new `--replace-merge-tree-engine` option and `no-scmt` tag; the `--shared-catalog` options and tags
  belong to Cloud's unrelated shared catalog and are not used (3).
- Corrections: `MAX_BLOCK_NUMBER` is a `UInt32` constant equal to `Int32` max, with uses in
  `ReplicatedMergeTreeQueue.cpp` and `DistributedMergePredicate.h` added (5.4); four head xattrs (4.4); P1 → P1R in
  4.2; the `libradosstriper` sentence moved out of the stripes bullet (4.4); Keeper sizing lists per-table and
  per-node items (6); engine source directory named (3).
- Not changed: `ObjectStorageRouter` does exist in `src/Disks/DiskObjectStorage/Replication/` (a gap reported while
  planning was mistaken).

### Changes from revision 4

- Starting and re-registering nodes and operations pin at `max(applied, gc_horizon)` and serve nothing until they
  have applied the log up to the pin; the false claim that snapshots are above the horizon is removed (5.8, 5.9).
- Registration and log truncation both do versioned `set`s of the `snapshot` pointer, so "the log above `S` cannot be
  truncated" now holds; GC calls `sync` before listing readers for truncation (5.8).
- Multi-step operations pin through persistent `ops/<op_id>` records included in the horizon computation, so a
  session blip no longer kills them; blobsets are referenced once per operation, with `CREATE_IF_NOT_EXISTS` on
  retries (5.7, 5.9).
- Manifests belong to their blobset (`manifests/<blobset_uuid>/<part_uuid>`), are journaled, and are deleted only
  with it, so backups and operations keep their manifests; this also makes manifests and journals attributable in
  the orphan scan (5.3, 5.6).
- Patch versions: block numbers and mutation versions are `2 · seq`, and a lightweight update at `P` writes version
  `2P + 1`, known before commit, matching how `buildPatchPartIndex` writes `_data_version`; patch fence lifecycle;
  patch merges check the base partition's fence (5.4, 9.3, D10).
- Stub statement: `supports_schema_inference`, local metadata cache, dependency substitution at startup and
  re-registration after `ALTER`, startup without Keeper, `CREATE` replay keyed by UUID, `BACKUP` / `RESTORE` of the
  database (5.12).
- Sections 1–4: `updatePHDRCache` after `dlopen` and no `dlclose`; buffers released on ClickHouse threads; load-time
  risks tested first in P1R; `-EEXIST` with matching `ch.id` on retried head writes; removals with
  `LIBRADOS_OPERATION_FULL_TRY`; stripe count from the caller's size; leak of failed-write stripes accepted for
  `local` metadata; `copyObject`; GC keyring present on all merge nodes; test harness substitutes `SharedMergeTree`
  today (3, 4.2, 4.4, 4.7, 4.9, 4.10).
- Minor: jitter on registration; GC asserts a monotonic horizon; `alter_sync = 2` waits on applied positions;
  constraints allow-listed as metadata-only; heartbeat age in Keeper time; monotonic `gc_generation` write and
  snapshot-position check for Keeper regression; P0 exit criteria name all decisions.

### Changes from revision 3

- R3 replaced by a Keeper-enforced rule: GC leaves `committed` / `writing` only in a `multi` that removes the `refs`
  container, which fails with `ZNOTEMPTY` if a reference exists, and makes later reference creation fail with
  `ZNONODE` (5.6).
- Multi-step operations redesigned: pin through the GC horizon protocol, reference source blobsets without checking
  source records (so concurrent merges do not break them), every `multi` checks the operation version, so a zombie
  owner cannot commit after abandonment (5.7).
- GC horizon protocol: GC and registering readers serialize on versioned `set`s of `gc_horizon`; safety of readers
  and operations no longer depends on timing, and the safety argument says so (5.6, 5.9).
- `layout_version` and `mutation_fence` nodes added; fences have an explicit absent/present state from the log,
  are checked with `CHECK_NOT_EXISTS` or versioned `check`, and are never deleted (5.2, 5.5).
- Part-level drops and `DETACH PART` check fences without bumping them; every commit that consumes parts checks
  fences (5.5).
- Truncation detection: `truncated_below` in the `snapshot` pointer is set before log deletion, nodes watch the
  pointer, starting nodes register against the snapshot version; applied positions moved from `nodes/*` to
  per-table `readers/*` (5.4, 5.8, 5.9).
- `ALTER` bypasses `DatabaseReplicated` (added to `shouldReplicateQuery` exemptions); the database stores a stub
  statement that never changes, so digests stay valid; `SHOW CREATE TABLE` composed from storage metadata
  (5.12, 9.2).
- Lightweight updates check `mutation_fence` and range fences; range drops cover patch partitions (9.3).
- Also: per-bucket snapshot caveats (no parallel replicas inside a bucket, read-your-writes through the initiator,
  partly visible multi-bucket blocks) (5.10); ClickHouse Keeper dependency of log groups stated (5.4).

### Items to be verified (consolidated)

| Item | Section | When |
|------|---------|------|
| Load-time behaviour of `librados.so.2` (static TLS, tcmalloc, exported `malloc`, unwinding) | 4.2 | done in `P1R.1` on x86_64; aarch64 open |
| `rados_aio_cancel` availability | 4.2 | done in `P1R.4`: present and cancels a blocked operation on Reef 18.2.8 |
| `rados_object_list_slice` with `LIBRADOS_ALL_NSPACES` | 4.6 | done in `P1R.4`: slicing honours `LIBRADOS_ALL_NSPACES` |
| `LIBRADOS_OPERATION_FULL_TRY` on writes and removals | 4.7 | done in `P1R.4`: writes fail fast with `-EDQUOT`, removals succeed on a full pool and block without the flag |
| Omap C API symbols (`omap_set2`, `omap_get_vals2`, `omap_get_vals_by_keys2`, `omap_cmp`) on the minimum release | 5.3, 5.15 | done in `P1R.4`: all present and working on Reef 18.2.8 |
| MinIO honours `If-None-Match` on `PutObject` | 5.15 | P1 |
| `quay.io/ceph/demo` maintenance status | 10 | done in `P1R.2`: not maintained (last tags 2024-12-10), not used |
| Keeper memory and operations per second at the target part count | 6 | P0 (synthetic), P1 |
| What the existing test tags exclude | 3 | done in `P1.2` / `P1.23`: `no-scmt` excludes incompatible tests, `shared_merge_tree` / `no-shared-or-replicated-merge-tree` remain unchanged, and `tests/scmt_allowlist.txt` tracks `2,873` categorized entries (`871` `non-goal`, `2,002` scheduled) |

### Open items for P0

- Write rate of `readers/*` updates on deployments with many tables: decided by `P0.7` (per-table nodes, per-node
  batched writes every 60 s, change-only; protocol specification section 10.4.1); `P1.25` re-measures the capacity behind the interval.
- Confirm that Keeper `sync` is linearizable (it appears to go through Raft in `KeeperStateMachine.cpp`).
- Closed by `P0.5`: no path the engine reuses assumes consecutive numbers or that every number is an inserted
  block in a way that `2 · seq` and `2P + 1` break (`design/max-block-number-audit.md`).
- Found while writing the protocol specification (its section 14): Keeper's `int32` `cversion` wraps on busy parents
  (`P0.6`); a Keeper restored to a point inside the last GC round (closed by `P1.16` with tombstones, except for a blobset
  that was `writing` at the restore point and was committed after it: closed by the commit records, section 5.6); whether operation pins need to hold the log back (answered by `P0.3`: they do not; the
  rule stays as written until a decision to simplify it); the size of the final commit of a large
  `REPLACE PARTITION FROM` (`P0.9`); backups and restores of partitions with patch parts (`P5.5`: they stay refused).

### Changes from revision 2

- One log node per added part; a commit is a group of consecutive log nodes; block numbers are the part nodes'
  sequence numbers, unique per table (5.4).
- No log epochs: the Keeper sequence counter is 64-bit in this tree; `MAX_BLOCK_NUMBER` audit added to P0;
  sequence numbers parsed, never sorted as strings (5.4).
- Log tailing with an `exists` watch on the next node instead of a child watch (5.4).
- Fence and layout versions are derived from the applied log state, never read from Keeper; fence lifecycle defined
  (5.5, 8.2).
- Inserts are atomic per insert block, as today, with a cap on parts per commit; `max_partitions_per_insert_block`
  counts user partitions; failed layout checks are retryable errors (5.5).
- Part-level drops (TTL, `DROP PART`) no longer bump fences (5.5).
- Blobset state machine written out; owner liveness by per-node heartbeat and incarnation, not by session or reader
  nodes; one blobset per commit; reference rules R1–R3; manifests journaled (5.6).
- Orphan scan: `sync` before checks, two-phase deletion, fail-closed latch, Keeper regression detection with
  `cluster_id` and `gc_generation` (5.6).
- Multi-step operations for `ATTACH`/`REPLACE PARTITION FROM` and backup (5.7, 5.14).
- Durable truth: validated, incremental per-partition snapshots with a pending-removal list; log retention bounded
  by snapshots and node applied positions, not by query pins (5.8).
- Merge nodes need no reader positions; grace periods documented as hygiene, not safety (5.9).
- Read consistency: per-bucket snapshot by default, global snapshot reads deferred to P5 with the multi-version part
  set they require (5.10).
- `ALTER` authority moved to the catalog log, idempotent with `Replicated` DDL entries, fail-closed classification
  (9.2). Lightweight update conflict rule (9.3).
- Keeper sizing corrected to ~1–1.5 KB per part (6). Sharing limited to one Keeper cluster and one tenant;
  namespaces per tenant, recorded in manifests (4.10, 5.6).
- Omap manifest kept (D6) with large small-files moved to the payload, `h` key written last, paginated reads, and a
  manifest conformance suite (5.3).
- librados corrections: timeouts set before `rados_connect`; `LIBRADOS_OPERATION_FULL_TRY` for full-pool errors;
  pool used ratio from quota or cluster stats; etag from an object ID xattr instead of a version API; slice listing
  across namespaces to be verified (4.6, 4.7, 4.9).
- Partition IDs computed with `MergeTreePartition`, since tuple IDs are dash-joined only for integral components
  (7.1). `MetadataStorageFromKeeper` noted as absent from the tree (3). Manifest content adds `partition.dat`,
  `uuid.txt` (5.3).

### Changes from revision 1

- Merge commits no longer check a version that inserts bump.
- Block numbers assigned at commit; no in-flight numbers.
- The bucket is part of the partition ID.
- Time-based orphan deletion replaced by blobset intents with versioned state transitions.
- Blob sharing handled by blobset references.
- A totally ordered catalog log defines catalog versions; reader positions published before loading.
- `dlopen` build matrix, allocator, thread, and cancellation rules.
- Default `bucket_count` lowered from 256 to 16.
- Manifests carry all small part files; part storage at `IDataPartStorage` level.
- Separate replicated meta pool; data pool written only with `rados_write_full`, usable with erasure coding.
- Tombstones for range drops; metadata and layout versions in commits; DDL through `Replicated` databases;
  pool-wide orphan scan; librados timeouts; mandatory rebalance preparation; persistent leases; dedup window;
  security, quotas, backup, system tables, verification sections.
- Phase plan: protocol P0 first; catalog on S3/MinIO with RADOS as a parallel track; merge nodes as a server role;
  mutation and `ALTER` fences in the merge-service phase; logical-range baseline before physical buckets.

### Changes in `P1R.8` (pool headroom and cancelled rollback, 2026-12-07)

- The writable disk samples pool usage every five seconds. The MergeTree insert path checks the selected
  disk before creating its part, without making a synchronous monitor call or limiting merges and removals.
  A positive `op_timeout_ms` is required so that an unreachable cluster cannot indefinitely block requests.
- Only rollback of unpublished keys from a cancelled query is deferred. The RADOS disk's bounded cleanup
  queue does not block the cancelling thread on Ceph. Ordinary removals remain synchronous. Queue saturation
  and cleanup failures are logged, and any remaining orphans are subject to the existing orphan policy.
