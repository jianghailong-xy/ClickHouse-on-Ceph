# ClickHouse on Ceph

This repository is a fork of [ClickHouse](https://github.com/ClickHouse/ClickHouse) that adds native Ceph storage (a `rados` disk through `librados`), elastic shards, and merges on dedicated nodes, built around a shared-data table engine, `SharedCatalogMergeTree`. **It is in development and is not ready for production.** The official ClickHouse packages and install command do not include these changes; to use them, build this repository.

IDs such as `P3.1` name work items of the [project plan](design/clickhouse-on-ceph-plan.md#3-work-breakdown).

Contents: [Goals](#goals) · [Architecture](#architecture) · [Status](#status) ·
[Building](#building-with-the-rados-disk) · [Preparing Ceph](#preparing-ceph) ·
[Configuring a `rados` disk](#configuring-a-rados-disk) · [Using `SharedCatalogMergeTree`](#using-sharedcatalogmergetree) ·
[Deploying merge workers](#deploying-merge-workers) · [`SYSTEM` statements](#server-setting-and-system-statements) · [Operations](#operations-and-status-checks) ·
[Known limits](#known-limits) · [Testing](#testing) · [Benchmarks](#benchmarks) · [Design documents](#design-documents)

## Goals

The fork has three goals:

* **Native Ceph storage**: a `rados` disk that reads and writes Ceph pools through `librados`, without the RADOS Gateway.
* **Elastic shards**: changing the number of shards without copying data.
* **Merges on dedicated nodes**: merges and mutations run on merge workers that scale separately from query nodes.

They meet in the `SharedCatalogMergeTree` engine: one copy of the data in Ceph, shared by all servers and reached through `librados`, and the list of parts (the catalog) in ClickHouse Keeper.

## Architecture

The diagram shows the system as it is to be delivered: every server reaches Ceph directly through `librados` (the
`rados` disk). **The delivered system needs no S3 service**: no RADOS Gateway, no MinIO, and no `s3` disk. Solid
boxes and arrows work today; dashed ones are designed but not implemented yet. The [status table](#status) has the
details.

```mermaid
flowchart LR
    clients(["Clients"])

    subgraph compute["Query and insert nodes"]
        qn["Query / insert nodes<br/>SharedCatalogMergeTree,<br/>no local copy of the data;<br/>query: read, insert: write"]
    end

    subgraph workers["Merge workers"]
        direction TB
        mw["Merge workers<br/>role merge_worker,<br/>no client ports;<br/>read, write"]
        gcl["GC leader<br/>(elected among the servers<br/>with the GC keyring);<br/>the only role that deletes"]
    end

    subgraph ceph["Ceph cluster: librados, no S3"]
        direction TB
        meta[("meta pool<br/>manifests, blobset journals,<br/>snapshots, GC state")]
        data[("data pool<br/>part data")]
    end

    subgraph keeper["ClickHouse Keeper"]
        direction TB
        cat["Shared catalog<br/>catalog log, blobsets,<br/>references, bucket map"]
        mq["Merge queue, leases"]
    end

    subgraph legend["Legend"]
        direction TB
        now["Solid box or arrow:<br/>works today"]
        later["Dashed box or arrow:<br/>planned"]
    end

    clients --> qn
    qn --> ceph
    gcl --> ceph
    mw --> ceph
    qn --> cat
    gcl --> cat
    mw --> cat
    mw --> mq
    %% Invisible link: places the GC leader beside the merge workers, so that no arrow crosses a box.
    mw ~~~ gcl

    classDef planned stroke-dasharray: 6 4
    class later planned
```

**Nodes and data.** Clients connect to the query and insert nodes. Every node of a table reads and writes the same
single copy of its data in Ceph; there are no replicas of parts and no zero-copy replication. Which parts the table
has is decided only by the shared catalog in ClickHouse Keeper: an append-only catalog log of the parts that were
added and removed, the blobsets that own the data objects, and the references from parts to blobsets. The catalog log
and its commits stay in Keeper, not in Ceph.

**Ceph pools.** The data pool (replicated or erasure-coded) holds the part files. The meta pool (replicated) holds
what the catalog keeps next to the data: the part manifests, the blobset journals, the catalog snapshots, and the GC
state. Every server reaches these objects itself through `librados`, so the delivered system has no gateway between
the servers and the pools. What a server may do depends on its role, each with its own cephx user: query nodes only
read; insert nodes and merge workers read and write new objects; only the GC leader deletes. The
[design](design/clickhouse-on-ceph.md#43-pools) describes the pools in sections 4.3, 5.3 and 5.15, and the roles in
[section 4.10](design/clickhouse-on-ceph.md#410-security).

**What runs today.** `SharedCatalogMergeTree` runs on a `rados` disk: part data is in the data pool, and manifests, journals,
and snapshots are in the meta pool, without any S3 service. The GC leader has a cephx user of its own. The engine also runs on `s3` disks (the
RADOS Gateway in front of Ceph, MinIO, or another S3-compatible store) and on `local_blob_storage` disks, on which the
catalog was built and tested first; they stay available as an option and for tests. A `rados` disk needs the
[glibc build](#building-with-the-rados-disk): the default musl build cannot load `librados`, so the delivered system runs on
the glibc build. Plan item `P6.7` proves that the whole engine runs on a Ceph cluster without any S3 service.

**Insert and select.** An insert first writes its data objects, then commits the new parts to the catalog in one
Keeper transaction; until the commit, no reader sees them. A select reads the part list from the node's copy of the
catalog, which follows the catalog log, and then reads the part data from shared storage.

**Garbage collection.** One node, elected as the GC leader, finds blobsets that no part references any more and
blobsets of writes that were abandoned, and deletes their objects. `SYSTEM SCMT GC` runs one round on demand. On a
`rados` disk the GC leader is elected among the servers that have the [GC keyring](#garbage-collection-user), so put that file only on
merge workers. On other disks it is elected among all servers that serve the catalog, query nodes
included, unless a server sets `shared_catalog.gc_leader_eligible` to `0`. A GC-leader-eligible server holds its
catalog node until shutdown once started, and starts it at startup when the catalog root already exists in Keeper, so
GC keeps running after the last table is dropped and after a restart without tables.

**Merges.** With `merges_executor = 'service'`, dedicated `merge_worker` nodes elect a per-table scheduler leader
(`T/leaders/scheduler`), write merge assignments to `T/merges/queue`, and claim and execute merges (including
`OPTIMIZE`) with heartbeat leases, committing merged parts through the catalog (`REPLACE_PARTS`); query nodes neither
schedule nor execute merges. With `merges_executor = 'local'` (the default), the same scheduler and worker code runs
in-process on the elected query node (`shared_catalog.scheduler_eligible`). See [Deploying merge workers](#deploying-merge-workers).

**Elastic shards.** A table with a sharding key (`SETTINGS sharding_key = 'user_id'`) is divided by the hash of this key
into 256 ranges, called buckets. The data itself is not divided: a part has rows of all buckets, and a bucket is only a
condition on the rows that a node reads. The bucket map in the catalog says which shard reads which buckets
(`system.bucket_map`). A query can already read some of the buckets (`scmt_read_buckets`). Dividing a query between the
shards of the map, and rebalancing, are planned, so the diagram shows no shards: every node reads whole tables.

The steps of an insert, a select, and a garbage collection round. Shared storage is the Ceph pools in the delivered
system; today, these steps work on an `s3` or `local_blob_storage` disk:

```mermaid
sequenceDiagram
    participant C as Client
    participant N as Query / insert node
    participant K as ClickHouse Keeper (catalog)
    participant O as Shared storage
    participant G as GC leader

    C->>N: INSERT
    N->>K: create the blobset of this write (state "writing")
    N->>O: write the data objects and the part manifest
    N->>K: commit in one transaction: add parts to the catalog log, reference the blobset
    N-->>C: OK (the new parts are now visible to every node)

    C->>N: SELECT
    K-->>N: catalog log entries (the node keeps its copy up to date)
    N->>O: read the data of the parts in the catalog
    N-->>C: result

    G->>K: find blobsets without references, or of abandoned writes
    G->>K: mark them "deleting" (fails if a reference exists)
    G->>O: delete their objects
    G->>K: remove the blobsets
```

The [design](design/clickhouse-on-ceph.md) describes the architecture in sections 2 (overview), 4 (RADOS storage), 5 (catalog,
log, blobsets and garbage collection), 7 (buckets and shards) and 8 (merge service).

## Status

**The project is in development and is not ready for production.** Status as of 2026-12-31:

| Area | Works now | Planned |
|------|-----------|---------|
| `rados` disk | `SharedCatalogMergeTree` tables (one shared copy); `MergeTree` and `ReplicatedMergeTree` tables (each replica keeps a full copy); a separate cephx user for garbage collection | — |
| `SharedCatalogMergeTree` on `rados`, `s3` and `local_blob_storage` disks | `CREATE`, `INSERT`, `SELECT`, in-process and worker merges (`merges_executor = 'local'` / `'service'`) and `OPTIMIZE`, `SYSTEM STOP/START [TTL] MERGES`, catalog-index `parts_to_delay_insert` / `parts_to_throw_insert`, `TRUNCATE`, `DROP PARTITION`, `DROP PART`, `DROP` and `UNDROP TABLE`, `Replicated` databases, TTL, mutations (`ALTER ... UPDATE / DELETE / MATERIALIZE`, lightweight `DELETE`, `KILL MUTATION`), lightweight `UPDATE`, `ALTER` of columns, indexes, settings and comments, `BACKUP` and `RESTORE`, garbage collection | catalog snapshots, `ATTACH` and `DETACH PARTITION` |
| Merge workers | `merge_worker` server role, merge queue, scheduler, and heartbeat leases (`merges_executor = 'service'`) | — |
| Elastic shards | The sharding key of a table (`sharding_key`), the bucket map (`system.bucket_map`), reads of some of the buckets (`scmt_read_buckets`) | Dividing a query between the shards, rebalancing |

## Building with the `rados` disk

The default Linux build is a static musl binary, which cannot load `librados`, so the `rados` disk is off by default and needs a glibc build. With the [usual prerequisites](docs/resources/develop-contribute/build/build.mdx) and submodules in place:

```bash
cmake -S . -B build -G Ninja -DENABLE_RADOS=1 -DUSE_MUSL=OFF
ninja -C build clickhouse
```

| Build | `rados` disk |
|-------|--------------|
| Linux x86_64, glibc | Supported, tested with Ceph Reef (18.2) |
| Linux aarch64, glibc | Can be configured, but loading `librados` is not tested yet |
| MemorySanitizer, ThreadSanitizer | Not supported |
| musl (the default), macOS, FreeBSD | Not supported; such a build can reach Ceph only through the RADOS Gateway with an `s3` disk, which the delivered system does not use |

`librados` is not linked in. The server loads `librados.so.2` (package `librados2` on Debian and Ubuntu) at run time, so install it on every server in a standard library directory; the server clears `LD_LIBRARY_PATH`. `s3` and `local_blob_storage` disks need none of this and work in the default build. The delivered system, where `SharedCatalogMergeTree` runs on a `rados` disk, needs the glibc build on every server.

## Preparing Ceph

A `rados` disk needs a data pool, a meta pool (for `SharedCatalogMergeTree`), and a cephx user. As a Ceph administrator:

```bash
ceph osd pool create clickhouse-data      # replicated; `ceph osd pool create clickhouse-data erasure` also works
ceph osd pool create clickhouse-meta      # must be replicated: it uses omap
ceph osd pool application enable clickhouse-data rados
ceph osd pool application enable clickhouse-meta rados

umask 077
ceph auth get-or-create client.clickhouse mon 'allow r' \
  osd 'allow rw pool=clickhouse-data namespace="default", allow rw pool=clickhouse-meta namespace="default"' \
  -o /etc/ceph/ceph.client.clickhouse.keyring
ceph auth get-or-create client.clickhouse-gc mon 'allow r' \
  osd 'allow rw pool=clickhouse-data, allow rw pool=clickhouse-meta' \
  -o /etc/ceph/ceph.client.clickhouse-gc.keyring
```

The namespace `default` is what a disk without `namespace_prefix` and `tenant` uses. Copy `ceph.conf` and the keyring of
`client.clickhouse` to every ClickHouse server, and the keyring of `client.clickhouse-gc` only to the servers that shall
[collect garbage](#garbage-collection-user). The [notes on Ceph users and capabilities](design/clickhouse-on-ceph-cephx.md) describe
separate read-only, writer, and garbage collection users per tenant.

## Configuring a `rados` disk

```xml
<clickhouse>
    <storage_configuration>
        <disks>
            <ceph>
                <type>object_storage</type>
                <object_storage_type>rados</object_storage_type>
                <metadata_type>local</metadata_type>
                <ceph_conf>/etc/ceph/ceph.conf</ceph_conf>
                <client_name>client.clickhouse</client_name>
                <keyring>/etc/ceph/ceph.client.clickhouse.keyring</keyring>
                <gc_client_name>client.clickhouse-gc</gc_client_name>
                <gc_keyring>/etc/ceph/ceph.client.clickhouse-gc.keyring</gc_keyring>
                <data_pool>clickhouse-data</data_pool>
                <meta_pool>clickhouse-meta</meta_pool>
            </ceph>
        </disks>
    </storage_configuration>
</clickhouse>
```

Then create a `MergeTree` table on the disk, and check that its parts are there:

```sql
CREATE TABLE ceph_test (id UInt64, s String) ENGINE = MergeTree ORDER BY id SETTINGS disk = 'ceph';
INSERT INTO ceph_test SELECT number, toString(number) FROM numbers(1000);
SELECT disk_name, count() FROM system.parts WHERE table = 'ceph_test' AND active GROUP BY disk_name;
```

`data_pool` and `meta_pool` take the names of the pools created in [Preparing Ceph](#preparing-ceph). Of the Ceph
options, only `data_pool` is required. `SharedCatalogMergeTree` also needs `meta_pool`, for its manifests, journals, and
snapshots; `MergeTree` and `ReplicatedMergeTree` do not use it. Both pools use the same RADOS namespace. `mon_host` can replace `ceph_conf`. `namespace_prefix`
and `tenant` select the RADOS namespace, which is `default` unless you set them. The other options are `stripe_size`,
`max_inflight_ops`, `op_timeout_ms`, `max_pool_used_ratio`, and `readonly`. See also the [notes on Ceph users and capabilities](design/clickhouse-on-ceph-cephx.md).

### Garbage collection user

Garbage collection of `SharedCatalogMergeTree` tables reads and deletes with the cephx user of `gc_client_name` and `gc_keyring`, in the
namespaces of all tenants. All other work uses `client_name`, and never deletes an object of these tables. Every server can have the same
configuration. A server is a candidate for the GC leader only if the file `gc_keyring` is there and it can read it, for each of its `rados` disks
with a `meta_pool`:

```sql
SELECT eligible, is_leader FROM system.scmt_gc;
```

A server looks for the file when it first uses the catalog, so restart it after you add the file. If no server has it, nothing is deleted,
and the pools grow. `MergeTree` and `ReplicatedMergeTree` tables do not need this user.

## Using `SharedCatalogMergeTree`

Each server needs the same ClickHouse Keeper cluster (Apache ZooKeeper is not supported), its own `shard` and `replica` [macros](docs/reference/settings/server-settings/settings/other.mdx), and a disk with the same storage. Use the `rados` disk `ceph` from [above](#configuring-a-rados-disk), with the same pools, `namespace_prefix`, and `tenant` on every server: a server whose disk is another pool or namespace refuses the parts of the table. The disk can also be an `s3` disk, which points at the RADOS Gateway or at other S3-compatible storage (then write `disk = 'shared_s3'` in the examples below), or a `local_blob_storage` disk, which the tests use:

```xml
<clickhouse>
    <storage_configuration>
        <disks>
            <shared_s3>
                <type>s3</type>
                <endpoint>http://rgw.example.com:8080/clickhouse/data/</endpoint>
                <access_key_id>ACCESS_KEY</access_key_id>
                <secret_access_key>SECRET_KEY</secret_access_key>
            </shared_s3>
        </disks>
    </storage_configuration>
</clickhouse>
```

The catalog uses the Keeper features `check_not_exists` and `create_if_not_exists`, which ClickHouse Keeper enables by default. If `keeper_server.feature_flags` disables one of them, the table is not created or not served, and the error `SUPPORT_IS_DISABLED` names the missing feature.

```sql
CREATE DATABASE demo ENGINE = Replicated('/clickhouse/databases/demo', '{shard}', '{replica}');

CREATE TABLE demo.events
(
    event_date Date,
    user_id UInt64,
    message String
)
ENGINE = SharedCatalogMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (user_id, event_date)
SETTINGS disk = 'ceph';

INSERT INTO demo.events SETTINGS async_insert = 0 VALUES ('2026-12-15', 1, 'hello'), ('2026-12-15', 2, 'ceph');

SELECT * FROM demo.events ORDER BY user_id;
```

Run the same `CREATE DATABASE` on another server, and it serves the same table from the same data, without copying parts. On a single server, an `Atomic` database works too.

## Deploying merge workers

With `merges_executor = 'service'`, `SharedCatalogMergeTree` tables offload background merges and `OPTIMIZE` to dedicated
`merge_worker` nodes so query nodes spend no CPU, memory, or cache on merges.

**Server configuration of a merge-worker node.** Start a `clickhouse-server` with `<merge_worker>1</merge_worker>`. It
does not listen on client query ports (`tcp_port` stays the node's identity without being listened on), requires
`interserver_http_port` (or `interserver_https_port`), reads source parts without the filesystem cache, and can expose
an introspection native port (read-only and `SYSTEM` queries only) for operator checks. Give it the same ClickHouse
Keeper cluster (`<zookeeper>`), the same shared storage disk, and its own `shard` / `replica` macros:

```xml
<clickhouse>
    <merge_worker>1</merge_worker>
    <interserver_http_port>9009</interserver_http_port>

    <!-- Optional: read-only / SYSTEM introspection port for operators (no DDL or data writes). -->
    <protocols>
        <introspection_native>
            <type>tcp</type>
            <introspection>true</introspection>
            <description>introspection native protocol (tcp)</description>
            <port>9000</port>
        </introspection_native>
    </protocols>

    <zookeeper>
        <node>
            <host>keeper1</host>
            <port>9181</port>
        </node>
    </zookeeper>

    <macros>
        <shard>s1</shard>
        <replica>worker1</replica>
    </macros>

    <storage_configuration>
        <disks>
            <ceph>
                <type>object_storage</type>
                <object_storage_type>rados</object_storage_type>
                <metadata_type>local</metadata_type>
                <ceph_conf>/etc/ceph/ceph.conf</ceph_conf>
                <client_name>client.clickhouse</client_name>
                <keyring>/etc/ceph/ceph.client.clickhouse.keyring</keyring>
                <gc_client_name>client.clickhouse-gc</gc_client_name>
                <gc_keyring>/etc/ceph/ceph.client.clickhouse-gc.keyring</gc_keyring>
                <data_pool>clickhouse-data</data_pool>
                <meta_pool>clickhouse-meta</meta_pool>
            </ceph>
        </disks>
    </storage_configuration>
</clickhouse>
```

Include the merge workers in an `ON CLUSTER` cluster definition (for example `query_and_merge` in
`remote_servers`) and create databases with `CREATE DATABASE ... ON CLUSTER query_and_merge ENGINE = Replicated(...)`.
Unless `replica_group_name` is set, a merge worker joins `Replicated` databases in the replica group `merge_workers`,
keeping it out of the query-node database cluster.

**Choosing `merges_executor` (`'service'` or `'local'`).**

* **Per table:** pass `SETTINGS merges_executor = 'service'` (or `'local'`, the default) in `CREATE TABLE`:
  ```sql
  CREATE TABLE demo.events (...)
  ENGINE = SharedCatalogMergeTree
  ORDER BY (user_id, event_date)
  SETTINGS disk = 'ceph', merges_executor = 'service';
  ```
* **Per server:** set the default in the server configuration under `<merge_tree>`:
  ```xml
  <clickhouse>
      <merge_tree>
          <merges_executor>service</merges_executor>
      </merge_tree>
  </clickhouse>
  ```
  When using `<merge_tree><merges_executor>service</merges_executor></merge_tree>`, set it consistently on both query
  nodes and merge workers so they agree on the table's mode.

With `'local'`, eligible query nodes (`shared_catalog.scheduler_eligible`, default `1`) elect the scheduler leader and
execute merges themselves while `merge_worker` nodes take no part. With `'service'`, `merge_worker` nodes elect the
scheduler leader among themselves, claim and execute assignments (including `OPTIMIZE`), and query nodes neither
schedule nor execute merges.

**How many workers to run.** Run at least one `merge_worker` node for any table with `merges_executor = 'service'`
(without a worker, background merges stay queued and `OPTIMIZE` fails with `NOT_A_LEADER`). Scale the number of workers
horizontally based on merge throughput and `background_pool_size` per worker: one worker is elected scheduler leader per
table, and all workers claim and execute assignments concurrently from `T/merges/queue`.

**Adding or removing a worker.**

* **Add a worker:** start a new `clickhouse-server` with `<merge_worker>1</merge_worker>`, the same Keeper and disk
  configuration, `interserver_http_port`, and unique `replica` macro. Once it joins the `Replicated` database (via
  `ON CLUSTER` or `startup_scripts`), it registers in Keeper (`R/nodes/<node_id>` with role `merge`), watches
  `T/merges/queue`, and begins claiming assignments.
* **Remove a worker:** stop the server cleanly (`SIGTERM`). It resigns any scheduler leadership (`T/leaders/scheduler`)
  and finishes or releases in-flight work. If a worker terminates unexpectedly (`kill -9`), its heartbeat in
  `R/nodes/<node_id>` expires after `shared_catalog.gc.blobset_owner_timeout_ms` (measured against the GC clock in
  Keeper), and the scheduler leader reassigns its claimed assignments to other live workers.

**Checking merges on the workers.**

```sql
-- Active nodes and their roles (`merge` vs `query`):
SELECT name, value FROM system.zookeeper WHERE path = '/clickhouse/scmt/nodes';

-- Scheduler leader candidates for a table:
SELECT name, value FROM system.zookeeper
WHERE path = concat('/clickhouse/scmt/tables/', (SELECT toString(uuid) FROM system.tables WHERE database = 'demo' AND name = 'events'), '/leaders/scheduler');

-- Queued and claimed merge assignments (shows `owner`, `owner_attempt`, `blobset`, `source_parts`, `priority`):
SELECT name, value FROM system.zookeeper
WHERE path = concat('/clickhouse/scmt/tables/', (SELECT toString(uuid) FROM system.tables WHERE database = 'demo' AND name = 'events'), '/merges/queue');

-- On a merge worker (via its introspection port): currently running and completed merges:
SELECT database, table, result_part_name, elapsed, progress FROM system.merges;
SELECT event_time, part_name, merged_from FROM system.part_log
WHERE database = 'demo' AND table = 'events' AND event_type = 'MergeParts' ORDER BY event_time DESC LIMIT 10;

-- On a query node: verify it executes no merges (returns 0):
SELECT count() FROM system.part_log WHERE database = 'demo' AND table = 'events' AND event_type = 'MergeParts';
```

## Server setting and `SYSTEM` statements

`<merge_worker>1</merge_worker>` in the server configuration makes the server a merge worker (see
[Deploying merge workers](#deploying-merge-workers)). Setting `<shared_catalog><scheduler_eligible>0</scheduler_eligible></shared_catalog>` (default `1` on servers, `0` on `clickhouse-local`) opts a server out of participating in per-table merge scheduler leadership — for query nodes under `merges_executor = 'local'`, or for a `merge_worker` under `'service'` (which still claims and executes merges).

| Statement | Effect |
|-----------|--------|
| `SYSTEM SCMT GC` | Runs one round of garbage collection. Works only on the current garbage collection leader; rounds also run in the background. |
| `SYSTEM SCMT SELF CLEANUP` | Gives up unfinished writes that this server no longer tracks, so that garbage collection can delete them. |
| `SYSTEM DROP SCMT BACKUP '<backup ID or UUID>'` | Deletes an in-place backup, so that garbage collection can delete the data that only the backup refers to. |
| `SYSTEM CHECK SCMT CATALOG [db.]table` | Checks the catalog of a table and returns one row per violation, or no rows if it finds none. |

## Operations and status checks

Check which disks a server has, and that a `rados` disk is configured:

```sql
SELECT name, type, object_storage_type, path FROM system.disks;
```

Watch the RADOS requests of `rados` disks (`RadosRequestErrors` and `RadosTimeouts` should stay low) and the S3 requests, which are zero on a server that does not use S3:

```sql
SELECT event, value FROM system.events WHERE event LIKE 'Rados%' OR event LIKE 'S3%' ORDER BY event;
SELECT metric, value FROM system.metrics WHERE metric LIKE 'Rados%';
```

Inspect and maintain `SharedCatalogMergeTree` tables:

```sql
-- Check the catalog of a table: one row per violation, no rows if it finds none.
SYSTEM CHECK SCMT CATALOG demo.events;

-- The bucket map: one row per bucket, with its range of `sipHash64(<sharding key>)` and the shard that serves it.
SELECT table, sharding_key, epoch, bucket, hash_min, hash_max, shard FROM system.bucket_map WHERE database = 'demo';

-- Run one garbage collection round now. Only on the current GC leader: elsewhere it fails with NOT_A_LEADER,
-- or with SUPPORT_IS_DISABLED on a server that cannot become the GC leader.
SYSTEM SCMT GC;

-- Give up unfinished writes that this server no longer tracks, so that garbage collection can delete them.
SYSTEM SCMT SELF CLEANUP;
```

List the objects of a `rados` disk from the command line, with the server's configuration:

```bash
clickhouse disks -C /etc/clickhouse-server/config.xml --disk ceph --query "list-objects"
clickhouse disks -C /etc/clickhouse-server/config.xml --disk ceph --query "list-objects --raw"   # the RADOS objects (stripes)
```

On the Ceph side, check the pools' usage (the meta pool's omap usage appears in the `OMAP` column of `ceph osd df`) and list the objects:

```bash
ceph df detail
ceph osd df
rados -p clickhouse-data ls --all | head
```

Back up and restore a table. `RESTORE` always creates a table with a catalog of its own; it never attaches the old one. The backup has the layout of `MergeTree`, and the destination can be any that `BACKUP` supports:

```sql
BACKUP TABLE demo.events TO Disk('backups', 'events');
RESTORE TABLE demo.events AS demo.events_restored FROM Disk('backups', 'events');
```

With `shared_catalog_in_place = 1` the backup copies no data. It keeps the data of the table at this moment, also when the table is dropped, until it is deleted. Deleting the files at the destination does not free the data:

```sql
BACKUP TABLE demo.events TO Disk('backups', 'events_in_place') SETTINGS shared_catalog_in_place = 1, id = 'before-migration';
SYSTEM DROP SCMT BACKUP 'before-migration';
```

The [previous section](#server-setting-and-system-statements) describes these statements, and the [known limits](#known-limits) list what to watch for.

### Copying data to another installation

A server serves the `SharedCatalogMergeTree` tables of one Keeper cluster. Beyond that, run a separate installation with
its own servers, Keeper cluster, and data location. Installations share no tables and no parts, so data moves between them
as a copy. Stop writing to the source, or copy partitions that no longer change.

**Over the network.** On a server of the target installation, create the table, and read from a server of the source
installation with `remote` (or `remoteSecure`):

```sql
CREATE TABLE demo.events (event_date Date, user_id UInt64, message String)
ENGINE = SharedCatalogMergeTree PARTITION BY toYYYYMM(event_date) ORDER BY (user_id, event_date)
SETTINGS disk = 'ceph';

INSERT INTO demo.events
SELECT * FROM remote('source-server:9000', demo.events, 'user', 'password')
WHERE toYYYYMM(event_date) = 202611
SETTINGS async_insert = 0;
```

Leave out the `WHERE` to copy the whole table at once. An `INSERT` that fails can leave a part of its rows behind: drop the
partition in the target, and copy it again:

```sql
ALTER TABLE demo.events DROP PARTITION 202611;
```

**Through a backup.** Both installations need access to the destination of the backup, here a disk named `backups`, and the
target needs a disk with the name in the table's definition (`ceph`). Do not create the table first, `RESTORE` does:

```sql
BACKUP TABLE demo.events TO Disk('backups', 'events');     -- in the source installation
RESTORE TABLE demo.events FROM Disk('backups', 'events');  -- in the target installation
```

An in-place backup (`shared_catalog_in_place = 1`) does not work for this: it holds no data, and `RESTORE` in another
installation fails with `BACKUP_NOT_FOUND`.

**Compare the copies.** Run this in both installations. The results must be equal:

```sql
SELECT count(), sum(cityHash64(*)), groupBitXor(cityHash64(*)) FROM demo.events;
```

## Known limits

* Use `async_insert = 0` for `SharedCatalogMergeTree` tables. Synchronous inserts into the same partition can run concurrently on one server. Async insert deduplication is tracked in `P1.10`.
* `ALTER`, `DELETE` and `UPDATE` of a `SharedCatalogMergeTree` table act on the shared table of all servers. Run them once, on any server: `ON CLUSTER` is refused.
* `BACKUP` of a `SharedCatalogMergeTree` table fails while a partition has lightweight updates that are not applied (run `ALTER TABLE ... APPLY PATCHES` first), and while an `ALTER` still converts the parts.
* `SharedCatalogMergeTree` does not support the `RESTORE` setting `restore_broken_parts_as_detached`: a broken part of a backup fails the `RESTORE`. To get the other data, restore the other partitions into a new table with the `PARTITIONS` clause. From a backup that is not in place, you can also restore into a `MergeTree` table with this setting (and `allow_different_table_def = 1`), which keeps the broken parts detached, and copy the rows with `INSERT ... SELECT`.
* After a server was killed or lost its connection to Keeper, a few objects that belong to no table can stay in the storage. Garbage collection finds them within `shared_catalog.gc.orphan_scan_interval_ms` and deletes them after `orphan_grace_ms` (24 hours each by default), but only on a disk that some `SharedCatalogMergeTree` table uses. If you delete the catalog in Keeper by hand, its objects stay, and you have to remove them yourself.
* An in-place backup is not a copy: it is lost with the storage or with Keeper, and it can be restored only to the same disk.
* A server serves the `SharedCatalogMergeTree` tables of one Keeper cluster, its main one (`<zookeeper>`), and only servers on that cluster can share a table. The engine takes no Keeper path: `'<name>:<path>'` of an auxiliary ZooKeeper in its arguments is refused. To grow beyond one Keeper cluster, run a separate installation, and [copy the data](#copying-data-to-another-installation).
* The sharding key of a `SharedCatalogMergeTree` table is set in `CREATE TABLE` (`SETTINGS sharding_key = 'user_id'`) and cannot be added or changed later. If a table may have to be divided between shards one day, set it now: it does not change how the data is stored. The values of its columns cannot be updated, and an engine that combines rows, such as `SharedCatalogReplacingMergeTree`, needs these columns in its sorting key.
* A server keeps the metadata of all parts of a `SharedCatalogMergeTree` table in memory, and more shards will not change that: about 12 KB for a part with 5 columns, and up to 170 KB for one with 100 columns ([measurement](design/clickhouse-on-ceph.md#76-every-node-has-the-metadata-of-all-parts)).
* With `metadata_type = local`, a write to a `rados` disk that fails before it is committed can leave RADOS objects (stripes) behind. Nothing removes them automatically.
* `SharedCatalogMergeTree` on a `rados` disk: nothing is deleted as long as no running server has the [GC keyring](#garbage-collection-user).
* The capability `w` of Ceph includes the right to delete. That only garbage collection deletes the objects of `SharedCatalogMergeTree` tables is a rule of ClickHouse; Ceph itself keeps a user only out of the namespaces of other tenants.
* The first `rados` disk that uses a RADOS namespace fixes its `stripe_size`. A disk with a different value does not start.

## Testing

The tests of the `rados` disk need a glibc build with `ENABLE_RADOS` (see [Building](#building-with-the-rados-disk))
and a Ceph cluster. `setup_ceph.sh` starts a single-host cluster on 127.0.0.1, with Ceph's own daemons if they are
installed, otherwise in Docker, and writes `ceph.conf` and the keyrings to `/etc/ceph`. As root:

```bash
ci/jobs/scripts/functional_tests/setup_ceph.sh            # stop it with: setup_ceph.sh --stop
tests/config/install.sh /etc/clickhouse-server /etc/clickhouse-client --rados
```

Then start the server and run the tests:

```bash
tests/clickhouse-test --rados rados        # stateless tests of the `rados` disk (tagged `rados`)
tests/clickhouse-test scmt                 # stateless tests of `SharedCatalogMergeTree`
tests/clickhouse-test --replace-merge-tree-engine SharedCatalogMergeTree   # the whole stateless suite on the engine
python -m ci.praktika run "integration" --test test_rados_disk            # integration tests on Ceph
```

The `SharedCatalogMergeTree` tests also run without Ceph, on the default build and test configuration.

## Benchmarks

All results come from the project's fixed benchmark machine: a GCP `n2-standard-16` VM (16 vCPU, 64 GiB) with local
NVMe and a single-host Ceph cluster on loopback. Absolute numbers are comparable only with runs on the same machine
type. `SharedCatalogMergeTree` itself has been measured only to choose how a table is divided between shards (`P4.1`,
[report](design/bucket-benchmark/README.md)). `P6.6` measures every `P0.12` target on the final fork commit.

**`rados` disk against RGW S3 (`P1R.15`).** Plain `MergeTree` on a `rados` disk against an `s3` disk on the RADOS
Gateway of the same Ceph cluster, so the comparison isolates the access path. Medians; below 1 in the last column
means `rados` takes less time:

| Workload | `rados` | `rgw_s3` | `rados` / `rgw_s3` |
|---|---|---|---|
| Bulk load, 10 M `hits` rows: rows/s | 990,166 | 870,130 | 1.14 (throughput) |
| Full scan `SELECT * FROM hits`, cold: s | 2.08 | 3.92 | 0.53 |
| ClickBench, 43 queries, cold: geometric mean, ms | 50.4 | 62.3 | 0.81 |
| ClickBench, 43 queries, warm: geometric mean, ms | 35.3 | 40.5 | 0.87 |
| Small inserts, `sync_10rows`, 4 clients: p50 / p99, ms | 190 / 223 | 180 / 220 | 0.95 (throughput) |
| Merge of 10 parts, 5.0 M rows, cold: s | 24.7 | 26.0 | 0.95 |
| `DROP TABLE ... SYNC` of 1000 small parts (13,001 objects): s | 0.82 | 5.64 | 0.15 |

The bulk-load and `DROP` rows are from the `2026-12-09` follow-up, after write completion moved off the pipeline
thread and removal became asynchronous; the other rows are from the `2026-12-07` run. Method, setup, raw results, and
the harness (`run_rados_bench.sh`): [design/rados-vs-rgw/README.md](design/rados-vs-rgw/README.md).

**Baseline before the fork (`P0.11`).** ClickBench, TPC-H SF1, inserts, merges, and startup with 10,000 parts on
local `MergeTree` and on `ReplicatedMergeTree` on MinIO, built from the fork's base commit. The targets of `P0.12` and
the final comparison of `P6.6` are measured against it. Results and how to reproduce them:
[design/perf-baseline/README.md](design/perf-baseline/README.md).

**Regression guard (`P1.26`).** The `ceph_performance_guard.yml` workflow builds a revision and compares it with the
`P0.11` binary on `tests/performance/ceph/shared_merge_tree.xml` and
`tests/performance/system_clusters_replicated_databases.xml`. It fails when a query is at least 10% slower in median, with Welch's t-test at `p ≤ 0.01`, in two runs.
It runs on a dedicated runner, on manual dispatch or a push to a `ceph-perf/**` branch, not on pull requests:
[design/perf-baseline/ci-guard.md](design/perf-baseline/ci-guard.md).

## Design documents

* [Design](design/clickhouse-on-ceph.md): architecture, decisions, and what each work item changed
* [Protocol specification](design/clickhouse-on-ceph-protocol.md): the Keeper layout and every catalog write
* [Project plan](design/clickhouse-on-ceph-plan.md): phases, work items, and exit criteria
* [`librados` load tests](design/clickhouse-on-ceph-load-spike.md): why the `rados` disk needs a glibc build

## License

ClickHouse is licensed under the [Apache License 2.0](LICENSE); so is this fork.
