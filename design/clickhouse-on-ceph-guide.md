# ClickHouse on Ceph: user guide

This repository is a fork of ClickHouse that adds native Ceph storage and a shared-data table engine. The upstream
README's install command and links are for the official ClickHouse and do not include the changes described here. To
use them, build this repository.

## Goals

The fork has three goals:

* **Native Ceph storage**: a `rados` disk that reads and writes Ceph pools through `librados`, without the RADOS Gateway.
* **Elastic shards**: changing the number of shards without copying data.
* **Merges on dedicated nodes**: merges and mutations run on merge workers that scale separately from query nodes.

They meet in the `SharedCatalogMergeTree` engine: one copy of the data in object storage, shared by all servers, and the list of parts (the catalog) in ClickHouse Keeper.

## Architecture

Solid boxes and arrows work today; dashed boxes and arrows (and the word "planned") are designed but not implemented
yet. The [status table](#status) has the details.

```mermaid
flowchart TB
    clients(["Clients"])

    subgraph compute["Query and insert nodes: SharedCatalogMergeTree, no local copy of the data"]
        direction LR
        qn["Query / insert nodes<br/>(any number, all serve the same table)"]
        gcl["GC leader<br/>(elected among them)"]
        ml["Merge scheduler leader<br/>(in-process merges, elected per table)"]
    end

    subgraph keeper["ClickHouse Keeper"]
        cat["Shared catalog<br/>catalog log = list of parts,<br/>blobsets and their references,<br/>bucket map"]
        mq["Merge queue and leases<br/>(planned)"]
    end

    subgraph storage["Object storage: one copy of the data"]
        s3["S3 API: RADOS Gateway,<br/>MinIO or another S3-compatible store"]
        pools[("Ceph pools<br/>data pool + meta pool")]
    end

    subgraph workers["Merge workers: server role merge_worker"]
        mw["Merge worker<br/>(no client ports)"]
    end

    clients -->|"INSERT, SELECT"| qn
    qn -->|"insert 1: write data objects (s3 disk)"| s3
    qn -->|"insert 2: commit parts"| cat
    qn -->|"select 1: read the catalog"| cat
    qn -->|"select 2: read part data"| s3
    gcl -->|"GC: find unreferenced blobsets"| cat
    gcl -->|"GC: delete unreferenced objects"| s3
    ml -->|"merge 1: read sources, write merged part"| s3
    ml -->|"merge 2: commit merged part"| cat
    s3 ---|"the RADOS Gateway stores in"| pools

    qn -.->|"rados disk: librados<br/>directly to the pools (planned)"| pools
    mq <-.->|"take assignments (planned)"| mw
    cat <-.->|"commit worker merges (planned)"| mw
    s3 <-.->|"worker reads and writes (planned)"| mw

    classDef planned stroke-dasharray: 6 4
    class mq planned

    subgraph legend["Legend"]
        direction LR
        w1["component"] -->|"works today"| w2["component"]
        p1["component"] -.->|"planned"| p2["planned component"]
    end
    class p2 planned
```

**Nodes and data.** Clients connect to the query and insert nodes. Every node of a table reads and writes the same
single copy of its data in object storage; there are no replicas of parts and no zero-copy replication. Which parts
the table has is decided only by the shared catalog in ClickHouse Keeper: an append-only catalog log of the parts
that were added and removed, the blobsets that own the data objects, and the references from parts to blobsets.

**Object storage.** Today a `SharedCatalogMergeTree` table uses an `s3` disk (the RADOS Gateway in front of Ceph,
MinIO, or another S3-compatible store) or a `local_blob_storage` disk. The `rados` disk, which talks to the Ceph data
and meta pools through `librados` without the gateway, works today for `MergeTree` and `ReplicatedMergeTree` tables
(where each replica keeps its own full copy), but not yet for `SharedCatalogMergeTree`; that is the dashed arrow.

**Insert and select.** An insert first writes its data objects, then commits the new parts to the catalog in one
Keeper transaction; until the commit, no reader sees them. A select reads the part list from the node's copy of the
catalog, which follows the catalog log, and then reads the part data from object storage.

**Garbage collection.** One node, elected as the GC leader, finds blobsets that no part references any more and
blobsets of writes that were abandoned, and deletes their objects. `SYSTEM SCMT GC` runs one round on demand.

**Merges.** An elected per-table scheduler leader among eligible query nodes (`shared_catalog.scheduler_eligible`)
runs in-process background merges and `OPTIMIZE` (`FINAL`, `PARTITION`, `DEDUPLICATE`, `CLEANUP`), committing merged
parts through the catalog while source-part cleanup waits for GC. The `merge_worker` server role exists: such a server
serves no clients and joins `Replicated` databases. The merge queue and scheduler for running merges on dedicated
`merge_worker` nodes are planned.

**Elastic shards.** The bucket map is stored in the catalog and shown in `system.bucket_map`. Distributing rows over
buckets, distributed reads by bucket, and rebalancing are planned, so the diagram shows no shards: every node serves
every bucket.

The steps of an insert, a select, and a garbage collection round, all of which work today on an `s3` or
`local_blob_storage` disk:

```mermaid
sequenceDiagram
    participant C as Client
    participant N as Query / insert node
    participant K as ClickHouse Keeper (catalog)
    participant O as Object storage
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

The [design](clickhouse-on-ceph.md) describes the architecture in sections 2 (overview), 4 (RADOS storage), 5 (catalog,
log, blobsets and garbage collection), 7 (buckets and shards) and 8 (merge service).

## Status

**The project is in development and is not ready for production.** Status as of 2026-12-16:

| Area | Works now | Planned |
|------|-----------|---------|
| `rados` disk | `MergeTree` and `ReplicatedMergeTree` tables (each replica keeps a full copy) | `SharedCatalogMergeTree` on a `rados` disk |
| `SharedCatalogMergeTree` on `s3` and `local_blob_storage` disks | `CREATE`, `INSERT`, `SELECT`, in-process background merges and `OPTIMIZE`, `SYSTEM STOP/START [TTL] MERGES`, catalog-index `parts_to_delay_insert` / `parts_to_throw_insert`, `TRUNCATE`, `DROP PARTITION`, `DROP PART`, `DROP` and `UNDROP TABLE`, `Replicated` databases, garbage collection | Out-of-process worker merges, catalog snapshots, `ALTER` of columns and settings, mutations, `DELETE` and `UPDATE`, TTL, `ATTACH` and `DETACH PARTITION`, backups |
| Merge workers | The `merge_worker` server role | The merge queue and scheduler for running `SharedCatalogMergeTree` merges on dedicated merge workers |
| Elastic shards | The bucket map, shown in `system.bucket_map` | Distributing rows over buckets, distributed reads, rebalancing |

## Building with the `rados` disk

The default Linux build is a static musl binary, which cannot load `librados`, so the `rados` disk is off by default and needs a glibc build. With the [usual prerequisites](../docs/resources/develop-contribute/build/build.mdx) and submodules in place:

```bash
cmake -S . -B build -G Ninja -DENABLE_RADOS=1 -DUSE_MUSL=OFF
ninja -C build clickhouse
```

| Build | `rados` disk |
|-------|--------------|
| Linux x86_64, glibc | Supported, tested with Ceph Reef (18.2) |
| Linux aarch64, glibc | Can be configured, but loading `librados` is not tested yet |
| MemorySanitizer, ThreadSanitizer | Not supported |
| musl (the default), macOS, FreeBSD | Not supported; use Ceph through the RADOS Gateway with an `s3` disk |

`librados` is not linked in. The server loads `librados.so.2` (package `librados2` on Debian and Ubuntu) at run time, so install it on every server in a standard library directory; the server clears `LD_LIBRARY_PATH`. `SharedCatalogMergeTree` needs none of this and works in the default build.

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
                <data_pool>clickhouse-data</data_pool>
            </ceph>
        </disks>
    </storage_configuration>
</clickhouse>
```

Then create a `MergeTree` table with `SETTINGS disk = 'ceph'`. Of the Ceph options, only `data_pool` is required. `mon_host` can replace `ceph_conf`. `namespace_prefix` and `tenant` select the RADOS namespace, which is `default` unless you set them. The other options are `meta_pool`, `stripe_size`, `max_inflight_ops`, `op_timeout_ms`, `max_pool_used_ratio`, and `readonly`. See also the [notes on Ceph users and capabilities](clickhouse-on-ceph-cephx.md).

## Using `SharedCatalogMergeTree`

Each server needs the same ClickHouse Keeper cluster (Apache ZooKeeper is not supported), its own `shard` and `replica` [macros](../docs/reference/settings/server-settings/settings/other.mdx), and a disk with the same endpoint. The disk can point at the RADOS Gateway or at other S3-compatible storage:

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
SETTINGS disk = 'shared_s3';

INSERT INTO demo.events SETTINGS async_insert = 0 VALUES ('2026-12-15', 1, 'hello'), ('2026-12-15', 2, 'ceph');

SELECT * FROM demo.events ORDER BY user_id;
```

Run the same `CREATE DATABASE` on another server, and it serves the same table from the same data, without copying parts. On a single server, an `Atomic` database works too.

## Server setting and `SYSTEM` statements

`<merge_worker>1</merge_worker>` in the server configuration makes the server a merge worker. It does not listen on client ports, needs `interserver_http_port` or `interserver_https_port`, and reads without the filesystem cache. It joins `Replicated` databases through `ON CLUSTER` DDL, in the replica group `merge_workers` by default. It does not merge `SharedCatalogMergeTree` tables yet.

| Statement | Effect |
|-----------|--------|
| `SYSTEM SCMT GC` | Runs one round of garbage collection. Works only on the current garbage collection leader; rounds also run in the background. |
| `SYSTEM SCMT SELF CLEANUP` | Gives up unfinished writes that this server no longer tracks, so that garbage collection can delete them. |
| `SYSTEM CHECK SCMT CATALOG [db.]table` | Checks the catalog of a table and returns one row per violation, or no rows if it finds none. |

## Known limits

* Merges currently run in-process on the query node elected as scheduler leader rather than on dedicated `merge_worker` nodes, and the catalog log in Keeper is not yet truncated (`P1.17`), so the log grows with every insert and merge.
* Use `async_insert = 0` for `SharedCatalogMergeTree` tables. Synchronous inserts into the same partition can run concurrently on one server. Async insert deduplication is tracked in `P1.10`.
* `BACKUP` of a `SharedCatalogMergeTree` table reports success but saves only the table definition, **not the data**.
* The catalog is always in the server's main Keeper cluster, so only servers on that cluster can share a table. Tables cannot share parts with each other yet; the design allows it only within one tenant and one Keeper cluster.
* With `metadata_type = local`, a write to a `rados` disk that fails before it is committed can leave RADOS objects (stripes) behind. Nothing removes them automatically.
* The first `rados` disk that uses a RADOS namespace fixes its `stripe_size`. A disk with a different value does not start.

## Design documents

* [Design](clickhouse-on-ceph.md): architecture, decisions, and what each work item changed
* [Protocol specification](clickhouse-on-ceph-protocol.md): the Keeper layout and every catalog write
* [Project plan](clickhouse-on-ceph-plan.md): phases, work items, and exit criteria
* [`librados` load tests](clickhouse-on-ceph-load-spike.md): why the `rados` disk needs a glibc build
