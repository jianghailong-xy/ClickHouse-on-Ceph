<div align=center>

[![Website](https://img.shields.io/website?up_message=AVAILABLE&down_message=DOWN&url=https%3A%2F%2Fclickhouse.com&style=for-the-badge)](https://clickhouse.com)
[![Apache 2.0 License](https://img.shields.io/badge/license-Apache%202.0-blueviolet?style=for-the-badge)](https://www.apache.org/licenses/LICENSE-2.0)

<picture align=center>
    <source media="(prefers-color-scheme: dark)" srcset="https://github.com/ClickHouse/clickhouse-docs/assets/9611008/4ef9c104-2d3f-4646-b186-507358d2fe28">
    <source media="(prefers-color-scheme: light)" srcset="https://github.com/ClickHouse/clickhouse-docs/assets/9611008/b001dc7b-5a45-4dcd-9275-e03beb7f9177">
    <img alt="The ClickHouse company logo." src="https://github.com/ClickHouse/clickhouse-docs/assets/9611008/b001dc7b-5a45-4dcd-9275-e03beb7f9177">
</picture>

<h4>ClickHouse® is an open-source column-oriented database management system that allows generating analytical data reports in real-time.</h4>

</div>

## ClickHouse on Ceph (this fork)

This repository is a fork of ClickHouse that adds native Ceph storage and a shared-data table engine. The rest of this README is the upstream one: its install command and links are for the official ClickHouse and do not include the changes described here. To use them, build this repository.

The fork has three goals:

* **Native Ceph storage**: a `rados` disk that reads and writes Ceph pools through `librados`, without the RADOS Gateway.
* **Elastic shards**: changing the number of shards without copying data.
* **Merges on dedicated nodes**: merges and mutations run on merge workers that scale separately from query nodes.

They meet in the `SharedCatalogMergeTree` engine: one copy of the data in object storage, shared by all servers, and the list of parts (the catalog) in ClickHouse Keeper.

**The project is in development and is not ready for production.** Status as of 2026-12-15:

| Area | Works now | Planned |
|------|-----------|---------|
| `rados` disk | `MergeTree` and `ReplicatedMergeTree` tables (each replica keeps a full copy) | `SharedCatalogMergeTree` on a `rados` disk |
| `SharedCatalogMergeTree` on `s3` and `local_blob_storage` disks | `CREATE`, `INSERT`, `SELECT`, `TRUNCATE`, `DROP PARTITION`, `DROP PART`, `DROP` and `UNDROP TABLE`, `Replicated` databases, garbage collection | Merges and `OPTIMIZE`, catalog snapshots, `ALTER` of columns and settings, mutations, `DELETE` and `UPDATE`, TTL, `ATTACH` and `DETACH PARTITION`, backups |
| Merge workers | The `merge_worker` server role | The merge scheduler, and running `SharedCatalogMergeTree` merges on the workers |
| Elastic shards | The bucket map, shown in `system.bucket_map` | Distributing rows over buckets, distributed reads, rebalancing |

### Building with the `rados` disk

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
| musl (the default), macOS, FreeBSD | Not supported; use Ceph through the RADOS Gateway with an `s3` disk |

`librados` is not linked in. The server loads `librados.so.2` (package `librados2` on Debian and Ubuntu) at run time, so install it on every server in a standard library directory; the server clears `LD_LIBRARY_PATH`. `SharedCatalogMergeTree` needs none of this and works in the default build.

### Configuring a `rados` disk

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

Then create a `MergeTree` table with `SETTINGS disk = 'ceph'`. Of the Ceph options, only `data_pool` is required. `mon_host` can replace `ceph_conf`. `namespace_prefix` and `tenant` select the RADOS namespace, which is `default` unless you set them. The other options are `meta_pool`, `stripe_size`, `max_inflight_ops`, `op_timeout_ms`, `max_pool_used_ratio`, and `readonly`. See also the [notes on Ceph users and capabilities](design/clickhouse-on-ceph-cephx.md).

### Using `SharedCatalogMergeTree`

Each server needs the same ClickHouse Keeper cluster (Apache ZooKeeper is not supported), its own `shard` and `replica` [macros](docs/reference/settings/server-settings/settings/other.mdx), and a disk with the same endpoint. The disk can point at the RADOS Gateway or at other S3-compatible storage:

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

### Server setting and `SYSTEM` statements

`<merge_worker>1</merge_worker>` in the server configuration makes the server a merge worker. It does not listen on client ports, needs `interserver_http_port` or `interserver_https_port`, and reads without the filesystem cache. It joins `Replicated` databases through `ON CLUSTER` DDL, in the replica group `merge_workers` by default. It does not merge `SharedCatalogMergeTree` tables yet.

| Statement | Effect |
|-----------|--------|
| `SYSTEM SCMT GC` | Runs one round of garbage collection. Works only on the current garbage collection leader; rounds also run in the background. |
| `SYSTEM SCMT SELF CLEANUP` | Gives up unfinished writes that this server no longer tracks, so that garbage collection can delete them. |
| `SYSTEM CHECK SCMT CATALOG [db.]table` | Checks the catalog of a table and returns one row per violation, or no rows if it finds none. |

### Known limits

* Parts of `SharedCatalogMergeTree` tables are never merged, and the catalog log in Keeper is never truncated. Both grow with every insert.
* Concurrent inserts into one partition of a `SharedCatalogMergeTree` table on the same server can fail with `Temporary part ... already added`. Send them one at a time, with `async_insert = 0` (the default is `1`).
* `BACKUP` of a `SharedCatalogMergeTree` table reports success but saves only the table definition, **not the data**.
* The catalog is always in the server's main Keeper cluster, so only servers on that cluster can share a table. Tables cannot share parts with each other yet; the design allows it only within one tenant and one Keeper cluster.
* With `metadata_type = local`, a write to a `rados` disk that fails before it is committed can leave RADOS objects (stripes) behind. Nothing removes them automatically.
* The first `rados` disk that uses a RADOS namespace fixes its `stripe_size`. A disk with a different value does not start.

### Design documents

* [Design](design/clickhouse-on-ceph.md): architecture, decisions, and what each work item changed
* [Protocol specification](design/clickhouse-on-ceph-protocol.md): the Keeper layout and every catalog write
* [Project plan](design/clickhouse-on-ceph-plan.md): phases, work items, and exit criteria
* [`librados` load tests](design/clickhouse-on-ceph-load-spike.md): why the `rados` disk needs a glibc build

## How To Install (Linux, macOS, FreeBSD)

```
curl https://clickhouse.com/ | sh
```
Or skip the install: try [ClickHouse Cloud](https://console.clickhouse.cloud/signUp?utm_medium=referral&utm_source=github) for free and start querying in minutes.

## Useful Links

* [Official website](https://clickhouse.com/) has a quick high-level overview of ClickHouse on the main page.
* [ClickHouse Cloud](https://clickhouse.com/cloud) ClickHouse as a service, built by the creators and maintainers.
* [Tutorial](https://clickhouse.com/docs/getting_started/tutorial/) shows how to set up and query a small ClickHouse cluster.
* [Documentation](https://clickhouse.com/docs/) provides more in-depth information.
* [YouTube channel](https://www.youtube.com/c/ClickHouseDB) has a lot of content about ClickHouse in video format.
* [Slack](https://clickhouse.com/slack) and [Telegram](https://telegram.me/clickhouse_en) allow chatting with ClickHouse users in real-time.
* [Blog](https://clickhouse.com/blog/) contains various ClickHouse-related articles, as well as announcements and reports about events.
* [X](https://x.com/ClickHouseDB) and [LinkedIn](https://www.linkedin.com/company/clickhouseinc/) for short news.
* [Code Browser (github.dev)](https://github.dev/ClickHouse/ClickHouse) with syntax highlighting, powered by github.dev.
* [Contact us](https://clickhouse.com/company/contact) to discuss your use case with a ClickHouse expert.

## Monthly Release & Community Call
The [ClickHouse **26.9** Release Call](https://www.youtube.com/watch?v=wLrTlU5LLWI) took place on September 17, 2026 — watch the recording and the [slides](https://presentations.clickhouse.com/2026-release-26.9/).

The [ClickHouse **26.8** Release Call](https://www.youtube.com/watch?v=5A9gRYE0v2M) took place on August 27, 2026 — watch the recording and the [slides](https://presentations.clickhouse.com/2026-release-26.8/).

The [ClickHouse **26.7** Release Call](https://www.youtube.com/watch?v=mKBNLaFOVDA) took place on July 23, 2026 — watch the recording and the [slides](https://presentations.clickhouse.com/2026-release-26.7/).

The [ClickHouse **26.6** special "10 Year Anniversary" Release Call](https://www.youtube.com/watch?v=-NmqMH9y4EY) — recording and [slides](https://presentations.clickhouse.com/2026-release-26.6/).

Watch all release presentations and videos at [ClickHouse Theater](https://presentations.clickhouse.com/) and [YouTube Playlist](https://www.youtube.com/playlist?list=PL0Z2YDlm0b3jAlSy1JxyP8zluvXaN3nxU).

## Upcoming Events

Keep an eye out for upcoming meetups and events around the world.
Want to speak? Apply [here](https://forms.gle/3h4XCEENJZ3eaVGy7)
You can also peruse [ClickHouse Events](https://clickhouse.com/company/news-events) for a list of all upcoming trainings, meetups, speaking engagements, etc.

Upcoming meetups
* [Observability with ClickStack Fundamentals (KubeCon Training)](https://luma.com/clickh-migc) – November 9th, 2026
* [AI Builders Night](https://luma.com/clickh-z8rr) – November 9th, 2026
* [ClickHouse ClubHouse - Atlanta](https://luma.com/clickh-hv90) – November 10th, 2026
* [KubeCon NA 2026: Afterparty Social](https://luma.com/vgcotljq) – November 10th, 2026
* [AprèsKube SLC: Keyboards & Keys](https://luma.com/apreskube-slc) – November 11th, 2026
* [2026 Super Demo Day](https://luma.com/2a7wm1zs) – November 16th, 2026
* [AI Infrastructure Night](https://luma.com/1ihtxydc) – November 17th, 2026
* [San Francisco Data Engineering Meetup with ClickHouse](https://luma.com/clickh-z0ty) – November 17th, 2026
* [Matinée de l'Observabilité — Paris](https://luma.com/clickh-bvnl) – November 17th, 2026
* [Build it. Trace it. Ship it. — a Demo Night with Langfuse](https://luma.com/clickh-1tj5) – November 17th, 2026
* [Hands-on training: Agent Observability with Langfuse](https://luma.com/clickh-1p8m) – November 18th, 2026
* [Toronto Data Engineering Meetup with ClickHouse](https://luma.com/clickh-4120) – November 18th, 2026
* [ClickHouse Meetup - Seattle: Real-Time Analytics in Production](https://luma.com/clickh-0alm) – November 19th, 2026
* [Search Week After Party: Pub Quiz by Qdrant with ClickHouse](https://luma.com/londonsearchweek_2026) – November 24th, 2026
* [ClickHouse x OliveYoung x NxtCloud 서울 밋업](https://luma.com/clickh-gb3i) – November 25th, 2026
* [Maxa x ClickHouse: Data Developer Meetup MTL](https://luma.com/4812th4n) – November 26th, 2026
* [Scaling Data Systems with ClickHouse Cyprus Meetup](https://luma.com/clickh-hs3o) – November 26th, 2026
* [See What Your Agent Did: Trace it. Debug it. Ship it.](https://luma.com/clickh-k5ti) – November 26th, 2026
* [House Party Las Vegas](https://luma.com/85fo8u3e) – December 1st, 2026
* [AI Builders and Databases Munich](https://luma.com/clickh-rsxf) – December 3rd, 2026
* [kickoff(): hack, demo, play FC27 at Fulham's Craven Cottage](https://luma.com/clickh-gqb5) – December 17th, 2026



Recent meetups
* [AI Builders and Databases Tel Aviv](https://luma.com/clickh-satv) - October 12th, 2026
* [Hands-on training: Agent Observability with Langfuse in New York](https://luma.com/piww2zyw) - October 15th, 2026
* [Hands-on training: Agent Observability with Langfuse in Menlo Park](https://luma.com/clickh-3qe8) - October 19th, 2026
* [AI Builders and Databases London](https://luma.com/clickh-ykgp) - October 21st, 2026
* [AI Builders and Databases Dubai](https://luma.com/clickh-vtzf) - October 22nd, 2026
* [AI Builders Night New York @ Modal](https://luma.com/clickh-qu9s) - November 3rd, 2026
* [LibreChat Meetup New York](https://luma.com/clickh-3qx0) - November 5th, 2026


## Recent Recordings

* **Recent Meetup Videos**: [Meetup Playlist](https://www.youtube.com/playlist?list=PL0Z2YDlm0b3iNDUzpY1S3L_iV4nARda_U) Whenever possible recordings of the ClickHouse Community Meetups are edited and presented as individual talks. 

## Interested in joining ClickHouse and making it your full-time job?

ClickHouse is a nice DBMS, and it's a good place to work.

Check out our **current openings** here: https://clickhouse.com/company/careers

Email: careers@clickhouse.com!
