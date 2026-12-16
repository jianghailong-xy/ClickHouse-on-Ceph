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

This repository is a fork of ClickHouse that adds native Ceph storage (a `rados` disk through `librados`), elastic shards, and merges on dedicated nodes, built around a shared-data table engine, `SharedCatalogMergeTree`. **It is in development and is not ready for production.** The rest of this README is the upstream one: its install command and links are for the official ClickHouse and do not include these changes.

See the [ClickHouse on Ceph guide](design/clickhouse-on-ceph-guide.md) for the architecture, status, build and configuration, and known limits.

### Operations and status checks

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

-- The bucket map: one row per bucket, with the shard that serves it.
SELECT table, epoch, bucket_count, bucket, shard FROM system.bucket_map WHERE database = 'demo';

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

The [guide](design/clickhouse-on-ceph-guide.md#server-setting-and-system-statements) describes these statements, and its [known limits](design/clickhouse-on-ceph-guide.md#known-limits) list what to watch for.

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
