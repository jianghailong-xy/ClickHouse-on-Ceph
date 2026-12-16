# ClickHouse on Ceph

This repository is a fork of [ClickHouse](https://github.com/ClickHouse/ClickHouse) that adds native Ceph storage (a `rados` disk through `librados`), elastic shards, and merges on dedicated nodes, built around a shared-data table engine, `SharedCatalogMergeTree`. **It is in development and is not ready for production.** The official ClickHouse packages and install command do not include these changes; to use them, build this repository.

See the [ClickHouse on Ceph guide](design/clickhouse-on-ceph-guide.md) for:

* [the architecture](design/clickhouse-on-ceph-guide.md#architecture) and [the status](design/clickhouse-on-ceph-guide.md#status);
* [building with the `rados` disk](design/clickhouse-on-ceph-guide.md#building-with-the-rados-disk), [configuring it](design/clickhouse-on-ceph-guide.md#configuring-a-rados-disk), and [using `SharedCatalogMergeTree`](design/clickhouse-on-ceph-guide.md#using-sharedcatalogmergetree);
* [operations and status checks](design/clickhouse-on-ceph-guide.md#operations-and-status-checks) and [known limits](design/clickhouse-on-ceph-guide.md#known-limits);
* [the design documents](design/clickhouse-on-ceph-guide.md#design-documents).

ClickHouse is licensed under the [Apache License 2.0](LICENSE); so is this fork.
