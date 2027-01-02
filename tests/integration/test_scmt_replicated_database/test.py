# P1.19: `SharedCatalogMergeTree` tables in a `Replicated` database (design section 5.12), where it takes several
# servers or a restart. The database stores a stub of each table, and the shared catalog of the table keeps its
# definition. The stateless test `06002_scmt_replicated_database` covers what one server shows; this module covers:
# - a new replica of the database, which creates the table from the stub with the definition read from the catalog;
# - the last replica dropping a database: it marks and purges a catalog with no other attachment, while a non-last
#   replica drop, or another attachment whose server is stopped, leaves the catalog live and readable;
# - a stopped server whose replica, the last one of the database, is removed: when the server starts again, its table does
#   not attach the catalog again, which another database keeps live (`06349_scmt_removed_database_replica` detaches the
#   database instead);
# - tables that are not loaded yet after a restart (`lazy_load_tables`) and move to another database, whose activation in the
#   background must not register the old database again;
# - `SYSTEM RESTORE DATABASE REPLICA` of a removed database with two replicas, which attaches the catalog again;
# - a lost replica that recovers: it matches the table by UUID, and its drop of a table that left the database is local
#   to it and never marks the shared catalog dropped (the hazard of a live table purged by GC);
# - a server that joins a database again after it dropped the database with a table detached `PERMANENTLY`, which another
#   replica attached since then; the same for `MergeTree` and `ReplicatedMergeTree` tables;
# - a lost replica that recovers and has tables detached `PERMANENTLY` that another replica attached since then;
# - a server that starts while Keeper is unreachable: the table loads from the stub and the node's metadata cache
#   without a Keeper call, its columns and definition are shown, and reads fail retryably until Keeper is back;
# - the same when the metadata cache has no definition of the table: the server starts, and the table is loaded with the
#   definition of its catalog once Keeper is back.
# P2.1: a merge worker (`<merge_worker>1</merge_worker>`, design section 8.1) is a replica of the databases without
# serving client queries:
# - it listens on no client port, answers health checks on the interserver port, and its introspection port refuses DDL
#   and data-modifying queries;
# - it joins a database through `ON CLUSTER` DDL and receives the DDL of the database, in a replica group of its own
#   that keeps it out of the cluster of the database on the query nodes;
# - it reads the sources of merges without the filesystem cache.
# P2.3: with `merges_executor = 'service'` the worker schedules and executes the merges of a `SharedCatalogMergeTree`
# table, reading its sources without the filesystem cache; the query node takes no part.
# P2.6: a mutation is committed once to the shared catalog, by the replica that runs the query, and executed by the worker.
# P2.7: an `ALTER` is committed once to the shared catalog, and every node takes the new metadata from it: the other query
# node, the worker, which converts the parts, and a server that was down, which then starts without Keeper from the
# definition it rewrote on its disk. `ON CLUSTER` is refused also by a host that executes the query of another initiator.
# P3.4: every test runs on each object storage of `helpers/shared_catalog_storage.py`, in a cluster of its own: on MinIO, and on a `rados`
# disk in Ceph. P5.1: the worker also merges, mutates and rebuilds projections.

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.network import PartitionManager
from helpers.shared_catalog_storage import create_storage, storages
from helpers.test_tools import assert_eq_with_retry

# The cluster of the object storage that the tests run on now, set by `started_cluster`.
cluster = storage = None
node1 = node2 = worker = None

CATALOG_ROOT = "/clickhouse/scmt"
# A DDL query does not wait for a replica that is stopped.
NO_WAIT = {"distributed_ddl_task_timeout": 0}


def add_node(name, extra_configs, **kwargs):
    return cluster.add_instance(
        name,
        main_configs=["configs/config.xml", f"configs/storage_{storage.name}.xml"] + extra_configs,
        with_zookeeper=True,
        # The catalog requires these Keeper features, and a catalog node refuses to start without them. The harness turns Keeper
        # feature flags on and off at random.
        keeper_required_feature_flags=["create_if_not_exists", "check_not_exists", "check_stat"],
        **storage.instance_options,
        **kwargs,
    )


@pytest.fixture(scope="module", params=storages("minio", "rados"))
def started_cluster(request):
    global cluster, storage, node1, node2, worker
    cluster = ClickHouseCluster(__file__, name=request.param)
    storage = create_storage(request.param, cluster, {"shared": {"minio": "root", "rados": "scmt/shared"}})
    cache_and_merge_cluster = ["configs/storage_with_cache.xml", "configs/query_and_merge_cluster.xml"]
    node1 = add_node("node1", cache_and_merge_cluster, macros={"replica": "r1"}, stay_alive=True)
    node2 = add_node("node2", ["configs/not_gc_leader.xml"], stay_alive=True)
    worker = add_node(
        "worker",
        ["configs/not_gc_leader.xml", *cache_and_merge_cluster, "configs/merge_worker.xml"],
        macros={"replica": "worker"},
    )
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def create_database(node, name, replica):
    node.query(
        f"CREATE DATABASE {name} ENGINE = Replicated('/clickhouse/databases/{name}', 's1', '{replica}')"
    )


def table_uuid(node, database, table):
    return node.query(
        f"SELECT uuid FROM system.tables WHERE database = '{database}' AND name = '{table}'"
    ).strip()


def catalog_exists(uuid):
    return cluster.get_kazoo_client("zoo1").exists(f"{CATALOG_ROOT}/tables/{uuid}") is not None


def drop_state(uuid):
    """The state in `T/dropped`, or None before the first `DROP TABLE` of the catalog."""
    zk = cluster.get_kazoo_client("zoo1")
    path = f"{CATALOG_ROOT}/tables/{uuid}/dropped"
    if zk.exists(path) is None:
        return None
    record, _ = zk.get(path)
    # `[format][state][entry]`, the state is `live` 0, `dropped` 1 or `purging` 2.
    return {0: "live", 1: "dropped", 2: "purging"}[record[1]]


def owner_node(owner):
    return "".join(
        chr(byte)
        if (48 <= byte <= 57 or 65 <= byte <= 90 or 97 <= byte <= 122 or byte == 95)
        else f"%{byte:02X}"
        for byte in owner.encode()
    )


def catalog_owners(uuid):
    path = f"{CATALOG_ROOT}/tables/{uuid}/attachments"
    zk = cluster.get_kazoo_client("zoo1")
    if zk.exists(path) is None:
        return set()
    return set(zk.get_children(path))


def replicated_owner(database):
    return owner_node(f"replicated:default:/clickhouse/databases/{database}")


def database_owner(node, database):
    uuid = node.query(f"SELECT uuid FROM system.databases WHERE name = '{database}'").strip()
    return owner_node(f"database:{uuid}")


def run_gc_round():
    # `node1` is the only node eligible as the GC leader, and becomes the leader once its candidate is first.
    node1.query_with_retry("SYSTEM SCMT GC", retry_count=120, sleep_time=0.5)


def test_new_replica(started_cluster):
    create_database(node1, "new_replica", "r1")
    node1.query(
        "CREATE TABLE new_replica.t (k UInt64, v String DEFAULT 'x' COMMENT 'a value') "
        "ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'shared', index_granularity = 64 "
        "COMMENT 'a table of the shared catalog'"
    )
    node1.query("INSERT INTO new_replica.t (k) SELECT number FROM numbers(100)")
    uuid = table_uuid(node1, "new_replica", "t")

    # The database keeps a stub of the table: no columns, no sorting key, no settings.
    stub = (
        cluster.get_kazoo_client("zoo1")
        .get("/clickhouse/databases/new_replica/metadata/t")[0]
        .decode()
    )
    assert "ENGINE = SharedCatalogMergeTree" in stub, stub
    for absent in ["UInt64", "ORDER BY", "disk", "COMMENT"]:
        assert absent not in stub, stub

    # The new replica recovers from the metadata of the database. It has no definition of the table in its metadata
    # cache, so it reads the definition from the catalog, and serves the parts of the first replica.
    create_database(node2, "new_replica", "r2")
    node2.query("SYSTEM SYNC DATABASE REPLICA new_replica")
    assert node2.contains_in_log(
        f"The node has no definition of table {uuid} in its metadata cache: reading it from the catalog"
    )
    assert node2.query("SHOW CREATE TABLE new_replica.t") == node1.query(
        "SHOW CREATE TABLE new_replica.t"
    )
    assert (
        node2.query(
            "SELECT name, type, default_expression, comment FROM system.columns "
            "WHERE database = 'new_replica' AND table = 't' ORDER BY position FORMAT TSVRaw"
        )
        == "k\tUInt64\t\t\nv\tString\t'x'\ta value\n"
    )
    assert (
        node2.query("SELECT count(), sum(k), any(v) FROM new_replica.t")
        == "100\t4950\tx\n"
    )
    node2.query("INSERT INTO new_replica.t (k) VALUES (1000)")
    assert_eq_with_retry(
        node1,
        "SELECT count(), sum(k) FROM new_replica.t",
        "101\t5950\n",
        retry_count=120,
        sleep_time=0.5,
    )

    # `DROP DATABASE` drops one replica of the database: the catalog stays live, and the other replica serves it.
    node2.query("DROP DATABASE new_replica SYNC")
    assert drop_state(uuid) is None
    assert node1.query("SELECT count(), sum(k) FROM new_replica.t") == "101\t5950\n"

    node1.query("DROP TABLE new_replica.t SYNC")
    assert drop_state(uuid) == "dropped"
    node1.query("DROP DATABASE new_replica SYNC")


def test_drop_last_database_replica(started_cluster):
    create_database(node1, "drop_last", "r1")
    create_database(node2, "drop_last", "r2")
    node1.query(
        "CREATE TABLE drop_last.t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'shared'"
    )
    node1.query("INSERT INTO drop_last.t SELECT number FROM numbers(10)")
    node2.query("SYSTEM SYNC DATABASE REPLICA drop_last")
    uuid = table_uuid(node1, "drop_last", "t")

    node2.query("DROP DATABASE drop_last SYNC")
    assert drop_state(uuid) is None
    run_gc_round()
    assert catalog_exists(uuid)
    assert node1.query("SELECT count(), sum(k) FROM drop_last.t") == "10\t45\n"

    node1.query("DROP DATABASE drop_last SYNC")
    assert drop_state(uuid) == "dropped"
    run_gc_round()
    assert not catalog_exists(uuid)


def test_drop_last_database_replica_with_another_attachment(started_cluster):
    create_database(node1, "drop_attached", "r1")
    create_database(node2, "drop_attached", "r2")
    node1.query(
        "CREATE TABLE drop_attached.t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'shared'"
    )
    node1.query("INSERT INTO drop_attached.t SELECT number FROM numbers(10)")
    node2.query("SYSTEM SYNC DATABASE REPLICA drop_attached")
    uuid = table_uuid(node1, "drop_attached", "t")
    show_create = node1.query("SHOW CREATE TABLE drop_attached.t")

    node2.query("DROP DATABASE drop_attached SYNC")
    create_database(node2, "another_attachment", "r2")
    node2.exec_in_container(["rm", "-f", f"/var/lib/clickhouse/shared_catalog/metadata_cache/{uuid}.sql"])
    node2.query(
        f"CREATE TABLE another_attachment.t UUID '{uuid}' ENGINE = SharedCatalogMergeTree",
        settings={"database_replicated_allow_explicit_uuid": 1},
    )
    stub = (
        cluster.get_kazoo_client("zoo1")
        .get("/clickhouse/databases/another_attachment/metadata/t")[0]
        .decode()
    )
    assert f"ATTACH TABLE _ UUID '{uuid}'" in stub, stub
    assert "ENGINE = SharedCatalogMergeTree" in stub, stub
    for absent in ["UInt64", "ORDER BY", "SETTINGS"]:
        assert absent not in stub, stub
    assert node2.contains_in_log(
        f"The node has no definition of table {uuid} in its metadata cache: reading it from the catalog"
    )
    assert node2.query("SHOW CREATE TABLE another_attachment.t") == show_create.replace(
        "drop_attached.t", "another_attachment.t"
    )
    assert node2.query("SELECT count(), sum(k) FROM another_attachment.t") == "10\t45\n"
    node2.query("INSERT INTO another_attachment.t (k) VALUES (100)")
    assert node2.query("SELECT count(), sum(k) FROM another_attachment.t") == "11\t145\n"

    # A persistent attachment protects the catalog also while its server is stopped: an ephemeral reader alone cannot.
    node2.stop_clickhouse()
    node1.query("DROP DATABASE drop_attached SYNC")
    assert drop_state(uuid) is None
    run_gc_round()
    assert catalog_exists(uuid)

    node2.start_clickhouse()
    assert node2.query("SELECT count(), sum(k) FROM another_attachment.t") == "11\t145\n"
    node2.query("DROP DATABASE another_attachment SYNC")


def test_start_after_removal_of_database_replica(started_cluster):
    create_database(node2, "removed", "r2")
    node2.query(
        "CREATE TABLE removed.t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'shared'"
    )
    node2.query("INSERT INTO removed.t SELECT number FROM numbers(10)")
    uuid = table_uuid(node2, "removed", "t")
    node1.query("CREATE DATABASE keeps_live ENGINE = Atomic")
    node1.query(f"CREATE TABLE keeps_live.t UUID '{uuid}' ENGINE = SharedCatalogMergeTree")
    kept_owner = database_owner(node1, "keeps_live")
    assert catalog_owners(uuid) == {replicated_owner("removed"), kept_owner}

    # A start attaches nothing, and needs nothing to be attached again: the owner is still there.
    node2.restart_clickhouse()
    assert node2.query("SELECT count() FROM removed.t") == "10\n"

    node2.stop_clickhouse()
    node1.query(
        "SYSTEM DROP DATABASE REPLICA 'r2' FROM SHARD 's1' FROM ZKPATH '/clickhouse/databases/removed'"
    )
    assert catalog_owners(uuid) == {kept_owner}

    node2.start_clickhouse()
    error = node2.query_and_get_error("SELECT count() FROM removed.t")
    assert "SCMT_TABLE_NOT_SERVED" in error, error
    assert catalog_owners(uuid) == {kept_owner}

    node1.query("DROP DATABASE keeps_live SYNC")
    assert drop_state(uuid) == "dropped"
    node2.query("DROP DATABASE removed SYNC")
    run_gc_round()
    assert not catalog_exists(uuid)


def test_restore_of_database_with_two_replicas(started_cluster):
    zk = cluster.get_kazoo_client("zoo1")
    create_database(node1, "restored", "r1")
    create_database(node2, "restored", "r2")
    node1.query(
        "CREATE TABLE restored.t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'shared'"
    )
    node1.query("INSERT INTO restored.t SELECT number FROM numbers(10)")
    node2.query("SYSTEM SYNC DATABASE REPLICA restored")
    uuid = table_uuid(node1, "restored", "t")
    attachments = f"{CATALOG_ROOT}/tables/{uuid}/attachments"
    owner = replicated_owner("restored")
    # Stands for another database, which keeps the catalog live.
    zk.create(f"{attachments}/another", b"")

    for node in [node1, node2]:
        node.query("DETACH DATABASE restored")
    for replica in ["r1", "r2"]:
        node1.query(
            f"SYSTEM DROP DATABASE REPLICA '{replica}' FROM SHARD 's1' FROM ZKPATH '/clickhouse/databases/restored'"
        )
    assert catalog_owners(uuid) == {"another"}
    for node in [node1, node2]:
        node.query("ATTACH DATABASE restored")

    node1.query("SYSTEM RESTORE DATABASE REPLICA restored")
    assert catalog_owners(uuid) == {"another", owner}

    # The state in which two replicas are restored at once, and the first one has not registered the owner yet: it has its
    # replica in Keeper, and is not active. The second one registers the owner.
    node1.query("DETACH DATABASE restored")
    zk.delete(f"{attachments}/{owner}")
    node2.query("SYSTEM RESTORE DATABASE REPLICA restored")
    assert catalog_owners(uuid) == {"another", owner}

    node1.query("ATTACH DATABASE restored")
    for node in [node1, node2]:
        assert_eq_with_retry(node, "SELECT count() FROM restored.t", "10\n", retry_count=60, sleep_time=0.5)

    zk.delete(f"{attachments}/another")
    node1.query("DROP DATABASE restored SYNC")
    assert drop_state(uuid) is None
    node2.query("DROP DATABASE restored SYNC")
    assert drop_state(uuid) == "dropped"


def test_attachment_rename_and_exchange_with_restart(started_cluster):
    node1.query("CREATE DATABASE rename_a ENGINE = Atomic")
    node1.query("CREATE DATABASE rename_b ENGINE = Atomic")
    node1.query(
        "CREATE TABLE rename_a.t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'shared'"
    )
    node1.query(
        "CREATE TABLE rename_a.u (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'shared'"
    )
    t_uuid = table_uuid(node1, "rename_a", "t")
    u_uuid = table_uuid(node1, "rename_a", "u")
    node1.query("INSERT INTO rename_a.t SELECT number FROM numbers(10)")
    node1.query("INSERT INTO rename_a.u SELECT number FROM numbers(20)")

    node1.query("RENAME TABLE rename_a.t TO rename_b.t")
    node1.query("EXCHANGE TABLES rename_b.t AND rename_a.u")
    node1.restart_clickhouse()
    assert node1.query("SELECT count(), sum(k) FROM rename_a.u") == "10\t45\n"
    assert node1.query("SELECT count(), sum(k) FROM rename_b.t") == "20\t190\n"

    node1.query("DROP TABLE rename_a.u SYNC")
    node1.query("DROP TABLE rename_b.t SYNC")
    assert drop_state(t_uuid) == "dropped"
    assert drop_state(u_uuid) == "dropped"
    assert catalog_owners(t_uuid) == set()
    assert catalog_owners(u_uuid) == set()


def test_rename_right_after_restart(started_cluster):
    # The first use of the tables after a restart is their move to another database. The activation of a table registers its
    # database as an owner of the catalog, in the background, and must not bring the old database back after the owner moved.
    # The tables are not loaded at that moment (`lazy_load_tables`), so the move itself starts the activation.
    count = 10
    for database in ("restart_a", "restart_b"):
        node1.query(
            f"CREATE DATABASE {database} ENGINE = Atomic SETTINGS lazy_load_tables = 1"
        )
    for i in range(count):
        node1.query(
            f"CREATE TABLE restart_a.t{i} (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'shared'"
        )
    uuids = [table_uuid(node1, "restart_a", f"t{i}") for i in range(count)]

    node1.restart_clickhouse()
    assert (
        node1.query(
            "SELECT DISTINCT engine FROM system.tables WHERE database = 'restart_a'"
        )
        == "TableProxy\n"
    )
    node1.query(
        "".join(f"RENAME TABLE restart_a.t{i} TO restart_b.t{i};" for i in range(count))
    )

    # A query returns only after the activation of the table, so no registration is in flight below.
    for i in range(count):
        assert node1.query(f"SELECT count() FROM restart_b.t{i}") == "0\n"
    owner = database_owner(node1, "restart_b")
    assert [catalog_owners(uuid) for uuid in uuids] == [{owner}] * count

    node1.query("DROP DATABASE restart_b SYNC")
    node1.query("DROP DATABASE restart_a SYNC")
    assert [drop_state(uuid) for uuid in uuids] == ["dropped"] * count


def test_drop_last_replica_retry_after_failure(started_cluster):
    create_database(node1, "retry_drop", "r1")
    create_database(node2, "retry_drop", "r2")
    node1.query(
        "CREATE TABLE retry_drop.t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'shared'"
    )
    node1.query("INSERT INTO retry_drop.t SELECT number FROM numbers(10)")
    node2.query("SYSTEM SYNC DATABASE REPLICA retry_drop")
    uuid = table_uuid(node1, "retry_drop", "t")
    database_path = "/clickhouse/databases/retry_drop"

    node2.query("DROP DATABASE retry_drop SYNC")
    assert drop_state(uuid) is None
    node1.query("SYSTEM ENABLE FAILPOINT database_replicated_drop_after_replicas_tombstone")
    error = node1.query_and_get_error("DROP DATABASE retry_drop SYNC")
    assert "Injecting failure after removing the last replica set" in error, error
    assert drop_state(uuid) is None
    root_before_retry = cluster.get_kazoo_client("zoo1").get(database_path)[0]

    new_incarnation_error = node1.query_and_get_error(
        f"CREATE DATABASE retry_drop ENGINE = Replicated('{database_path}', 's1', 'r1')"
    )
    node2.query(f"SYSTEM DROP DATABASE REPLICA 'r1' FROM SHARD 's1' FROM ZKPATH '{database_path}'")
    assert root_before_retry == b"DROPPED"
    assert new_incarnation_error != ""
    assert drop_state(uuid) == "dropped"
    assert cluster.get_kazoo_client("zoo1").exists(database_path) is None
    run_gc_round()
    assert not catalog_exists(uuid)

    node2.query(f"CREATE DATABASE retry_drop ENGINE = Replicated('{database_path}', 's1', 'r2')")
    error = node2.query_and_get_error(
        f"CREATE TABLE retry_drop.t UUID '{uuid}' ENGINE = SharedCatalogMergeTree",
        settings={"database_replicated_allow_explicit_uuid": 1},
    )
    assert "UNKNOWN_TABLE" in error, error
    node2.query("DROP DATABASE retry_drop SYNC")


def test_lost_replica_recovery(started_cluster):
    create_database(node1, "recovery", "r1")
    cluster.get_kazoo_client("zoo1").set(
        "/clickhouse/databases/recovery/logs_to_keep", b"10"
    )
    create_database(node2, "recovery", "r2")
    for table in ["renamed", "detached"]:
        node1.query(
            f"CREATE TABLE recovery.{table} (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k "
            "SETTINGS disk = 'shared'"
        )
        node1.query(f"INSERT INTO recovery.{table} SELECT number FROM numbers(10)")
    node2.query("SYSTEM SYNC DATABASE REPLICA recovery")
    detached_uuid = table_uuid(node2, "recovery", "detached")

    # While `node2` is stopped, one table is renamed, and the other leaves the metadata of the database with its catalog
    # live. More entries than `logs_to_keep` follow, so `node2` starts as a lost replica and recovers.
    node2.stop_clickhouse()
    node1.query("RENAME TABLE recovery.renamed TO recovery.renamed_2", settings=NO_WAIT)
    node1.query("DETACH TABLE recovery.detached PERMANENTLY", settings=NO_WAIT)
    for i in range(8):
        node1.query(
            f"CREATE TABLE recovery.tmp_{i} (n UInt64) ENGINE = Memory", settings=NO_WAIT
        )
        node1.query(f"DROP TABLE recovery.tmp_{i} SYNC", settings=NO_WAIT)
    node2.start_clickhouse()

    tables = "SELECT name, uuid FROM system.tables WHERE database = 'recovery' ORDER BY name"
    assert_eq_with_retry(
        node2, tables, node1.query(tables), retry_count=120, sleep_time=0.5
    )
    assert node2.contains_in_log("Replica seems to be lost")
    # Matched by UUID and renamed: the table keeps its catalog.
    assert node2.query("SELECT count(), sum(k) FROM recovery.renamed_2") == "10\t45\n"

    # The recovery dropped the other table on `node2` alone: its catalog is not marked dropped, and a GC round, which
    # purges a dropped catalog at once in this configuration, keeps it. The shared owner of the replicated database
    # remains, because this path does not move a shared table to the broken-tables database.
    assert drop_state(detached_uuid) is None
    assert catalog_owners(detached_uuid) == {replicated_owner("recovery")}
    run_gc_round()
    assert catalog_exists(detached_uuid)
    node2.query("CREATE DATABASE check_recovery ENGINE = Atomic")
    node2.query(
        f"CREATE TABLE check_recovery.detached UUID '{detached_uuid}' ENGINE = SharedCatalogMergeTree"
    )
    assert (
        node2.query("SELECT count(), sum(k) FROM check_recovery.detached")
        == "10\t45\n"
    )

    node2.query("DROP DATABASE check_recovery SYNC")
    node2.query("DROP DATABASE recovery SYNC")
    node1.query("DROP TABLE recovery.renamed_2 SYNC")
    node1.query("DROP DATABASE recovery SYNC")


def test_join_again_after_drop_with_detached_table(started_cluster):
    database = "rejoin"
    engines = {
        "mt": "MergeTree ORDER BY k",
        "mt_shared": "MergeTree ORDER BY k SETTINGS disk = 'shared'",
        "rmt": "ReplicatedMergeTree ORDER BY k",
        "scmt": "SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'shared'",
    }
    sum_query = f"SELECT count(), sum(k) FROM {database}."
    create_database(node1, database, "r1")
    create_database(node2, database, "r2")
    for table, engine in engines.items():
        node1.query(f"CREATE TABLE {database}.{table} (k UInt64) ENGINE = {engine}")
        node1.query(f"INSERT INTO {database}.{table} SELECT number FROM numbers(10)")
    uuids = {table: table_uuid(node1, database, table) for table in engines}
    node2.query(f"SYSTEM SYNC REPLICA {database}.rmt")
    for table in engines:
        node1.query(f"DETACH TABLE {database}.{table} PERMANENTLY")

    node1.query(f"DROP DATABASE {database} SYNC")
    for table in engines:
        node2.query(f"ATTACH TABLE {database}.{table}")
    create_database(node1, database, "r1")
    node1.query(f"SYSTEM SYNC DATABASE REPLICA {database}", timeout=60)

    assert {table: table_uuid(node1, database, table) for table in engines} == uuids
    # The new replica of a `MergeTree` table is empty, as for a table that was not detached. The others get the data back.
    node1.query(f"SYSTEM SYNC REPLICA {database}.rmt")
    for table in ["mt", "mt_shared"]:
        assert node1.query(sum_query + table) == "0\t0\n"
        node1.query(f"INSERT INTO {database}.{table} VALUES (1)")
        assert node1.query(sum_query + table) == "1\t1\n"
    for table in ["rmt", "scmt"]:
        assert node1.query(sum_query + table) == "10\t45\n"

    # The old data of the replica is not deleted.
    for disk_path, table in [("", "mt"), ("disks/shared/", "mt_shared"), ("", "rmt")]:
        trash = f"/var/lib/clickhouse/{disk_path}trash/store/{uuids[table][:3]}/{uuids[table]}"
        assert "all_" in node1.exec_in_container(["bash", "-c", f"ls {trash}/*"])

    node1.query(f"DROP DATABASE {database} SYNC")
    for table in engines:
        node2.query(f"DROP TABLE {database}.{table} SYNC", settings=NO_WAIT)
    node2.query(f"DROP DATABASE {database} SYNC")


def test_lost_replica_recovery_with_detached_table(started_cluster):
    database = "recovery_detached"
    create_database(node1, database, "r1")
    cluster.get_kazoo_client("zoo1").set(
        f"/clickhouse/databases/{database}/logs_to_keep", b"5"
    )
    create_database(node2, database, "r2")
    engines = {
        "mt": "MergeTree ORDER BY k",
        "scmt": "SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'shared'",
        "scmt_to_rename": "SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'shared'",
        "still_detached": "MergeTree ORDER BY k",
    }
    for table, engine in engines.items():
        node1.query(f"CREATE TABLE {database}.{table} (k UInt64) ENGINE = {engine}")
    node2.query(f"SYSTEM SYNC DATABASE REPLICA {database}")
    for table in engines:
        node2.query(f"INSERT INTO {database}.{table} SELECT number FROM numbers(10) SETTINGS async_insert = 0")
        node1.query(f"DETACH TABLE {database}.{table} PERMANENTLY")
    node2.query(f"SYSTEM SYNC DATABASE REPLICA {database}")

    # The tables are attached while `node2` does not have the database, and it recovers as a lost replica after that.
    node2.query(f"DETACH DATABASE {database}")
    for table in ["mt", "scmt", "scmt_to_rename"]:
        node1.query(f"ATTACH TABLE {database}.{table}", settings=NO_WAIT)
    node1.query(
        f"RENAME TABLE {database}.scmt_to_rename TO {database}.scmt_renamed", settings=NO_WAIT
    )
    for i in range(8):
        node1.query(f"CREATE TABLE {database}.tmp_{i} (n UInt64) ENGINE = Memory", settings=NO_WAIT)
    node2.query(f"ATTACH DATABASE {database}")
    node2.query(f"SYSTEM SYNC DATABASE REPLICA {database}", timeout=60)
    assert node2.contains_in_log(f"DatabaseReplicated ({database}): Will recover replica with staled log pointer")

    for table in ["mt", "scmt", "scmt_renamed"]:
        assert node2.query(f"SELECT count(), sum(k) FROM {database}.{table}") == "10\t45\n"
    assert (
        node2.query(f"SELECT table FROM system.detached_tables WHERE database = '{database}'")
        == "still_detached\n"
    )

    node2.query(f"DROP DATABASE {database} SYNC")
    node1.query(f"DROP DATABASE {database} SYNC")


def test_start_without_keeper(started_cluster):
    create_database(node1, "no_keeper", "r1")
    node1.query(
        "CREATE DICTIONARY no_keeper.d (k UInt64, v String) PRIMARY KEY k "
        "SOURCE(CLICKHOUSE(QUERY 'SELECT number AS k, toString(number) AS v FROM numbers(10)')) "
        "LIFETIME(0) LAYOUT(FLAT())"
    )
    node1.query(
        "CREATE TABLE no_keeper.t (k UInt64, v String DEFAULT dictGet('no_keeper.d', 'v', k)) "
        "ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'shared'"
    )
    node1.query("INSERT INTO no_keeper.t (k) SELECT number FROM numbers(10)")
    show_create = node1.query("SHOW CREATE TABLE no_keeper.t")

    with PartitionManager() as pm:
        pm.drop_instance_zk_connections(
            node1, action="REJECT --reject-with tcp-reset"
        )
        node1.restart_clickhouse()

        # The table is loaded from the stub and the metadata cache: no Keeper call fails its load.
        columns, error = node1.query_and_get_answer_with_error(
            "SELECT name, type, default_expression FROM system.columns "
            "WHERE database = 'no_keeper' AND table = 't' ORDER BY position FORMAT TSVRaw"
        )
        assert error == "", error
        assert columns == "k\tUInt64\t\nv\tString\tdictGet('no_keeper.d', 'v', k)\n"
        assert node1.query("SHOW CREATE TABLE no_keeper.t") == show_create
        # The definition, not the stub, gave the loading dependencies.
        assert (
            node1.query(
                "SELECT loading_dependencies_database, loading_dependencies_table FROM system.tables "
                "WHERE database = 'no_keeper' AND name = 't'"
            )
            == "['no_keeper']\t['d']\n"
        )
        # Reads need the catalog.
        assert "SCMT_TABLE_NOT_SERVED" in node1.query_and_get_error(
            "SELECT count() FROM no_keeper.t"
        )

    assert_eq_with_retry(
        node1,
        "SELECT count(), sum(k) FROM no_keeper.t",
        "10\t45\n",
        retry_count=120,
        sleep_time=0.5,
    )
    # DDL waits for the database, which stays read-only until it has connected to Keeper again.
    assert_eq_with_retry(
        node1,
        "SELECT is_readonly FROM system.database_replicas WHERE database = 'no_keeper'",
        "0\n",
        retry_count=120,
        sleep_time=0.5,
    )
    node1.query("DROP TABLE no_keeper.t SYNC")
    node1.query("DROP DATABASE no_keeper SYNC")


@pytest.mark.parametrize("async_load_databases", ["true", "false"])
def test_start_without_keeper_and_cached_definition(started_cluster, async_load_databases):
    # The node has only the stub of the table: the definition is in the catalog alone, which the server cannot read when
    # it starts. With `async_load_databases = false` the server waits for the load of every table before it serves.
    database = f"no_definition_{async_load_databases}"
    config = "/etc/clickhouse-server/config.d/async_load_databases.xml"
    create_database(node1, database, "r1")
    node1.query(
        f"CREATE DICTIONARY {database}.d (k UInt64, v String) PRIMARY KEY k "
        "SOURCE(CLICKHOUSE(QUERY 'SELECT number AS k, toString(number) AS v FROM numbers(10)')) "
        "LIFETIME(0) LAYOUT(FLAT())"
    )
    node1.query(
        f"CREATE TABLE {database}.t (k UInt64, v String DEFAULT dictGet('{database}.d', 'v', k)) "
        "ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'shared' COMMENT 'a table of the shared catalog'"
    )
    node1.query(f"INSERT INTO {database}.t (k) SELECT number FROM numbers(10)")
    show_create = node1.query(f"SHOW CREATE TABLE {database}.t")
    node1.query(
        f"CREATE TABLE {database}.purged (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'shared'"
    )
    purged_uuid = table_uuid(node1, database, "purged")
    cache = "/var/lib/clickhouse/shared_catalog/metadata_cache"
    cached_definition = f"{cache}/{table_uuid(node1, database, 't')}.sql"

    try:
        node1.replace_config(
            config, f"<clickhouse><async_load_databases>{async_load_databases}</async_load_databases></clickhouse>"
        )
        with PartitionManager() as pm:
            pm.drop_instance_zk_connections(node1, action="REJECT --reject-with tcp-reset")
            node1.stop_clickhouse()
            node1.exec_in_container(["rm", cached_definition, f"{cache}/{purged_uuid}.sql"])
            # GC purged the catalog of the other table meanwhile: its definition does not exist any more.
            cluster.get_kazoo_client("zoo1").delete(f"{CATALOG_ROOT}/tables/{purged_uuid}", recursive=True)
            node1.start_clickhouse(wait_start=False)
            started = node1.query_with_retry(
                "SELECT 1", retry_count=60, sleep_time=1, check_callback=lambda answer: answer == "1\n", ignore_error=True
            )
            assert started == "1\n", "the server does not start"

            observed = {
                name: node1.query_and_get_answer_with_error(query)
                for name, query in {
                    "tables": f"SELECT engine FROM system.tables WHERE database = '{database}' AND name = 't'",
                    "columns": f"SELECT count() FROM system.columns WHERE database = '{database}' AND table = 't'",
                    "read": f"SELECT k FROM {database}.t",
                    "describe": f"DESCRIBE TABLE {database}.t",
                    "has_column": f"SELECT hasColumnInTable('{database}', 't', 'k')",
                    "write": f"INSERT INTO {database}.t (k) VALUES (100)",
                    "show_create": f"SHOW CREATE TABLE {database}.t",
                }.items()
            }

        # The table is loaded without a restart.
        served = node1.query_with_retry(
            f"SELECT count(), sum(k), max(v) FROM {database}.t",
            retry_count=60,
            sleep_time=1,
            check_callback=lambda answer: answer == "10\t45\t9\n",
            ignore_error=True,
        )
        assert served == "10\t45\t9\n", "the table is not available after Keeper is reachable again"

        # It is the table of the catalog, with the dependencies of its definition.
        assert node1.query(f"SHOW CREATE TABLE {database}.t") == show_create
        assert (
            node1.query(
                f"SELECT loading_dependencies_table FROM system.tables WHERE database = '{database}' AND name = 't'"
            )
            == "['d']\n"
        )
        # DDL waits for the database, which stays read-only until it has connected to Keeper again.
        assert_eq_with_retry(
            node1,
            f"SELECT is_readonly FROM system.database_replicas WHERE database = '{database}'",
            "0\n",
            retry_count=120,
            sleep_time=0.5,
        )
        assert "HAVE_DEPENDENT_OBJECTS" in node1.query_and_get_error(
            f"DROP DICTIONARY {database}.d",
            settings={"check_table_dependencies": 1, "check_referential_table_dependencies": 1},
        )
        # The next start has the definition in the cache.
        assert "dictGet" in node1.exec_in_container(["cat", cached_definition])

        # While Keeper was unreachable, the table was listed, without a structure, and not a guessed one.
        assert observed["tables"] == ("SharedCatalogMergeTree\n", "")
        assert observed["columns"] == ("0\n", "")
        for name in ["read", "describe", "has_column", "write", "show_create"]:
            answer, error = observed[name]
            assert answer == "" and "SCMT_TABLE_NOT_SERVED" in error, (name, answer, error)

        # A table whose definition cannot be read is not served, and can be dropped.
        assert "SCMT_TABLE_NOT_SERVED" in node1.query_and_get_error(f"SELECT k FROM {database}.purged")
        node1.query(f"DROP TABLE {database}.purged SYNC")
        assert node1.query(f"SELECT name FROM system.tables WHERE database = '{database}' AND name = 'purged'") == ""
    finally:
        node1.exec_in_container(["rm", "-f", config])

    node1.query(f"DROP TABLE {database}.t SYNC")
    node1.query(f"DROP DATABASE {database} SYNC")


def port_is_open(node, port):
    return (
        node.exec_in_container(
            ["bash", "-c", f"(exec 3<>/dev/tcp/127.0.0.1/{port}) 2>/dev/null && echo open || echo closed"],
            nothrow=True,
        ).strip()
        == "open"
    )


def test_merge_worker_serves_no_clients(started_cluster):
    assert worker.contains_in_log("The server runs as a merge worker")

    # No client listener: HTTP, MySQL and PostgreSQL ports of the base configuration. The native port 9000 is the
    # introspection port of the worker. A query node has them all.
    for port in [8123, 9004, 9005]:
        assert not port_is_open(worker, port), port
        assert port_is_open(node1, port), port

    # The interserver port answers the health checks.
    for path in ["ping", "replicas_status"]:
        assert (
            worker.exec_in_container(
                ["bash", "-c", f"curl -sS -o /dev/null -w '%{{http_code}}' http://127.0.0.1:9009/{path}"]
            )
            == "200"
        ), path

    # The introspection port serves read-only and `SYSTEM` queries, and refuses DDL and data-modifying queries.
    assert worker.query("SELECT getSetting('max_threads') > 0") == "1\n"
    assert worker.query("SELECT value FROM system.server_settings WHERE name = 'merge_worker'") == "1\n"
    for query in [
        "CREATE TABLE default.t (k UInt64) ENGINE = Memory",
        "CREATE DATABASE d",
        "INSERT INTO FUNCTION null('k UInt64') VALUES (1)",
    ]:
        assert "QUERY_IS_PROHIBITED" in worker.query_and_get_error(query), query

    # `SYSTEM START LISTEN` opens no client listener either.
    worker.query("SYSTEM START LISTEN TCP")
    worker.query("SYSTEM START LISTEN HTTP")
    assert not port_is_open(worker, 8123)


def test_merge_worker_database_replica(started_cluster):
    # The worker becomes a replica of the database through `ON CLUSTER` DDL, which its DDL worker executes.
    node1.query(
        "CREATE DATABASE mw ON CLUSTER query_and_merge "
        "ENGINE = Replicated('/clickhouse/databases/mw', 's1', '{replica}')"
    )
    # A query node does not wait for a replica in another group, so the worker applies the DDL asynchronously.
    node1.query(
        "CREATE TABLE mw.t (k UInt64, v String DEFAULT 'x') "
        "ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'shared'"
    )
    node1.query("INSERT INTO mw.t (k) SELECT number FROM numbers(100)")
    uuid = table_uuid(node1, "mw", "t")

    worker.query("SYSTEM SYNC DATABASE REPLICA mw")
    assert table_uuid(worker, "mw", "t") == uuid
    # The worker has the full table object: the definition from the catalog, and the shared parts.
    assert worker.query("SHOW CREATE TABLE mw.t") == node1.query("SHOW CREATE TABLE mw.t")
    assert worker.query("SELECT count(), sum(k), any(v) FROM mw.t") == "100\t4950\tx\n"

    # The worker is in the replica group `merge_workers`: the cluster of the database on the query node does not
    # include it, and the cluster of all groups does.
    zk = cluster.get_kazoo_client("zoo1")
    assert zk.get("/clickhouse/databases/mw/replicas/s1|worker/replica_group")[0] == b"merge_workers"
    assert zk.get("/clickhouse/databases/mw/replicas/s1|r1/replica_group")[0] == b""
    assert (
        node1.query("SELECT host_name FROM system.clusters WHERE cluster = 'mw' ORDER BY host_name")
        == "node1\n"
    )
    assert (
        worker.query(
            "SELECT host_name, replica_group FROM system.clusters WHERE cluster = 'mw' ORDER BY host_name"
        )
        == "worker\tmerge_workers\n"
    )

    # Later DDL of the database reaches the worker.
    node1.query("RENAME TABLE mw.t TO mw.t2")
    worker.query("SYSTEM SYNC DATABASE REPLICA mw")
    assert table_uuid(worker, "mw", "t2") == uuid
    node1.query("DROP TABLE mw.t2 SYNC")
    worker.query("SYSTEM SYNC DATABASE REPLICA mw")
    assert worker.query("SELECT count() FROM system.tables WHERE database = 'mw'") == "0\n"
    node1.query("DROP DATABASE mw ON CLUSTER query_and_merge SYNC")


def merge_read_events(node, database, table):
    """The profile events of the merge of `database`.`table` about the filesystem cache and the reads from the object storage."""
    node.query("SYSTEM FLUSH LOGS part_log")
    rows = node.query(
        "SELECT arrayJoin(mapFilter((k, v) -> v > 0 AND match(k, 'Cache|S3|Rados|Remote'), ProfileEvents)) AS e "
        f"FROM system.part_log WHERE database = '{database}' AND table = '{table}' AND event_type = 'MergeParts' "
        "FORMAT TSV"
    )
    assert node.query(
        f"SELECT count() FROM system.part_log WHERE database = '{database}' AND table = '{table}' AND event_type = 'MergeParts'"
    ) == "1\n"
    events = {}
    for row in rows.splitlines():
        name, value = row.strip("()").split(",")
        events[name.strip("'")] = int(value)
    return events


def cache_read_bytes(events):
    return events.get("CachedReadBufferReadFromSourceBytes", 0) + events.get("CachedReadBufferReadFromCacheBytes", 0)


def storage_reads(events):
    return sum(events.get(name, 0) for name in storage.read_events)


def test_merge_worker_reads_sources_without_cache(started_cluster):
    # A `ReplicatedMergeTree` table in the database: both replicas merge, and a query node reads the sources of its
    # merges through the cache (`force_read_through_cache_for_merges`), the worker does not.
    node1.query(
        "CREATE DATABASE mw_cache ON CLUSTER query_and_merge "
        "ENGINE = Replicated('/clickhouse/databases/mw_cache', 's1', '{replica}')"
    )
    node1.query(
        "CREATE TABLE mw_cache.r (k UInt64, s String) ENGINE = ReplicatedMergeTree ORDER BY k "
        "SETTINGS disk = 'shared_cache', force_read_through_cache_for_merges = 1, min_bytes_for_wide_part = 0"
    )
    for i in range(3):
        node1.query(
            f"INSERT INTO mw_cache.r SELECT number, repeat('a', 100) FROM numbers({i * 1000}, 1000)"
        )
    worker.query("SYSTEM SYNC DATABASE REPLICA mw_cache")
    worker.query("SYSTEM SYNC REPLICA mw_cache.r")
    node1.query("OPTIMIZE TABLE mw_cache.r FINAL")
    worker.query("SYSTEM SYNC REPLICA mw_cache.r")

    active_parts = "SELECT count() FROM system.parts WHERE database = 'mw_cache' AND table = 'r' AND active"
    assert node1.query(active_parts) == "1\n"
    assert worker.query(active_parts) == "1\n"
    assert worker.query("SELECT count(), sum(k) FROM mw_cache.r") == "3000\t4498500\n"

    # The query node read the sources through the cache; the worker read them from the object storage and never through the cache.
    query_node_events = merge_read_events(node1, "mw_cache", "r")
    worker_events = merge_read_events(worker, "mw_cache", "r")
    assert cache_read_bytes(query_node_events) > 0, query_node_events
    assert cache_read_bytes(worker_events) == 0, worker_events
    assert not any(name.startswith("CachedReadBuffer") for name in worker_events), worker_events
    assert storage_reads(worker_events) > 0, worker_events

    node1.query("DROP TABLE mw_cache.r SYNC")
    node1.query("DROP DATABASE mw_cache ON CLUSTER query_and_merge SYNC")


def test_merge_worker_executes_scmt_merges(started_cluster):
    # P2.3: with `merges_executor = 'service'` the merges of a `SharedCatalogMergeTree` table run on the merge worker
    # (design section 8.1): it is the only scheduler candidate, it claims the assignment and commits the merge, and it
    # reads the sources without the filesystem cache of the disk. The query node neither schedules nor executes.
    node1.query(
        "CREATE DATABASE mw_scmt ON CLUSTER query_and_merge "
        "ENGINE = Replicated('/clickhouse/databases/mw_scmt', 's1', '{replica}')"
    )
    node1.query(
        "CREATE TABLE mw_scmt.t (k UInt64, s String) ENGINE = SharedCatalogMergeTree ORDER BY k "
        "SETTINGS disk = 'shared_cache', merges_executor = 'service', min_bytes_for_wide_part = 0"
    )
    worker.query("SYSTEM SYNC DATABASE REPLICA mw_scmt")
    uuid = table_uuid(node1, "mw_scmt", "t")
    assert table_uuid(worker, "mw_scmt", "t") == uuid

    # Six parts: the merge selector does not merge fewer fresh small parts, as with `MergeTree`.
    for i in range(6):
        node1.query(
            f"INSERT INTO mw_scmt.t SELECT number, repeat('a', 100) FROM numbers({i * 1000}, 1000)"
        )

    active_parts = "SELECT count(), max(level) FROM system.parts WHERE database = 'mw_scmt' AND table = 't' AND active"
    assert_eq_with_retry(node1, active_parts, "1\t1\n", retry_count=120, sleep_time=0.5)
    assert node1.query("SELECT count(), sum(k) FROM mw_scmt.t") == "6000\t17997000\n"

    zk = cluster.get_kazoo_client("zoo1")
    table_root = f"{CATALOG_ROOT}/tables/{uuid}"
    # The committed merge removed its assignment; the only scheduler candidate is the worker's.
    assert zk.get_children(f"{table_root}/merges/queue") == []
    candidates = zk.get_children(f"{table_root}/leaders/scheduler")
    assert len(candidates) == 1, candidates
    assert b"worker" in zk.get(f"{table_root}/leaders/scheduler/{candidates[0]}")[0]

    # The worker executed the merge and read its sources from the object storage, never through the cache; the query node merged nothing.
    worker_events = merge_read_events(worker, "mw_scmt", "t")
    assert cache_read_bytes(worker_events) == 0, worker_events
    assert not any(name.startswith("CachedReadBuffer") for name in worker_events), worker_events
    assert storage_reads(worker_events) > 0, worker_events
    node1.query("SYSTEM FLUSH LOGS part_log")
    assert node1.query(
        "SELECT count() FROM system.part_log WHERE database = 'mw_scmt' AND table = 't' AND event_type = 'MergeParts'"
    ) == "0\n"

    # P2.5: OPTIMIZE routes its merge assignment to the merge service and waits for the worker to commit it.
    for i in range(6, 8):
        node1.query(
            f"INSERT INTO mw_scmt.t SELECT number, repeat('b', 100) FROM numbers({i * 1000}, 1000)"
        )
    assert int(node1.query("SELECT count() FROM system.parts WHERE database = 'mw_scmt' AND table = 't' AND active").strip()) > 1
    node1.query("OPTIMIZE TABLE mw_scmt.t FINAL")
    assert node1.query(active_parts) == "1\t2\n"
    assert node1.query("SELECT count(), sum(k) FROM mw_scmt.t") == "8000\t31996000\n"
    assert zk.get_children(f"{table_root}/merges/queue") == []
    node1.query("SYSTEM FLUSH LOGS part_log")
    assert node1.query(
        "SELECT count() FROM system.part_log WHERE database = 'mw_scmt' AND table = 't' AND event_type = 'MergeParts'"
    ) == "0\n"
    worker.query("SYSTEM FLUSH LOGS part_log")
    assert int(
        worker.query(
            "SELECT count() FROM system.part_log WHERE database = 'mw_scmt' AND table = 't' AND event_type = 'MergeParts'"
        ).strip()
    ) >= 2
    node1.query("DROP TABLE mw_scmt.t SYNC")

    # P5.1: the worker writes the projections, in a merge, in a mutation of a column that is in both, and in a merge that rebuilds them.
    node1.query(
        "CREATE TABLE mw_scmt.p (k UInt64, v UInt64, PROJECTION agg (SELECT v, count(), sum(k) GROUP BY v), "
        "PROJECTION by_v (SELECT v, k ORDER BY v, k)) ENGINE = SharedCatalogMergeTree ORDER BY k "
        "SETTINGS disk = 'shared_cache', merges_executor = 'service', max_bytes_to_merge_at_max_space_in_pool = 1, "
        "deduplicate_merge_projection_mode = 'rebuild'"
    )
    worker.query("SYSTEM SYNC DATABASE REPLICA mw_scmt")
    # Above 1048576 rows, a rebuilt projection is made from several blocks. `DEDUPLICATE` removes the second copy of 1000 rows.
    for first, rows in [(0, 1_200_000), (1_200_000, 1000), (0, 1000)]:
        node1.query(f"INSERT INTO mw_scmt.p SELECT number, number % 10 FROM numbers({first}, {rows})")

    def check_projections(rows, sum_v):
        without = {"optimize_use_projections": 0}
        assert node1.query("SELECT count(), sum(v) FROM mw_scmt.p", settings=without) == f"{rows}\t{sum_v}\n"
        in_table = node1.query("SELECT v, count(), sum(k) FROM mw_scmt.p GROUP BY v ORDER BY v", settings=without)
        assert in_table == node1.query(
            "SELECT v, countMerge(`count()`), sumMerge(`sum(k)`) FROM mergeTreeProjection('mw_scmt', 'p', 'agg') GROUP BY v ORDER BY v"
        )
        content = "SELECT count(), sum(cityHash64(v, k)) FROM "
        assert node1.query(content + "mw_scmt.p", settings=without) == node1.query(
            content + "mergeTreeProjection('mw_scmt', 'p', 'by_v')"
        )
        # One part, whose projection has one row per group, so the blocks of a rebuild were merged.
        assert node1.query(
            "SELECT name, count(), sum(rows) FROM system.projection_parts WHERE database = 'mw_scmt' AND table = 'p' AND active "
            "GROUP BY name ORDER BY name"
        ) == f"agg\t1\t10\nby_v\t1\t{rows}\n"

    node1.query("OPTIMIZE TABLE mw_scmt.p FINAL")
    check_projections(1_202_000, 1_202_000 * 9 // 2)
    node1.query("ALTER TABLE mw_scmt.p UPDATE v = v + 1 WHERE 1", settings={"mutations_sync": 2})
    check_projections(1_202_000, 1_202_000 * 11 // 2)
    node1.query("OPTIMIZE TABLE mw_scmt.p FINAL DEDUPLICATE")
    check_projections(1_201_000, 1_201_000 * 11 // 2)
    work = (
        "SYSTEM FLUSH LOGS part_log; SELECT event_type, merge_reason, count() FROM system.part_log WHERE database = 'mw_scmt' "
        "AND table = 'p' AND event_type IN ('MergeParts', 'MutatePart') AND error = 0 GROUP BY ALL ORDER BY ALL"
    )
    # The entry is written after the commit that ends the wait of the query.
    assert_eq_with_retry(worker, work, "MergeParts\tRegularMerge\t2\nMutatePart\tNotAMerge\t1\n", retry_count=120, sleep_time=0.5)
    assert node1.query(work) == ""
    for node in [node1, worker]:
        storage.check_requests(node)

    node1.query("DROP TABLE mw_scmt.p SYNC")
    node1.query("DROP DATABASE mw_scmt ON CLUSTER query_and_merge SYNC")


def test_mutations_are_applied_once(started_cluster):
    # P2.6: in the DDL log of the database, every replica would commit the mutation to the shared catalog again, and
    # `UPDATE a = a + 1` would be applied once per replica (design section 5.12). Two query nodes and the worker, which
    # executes the mutations, share the table.
    node1.query(
        "CREATE DATABASE mut ON CLUSTER query_and_merge "
        "ENGINE = Replicated('/clickhouse/databases/mut', 's1', '{replica}')"
    )
    create_database(node2, "mut", "r2")
    node1.query(
        "CREATE TABLE mut.t (k UInt64, a UInt64, b String) ENGINE = SharedCatalogMergeTree ORDER BY k "
        "SETTINGS disk = 'shared', merges_executor = 'service', min_bytes_for_wide_part = 0"
    )
    for node in [node2, worker]:
        node.query("SYSTEM SYNC DATABASE REPLICA mut")
    node1.query("INSERT INTO mut.t SELECT number, 0, 'x' FROM numbers(10)")

    sync = {"mutations_sync": 2, "lightweight_deletes_sync": 2}
    node1.query("ALTER TABLE mut.t UPDATE a = a + 1 WHERE 1", settings=sync)
    node2.query("ALTER TABLE mut.t UPDATE a = a + 1 WHERE 1", settings=sync)
    node2.query("DELETE FROM mut.t WHERE k = 9", settings=sync)
    for node in [node1, node2]:
        assert_eq_with_retry(
            node,
            "SELECT count(), min(a), max(a), any(b) FROM mut.t",
            "9\t2\t2\tx\n",
            retry_count=120,
            sleep_time=0.5,
        )
        # Every node shows the mutations of all nodes.
        assert (
            node.query(
                "SELECT count(), min(is_done) FROM system.mutations WHERE database = 'mut' AND table = 't'"
            )
            == "3\t1\n"
        )

    # The worker executed them, a query node did not.
    mutated_parts = (
        "SELECT count() FROM system.part_log WHERE database = 'mut' AND table = 't' AND event_type = 'MutatePart'"
    )
    for node, expected in [(worker, "3\n"), (node1, "0\n"), (node2, "0\n")]:
        # The entry is written after the commit that ends the wait of the query.
        assert_eq_with_retry(
            node,
            f"SYSTEM FLUSH LOGS part_log; {mutated_parts}",
            expected,
            retry_count=120,
            sleep_time=0.5,
        )

    # A mutation that fails on the worker is seen, and killed, on another node.
    assert "mutation failed on the worker" in node1.query_and_get_error(
        "ALTER TABLE mut.t UPDATE a = throwIf(1, 'mutation failed on the worker') WHERE 1", settings=sync
    )
    node2.query("KILL MUTATION WHERE database = 'mut' AND table = 't' AND NOT is_done")
    node1.query("ALTER TABLE mut.t UPDATE a = a + 1 WHERE 1", settings=sync)
    assert node1.query("SELECT count(), min(a), max(a) FROM mut.t") == "9\t3\t3\n"

    node2.query("DROP DATABASE mut SYNC")
    node1.query("DROP TABLE mut.t SYNC")
    node1.query("DROP DATABASE mut ON CLUSTER query_and_merge SYNC")


def test_alter(started_cluster):
    node1.query(
        "CREATE DATABASE alt ON CLUSTER query_and_merge "
        "ENGINE = Replicated('/clickhouse/databases/alt', 's1', '{replica}')"
    )
    create_database(node2, "alt", "r2")
    node1.query(
        "CREATE DICTIONARY alt.d (k UInt64, v String) PRIMARY KEY k "
        "SOURCE(CLICKHOUSE(QUERY 'SELECT number AS k, toString(number) AS v FROM numbers(100)')) "
        "LIFETIME(0) LAYOUT(FLAT())"
    )
    node1.query(
        "CREATE TABLE alt.t (k UInt64, a UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k "
        "SETTINGS disk = 'shared', merges_executor = 'service', min_bytes_for_wide_part = 0"
    )
    for node in [node2, worker]:
        node.query("SYSTEM SYNC DATABASE REPLICA alt")
    node1.query("INSERT INTO alt.t SELECT number, number FROM numbers(10)")

    # Every reader uses the new metadata when the query returns. The worker converts the parts.
    everywhere = {"alter_sync": 2, "mutations_sync": 1, "replication_wait_for_inactive_replica_timeout": 300}
    columns = (
        "SELECT groupArray(name || ' ' || type) FROM "
        "(SELECT name, type FROM system.columns WHERE database = 'alt' AND table = 't' ORDER BY position)"
    )
    node1.query("ALTER TABLE alt.t MODIFY COLUMN a String", settings=everywhere)
    for node in [node1, node2, worker]:
        assert node.query(columns) == "['k UInt64','a String']\n", node.name
    node2.query("ALTER TABLE alt.t ADD COLUMN b UInt64 DEFAULT k + 1", settings=everywhere)
    for node in [node1, node2, worker]:
        assert node.query(columns) == "['k UInt64','a String','b UInt64']\n", node.name
    node2.query("INSERT INTO alt.t (k, a) VALUES (10, 'ten')")
    assert node2.query("SELECT count(), sum(b), max(a) FROM alt.t") == "11\t66\tten\n"
    mutated_parts = (
        "SELECT count() FROM system.part_log WHERE database = 'alt' AND table = 't' AND event_type = 'MutatePart'"
    )
    for node, expected in [(worker, "1\n"), (node1, "0\n"), (node2, "0\n")]:
        assert_eq_with_retry(
            node, f"SYSTEM FLUSH LOGS part_log; {mutated_parts}", expected, retry_count=120, sleep_time=0.5
        )

    # `node2` is down during an `ALTER` and starts with the old definition on its disk. A node that is down has no reader
    # registration to wait for.
    node2.stop_clickhouse()
    node1.query(
        "ALTER TABLE alt.t ADD COLUMN v String DEFAULT dictGet('alt.d', 'v', k), RENAME COLUMN b TO c, "
        "MODIFY COMMENT 'altered'",
        settings={"alter_sync": 1, "mutations_sync": 1},
    )
    node2.start_clickhouse()
    new_columns = "['k UInt64','a String','c UInt64','v String']\n"
    assert_eq_with_retry(node2, columns, new_columns, retry_count=120, sleep_time=0.5)
    show_create = node1.query("SHOW CREATE TABLE alt.t")
    assert "altered" in show_create
    assert node2.query("SHOW CREATE TABLE alt.t") == show_create
    assert_eq_with_retry(
        node2, "SELECT count(), sum(c), max(v) FROM alt.t", "11\t66\t9\n", retry_count=120, sleep_time=0.5
    )

    # It rewrote the definition on its disk, and registered the new dependency: the next start needs no Keeper for them.
    dependencies = (
        "SELECT loading_dependencies_table FROM system.tables WHERE database = 'alt' AND name = 't'"
    )
    assert_eq_with_retry(node2, dependencies, "['d']\n", retry_count=120, sleep_time=0.5)
    uuid = table_uuid(node2, "alt", "t")
    cached_definition = f"/var/lib/clickhouse/shared_catalog/metadata_cache/{uuid}.sql"
    assert "altered" in node2.exec_in_container(["cat", cached_definition])
    with PartitionManager() as pm:
        pm.drop_instance_zk_connections(node2, action="REJECT --reject-with tcp-reset")
        node2.restart_clickhouse()
        assert node2.query(columns) == new_columns
        assert node2.query(dependencies) == "['d']\n"
    assert_eq_with_retry(
        node2, "SELECT count(), sum(c), max(v) FROM alt.t", "11\t66\t9\n", retry_count=120, sleep_time=0.5
    )
    assert_eq_with_retry(
        node2,
        "SELECT is_readonly FROM system.database_replicas WHERE database = 'alt'",
        "0\n",
        retry_count=120,
        sleep_time=0.5,
    )

    node2.query("DROP DATABASE alt SYNC")
    node1.query("DROP TABLE alt.t SYNC")
    node1.query("DROP DATABASE alt ON CLUSTER query_and_merge SYNC")


def test_alter_on_cluster_is_refused_by_hosts(started_cluster):
    # The initiator does not have the table, so it cannot tell that the engine refuses `ON CLUSTER`; the host that has the
    # table does.
    node1.query("CREATE DATABASE on_cluster ON CLUSTER query_and_merge ENGINE = Atomic")
    node1.query(
        "CREATE TABLE on_cluster.t ON CLUSTER query_and_merge (k UInt64, a UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k "
        "SETTINGS disk = 'shared', enable_block_number_column = 1, enable_block_offset_column = 1"
    )
    node1.query("INSERT INTO on_cluster.t VALUES (1, 0)")
    uuid = table_uuid(node1, "on_cluster", "t")
    log = f"{CATALOG_ROOT}/tables/{uuid}/log"
    zk = cluster.get_kazoo_client("zoo1")
    entries = len(zk.get_children(log))
    node1.query("DETACH TABLE on_cluster.t PERMANENTLY")

    for query in [
        "ALTER TABLE on_cluster.t ON CLUSTER query_and_merge ADD COLUMN b UInt8",
        "ALTER TABLE on_cluster.t ON CLUSTER query_and_merge UPDATE a = a + 1 WHERE 1",
        "UPDATE on_cluster.t ON CLUSTER query_and_merge SET a = a + 1 WHERE 1",
    ]:
        answer = node1.query(query, settings={"distributed_ddl_output_mode": "never_throw"})
        assert "is in effect on every node already" in answer, (query, answer)
    assert len(zk.get_children(log)) == entries

    node1.query("ATTACH TABLE on_cluster.t")
    node1.query("DROP DATABASE on_cluster ON CLUSTER query_and_merge SYNC")
