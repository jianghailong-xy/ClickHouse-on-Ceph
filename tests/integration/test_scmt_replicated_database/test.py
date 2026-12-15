# P1.19: `SharedCatalogMergeTree` tables in a `Replicated` database (design section 5.12), where it takes several
# servers or a restart. The database stores a stub of each table, and the shared catalog of the table keeps its
# definition. The stateless test `06002_scmt_replicated_database` covers what one server shows; this module covers:
# - a new replica of the database, which creates the table from the stub with the definition read from the catalog;
# - a lost replica that recovers: it matches the table by UUID, and its drop of a table that left the database is local
#   to it and never marks the shared catalog dropped (the hazard of a live table purged by GC);
# - a server that starts while Keeper is unreachable: the table loads from the stub and the node's metadata cache
#   without a Keeper call, its columns and definition are shown, and reads fail retryably until Keeper is back.

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.network import PartitionManager
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
# The catalog requires these Keeper features, and a catalog node refuses to start without them. The harness turns Keeper
# feature flags on and off at random.
KEEPER_FEATURE_FLAGS = ["create_if_not_exists", "check_not_exists"]

node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/config.xml"],
    with_zookeeper=True,
    keeper_required_feature_flags=KEEPER_FEATURE_FLAGS,
    with_minio=True,
    stay_alive=True,
)
node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/config.xml", "configs/not_gc_leader.xml"],
    with_zookeeper=True,
    keeper_required_feature_flags=KEEPER_FEATURE_FLAGS,
    with_minio=True,
    stay_alive=True,
)

CATALOG_ROOT = "/clickhouse/scmt"
# A DDL query does not wait for a replica that is stopped.
NO_WAIT = {"distributed_ddl_task_timeout": 0}


@pytest.fixture(scope="module")
def started_cluster():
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


def run_gc_round():
    # `node1` is the only node eligible as the GC leader, and becomes the leader once its candidate is first.
    node1.query_with_retry("SYSTEM SCMT GC", retry_count=120, sleep_time=0.5)


def test_new_replica(started_cluster):
    create_database(node1, "new_replica", "r1")
    node1.query(
        "CREATE TABLE new_replica.t (k UInt64, v String DEFAULT 'x' COMMENT 'a value') "
        "ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 's3', index_granularity = 64 "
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


def test_lost_replica_recovery(started_cluster):
    create_database(node1, "recovery", "r1")
    cluster.get_kazoo_client("zoo1").set(
        "/clickhouse/databases/recovery/logs_to_keep", b"10"
    )
    create_database(node2, "recovery", "r2")
    for table in ["renamed", "detached"]:
        node1.query(
            f"CREATE TABLE recovery.{table} (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k "
            "SETTINGS disk = 's3'"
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
    # purges a dropped catalog at once in this configuration, keeps it.
    assert drop_state(detached_uuid) is None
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


def test_start_without_keeper(started_cluster):
    create_database(node1, "no_keeper", "r1")
    node1.query(
        "CREATE DICTIONARY no_keeper.d (k UInt64, v String) PRIMARY KEY k "
        "SOURCE(CLICKHOUSE(QUERY 'SELECT number AS k, toString(number) AS v FROM numbers(10)')) "
        "LIFETIME(0) LAYOUT(FLAT())"
    )
    node1.query(
        "CREATE TABLE no_keeper.t (k UInt64, v String DEFAULT dictGet('no_keeper.d', 'v', k)) "
        "ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 's3'"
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
