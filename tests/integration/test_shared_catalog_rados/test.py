# Garbage collection of `SharedCatalogMergeTree` on RADOS with several servers (work item `P3.2` of
# `design/clickhouse-on-ceph-plan.md`, design sections 4.10 and 5.6): the servers have one configuration, and only the one that has
# the keyring of the GC user collects garbage, for the tables of all tenants. What one process can show is in the
# stateless tests (`*_scmt_rados_*`).

import os

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import wait_condition

cluster = ClickHouseCluster(__file__)


def add_node(name):
    return cluster.add_instance(
        name,
        main_configs=["configs/config.xml"],
        macros={"replica": name},
        with_ceph=True,
        with_zookeeper=True,
        # A catalog node refuses to start without these features, which the harness turns on and off at random.
        keeper_required_feature_flags=["create_if_not_exists", "check_not_exists", "check_stat"],
        stay_alive=True,
    )


query_node = add_node("query_node")
gc_node = add_node("gc_node")
NODES = [query_node, gc_node]
TENANTS = ["alice", "bob"]
GC_CANDIDATES = "/clickhouse/scmt/leaders/gc"


def wait_until(check):
    wait_condition(check, bool, max_attempts=240, delay=0.5)


def rados(pool, tenant, *args):
    return cluster.exec_in_ceph(["rados", "-p", f"clickhouse-{pool}", "-N", f"p32/{tenant}", *args])


def put(pool, tenant, name):
    rados(pool, tenant, "put", name, "/etc/hostname")


def objects(tenant, blobset):
    return [name for pool in ("data", "meta") for name in rados(pool, tenant, "ls").splitlines() if blobset in name and "gc_state" not in name]


def blobsets(tenant):
    return {name.split("/")[0] for name in rados("data", tenant, "ls").splitlines() if "/" in name}


def removals(node):
    return int(node.query("SELECT sum(value) FROM system.events WHERE event = 'RadosRemoveRequests'"))


def gc_status(node):
    # The table makes sure that the server has its catalog node.
    return node.query("SELECT count() FROM d.alice FORMAT Null; SELECT eligible, is_leader, latched FROM system.scmt_gc").strip()


def gc_candidates():
    zk = cluster.get_kazoo_client("zoo1")
    return zk.get_children(GC_CANDIDATES) if zk.exists(GC_CANDIDATES) else []


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        if query_node.query("SELECT value FROM system.build_options WHERE name = 'USE_RADOS'").strip() != "1":
            pytest.skip("The server is built without the rados disk (USE_RADOS)")

        for tenant in TENANTS:
            keyring = f"/export/ceph.client.p32-{tenant}.keyring"
            caps = ", ".join(f'allow rwx pool=clickhouse-{pool} namespace="p32/{tenant}"' for pool in ("data", "meta"))
            cluster.exec_in_ceph(
                ["ceph", "auth", "get-or-create", f"client.p32-{tenant}", "mon", "allow r", "osd", caps, "-o", keyring]
            )
            cluster.exec_in_ceph(["chmod", "644", keyring])
        with open(os.path.join(os.path.dirname(__file__), "configs/rados_disks.xml")) as config:
            disks = config.read()
        for node in NODES:
            node.replace_config("/etc/clickhouse-server/config.d/rados_disks.xml", disks)
            node.restart_clickhouse()
        yield cluster
    finally:
        cluster.shutdown()


def test_gc_with_its_own_keyring(started_cluster):
    # At startup a server writes and removes a file on each disk to check the access. That is all that it ever removes with
    # its ordinary users.
    wait_until(lambda: removals(query_node) == len(TENANTS))
    for node in NODES:
        node.query("CREATE DATABASE d ENGINE = Replicated('/clickhouse/databases/d', 's1', '{replica}')")
    dropped = {}
    kept = {}
    for tenant in TENANTS:
        query_node.query(
            f"CREATE TABLE d.{tenant} (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k "
            f"SETTINGS disk = '{tenant}'"
        )
        query_node.query(f"INSERT INTO d.{tenant} SELECT number, 0 FROM numbers(10000)")
        (dropped[tenant],) = blobsets(tenant)
        query_node.query(f"INSERT INTO d.{tenant} SELECT number, 1 FROM numbers(10000)")
        (kept[tenant],) = blobsets(tenant) - {dropped[tenant]}
        query_node.query(f"ALTER TABLE d.{tenant} DROP PARTITION 0")
    gc_node.query("SYSTEM SYNC DATABASE REPLICA d")

    # No server has the keyring yet.
    for node in NODES:
        assert gc_status(node) == "0\t0\t0"
        assert "gc_keyring" in node.query_and_get_error("SYSTEM SCMT GC")
    assert gc_candidates() == []
    for tenant in TENANTS:
        assert objects(tenant, dropped[tenant])

    gc_node.exec_in_container(
        ["install", "-m", "644", "/etc/ceph/ceph.client.clickhouse-gc.keyring", "/etc/clickhouse-server/gc.keyring"], user="root"
    )
    gc_node.restart_clickhouse()
    for tenant in TENANTS:
        wait_until(lambda: not objects(tenant, dropped[tenant]))
    assert gc_status(gc_node) == "1\t1\t0"
    assert len(gc_candidates()) == 1

    # A catalog of another Keeper with the same root uses the same pools: its GC state names another cluster.
    (cluster_id,) = [name for name in rados("meta", "alice", "ls").splitlines() if name.endswith("/cluster_id")]
    put("meta", "carol", cluster_id)
    # The scan takes its tenants when GC starts.
    gc_node.restart_clickhouse()
    foreign = [f"{dropped['alice']}/whole", f"{dropped['alice']}/headless.1"]
    for name in foreign:
        put("data", "carol", name)

    # What a writer that GC declared dead still writes: a blob, stripes of a blob without its head, and a manifest.
    for tenant in TENANTS:
        for name in ("whole", "whole.1", "headless.1", "headless.12"):
            put("data", tenant, f"{dropped[tenant]}/{name}")
        put("meta", tenant, f"manifests/{dropped[tenant]}/late")
    for tenant in TENANTS:
        wait_until(lambda: not objects(tenant, dropped[tenant]))
    assert sorted(rados("data", "carol", "ls").splitlines()) == sorted(foreign)

    assert gc_status(gc_node) == "1\t1\t0"
    assert removals(gc_node) > len(TENANTS)

    # The only server that can collect garbage stops: nobody takes over.
    gc_node.stop_clickhouse()
    wait_until(lambda: gc_candidates() == [])
    for tenant in TENANTS:
        query_node.query(f"INSERT INTO d.{tenant} SELECT number, 1 FROM numbers(10000, 10000)")
        query_node.query(f"OPTIMIZE TABLE d.{tenant} FINAL")
        assert query_node.query(f"SELECT count(), sum(k) FROM d.{tenant}") == "20000\t199990000\n"
        assert objects(tenant, kept[tenant])
    assert gc_status(query_node) == "0\t0\t0"
    assert gc_candidates() == []
    assert removals(query_node) == len(TENANTS)

    gc_node.start_clickhouse()
    for tenant in TENANTS:
        wait_until(lambda: not objects(tenant, kept[tenant]))
        query_node.query(f"DROP TABLE d.{tenant} SYNC")
    assert removals(query_node) == len(TENANTS)
