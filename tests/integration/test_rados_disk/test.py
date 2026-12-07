# Tests of ClickHouse on a Ceph cluster (design/clickhouse-on-ceph.md). The cluster is the single-host Ceph of
# `with_ceph` (tests/integration/compose/docker_compose_ceph.yml); later plan items add the `rados` disk tests here
# and reuse the module-scoped cluster.

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance("node", with_ceph=True)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def s3_function(started_cluster, path, structure):
    return (
        f"s3('{started_cluster.ceph_rgw_url}/{started_cluster.ceph_rgw_bucket}/{path}', "
        f"'{started_cluster.ceph_rgw_access_key}', '{started_cluster.ceph_rgw_secret_key}', "
        f"'CSVWithNames', '{structure}')"
    )


def test_connect_through_gateway(started_cluster):
    # The default build reaches Ceph only through the RADOS Gateway (decision D1): write and read an object there.
    table = s3_function(started_cluster, "test_connect_through_gateway.csv", "n UInt64, s String")
    node.query(
        f"INSERT INTO TABLE FUNCTION {table} SELECT number, toString(number) FROM numbers(1000) "
        "SETTINGS s3_truncate_on_insert = 1"
    )
    assert node.query(f"SELECT count(), sum(n), max(s) FROM {table}") == "1000\t499500\t999\n"


def test_librados_in_instance(started_cluster):
    # The instance sees the cluster's configuration and the client keyring of the query role (design section 4.10).
    ceph_conf = node.exec_in_container(["cat", "/etc/ceph/ceph.conf"])
    assert "mon_host = [v2:" in ceph_conf
    assert "[client.clickhouse-query]" in node.exec_in_container(
        ["cat", "/etc/ceph/ceph.client.clickhouse-query.keyring"]
    )

    # Builds with the `rados` disk load librados from the image; others refuse (decision D1).
    if node.query("SELECT value FROM system.build_options WHERE name = 'USE_RADOS'").strip() != "1":
        assert "SUPPORT_IS_DISABLED" in node.query_and_get_error("SELECT radosLibraryVersion()")
        pytest.skip("The server is built without the rados disk (USE_RADOS)")
    assert node.query("SELECT match(radosLibraryVersion(), '^[0-9]+\\\\.[0-9]+\\\\.[0-9]+$')") == "1\n"


def test_cephx_tenant_roles(started_cluster):
    pools = ("clickhouse-data", "clickhouse-meta")
    tenant = "integration/alice"
    other_tenant = "integration/bob"
    reader = "client.p1r11-reader"
    writer = "client.p1r11-writer"
    gc = "client.clickhouse-gc"
    obj = "p1r11-role-probe"

    def provision(client, mode):
        caps = ", ".join(f"allow {mode} pool={pool} namespace=\"{tenant}\"" for pool in pools)
        started_cluster.exec_in_ceph(
            [
                "ceph", "auth", "get-or-create", client, "mon", "allow r",
                "osd", caps, "-o", f"/etc/ceph/ceph.{client}.keyring",
            ]
        )

    def rados(client, pool, namespace, *args):
        return started_cluster.exec_in_ceph(
            ["rados", "-n", client, "-p", pool, "-N", namespace, *args], timeout=30
        )

    denied = r"(?is)return non-zero code [0-9]+:.*(?:operation not permitted|permission denied)"
    provision(reader, "r")
    provision(writer, "rw")
    for pool in pools:
        # Same key in both namespaces. Read before testing denial so a broken keyring
        # is not mistaken for an OSD rejecting a delete.
        rados(writer, pool, tenant, "put", obj, "/etc/hostname")
        rados(gc, pool, other_tenant, "put", obj, "/etc/hostname")
        payload = rados(reader, pool, tenant, "get", obj, "-")
        assert payload.strip()
        with pytest.raises(Exception, match=denied):
            rados(reader, pool, tenant, "rm", obj)
        with pytest.raises(Exception, match=denied):
            rados(writer, pool, other_tenant, "rm", obj)
        assert rados(gc, pool, tenant, "get", obj, "-") == payload
        assert rados(gc, pool, other_tenant, "get", obj, "-") == payload
        rados(gc, pool, tenant, "rm", obj)
        rados(gc, pool, other_tenant, "rm", obj)
        assert obj not in rados(gc, pool, tenant, "ls").splitlines()
        assert obj not in rados(gc, pool, other_tenant, "ls").splitlines()
