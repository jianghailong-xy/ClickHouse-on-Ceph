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
