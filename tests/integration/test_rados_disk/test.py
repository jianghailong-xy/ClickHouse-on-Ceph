# Tests of ClickHouse on a Ceph cluster (design/clickhouse-on-ceph.md). The cluster is the single-host Ceph of
# `with_ceph` (tests/integration/compose/docker_compose_ceph.yml); later plan items add the `rados` disk tests here
# and reuse the module-scoped cluster.

import json

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry, wait_condition

SYNC_INSERT = {"async_insert": 0}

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


@pytest.fixture
def native_rados(started_cluster):
    if node.query("SELECT value FROM system.build_options WHERE name = 'USE_RADOS'").strip() != "1":
        pytest.skip("The server is built without the rados disk (USE_RADOS)")
    return started_cluster


def create_fault_test_table(table, ratio=1, timeout_ms=3000):
    node.query(
        f"""
        CREATE TABLE {table} (n UInt64, s String) ENGINE = MergeTree ORDER BY n
        SETTINGS disk = disk(
            name = '{table}_disk', type = 'object_storage', object_storage_type = 'rados',
            metadata_type = 'local', ceph_conf = '/etc/ceph/ceph.conf',
            client_name = 'client.clickhouse-query',
            keyring = '/etc/ceph/ceph.client.clickhouse-query.keyring',
            data_pool = 'clickhouse-data', namespace_prefix = 'integration', tenant = '{table}',
            stripe_size = 1024, max_inflight_ops = 4,
            op_timeout_ms = {timeout_ms}, max_pool_used_ratio = {ratio}
        ), min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0
        """
    )
    node.query(f"SYSTEM STOP MERGES {table}")


def ceph_json(cluster, *args):
    return json.loads(cluster.exec_in_ceph(["ceph", *args, "--format", "json"], timeout=10))


def set_quota(cluster, key, value):
    cluster.exec_in_ceph(
        ["ceph", "osd", "pool", "set-quota", "clickhouse-data", key, str(value)],
        timeout=10,
    )


def assert_request_failure_events(query_id, timed_out):
    node.query("SYSTEM FLUSH LOGS query_log")
    assert node.query(
        f"""
        SELECT ProfileEvents['RadosRequestErrors'] > 0, ProfileEvents['RadosTimeouts'] > 0
        FROM system.query_log
        WHERE query_id = '{query_id}' AND type = 'ExceptionWhileProcessing'
        """
    ) == f"1\t{int(timed_out)}\n"


def test_pool_quota_and_insert_headroom(native_rados):
    create_fault_test_table("rados_quota")
    create_fault_test_table("rados_headroom", ratio=0.5)
    node.query(
        "INSERT INTO rados_quota SELECT number, toString(cityHash64(number)) FROM numbers(10000)",
        settings=SYNC_INSERT,
    )
    pool = "clickhouse-data"

    def quota():
        return ceph_json(native_rados, "osd", "pool", "get-quota", pool)

    def pool_is_full():
        pools = ceph_json(native_rados, "osd", "pool", "ls", "detail")
        return any(
            p["pool_name"] == pool and "full" in p["flags_names"].split(",")
            for p in pools
        )

    try:
        # Wait for the monitor to see the seeded part. Set a quota above actual usage but
        # below the disk's headroom threshold. The OSD would still accept writes.
        wait_condition(quota, lambda sample: sample["current_num_bytes"] > 0, max_attempts=60, delay=0.5)
        used = quota()["current_num_bytes"]
        set_quota(native_rados, "max_bytes", used + used // 2)
        def probe_headroom():
            _, error = node.query_and_get_answer_with_error(
                "INSERT INTO rados_headroom VALUES (1, 'headroom')",
                settings=SYNC_INSERT,
                timeout=8,
            )
            if not error:
                node.query("TRUNCATE TABLE rados_headroom SYNC")
            return error

        error = wait_condition(
            probe_headroom, lambda error: "max_pool_used_ratio" in error, max_attempts=60, delay=0.5
        )
        assert "NOT_ENOUGH_SPACE" in error

        # The other disk leaves admission to Ceph, so the hard-quota failure and
        # its librados profile event must reach SQL.
        set_quota(native_rados, "max_bytes", 1)
        wait_condition(pool_is_full, bool, max_attempts=60, delay=0.5)
        query_id = "rados-quota-rejected"
        error = node.query_and_get_error(
            "INSERT INTO rados_quota VALUES (10001, 'quota')",
            query_id=query_id,
            settings=SYNC_INSERT,
            timeout=8,
        )
        assert "NOT_ENOUGH_SPACE" in error
        assert_request_failure_events(query_id, timed_out=False)
    finally:
        set_quota(native_rados, "max_bytes", 0)
        wait_condition(pool_is_full, lambda full: not full, max_attempts=60, delay=0.5)

    # A later sample must clear the admission gate.
    def insert_after_reset():
        _, error = node.query_and_get_answer_with_error(
            "INSERT INTO rados_headroom VALUES (2, 'recovered')",
            settings=SYNC_INSERT,
            timeout=8,
        )
        return not error

    wait_condition(insert_after_reset, bool, max_attempts=60, delay=0.5)
    node.query("DROP TABLE rados_headroom SYNC; DROP TABLE rados_quota SYNC")


def test_stopped_osd_timeout_and_cancel(native_rados):
    create_fault_test_table("rados_unavailable", timeout_ms=15000)
    node.query(
        "INSERT INTO rados_unavailable SELECT number, toString(cityHash64(number)) FROM numbers(10000)",
        settings=SYNC_INSERT,
    )
    cache_settings = {
        "use_uncompressed_cache": 0,
        "use_columns_cache": 0,
        "use_page_cache_for_disks_without_file_cache": 0,
    }

    native_rados.exec_in_ceph(["pkill", "-STOP", "-x", "ceph-osd"])
    try:
        timeout_id = "rados-osd-read-timeout"
        error = node.query_and_get_error(
            "SELECT sum(cityHash64(s)) FROM rados_unavailable",
            settings=cache_settings,
            query_id=timeout_id,
            timeout=25,
        )
        assert "SOCKET_TIMEOUT" in error
        assert_request_failure_events(timeout_id, timed_out=True)

        insert_id = "rados-osd-cancel-insert"
        request = node.get_query_request(
            "INSERT INTO rados_unavailable SELECT number + 10000, toString(cityHash64(number)) FROM numbers(10000)",
            query_id=insert_id,
            settings=SYNC_INSERT,
            timeout=10,
        )
        assert_eq_with_retry(
            node,
            "SELECT value > 0 FROM system.metrics WHERE metric = 'RadosAioOperations'",
            "1",
            retry_count=30,
            sleep_time=0.1,
        )
        node.query(f"KILL QUERY WHERE query_id = '{insert_id}' ASYNC FORMAT Null", timeout=5)
        # Keep the OSD stopped until the client has completed, comfortably before the 15 s RADOS timeout.
        assert "QUERY_WAS_CANCELLED" in request.get_error()
        assert node.query("SELECT sum(rows) FROM system.parts WHERE table = 'rados_unavailable' AND active") == "10000\n"
    finally:
        native_rados.exec_in_ceph(["pkill", "-CONT", "-x", "ceph-osd"])
