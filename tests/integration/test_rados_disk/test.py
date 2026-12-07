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


def test_clickhouse_cephx_tenant_roles(native_rados):
    pool = "clickhouse-data"
    namespace = "integration/alice"
    reader = "client.p1r11-disk-reader"
    writer = "client.p1r11-disk-writer"
    other_writer = "client.p1r11-disk-bob"

    def provision(client, mode, tenant_namespace):
        keyring = f"/export/ceph.{client}.keyring"
        native_rados.exec_in_ceph(
            [
                "ceph", "auth", "get-or-create", client, "mon", "allow r",
                "osd", f'allow {mode} pool={pool} namespace="{tenant_namespace}"',
                "-o", keyring,
            ]
        )
        native_rados.exec_in_ceph(["chmod", "644", keyring])

    provision(reader, "r", namespace)
    provision(writer, "rw", namespace)
    provision(other_writer, "rw", "integration/bob")

    table = "cephx_roles"
    writer_disk = "cephx_writer"

    def disk(name, client, readonly=False, skip_access_check=False):
        return f"""disk(
            name = '{name}', type = 'object_storage', object_storage_type = 'rados',
            metadata_type = 'local', ceph_conf = '/etc/ceph/ceph.conf',
            client_name = '{client}', keyring = '/etc/ceph/ceph.{client}.keyring',
            data_pool = '{pool}', namespace_prefix = 'integration', tenant = 'alice',
            readonly = {int(readonly)}, max_pool_used_ratio = 0.85, wait_for_blob_removal = 0,
            skip_access_check = {int(skip_access_check)}
        )"""

    def merge_tree(disk_expression):
        return f"(n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS disk = {disk_expression}"

    writer_engine = merge_tree(disk(writer_disk, writer))
    node.query(f"CREATE TABLE {table} {writer_engine}")
    node.query(f"SYSTEM STOP MERGES {table}")
    node.query(f"INSERT INTO {table} VALUES (1), (2)", settings=SYNC_INSERT)
    node.query(f"INSERT INTO {table} VALUES (3), (4)", settings=SYNC_INSERT)
    node.query(f"SYSTEM START MERGES {table}")
    node.query(f"OPTIMIZE TABLE {table} FINAL")
    expected = "4\t10\n"
    assert node.query(f"SELECT count(), sum(n) FROM {table}") == expected
    part = node.query(f"SELECT name FROM system.parts WHERE table = '{table}' AND active").strip()
    assert part.endswith("_1")

    # Exercise the writer's quota poller as well as its OSD caps. Require the
    # disk's admission error, not the separate OSD quota error.
    def pool_is_full():
        pools = ceph_json(native_rados, "osd", "pool", "ls", "detail")
        return any(p["pool_name"] == pool and "full" in p["flags_names"].split(",") for p in pools)

    set_quota(native_rados, "max_objects", 1)
    try:
        wait_condition(pool_is_full, bool, max_attempts=60, delay=0.5)

        def insert_error():
            _, error = node.query_and_get_answer_with_error(
                f"INSERT INTO {table} VALUES (5)", settings=SYNC_INSERT
            )
            return error

        error = wait_condition(
            insert_error, lambda e: "exceeds max_pool_used_ratio" in e,
            max_attempts=60, delay=0.5,
        )
        assert "NOT_ENOUGH_SPACE" in error
    finally:
        set_quota(native_rados, "max_objects", 0)

    error = node.query_and_get_error(
        f"CREATE TABLE forbidden_cephx {merge_tree(disk('cephx_wrong_tenant', other_writer))}"
    )
    assert "ACCESS_DENIED" in error and "RADOS" in error

    table_uuid = node.query(f"SELECT uuid FROM system.tables WHERE name = '{table}'").strip()
    metadata = node.query(f"SELECT path FROM system.disks WHERE name = '{writer_disk}'").strip().rstrip("/")
    keys = node.query(
        f"SELECT DISTINCT remote_path FROM system.remote_data_paths WHERE disk_name = '{writer_disk}' "
        f"AND local_path LIKE '%/{part}/%' ORDER BY remote_path"
    ).splitlines()
    assert keys

    def attach_with_copy(name, expression, detached=False):
        # Local metadata contains the object pointers. Attach a copy under a new
        # UUID, since the writer table still owns its original UUID.
        new_uuid = node.query("SELECT generateUUIDv4()").strip()
        destination = metadata.rsplit("/", 1)[0] + f"/{name}/store/{new_uuid[:3]}"
        node.exec_in_container(["mkdir", "-p", destination])
        node.exec_in_container(
            ["cp", "-a", f"{metadata}/store/{table_uuid[:3]}/{table_uuid}", f"{destination}/{new_uuid}"]
        )
        if detached:
            copied_table = f"{destination}/{new_uuid}"
            node.exec_in_container(["mv", f"{copied_table}/{part}", f"{copied_table}/detached/{part}"])
        node.query(f"ATTACH TABLE {name} UUID '{new_uuid}' {merge_tree(expression)}")

    attach_with_copy("cephx_reader", disk("cephx_reader", reader, readonly=True))
    assert node.query("SELECT count(), sum(n) FROM cephx_reader") == expected

    # The ordinary startup write probe would reject these credentials before
    # reaching removal. Skip that probe for this deliberately misconfigured disk.
    attach_with_copy(
        "cephx_reader_writable",
        disk("cephx_reader_writable", reader, skip_access_check=True),
        detached=True,
    )
    node.query(
        f"ALTER TABLE cephx_reader_writable DROP DETACHED PART '{part}' SETTINGS allow_drop_detached = 1"
    )

    # DROP DETACHED commits the local metadata deletion and queues physical
    # removal. The storage exception is reported by the blob remover, not by
    # the SQL client. Require a permission exception for this part's objects.
    def removal_errors():
        return node.query(
            "SELECT last_error_message FROM system.errors "
            "WHERE name = 'ACCESS_DENIED' AND last_error_message LIKE 'RADOS removal of %'"
        )

    error = wait_condition(
        removal_errors, lambda e: any(f"removal of {key} " in e for key in keys),
        max_attempts=20, delay=0.2,
    )
    assert "Operation not permitted" in error or "Permission denied" in error, error
    existing = native_rados.exec_in_ceph(
        ["rados", "-n", "client.clickhouse-gc", "-p", pool, "-N", namespace, "ls"]
    ).splitlines()
    assert set(keys) <= set(existing)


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
