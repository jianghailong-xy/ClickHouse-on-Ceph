# Tests of ClickHouse on a Ceph cluster (design/clickhouse-on-ceph.md). The cluster is the single-host Ceph of
# `with_ceph` (tests/integration/compose/docker_compose_ceph.yml); later plan items add the `rados` disk tests here
# and reuse the module-scoped cluster.

import json
import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry, wait_condition

SYNC_INSERT = {"async_insert": 0}

cluster = ClickHouseCluster(__file__)
# ZooKeeper rather than ClickHouse Keeper: the glibc builds with the `rados` disk need not include Keeper (NuRaft).
node = cluster.add_instance(
    "node", with_ceph=True, with_ceph_gateway=True, with_zookeeper=True, use_keeper=False, main_configs=["configs/rados_disks.xml"]
)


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


def skip_without_rados():
    if node.query("SELECT value FROM system.build_options WHERE name = 'USE_RADOS'").strip() != "1":
        pytest.skip("The server is built without the rados disk (USE_RADOS)")


@pytest.fixture
def native_rados(started_cluster):
    skip_without_rados()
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
        wait_condition(pool_is_full, lambda full: not full, max_attempts=60, delay=0.5)
        wait_shared_disks_accept_inserts()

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
    node.query("DETACH TABLE cephx_reader_writable; DETACH TABLE cephx_reader")
    node.query(f"DROP TABLE {table} SYNC")


# Smoke tests of plan item P1R.12: `MergeTree` and `ReplicatedMergeTree` (full copies) on `rados` disks, packed parts,
# and an erasure-coded data pool without `allow_ec_overwrites` (design sections 4.3 and 4.5).

DATA_POOL = "clickhouse-data"
EC_POOL = "clickhouse-data-ec"


def rados_ls(cluster, pool, namespace):
    return set(cluster.exec_in_ceph(["rados", "-p", pool, "-N", namespace, "ls"], timeout=60).splitlines())


def table_objects(table, disk):
    """The heads of the objects of the active and outdated parts of `table` on `disk`."""
    uuid = node.query(f"SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '{table}'").strip()
    return set(
        node.query(
            f"SELECT DISTINCT remote_path FROM system.remote_data_paths "
            f"WHERE disk_name = '{disk}' AND local_path LIKE '%/{uuid}/%'"
        ).split()
    )


def fingerprint(table):
    return node.query(f"SELECT count(), sum(k), groupBitXor(cityHash64(k, s)) FROM {table}")


def insert_batches(table, batches, rows):
    for batch in range(batches):
        node.query(
            f"INSERT INTO {table} SELECT number + {batch * rows} AS k, repeat(toString(cityHash64(k)), 8) "
            f"FROM numbers({rows})",
            settings=SYNC_INSERT,
        )


def check_table_lifecycle(table, disk, pool, namespace, storage_type, part_count, expected_rows):
    """Merges, a mutation, `ALTER`, `DETACH` and `ATTACH`, and removal of the objects with the table."""
    assert node.query(
        f"SELECT DISTINCT disk_name, part_storage_type FROM system.parts "
        f"WHERE database = currentDatabase() AND table = '{table}' AND active"
    ) == f"{disk}\t{storage_type}\n"
    assert node.query(
        f"SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '{table}' AND active"
    ) == f"{part_count}\n"
    objects = table_objects(table, disk)
    assert objects and objects <= rados_ls(cluster, pool, namespace)

    before = fingerprint(table)
    assert before.split("\t")[0] == str(expected_rows)
    node.query(f"SYSTEM START MERGES {table}")
    node.query(f"OPTIMIZE TABLE {table} FINAL")
    assert node.query(
        f"SELECT count(), min(part_storage_type) = max(part_storage_type), any(part_storage_type) FROM system.parts "
        f"WHERE database = currentDatabase() AND table = '{table}' AND active"
    ) == f"1\t1\t{storage_type}\n"
    assert fingerprint(table) == before

    node.query(f"ALTER TABLE {table} DELETE WHERE k % 10 = 0", settings={"mutations_sync": 2})
    node.query(f"ALTER TABLE {table} ADD COLUMN m UInt64 DEFAULT k * 2", settings={"alter_sync": 2})
    node.query(f"ALTER TABLE {table} MATERIALIZE COLUMN m", settings={"mutations_sync": 2})
    after = node.query(f"SELECT count(), sum(k), sum(m) = 2 * sum(k), countIf(k % 10 = 0) FROM {table}")
    remaining = expected_rows - expected_rows // 10
    assert after.split("\t")[0] == str(remaining) and after.endswith("\t1\t0\n")

    node.query(f"DETACH TABLE {table}")
    node.query(f"ATTACH TABLE {table}")
    assert node.query(f"SELECT count(), sum(k), sum(m) = 2 * sum(k), countIf(k % 10 = 0) FROM {table}") == after
    assert node.query(f"CHECK TABLE {table} SETTINGS check_query_single_value_result = 1") == "1\n"

    objects |= table_objects(table, disk)
    node.query(f"DROP TABLE {table} SYNC")
    wait_condition(
        lambda: objects & rados_ls(cluster, pool, namespace), lambda left: not left, max_attempts=240, delay=0.5
    )


def test_merge_tree_full_parts(native_rados):
    table = "smoke_full_parts"
    node.query(
        f"""
        CREATE TABLE {table} (k UInt64, s String) ENGINE = MergeTree ORDER BY k
        SETTINGS storage_policy = 'rados_replica1', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0
        """
    )
    node.query(f"SYSTEM STOP MERGES {table}")
    # 200 thousand rows of about 130 bytes per batch: column files larger than the 64 KiB stripes.
    insert_batches(table, 3, 200000)
    assert node.query(
        f"SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = '{table}'"
    ) == "Wide\n"
    assert any(key.endswith(".1") for key in rados_ls(native_rados, DATA_POOL, "p1r12/replica1"))
    check_table_lifecycle(table, "rados_replica1", DATA_POOL, "p1r12/replica1", "Full", 3, 600000)


def test_merge_tree_packed_parts(native_rados):
    table = "smoke_packed_parts"
    node.query(
        f"""
        CREATE TABLE {table} (k UInt64, s String) ENGINE = MergeTree ORDER BY k
        SETTINGS storage_policy = 'rados_replica1', min_bytes_for_wide_part = 0,
            min_bytes_for_full_part_storage = '1G'
        """
    )
    node.query(f"SYSTEM STOP MERGES {table}")
    insert_batches(table, 3, 50000)
    # Most files of a packed part are in one archive, one object of several stripes.
    uuid = node.query(f"SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '{table}'").strip()
    files = node.query(
        f"SELECT DISTINCT splitByChar('/', local_path)[-1] FROM system.remote_data_paths "
        f"WHERE disk_name = 'rados_replica1' AND local_path LIKE '%/{uuid}/all_1_1_0/%' ORDER BY 1"
    ).split()
    assert "data.packed" in files and "k.bin" not in files and "s.bin" not in files, files
    check_table_lifecycle(table, "rados_replica1", DATA_POOL, "p1r12/replica1", "Packed", 3, 150000)


@pytest.mark.parametrize("storage_type", ["Full", "Packed"])
def test_replicated_merge_tree_full_copies(native_rados, storage_type):
    full_part_bytes = 0 if storage_type == "Full" else "'1G'"
    tables = [f"smoke_replicated_{storage_type.lower()}_{replica}" for replica in (1, 2)]
    for replica, table in enumerate(tables, start=1):
        node.query(
            f"""
            CREATE TABLE {table} (k UInt64, s String)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/{{database}}/smoke_replicated_{storage_type}', 'r{replica}')
            ORDER BY k
            SETTINGS storage_policy = 'rados_replica{replica}', min_bytes_for_wide_part = 0,
                min_bytes_for_full_part_storage = {full_part_bytes}
            """
        )
        node.query(f"SYSTEM STOP MERGES {table}")

    # Each replica inserts; the other fetches the part and writes its own copy.
    insert_batches(tables[0], 2, 50000)
    node.query(
        f"INSERT INTO {tables[1]} SELECT number + 100000 AS k, repeat(toString(cityHash64(k)), 8) FROM numbers(50000)",
        settings=SYNC_INSERT,
    )
    for table in tables:
        node.query(f"SYSTEM SYNC REPLICA {table}", timeout=120)
    expected = fingerprint(tables[0])
    assert expected.split("\t")[0] == "150000"
    for table, replica in zip(tables, (1, 2)):
        assert fingerprint(table) == expected
        assert node.query(
            f"SELECT count(), any(part_storage_type), any(disk_name) FROM system.parts "
            f"WHERE database = currentDatabase() AND table = '{table}' AND active"
        ) == f"3\t{storage_type}\trados_replica{replica}\n"

    # Full copies: no zero-copy replication, each replica's objects are in its own namespace.
    objects = [table_objects(table, f"rados_replica{replica}") for table, replica in zip(tables, (1, 2))]
    assert objects[0] and objects[1] and not objects[0] & objects[1]
    assert objects[0] <= rados_ls(native_rados, DATA_POOL, "p1r12/replica1")
    assert objects[1] <= rados_ls(native_rados, DATA_POOL, "p1r12/replica2")
    node.query("SYSTEM FLUSH LOGS part_log")
    assert node.query(
        f"SELECT table, count() FROM system.part_log WHERE database = currentDatabase() "
        f"AND table IN ('{tables[0]}', '{tables[1]}') AND event_type = 'DownloadPart' GROUP BY table ORDER BY table"
    ) == f"{tables[0]}\t1\n{tables[1]}\t2\n"

    # A merge on one replica, which the other merges itself or fetches, and a replicated mutation.
    for table in tables:
        node.query(f"SYSTEM START MERGES {table}")
    node.query(f"OPTIMIZE TABLE {tables[0]} FINAL", settings={"alter_sync": 2})
    node.query(f"ALTER TABLE {tables[1]} DELETE WHERE k % 10 = 0", settings={"mutations_sync": 2})
    for table in tables:
        node.query(f"SYSTEM SYNC REPLICA {table}", timeout=120)
    expected = fingerprint(tables[0])
    assert expected.split("\t")[0] == "135000"
    for table in tables:
        assert fingerprint(table) == expected
        assert node.query(
            f"SELECT count(), any(part_storage_type) FROM system.parts "
            f"WHERE database = currentDatabase() AND table = '{table}' AND active"
        ) == f"1\t{storage_type}\n"
        assert node.query(f"CHECK TABLE {table} SETTINGS check_query_single_value_result = 1") == "1\n"

    for table, replica in zip(tables, (1, 2)):
        removed = table_objects(table, f"rados_replica{replica}") | objects[replica - 1]
        node.query(f"DROP TABLE {table} SYNC")
        namespace = f"p1r12/replica{replica}"
        wait_condition(
            lambda: removed & rados_ls(native_rados, DATA_POOL, namespace),
            lambda left: not left, max_attempts=240, delay=0.5,
        )


# Two OSDs more under a CRUSH root of their own, with the host of the first one linked into it: the erasure-coded pool
# (k = 2, m = 1) needs three OSDs, and the replicated pools keep their placement on the first OSD.
ADD_EC_OSDS = r"""
set -euo pipefail
ceph osd crush add-bucket p1r12-ec root
ceph osd crush add-bucket p1r12-ec-host host
ceph osd crush move p1r12-ec-host root=p1r12-ec
ceph osd crush link "$(hostname)" root=p1r12-ec
for i in 1 2; do
    uuid=$(uuidgen)
    secret=$(ceph-authtool --gen-print-key)
    id=$(echo "{\"cephx_secret\": \"$secret\"}" | ceph osd new "$uuid" -i -)
    dir="/var/lib/ceph/osd/ceph-$id"
    mkdir -p "$dir"
    ceph-authtool --create-keyring "$dir/keyring" --name "osd.$id" --add-key "$secret" > /dev/null
    until ceph -n "osd.$id" -k "$dir/keyring" --connect-timeout 10 mon stat > /dev/null 2>&1; do sleep 1; done
    ceph-osd -i "$id" --mkfs --osd-uuid "$uuid" > /dev/null 2>&1
    ceph osd crush add "osd.$id" 0.01 root=p1r12-ec host=p1r12-ec-host
    ceph-osd -i "$id" --osd-crush-update-on-start=false < /dev/null > /dev/null 2>&1
done
ceph osd erasure-code-profile set p1r12-ec k=2 m=1 crush-root=p1r12-ec crush-failure-domain=osd
ceph osd pool create clickhouse-data-ec 8 8 erasure p1r12-ec
ceph osd pool application enable clickhouse-data-ec rados
ceph auth get-or-create client.p1r12-ec mon 'allow r' osd 'allow rw pool=clickhouse-data-ec' \
    -o /export/ceph.client.p1r12-ec.keyring
chmod 644 /export/ceph.client.p1r12-ec.keyring
"""


@pytest.fixture(scope="module")
def ec_pool(started_cluster):
    skip_without_rados()
    native_rados = started_cluster
    native_rados.exec_in_ceph(["bash", "-c", ADD_EC_OSDS], timeout=300)
    wait_condition(
        lambda: ceph_json(native_rados, "osd", "stat")["num_up_osds"], lambda up: up == 3, max_attempts=120, delay=1
    )

    def probe():
        return native_rados.exec_in_ceph(
            ["bash", "-c", f"echo probe | timeout 20 rados -p {EC_POOL} put p1r12-probe - && echo ok || true"],
            timeout=30,
        ).strip()

    wait_condition(probe, lambda result: result == "ok", max_attempts=60, delay=1)
    return native_rados


def test_erasure_coded_data_pool(ec_pool):
    # The pool really is erasure-coded and does not allow overwrites: a partial write of an existing object fails.
    pool = next(p for p in ceph_json(ec_pool, "osd", "pool", "ls", "detail") if p["pool_name"] == EC_POOL)
    assert pool["erasure_code_profile"] == "p1r12-ec"
    assert "ec_overwrites" not in pool["flags_names"].split(",")
    with pytest.raises(Exception, match="(?i)not supported"):
        ec_pool.exec_in_ceph(
            ["bash", "-c", f"echo overwrite | rados -p {EC_POOL} put p1r12-probe - --offset 1"], timeout=30
        )
    ec_pool.exec_in_ceph(["rados", "-p", EC_POOL, "rm", "p1r12-probe"], timeout=30)

    namespace = "p1r12/erasure_coded"
    disk = f"""disk(
        name = 'p1r12_erasure_coded', type = 'object_storage', object_storage_type = 'rados',
        metadata_type = 'local', ceph_conf = '/etc/ceph/ceph.conf', client_name = 'client.p1r12-ec',
        keyring = '/etc/ceph/ceph.client.p1r12-ec.keyring', data_pool = '{EC_POOL}',
        namespace_prefix = 'p1r12', tenant = 'erasure_coded', stripe_size = 65536
    )"""
    for table, storage_type, full_part_bytes in (
        ("smoke_ec_full", "Full", "0"),
        ("smoke_ec_packed", "Packed", "'1G'"),
    ):
        node.query(
            f"""
            CREATE TABLE {table} (k UInt64, s String) ENGINE = MergeTree ORDER BY k
            SETTINGS disk = {disk}, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = {full_part_bytes}
            """
        )
        node.query(f"SYSTEM STOP MERGES {table}")
        insert_batches(table, 3, 100000)
        check_table_lifecycle(table, "p1r12_erasure_coded", EC_POOL, namespace, storage_type, 3, 300000)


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


def wait_shared_disks_accept_inserts():
    """Waits until the configured disks on `clickhouse-data` refresh their 5 s pool-usage sample after a quota reset."""
    for policy in ("rados_replica1", "rados_replica2"):
        node.query("DROP TABLE IF EXISTS quota_reset_probe SYNC")
        try:
            # `CREATE TABLE` writes to the pool too, and the OSD can still refuse it after the monitor has cleared the flag `full`.
            for query in (
                f"CREATE TABLE quota_reset_probe (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS storage_policy = '{policy}'",
                "INSERT INTO quota_reset_probe VALUES (1)",
            ):
                wait_condition(
                    lambda: node.query_and_get_answer_with_error(query, settings=SYNC_INSERT, timeout=8)[1],
                    lambda err: not err,
                    max_attempts=30,
                    delay=0.5,
                )
        finally:
            node.query("DROP TABLE IF EXISTS quota_reset_probe SYNC")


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
    pool = "clickhouse-data"

    def quota():
        return ceph_json(native_rados, "osd", "pool", "get-quota", pool)

    def pool_is_full():
        pools = ceph_json(native_rados, "osd", "pool", "ls", "detail")
        return any(
            p["pool_name"] == pool and "full" in p["flags_names"].split(",")
            for p in pools
        )

    create_fault_test_table("rados_quota")
    create_fault_test_table("rados_headroom", ratio=0.5)
    node.query(
        "INSERT INTO rados_quota SELECT number, toString(cityHash64(number)) FROM numbers(10000)",
        settings=SYNC_INSERT,
    )
    seeded_bytes = int(
        node.query("SELECT sum(size) FROM system.remote_data_paths WHERE disk_name = 'rados_quota_disk'").strip()
    )

    try:
        # Wait for the monitor to see the seeded part.
        wait_condition(
            quota, lambda sample: sample["current_num_bytes"] >= seeded_bytes, max_attempts=60, delay=0.5
        )

        # Set a quota above actual usage but below the disk's headroom threshold. The OSD would still accept writes.
        # The usage falls while the blobs of tables that earlier tests dropped are removed in the background.
        def probe_headroom():
            used = quota()["current_num_bytes"]
            set_quota(native_rados, "max_bytes", used + used // 2)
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
        # The monitor marks the pool, and the OSD rejects writes once it has the new map: until then it accepts them.
        query_ids = []

        def insert_over_quota():
            query_ids.append(f"rados-quota-rejected-{uuid.uuid4()}")
            _, error = node.query_and_get_answer_with_error(
                "INSERT INTO rados_quota VALUES (10001, 'quota')",
                query_id=query_ids[-1],
                settings=SYNC_INSERT,
                timeout=8,
            )
            return error

        error = wait_condition(insert_over_quota, bool, max_attempts=60, delay=0.5)
        assert "NOT_ENOUGH_SPACE" in error
        assert_request_failure_events(query_ids[-1], timed_out=False)
    finally:
        set_quota(native_rados, "max_bytes", 0)
        wait_condition(pool_is_full, lambda full: not full, max_attempts=60, delay=0.5)
        wait_shared_disks_accept_inserts()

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
