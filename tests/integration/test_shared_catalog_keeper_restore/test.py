# Keeper restored from an older backup, or replaced, under a `SharedCatalogMergeTree` catalog (work item `P1.16` of
# `design/clickhouse-on-ceph-plan.md`; design section 5.6, protocol sections 8.5, 8.9). What was written after the restore point
# is unknown to Keeper and must stay in the object storage: GC notices, creates `gc/latch`, and deletes nothing.
#
# An insert that was in flight at the restore point, and acknowledged later, is protected by its commit record (section 8.11).
#
# The server runs its own Keeper, so that a restore is a copy of its directory while the server is stopped.
#
# P3.4: every test runs on a local object storage and on a `rados` disk in Ceph, whose meta store has another layout.

import re

import pytest

import helpers.keeper_utils as keeper_utils
from helpers.cluster import ClickHouseCluster
from helpers.shared_catalog_storage import create_storage, storages
from helpers.test_tools import assert_eq_with_retry

# The cluster of the object storage that the tests run on now, set by `started_cluster`.
cluster = node = storage = None

DATA = "/var/lib/clickhouse"
COORDINATION = f"{DATA}/coordination"
BACKUP = f"{DATA}/coordination_backup"
# Keeper as it was when a test restored it.
LOST = f"{DATA}/coordination_lost"
LATCH = "/clickhouse/scmt/gc/latch"


class LocalStorage:
    instance_options = {}

    def clear(self):
        shell(f"rm -rf {DATA}/blobs/*")

    def objects(self):
        return shell(f"cd {DATA}/blobs && find . -type f ! -path './scmt/meta/gc_state/*'").split()


@pytest.fixture(scope="module", autouse=True, params=storages("local", "rados"))
def started_cluster(request):
    global cluster, node, storage
    cluster = ClickHouseCluster(__file__, name=request.param)
    storage = LocalStorage() if request.param == "local" else create_storage("rados", cluster, {"blobs": {"rados": "scmt/blobs"}})
    node = cluster.add_instance(
        "node",
        main_configs=["configs/config.xml", f"configs/storage_{request.param}.xml"],
        stay_alive=True,
        **storage.instance_options,
    )
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def shell(command):
    return node.exec_in_container(["bash", "-c", command])


def keeper(command):
    return shell(f"clickhouse keeper-client --port 9181 -q \"{command}\"")


@pytest.fixture(autouse=True)
def table(started_cluster):
    """A table with one part of 100 rows, and a new Keeper and object storage for every test."""
    node.stop_clickhouse()
    shell(f"rm -rf {COORDINATION} {BACKUP} {LOST}")
    storage.clear()
    node.start_clickhouse()
    # The part of the previous test is in no Keeper any more.
    node.query("DROP DATABASE IF EXISTS d SYNC")
    node.query("CREATE DATABASE d ENGINE = Atomic")
    node.query("CREATE TABLE d.t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'blobs'")
    insert(0)


def insert(first):
    node.query(f"INSERT INTO d.t SELECT number FROM numbers({first}, 100)")


def gc():
    """One round. Returns the reason of the latch, empty without it."""
    node.query("SYSTEM SCMT GC")
    return node.query("SELECT extract(latch_data, 'reason: (\\\\w+)') FROM system.scmt_gc").strip()


def backup_keeper():
    node.stop_clickhouse()
    shell(f"rm -rf {BACKUP} && cp -r {COORDINATION} {BACKUP}")
    node.start_clickhouse()


def restore_keeper(source=BACKUP):
    node.stop_clickhouse()
    shell(f"rm -rf {LOST}.new && cp -r {COORDINATION} {LOST}.new")
    shell(f"rm -rf {COORDINATION} && cp -r {source} {COORDINATION}")
    shell(f"rm -rf {LOST} && mv {LOST}.new {LOST}")
    node.start_clickhouse()


def backup_running_keeper():
    """A backup of Keeper's state at this moment, while the server runs: a new snapshot, without the log after it."""
    index = keeper_utils.send_4lw_cmd(cluster, node, "csnp").strip()
    snapshot = f"{COORDINATION}/snapshots/snapshot_{index}_*.bin.zstd"
    node.wait_for_log_line(f"Created persistent snapshot {index}")
    shell(f"rm -rf {BACKUP} && mkdir -p {BACKUP}/snapshots && cp {COORDINATION}/state {BACKUP}/ && cp {snapshot} {BACKUP}/snapshots/")


def objects():
    """The blobs, manifests, journals and commit records of all blobsets."""
    blobset = re.compile(r"(^|[:/])([0-9a-f]+-){4}[0-9a-f]+/|meta/(journals|commits)/")
    return {name for name in storage.objects() if blobset.search(name) and "meta/snapshots/" not in name}


def test_restore_point_before_the_last_round():
    assert gc() == ""
    backup_keeper()
    insert(100)
    assert gc() == ""
    written = objects()

    restore_keeper()
    assert node.query("SELECT count() FROM d.t") == "100\n"
    node.query("TRUNCATE TABLE d.t")
    for _ in range(3):
        assert gc() == "gc_generation"
    assert objects() == written


def test_restore_point_after_the_last_round():
    assert gc() == ""
    backup_keeper()
    insert(100)
    written = objects()

    restore_keeper()
    # The commits after the restore take the log past every position that it had before: neither the generation nor a position
    # tells that Keeper was restored.
    for i in range(3):
        insert(1000 * (i + 1))
    assert node.query("SELECT count() FROM d.t") == "400\n"
    assert gc() == "lost_blobset"
    assert "restored from an older state" in keeper(f"get '{LATCH}'")

    # Nothing is deleted while the latch exists, and not after an operator removed it without resolving the cause.
    node.query("TRUNCATE TABLE d.t")
    written |= objects()
    assert gc() == "lost_blobset"
    assert objects() == written
    lost = written - objects_known_to_keeper(written)
    assert lost
    keeper(f"rm '{LATCH}'")
    assert gc() == "lost_blobset"
    assert lost <= objects()


def test_insert_in_flight_at_the_restore_point():
    assert gc() == ""
    node.query("SYSTEM ENABLE FAILPOINT scmt_insert_after_intent")
    in_flight = node.get_query_request("INSERT INTO d.t SELECT number FROM numbers(100, 100)")
    node.query("SYSTEM WAIT FAILPOINT scmt_insert_after_intent PAUSE")
    backup_running_keeper()
    node.query("SYSTEM NOTIFY FAILPOINT scmt_insert_after_intent")
    in_flight.get_answer()
    assert node.query("SELECT count(), sum(k) FROM d.t") == "200\t19900\n"
    written = objects()

    # The blobset of the insert has a node, which says that its owner is still writing. The owner is dead.
    restore_keeper()
    # The session of the process that ran at the backup is in it, with the ephemeral node of the GC leader, until it expires.
    assert_eq_with_retry(node, "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/leaders/gc'", "0", retry_count=120)
    assert node.query("SELECT count() FROM d.t") == "100\n"
    assert gc() == "lost_commit"
    assert "restored to a point before the commit" in keeper(f"get '{LATCH}'")
    assert gc() == "lost_commit"
    keeper(f"rm '{LATCH}'")
    assert gc() == "lost_commit"
    assert objects() == written

    # The rows are complete: the Keeper that knew them reads them.
    restore_keeper(LOST)
    assert node.query("SELECT count(), sum(k) FROM d.t") == "200\t19900\n"


def objects_known_to_keeper(names):
    blobsets = node.query("SELECT blobset FROM system.scmt_blobsets").split()
    return {name for name in names if any(blobset in name for blobset in blobsets)}


def test_replaced_keeper():
    assert gc() == ""
    written = objects()

    node.stop_clickhouse()
    shell(f"rm -rf {COORDINATION}")
    node.start_clickhouse()
    node.query("DROP TABLE d.t SYNC")
    node.query("CREATE TABLE d.t2 (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'blobs'")
    for _ in range(3):
        assert gc() == "cluster_id"
    assert written <= objects()
    node.query("DROP TABLE d.t2 SYNC")
