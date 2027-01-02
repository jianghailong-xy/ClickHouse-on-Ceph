# `SharedCatalogMergeTree` on several servers: three query nodes and two merge workers over one shared catalog, in a Keeper
# ensemble of three, and one object storage. One module-scoped cluster for the multi-node tests of the engine (work items
# `P1.24` and `P2.10` of `design/clickhouse-on-ceph-plan.md`).
#
# P3.4: every test runs on each object storage of `helpers/shared_catalog_storage.py`, in a cluster of its own: on MinIO, and on a `rados`
# disk in Ceph, where no server has anything of S3.
#
# P1.24, the correctness of the engine on the three query nodes, which also merge (design sections 5.5, 5.6, 5.9 and 5.10).
# Every node inserts, and reads what it can check exactly, all the time:
# - `kill -9` of a node in the middle of an insert, of a merge, and of a GC round, with the retries of the clients;
# - the loss of the Keeper session of a node, and of a Keeper server, its leader too;
# - a query that is longer than `old_parts_lifetime`, while GC collects the parts around it.
#
# P2.10, the merge service (design sections 5.5, 8 and 9.2):
# - `kill -9` of the scheduler leader, of the other worker, and of both, while they hold claims and inserts go on;
# - a merge that takes longer than 10 minutes commits although inserts into its partition never stop;
# - metadata-only and layout-changing `ALTER`s while a merge is in progress;
# - a worker without work finds new assignments after its Keeper session expired, and after its watches were lost.
#
# P5.4, `MOVE PARTITION ... TO TABLE` under inserts and merges, also to another disk, with `kill -9` of the node that moves.
#
# What one server can show is in the stateless tests (`06254`, `06255`, `06304`, `06315`).

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.keeper_utils import send_4lw_cmd
from helpers.network import PartitionManager
from helpers.shared_catalog_storage import create_storage, storages

# The cluster of the object storage that the tests run on now, set by `started_cluster`.
cluster = storage = None
node1 = node2 = node3 = worker1 = worker2 = zombie_node = None
QUERY_NODES = []
WORKERS = []


def add_node(name, extra_configs):
    return cluster.add_instance(
        name,
        main_configs=["configs/config.xml", f"configs/storage_{storage.name}.xml"] + extra_configs,
        macros={"replica": name},
        with_zookeeper=True,
        # A catalog node refuses to start without these features, which the harness turns on and off at random.
        keeper_required_feature_flags=["create_if_not_exists", "check_not_exists", "check_stat"],
        stay_alive=True,
        **storage.instance_options,
    )


KEEPERS = ["zoo1", "zoo2", "zoo3"]

CATALOG_ROOT = "/clickhouse/scmt"

LONG_MERGE_SECONDS = 600

# One GC round deletes everything that it finds, one blobset after another, and GC may have fallen behind the inserts. How fast
# it is depends on the machine; what must hold is that it gets there.
GC_TIMEOUT = 900

# What a scan needs with the settings `orphan_*` in `configs/config.xml`, with a large reserve.
ORPHAN_TIMEOUT = 180

# `shared2` is the other disk of `test_move_partition`.
DISKS = {"shared": {"minio": "root", "rados": "scmt/shared"}, "shared2": {"minio": "root2", "rados": "scmt/shared2"}}


@pytest.fixture(scope="module", params=storages("minio", "rados"))
def started_cluster(request):
    global cluster, storage, node1, node2, node3, worker1, worker2, zombie_node
    cluster = ClickHouseCluster(__file__, name=request.param)
    storage = create_storage(request.param, cluster, DISKS)
    node1, node2, node3 = QUERY_NODES[:] = [add_node(name, []) for name in ["node1", "node2", "node3"]]
    worker1, worker2 = WORKERS[:] = [add_node(name, ["configs/merge_worker.xml"]) for name in ["worker1", "worker2"]]
    zombie_node = add_node("zombie_node", ["configs/zombie_root.xml", f"configs/zombie_storage_{storage.name}.xml"])
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def wait_until(what, check, timeout=120):
    """Returns the first true value of `check`."""
    deadline = time.monotonic() + timeout
    while True:
        value = check()
        if value:
            return value
        assert time.monotonic() < deadline, f"timeout of {timeout} s: {what}"
        time.sleep(0.2)


def read_varints(data, position):
    """The varints of a catalog record (protocol specification, appendix A) from `position` on."""
    values = []
    value = shift = 0
    for byte in data[position:]:
        value |= (byte & 0x7F) << shift
        shift += 7
        if byte < 0x80:
            values.append(value)
            value = shift = 0
    return values


class Table:
    """A table in a `Replicated` database of its own, on all nodes. By default its merges run in the merge service."""

    def __init__(self, database, columns, settings="", merges_executor="service", partition_by="tuple()", disk="shared"):
        self.merges_executor = merges_executor
        self.database = database
        self.name = f"{database}.t"
        self.filter = f"database = '{database}' AND table = 't'"
        node1.query(
            f"CREATE DATABASE {database} ON CLUSTER all_nodes "
            f"ENGINE = Replicated('/clickhouse/databases/{database}', 's1', '{{replica}}')"
        )
        node1.query(
            f"CREATE TABLE {self.name} ({columns}) ENGINE = SharedCatalogMergeTree PARTITION BY {partition_by} ORDER BY k "
            f"SETTINGS disk = '{disk}', merges_executor = '{merges_executor}', min_bytes_for_wide_part = 0 {settings}"
        )
        for node in QUERY_NODES[1:] + WORKERS:
            node.query(f"SYSTEM SYNC DATABASE REPLICA {database}")
        self.uuid = node1.query(
            f"SELECT uuid FROM system.tables WHERE database = '{database}' AND name = 't'"
        ).strip()
        # GC purges the table of the previous test first, and does nothing for this one meanwhile.
        zk = cluster.get_kazoo_client("zoo1")
        tables = f"{CATALOG_ROOT}/tables"
        wait_until(
            "GC purges the dropped tables",
            lambda: not any(zk.exists(f"{tables}/{uuid}/dropped") for uuid in zk.get_children(tables)),
            timeout=GC_TIMEOUT,
        )

    def drop(self):
        node1.query(f"DROP DATABASE {self.database} ON CLUSTER all_nodes SYNC")

    def scheduler(self):
        """The node that leads the scheduler election of the table, None without candidates."""
        zk = cluster.get_kazoo_client("zoo1")
        path = f"{CATALOG_ROOT}/tables/{self.uuid}/leaders/scheduler"
        candidates = sorted(zk.get_children(path), key=lambda name: int(name.rsplit("-", 1)[1]))
        if not candidates or zk.exists(f"{path}/{candidates[0]}") is None:
            return None
        record = zk.get(f"{path}/{candidates[0]}")[0].decode()
        return next(node for node in QUERY_NODES + WORKERS if node.name in record)

    def catalog_children(self, path, node):
        """Name -> content of the children of a path below the root of the table in the catalog."""
        rows = node.query(
            f"SELECT name, hex(value) FROM system.zookeeper WHERE path = '{CATALOG_ROOT}/tables/{self.uuid}{path}'"
        )
        return {row.split("\t")[0]: bytes.fromhex(row.split("\t")[1]) for row in rows.splitlines()}

    def horizon(self, node):
        """The position below which GC collects."""
        return read_varints(self.catalog_children("", node)["gc_horizon"], 1)[0]

    def readers(self, node):
        """Node name -> [(reader ID, pinned position, applied position)], as `node` finds them in the catalog."""
        result = {}
        for reader_id, data in self.catalog_children("/readers", node).items():
            # The format version, the node ID with its length, then the incarnation and the positions.
            name = data[2 : 2 + data[1]].decode()
            _, pinned, applied, _ = read_varints(data, 2 + data[1])
            [instance] = [n.name for n in QUERY_NODES + WORKERS if n.name in name]
            result.setdefault(instance, []).append((reader_id, pinned, applied))
        return result

    def blobsets(self, condition="1", node=None):
        return set(
            (node or node1).query(f"SELECT blobset FROM system.scmt_blobsets WHERE table = '{self.uuid}' AND ({condition})").split()
        )

    def assignments(self, condition="1"):
        """Assignment name -> (result part, owner node, attempts)."""
        rows = node1.query(
            "SELECT assignment, result_part_name, owner_node, attempts FROM system.merge_assignments "
            f"WHERE {self.filter} AND ({condition})"
        )
        return {row.split("\t")[0]: tuple(row.split("\t")[1:]) for row in rows.splitlines()}

    def owned_by(self, worker):
        return self.assignments(f"owner_node LIKE '%{worker.name}%'")

    def active_parts(self, node=None):
        return int((node or node1).query(f"SELECT count() FROM system.parts WHERE {self.filter} AND active"))

    def executions(self, worker, part):
        """The finished executions of the merge into `part` on `worker`: [(error code, duration)]."""
        worker.query("SYSTEM FLUSH LOGS part_log")
        rows = worker.query(
            f"SELECT error, duration_ms FROM system.part_log WHERE {self.filter} "
            f"AND event_type = 'MergeParts' AND part_name = '{part}' ORDER BY event_time_microseconds"
        )
        return [tuple(map(int, row.split("\t"))) for row in rows.splitlines()]

    def check(self):
        """The catalog has no violated invariant, every blob of its parts is there, no node skipped a log entry, and only
        the nodes that execute the merges of the table merged."""
        # No attempt of a dead or failed owner is left: GC abandoned and deleted its blobset.
        wait_until(
            "all merges end and all abandoned blobsets are deleted",
            lambda: not self.assignments()
            and not self.blobsets("state != 'committed'"),
            timeout=GC_TIMEOUT,
        )
        assert node1.query(f"SYSTEM CHECK SCMT CATALOG {self.name}") == ""
        # Reads all data.
        assert node1.query(f"CHECK TABLE {self.name}", settings={"check_query_single_value_result": 1}) == "1\n"
        for node in QUERY_NODES + WORKERS:
            assert (
                node.query(f"SELECT status, skipped_groups FROM system.scmt_catalog WHERE {self.filter}")
                == "running\t0\n"
            ), node.name
            # Neither a broken invariant, nor a blob or a manifest that GC deleted too early. A journal is read only to delete its
            # blobset: when the GC leader changes, the old and the new one can do this at the same time, and one finds it gone.
            assert not node.contains_in_log("LOGICAL_ERROR"), node.name
            missing = node.grep_in_log("SCMT_BLOB_MISSING").splitlines()
            assert not [line for line in missing if "journals/" not in line], node.name
            storage.check_requests(node)
        for node in QUERY_NODES if self.merges_executor == "service" else WORKERS:
            node.query("SYSTEM FLUSH LOGS part_log")
            assert (
                node.query(
                    f"SELECT count() FROM system.part_log WHERE {self.filter} AND event_type IN ('MergeParts', 'MutatePart')"
                )
                == "0\n"
            ), node.name


class Inserts:
    """Continuous inserts from the query nodes, or from some of them. Every row has its own `k`, and the last column is made from it."""

    ROWS = 100

    def __init__(self, table, retry_on=None, exactly_once=False, nodes=None):
        self.table = table
        self.nodes = nodes or QUERY_NODES
        # As a client that must not lose or repeat a block: after any error, also with an unknown outcome, it sends the same
        # block to the next node, until one acknowledges it. The deduplication token makes this exactly-once.
        self.exactly_once = exactly_once
        # An error after which the insert is known not to be committed. Any other error fails the test.
        self.retry_on = retry_on
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.blocks = 0
        self.acknowledged_by = {node.name: 0 for node in QUERY_NODES}
        self.retries = 0
        self.errors = []
        self.threads = [
            threading.Thread(target=self.run, args=(index,)) for index in range(len(self.nodes))
        ]

    def run(self, index):
        block = index
        attempt = 0
        # A block that was sent once is finished also after the stop.
        while not self.stop.wait(0.2) or attempt:
            target = self.nodes[(index + attempt) % len(self.nodes)]
            query = (
                f"INSERT INTO {self.table.name} (k, a) "
                f"SELECT number AS k, k FROM numbers({block * self.ROWS}, {self.ROWS})"
            )
            settings = {"insert_deduplication_token": str(block), "deduplicate_insert_select": "force_enable"}
            try:
                error = target.query_and_get_answer_with_error(
                    query, settings=settings if self.exactly_once else None, timeout=90 if self.exactly_once else None
                )[1]
            except Exception as e:
                error = repr(e)
            with self.lock:
                if not error:
                    self.blocks += 1
                    self.acknowledged_by[target.name] += 1
                    block += len(self.threads)
                    attempt = 0
                elif self.exactly_once and "LOGICAL_ERROR" not in error and attempt < 100:
                    self.retries += 1
                    attempt += 1
                elif self.retry_on and self.retry_on in error:
                    self.retries += 1
                else:
                    self.errors.append(f"{target.name}: {error}")
                    return

    def __enter__(self):
        for thread in self.threads:
            thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        for thread in self.threads:
            thread.join()

    def wait_for_more(self, blocks):
        target = self.blocks + blocks
        wait_until(f"{blocks} more inserts", lambda: self.errors or self.blocks >= target)
        assert not self.errors, self.errors

    def check_result(self, extra_rows=0, source=None):
        """Every acknowledged row is there exactly once, on every query node. `source`: where, if not only in the table of the inserts."""
        source = source or self.table.name
        assert not self.errors, self.errors
        rows = self.blocks * self.ROWS + extra_rows
        for node in QUERY_NODES:
            query = f"SELECT count(), uniqExact(k), countIf(toString(a) != toString(k)) FROM {source}"
            # The other node may still have to apply the last inserts.
            wait_until(
                f"{node.name} has {rows} rows",
                lambda: int(node.query(f"SELECT count() FROM {source}")) >= rows,
            )
            assert node.query(query) == f"{rows}\t{rows}\t0\n", node.name


class Selects:
    """Continuous reads on every query node. Every one of them is exact: whole blocks, no row twice, no wrong value, and
    everything that the node has acknowledged or returned before."""

    # Refused or interrupted because of the fault, not a result.
    RETRYABLE = ["SCMT_TABLE_NOT_SERVED", "NETWORK_ERROR", "ATTEMPT_TO_READ_AFTER_EOF", "KEEPER_EXCEPTION"]

    def __init__(self, inserts):
        self.inserts = inserts
        self.query = (
            f"SELECT count(), uniqExact(k), uniqExact(intDiv(k, {inserts.ROWS})), countIf(toString(a) != toString(k)) "
            f"FROM {inserts.table.name}"
        )
        self.stop = threading.Event()
        self.done = {node.name: 0 for node in QUERY_NODES}
        self.errors = []
        self.threads = [threading.Thread(target=self.run, args=(node,)) for node in QUERY_NODES]

    def run(self, node):
        seen = 0
        while not self.stop.wait(0.1):
            seen = max(seen, self.inserts.acknowledged_by[node.name] * self.inserts.ROWS)
            try:
                answer, error = node.query_and_get_answer_with_error(self.query, timeout=90)
            except Exception as e:
                answer, error = "", repr(e)
            if error:
                if not any(retryable in error for retryable in self.RETRYABLE):
                    self.errors.append(f"{node.name}: {error}")
                    return
                continue
            rows, keys, blocks, wrong = map(int, answer.split("\t"))
            if rows != keys or rows != blocks * self.inserts.ROWS or wrong or rows < seen:
                self.errors.append(f"{node.name}: {rows} rows, {keys} keys, {blocks} blocks, {wrong} wrong; before: {seen}")
                return
            seen = rows
            self.done[node.name] += 1

    def __enter__(self):
        for thread in self.threads:
            thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        for thread in self.threads:
            thread.join()

    def wait_for_more(self, nodes, count=5):
        target = {node.name: self.done[node.name] + count for node in nodes}
        wait_until(
            f"{count} more reads on {list(target)}",
            lambda: self.errors or all(self.done[name] >= value for name, value in target.items()),
        )
        assert not self.errors, self.errors


@contextmanager
def exact_load(table):
    """Inserts and reads on all query nodes, and the check of the final result."""
    with Inserts(table, exactly_once=True) as inserts, Selects(inserts) as selects:
        yield inserts, selects
        inserts.wait_for_more(10)
        selects.wait_for_more(QUERY_NODES)
    assert not selects.errors, selects.errors
    inserts.check_result()
    table.check()


def gc_leader():
    leaders = [node for node in QUERY_NODES if node.query("SELECT is_leader FROM system.scmt_gc") == "1\n"]
    return leaders[0] if len(leaders) == 1 else None


def keeper_leader(keepers=KEEPERS):
    return next((keeper for keeper in keepers if "Mode: leader" in send_4lw_cmd(cluster, keeper, "stat", 2181)), None)


def pause_after_claim(worker):
    """Waits until `worker` has claimed a merge, and pauses this merge before it writes anything."""
    [other] = [w for w in WORKERS if w is not worker]
    # The worker that leads the scheduler claims most assignments as soon as it writes them.
    other.query("SYSTEM ENABLE FAILPOINT scmt_merge_executor_idle")
    worker.query("SYSTEM ENABLE FAILPOINT scmt_merge_after_claim")
    worker.query("SYSTEM WAIT FAILPOINT scmt_merge_after_claim PAUSE", timeout=120)
    other.query("SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle")


def pause_merge(table, worker):
    """Pauses a merge of `worker` after its claim, and returns (assignment, result part) of this merge."""
    pause_after_claim(worker)
    # No other claims, so that the paused merge is the only one left.
    worker.query("SYSTEM ENABLE FAILPOINT scmt_merge_executor_idle")
    wait_until("the other merges of the worker end", lambda: len(table.owned_by(worker)) == 1)
    [(assignment, (part, _, attempts))] = table.owned_by(worker).items()
    assert attempts == "0"
    return assignment, part


def resume_merges(worker):
    worker.query("SYSTEM DISABLE FAILPOINT scmt_merge_after_claim")
    worker.query("SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle")


def test_kill_workers_and_scheduler(started_cluster):
    # Inserts are refused at 300 parts, so they also fail if merges do not go on after a kill.
    table = Table("kills", "k UInt64, a UInt64", ", parts_to_delay_insert = 300, parts_to_throw_insert = 300")
    with Inserts(table) as inserts:
        for victim_is_scheduler in [True, False]:
            scheduler = wait_until("a scheduler is elected", table.scheduler)
            other = next(worker for worker in WORKERS if worker is not scheduler)
            victim, survivor = (scheduler, other) if victim_is_scheduler else (other, scheduler)

            # The victim dies in the middle of a merge.
            pause_after_claim(victim)
            victim.stop_clickhouse(kill=True)
            orphans = table.owned_by(victim)
            assert orphans

            # The victim stays down: the survivor takes over its claims, and executes the same assignments.
            wait_until("the claims of the killed worker are taken over", lambda: not table.owned_by(victim))
            assert table.scheduler() is survivor
            for assignment, (part, _, _) in orphans.items():
                assert survivor.contains_in_log(f"Reassigned merge assignment {assignment} (M-REASSIGN)")
                wait_until(
                    f"{survivor.name} commits {part}",
                    lambda: 0 in [error for error, _ in table.executions(survivor, part)],
                )
            wait_until("the number of parts goes down under inserts", lambda: table.active_parts() <= 30)
            inserts.wait_for_more(10)
            victim.start_clickhouse()

        # Without any worker the inserts go on, and the workers catch up when they are back.
        for worker in WORKERS:
            worker.query("SYSTEM ENABLE FAILPOINT scmt_merge_after_claim")
        # A worker that the other one leaves no merge to claim is killed idle.
        wait_until("a worker has a claim", lambda: table.assignments("claimed"))
        for worker in WORKERS:
            worker.stop_clickhouse(kill=True)
        parts = table.active_parts()
        inserts.wait_for_more(30)
        wait_until("the number of parts grows while all workers are down", lambda: table.active_parts() >= parts + 30)
        for worker in WORKERS:
            worker.start_clickhouse()
        wait_until("the number of parts goes down under inserts", lambda: table.active_parts() <= 30)

    inserts.check_result()
    table.check()
    table.drop()


def test_alter_during_merges(started_cluster):
    table = Table("alters", "k UInt64, a UInt64")
    # Every reader of the table, the merge workers too, uses the new metadata when the `ALTER` returns.
    everywhere = {"alter_sync": 2, "mutations_sync": 1, "replication_wait_for_inactive_replica_timeout": 300}

    def columns(node):
        return node.query(
            "SELECT arrayStringConcat(groupArray(name || ' ' || type), ', ') FROM "
            f"(SELECT name, type FROM system.columns WHERE {table.filter} ORDER BY position)"
        ).strip()

    # The merges are paused on the worker that does not lead the scheduler: the leader does not plan anything for the parts
    # that its own process still merges. A merge that is not paused notices within seconds that it was cancelled.
    scheduler = wait_until("a scheduler is elected", table.scheduler)
    [paused_worker] = [worker for worker in WORKERS if worker is not scheduler]

    with Inserts(table, retry_on="retry the INSERT") as inserts:
        # A metadata-only `ALTER` does not disturb the merge.
        assignment, part = pause_merge(table, paused_worker)
        node1.query(f"ALTER TABLE {table.name} MODIFY COMMENT 'altered'", settings=everywhere)
        for node in QUERY_NODES + WORKERS:
            assert node.query(f"SELECT comment FROM system.tables WHERE uuid = '{table.uuid}'") == "altered\n", node.name
        # The claim is still there, in its first attempt.
        claims = table.assignments(f"assignment = '{assignment}'").values()
        assert [attempts for _, _, attempts in claims] == ["0"]
        resume_merges(paused_worker)
        wait_until("the merge ends", lambda: table.executions(paused_worker, part))
        assert [error for error, _ in table.executions(paused_worker, part)] == [0]

        # A layout-changing `ALTER` does not wait for the merge: the parts are converted by the other worker, and the merge,
        # which has the old layout, is not committed.
        assignment, part = pause_merge(table, paused_worker)
        node2.query(
            f"ALTER TABLE {table.name} MODIFY COLUMN a String, ADD COLUMN b UInt64 DEFAULT k + 1", settings=everywhere
        )
        for node in QUERY_NODES + WORKERS:
            assert columns(node) == "k UInt64, a String, b UInt64", node.name
        assert not table.assignments(f"assignment = '{assignment}'")
        resume_merges(paused_worker)
        wait_until("the merge ends", lambda: table.executions(paused_worker, part))
        assert 0 not in [error for error, _ in table.executions(paused_worker, part)]
        assert (
            node1.query(f"SELECT count() FROM system.parts WHERE {table.filter} AND name = '{part}'") == "0\n"
        )

        # A merge worker that does not apply the log is waited for as well.
        worker2.query("SYSTEM ENABLE FAILPOINT scmt_catalog_tailer_pause_background_apply")
        error = node1.query_and_get_error(
            f"ALTER TABLE {table.name} MODIFY COMMENT 'altered again'",
            settings={"alter_sync": 2, "replication_wait_for_inactive_replica_timeout": 3},
        )
        worker2.query("SYSTEM DISABLE FAILPOINT scmt_catalog_tailer_pause_background_apply")
        assert "UNFINISHED" in error and "1 nodes are behind" in error and "worker2" in error, error

        assert "is in effect on every node already" in node1.query_and_get_error(
            f"ALTER TABLE {table.name} ON CLUSTER all_nodes ADD COLUMN c UInt8"
        )

        # The layout changes again and again under inserts and merges.
        for step in range(3):
            node = QUERY_NODES[step % 2]
            node.query(f"ALTER TABLE {table.name} ADD COLUMN c UInt64 DEFAULT k + 2", settings=everywhere)
            inserts.wait_for_more(5)
            node.query(f"ALTER TABLE {table.name} DROP COLUMN b, RENAME COLUMN c TO b", settings=everywhere)
            inserts.wait_for_more(5)

    inserts.check_result()
    for node in QUERY_NODES:
        # Of the last `c`, renamed to `b`.
        assert node.query(f"SELECT countIf(b != k + 2) FROM {table.name}") == "0\n", node.name
    table.check()
    table.drop()


# The merge alone takes longer than 10 minutes.
@pytest.mark.timeout(LONG_MERGE_SECONDS + 900)
def test_long_merge_under_inserts(started_cluster):
    table = Table("long_merge", "k UInt64, a UInt64, s String")
    bandwidth_config = "/etc/clickhouse-server/config.d/merges_bandwidth.xml"
    try:
        # Six parts of incompressible data, which only `worker1` merges, with a limited read speed.
        for worker in WORKERS:
            worker.query("SYSTEM ENABLE FAILPOINT scmt_merge_executor_idle")
        first_key = 1_000_000_000
        rows = 6 * 5000
        for i in range(6):
            node1.query(
                f"INSERT INTO {table.name} SELECT number AS k, k, randomString(2000) "
                f"FROM numbers({first_key + i * 5000}, 5000)"
            )
        size = int(node1.query(f"SELECT sum(bytes_on_disk) FROM system.parts WHERE {table.filter} AND active"))
        content = f"SELECT count(), sum(cityHash64(k, a, s)) FROM {table.name} WHERE k >= {first_key}"
        expected = node1.query(content)
        assert expected.startswith(f"{rows}\t")
        # 10% above the 10 minutes.
        bandwidth = int(size / (LONG_MERGE_SECONDS * 1.1))
        worker1.replace_config(
            bandwidth_config,
            f"<clickhouse><max_merges_bandwidth_for_server>{bandwidth}</max_merges_bandwidth_for_server></clickhouse>",
        )
        # The restart also resets the failpoint.
        worker1.restart_clickhouse()
        wait_until("the long merge is claimed", lambda: table.owned_by(worker1))
        # `worker1` merges nothing else, and `worker2` the parts of the inserts.
        worker1.query("SYSTEM ENABLE FAILPOINT scmt_merge_executor_idle")
        [(assignment, claim)] = table.owned_by(worker1).items()
        part = claim[0]
        assert node1.query(
            f"SELECT length(source_parts) FROM system.merge_assignments WHERE {table.filter} AND assignment = '{assignment}'"
        ) == "6\n"
        worker2.query("SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle")

        started = time.monotonic()
        max_parts = 0
        with Inserts(table) as inserts:
            while True:
                # The same claim all the time: no other owner and no other attempt.
                current = table.assignments(f"assignment = '{assignment}'")
                if not current:
                    break
                assert current[assignment] == claim
                max_parts = max(max_parts, table.active_parts())
                assert time.monotonic() - started < 2 * LONG_MERGE_SECONDS, "the merge does not end"
                blocks = inserts.blocks
                inserts.wait_for_more(5)
            assert inserts.blocks > blocks
            inserts.wait_for_more(5)

        [(error, duration_ms)] = wait_until("the merge is in part_log", lambda: table.executions(worker1, part))
        assert error == 0
        assert duration_ms > LONG_MERGE_SECONDS * 1000
        # The inserts went on all the time, into the same partition, and were merged meanwhile.
        assert inserts.blocks > LONG_MERGE_SECONDS
        assert max_parts < 100
        assert table.executions(worker2, part) == []

        inserts.check_result(extra_rows=rows)
        for node in QUERY_NODES:
            assert node.query(content) == expected, node.name
        table.check()
        table.drop()
    finally:
        worker1.exec_in_container(["rm", "-f", bandwidth_config])
        worker1.restart_clickhouse()
        worker2.query("SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle")


def test_lost_watches(started_cluster):
    # An idle worker sends nothing to Keeper until a watch fires. Two merges: after the session expired, which sets the watches
    # again, and then in a session whose watches are all lost, where only the fallback check can find the assignment.
    table = Table("lost_watches", "k UInt64")
    scheduler = wait_until("a scheduler is elected", table.scheduler)
    [worker] = [w for w in WORKERS if w is not scheduler]
    watches = ["scmt_catalog_tailer_drop_watch", "scmt_merge_queue_drop_watch"]
    # The scheduler assigns the merges and leaves them to the other worker.
    scheduler.query("SYSTEM ENABLE FAILPOINT scmt_merge_executor_idle")
    try:
        for lost in [False, True]:
            for failpoint in watches if lost else []:
                worker.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
            worker.query("SYSTEM RECONNECT ZOOKEEPER")
            wait_until(
                "the worker is registered in its new session",
                lambda: worker.name in table.readers(node1),
            )
            for _ in range(10):
                node1.query(f"INSERT INTO {table.name} SELECT number FROM numbers(10)")
            wait_until("the worker merges the parts", lambda: table.active_parts() <= 6)
            assert table.scheduler() is scheduler
    finally:
        scheduler.query("SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle")
        for failpoint in watches:
            worker.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
    table.check()
    table.drop()


def test_kill_query_nodes(started_cluster):
    table = Table("node_kills", "k UInt64, a UInt64", merges_executor="local")
    with exact_load(table) as (inserts, selects):
        # Where the node dies, which node, and whether it stays down until the others have cleaned up after it. A node that is
        # back at once does this itself.
        for failpoint, find_victim, wait_for_cleanup in [
            # The insert has registered its blobset, and committed nothing.
            ("scmt_insert_after_intent", lambda: node1, True),
            # The insert is committed, but its client does not get to know it.
            ("scmt_insert_before_ack", lambda: node2, False),
            ("scmt_merge_after_claim", table.scheduler, False),
            # GC has decided to delete the objects of a blobset.
            ("scmt_gc_between_deleting_and_object_delete", gc_leader, True),
        ]:
            victim = wait_until("the victim is known", find_victim)
            survivors = [node for node in QUERY_NODES if node is not victim]
            victim.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
            victim.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=120)
            victim.stop_clickhouse(kill=True)

            unfinished = f"owner_node LIKE '%{victim.name}%' AND state != 'committed'"
            if failpoint == "scmt_insert_after_intent":
                assert table.blobsets(f"{unfinished} AND kind = 'insert'", survivors[0])
            if failpoint == "scmt_insert_before_ack":
                # The client repeats the block on the next node, where it is a duplicate.
                def duplicates():
                    for node in survivors:
                        node.query("SYSTEM FLUSH LOGS part_log")
                    return any(
                        node.query(
                            f"SELECT count() FROM system.part_log WHERE {table.filter} "
                            "AND errorCodeToName(error) = 'INSERT_WAS_DEDUPLICATED'"
                        )
                        != "0\n"
                        for node in survivors
                    )

                wait_until("the repeated insert is deduplicated", duplicates)

            # The other nodes insert, read, merge and collect garbage without it.
            inserts.wait_for_more(20)
            selects.wait_for_more(survivors)
            wait_until("the survivors merge", lambda: table.active_parts(survivors[0]) <= 30)
            if wait_for_cleanup:
                wait_until(
                    "GC cleans up after the victim",
                    lambda: not table.blobsets(unfinished, survivors[0]),
                    timeout=GC_TIMEOUT,
                )
            victim.start_clickhouse()
            selects.wait_for_more(QUERY_NODES)
    assert inserts.retries > 0
    table.drop()


def test_keeper_session_loss(started_cluster):
    table = Table("sessions", "k UInt64, a UInt64", ", session_loss_query_grace = 3", merges_executor="local")
    with exact_load(table) as (inserts, selects), ThreadPoolExecutor() as executor:
        inserts.wait_for_more(10)

        # The node that merges loses the connection to Keeper, but not to its clients.
        victim = wait_until("a scheduler is elected", table.scheduler)
        survivors = [node for node in QUERY_NODES if node is not victim]
        [(old_reader, _, old_position)] = table.readers(survivors[0])[victim.name]
        long_query = executor.submit(
            victim.query_and_get_error,
            f"SELECT sleepEachRow(1) FROM {table.name} FORMAT Null",
            settings={"max_threads": 1, "max_block_size": 1, "function_sleep_max_microseconds_per_block": 60_000_000},
        )
        wait_until(
            "the long query runs",
            lambda: victim.query("SELECT count() FROM system.processes WHERE query LIKE 'SELECT sleepEachRow%'") == "1\n",
        )
        with PartitionManager() as partition:
            partition.drop_instance_zk_connections(victim)
            wait_until("the session expires", lambda: victim.name not in table.readers(survivors[0]))
            # GC does not wait for this node any more, so the node must not go on reading.
            assert "SCMT_TABLE_NOT_SERVED" in long_query.result(timeout=60)
            assert "SCMT_TABLE_NOT_SERVED" in victim.query_and_get_error(selects.query)
            wait_until("another node schedules the merges", lambda: table.scheduler() in survivors)
            inserts.wait_for_more(20)
            selects.wait_for_more(survivors)
            wait_until("the survivors merge", lambda: table.active_parts(survivors[0]) <= 30)
            wait_until(
                "GC passes the position of the node",
                lambda: table.horizon(survivors[0]) > old_position,
                timeout=GC_TIMEOUT,
            )
        selects.wait_for_more([victim])

        # The sessions are closed while they are used.
        for node in QUERY_NODES:
            node.query("SYSTEM RECONNECT ZOOKEEPER")
            inserts.wait_for_more(5)
        selects.wait_for_more(QUERY_NODES)

        # A Keeper server hangs, first the leader: requests time out with an unknown outcome. After the pause it is behind the
        # others for a moment, and serves its clients.
        leader = keeper_leader()
        for keeper in [leader] + [keeper for keeper in KEEPERS if keeper != leader]:
            others = [other for other in KEEPERS if other != keeper]
            with cluster.pause_container(keeper, wait_for_paused=False):
                wait_until("Keeper has a leader", lambda: keeper_leader(others))
                inserts.wait_for_more(20)
            selects.wait_for_more(QUERY_NODES)

        # The leader dies.
        leader = wait_until("Keeper has a leader", keeper_leader)
        cluster.kill_zookeeper_nodes([leader])
        wait_until("Keeper has a leader", lambda: keeper_leader([keeper for keeper in KEEPERS if keeper != leader]))
        inserts.wait_for_more(20)
        cluster.start_zookeeper_nodes([leader])
        selects.wait_for_more(QUERY_NODES)

        # Nothing is left of the old sessions.
        def one_reader_per_node():
            readers = table.readers(node1)
            return sorted(readers) == sorted(n.name for n in QUERY_NODES + WORKERS) and all(
                len(records) == 1 for records in readers.values()
            )

        wait_until("every node is registered once", one_reader_per_node)
        assert old_reader not in [records[0][0] for records in table.readers(node1).values()]
    table.drop()


def test_long_query_under_gc(started_cluster):
    # The parts of the four partitions are read one after the other, so that the last blobs are opened long after GC would have
    # deleted them, were it not for the query. Only `OPTIMIZE` merges.
    table = Table(
        "long_query",
        "p UInt8, k UInt64, s String",
        ", max_bytes_to_merge_at_max_space_in_pool = 1",
        merges_executor="local",
        partition_by="p",
    )
    around = Table("around", "k UInt64", merges_executor="local")
    content = f"SELECT count(), sum(cityHash64(p, k, s)) FROM {table.name}"

    def insert_and_merge():
        for node in QUERY_NODES:
            node.query(f"INSERT INTO {table.name} SELECT number % 4, number, randomString(100000) FROM numbers(40)")
        node1.query(f"OPTIMIZE TABLE {table.name} FINAL")
        node2.query(f"SYSTEM SYNC REPLICA {table.name}")

    with ThreadPoolExecutor() as executor:
        insert_and_merge()
        inserted = table.blobsets("kind = 'insert'")
        merged = table.blobsets("kind = 'merge'")
        assert merged
        expected = node2.query(content)
        assert expected.startswith("120\t")

        # It takes 30 s, six times `old_parts_lifetime`.
        long_query = executor.submit(
            node2.query,
            f"{content} WHERE NOT sleepEachRow(0.25)",
            query_id="long_query",
            settings={"max_threads": 1, "max_block_size": 1, "function_sleep_max_microseconds_per_block": 60_000_000},
        )
        wait_until(
            "the query runs",
            lambda: node2.query("SELECT read_rows > 0 FROM system.processes WHERE query_id = 'long_query'") == "1\n",
        )
        # The merge removes the parts that the query reads.
        insert_and_merge()
        for node in QUERY_NODES:
            wait_until("the new parts are visible", lambda: node.query(f"SELECT count() FROM {table.name}") == "240\n")
        [(_, pinned, applied)] = wait_until(
            "the node publishes its positions",
            lambda: [reader for reader in table.readers(node1)["node2"] if reader[1] < reader[2]],
        )

        # Meanwhile GC collects what was removed later in another table, and what was removed before the query in this one.
        node3.query(f"INSERT INTO {around.name} SELECT number FROM numbers(100)")
        node3.query(f"TRUNCATE TABLE {around.name}")
        wait_until("GC collects the other table", lambda: not around.blobsets())
        wait_until("GC collects the older parts", lambda: not inserted & table.blobsets())
        assert table.horizon(node1) <= pinned < applied
        assert merged <= table.blobsets()
        assert not long_query.done()

        assert long_query.result(timeout=120) == expected
        # It was only the query that kept them.
        wait_until("GC collects the parts of the query", lambda: not merged & table.blobsets())
        assert table.horizon(node1) > pinned

    for node in QUERY_NODES:
        assert node.query(f"SELECT count(), uniqExact(p, s) FROM {table.name}") == "240\t240\n", node.name
    table.check()
    table.drop()
    around.drop()


def test_move_partition(started_cluster):
    # `target` is on the disk of `source` and shares the objects of the moved parts; `other` is on another disk, where the data is copied.
    # A move clears the deduplication hashes of the moved rows, so no insert is repeated, and the node that is killed inserts nothing.
    source, target, other = tables = [
        Table(f"moves_{name}", "k UInt64, a UInt64", partition_by=f"intDiv(k, {Inserts.ROWS}) % 4", disk=disk)
        for name, disk in [("source", "shared"), ("target", "shared"), ("other", "shared2")]
    ]
    everywhere = "(" + " UNION ALL ".join(f"SELECT k, a FROM {table.name}" for table in tables) + ")"
    mover, observer = node3, node1

    def move(table, to, partition):
        return f"ALTER TABLE {table.name} MOVE PARTITION {partition} TO TABLE {to.name}"

    def rows(table, partition):
        return int(observer.query(f"SELECT count() FROM {table.name} WHERE _partition_id = '{partition}'"))

    with Inserts(source, nodes=[node1, node2]) as inserts:
        for failpoint, committed in [("scmt_op_before_final_commit", False), ("scmt_op_after_final_commit", True)]:
            # Each insert is one partition, and the partitions take turns: after this every table has rows in all of them.
            for table, to in [(source, target), (target, other), (source, target)]:
                inserts.wait_for_more(20)
                for partition in range(4):
                    mover.query(move(table, to, partition))
            # Nothing is inserted into `target`, so its rows are moved as a whole, or stay.
            for partition, table, to in [(0, target, other), (1, other, target)]:
                observer.query(f"SYSTEM SYNC REPLICA {table.name}")
                observer.query(f"SYSTEM SYNC REPLICA {to.name}")
                moved, before = rows(table, partition), rows(to, partition)
                assert moved > 0
                mover.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
                with ThreadPoolExecutor() as executor:
                    statement = executor.submit(mover.query_and_get_answer_with_error, move(table, to, partition))
                    mover.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=120)
                    assert table.catalog_children("/ops", observer)
                    mover.stop_clickhouse(kill=True)
                    assert statement.result(timeout=120)[1]

                # The others clean up after the node while it is down.
                inserts.wait_for_more(10)
                unfinished = f"owner_node LIKE '%{mover.name}%' AND state != 'committed'"
                wait_until(
                    "GC ends the operation of the killed node, and deletes what it copied",
                    lambda: not any(t.catalog_children("/ops", observer) or t.blobsets(unfinished, observer) for t in tables),
                    timeout=GC_TIMEOUT,
                )
                observer.query(f"SYSTEM SYNC REPLICA {to.name}")
                assert rows(to, partition) == before + (moved if committed else 0)
                assert rows(table, partition) == (0 if committed else moved)
                mover.start_clickhouse()
                # The client sends the statement again: it moves what is still there.
                mover.query(move(table, to, partition))
                observer.query(f"SYSTEM SYNC REPLICA {to.name}")
                assert rows(to, partition) == before + moved
                assert rows(table, partition) == 0
    inserts.check_result(source=everywhere)
    for table in tables:
        table.check()

    # The rows do not depend on the tables and on the disk that they come from.
    for partition in range(4):
        for table in [source, target]:
            mover.query(move(table, other, partition))
    assert observer.query(f"SELECT DISTINCT disk_name FROM system.parts WHERE {other.filter} AND active") == "shared2\n"
    for table in [source, target]:
        table.drop()
    wait_until("the other tables are purged", lambda: not any(t.blobsets(node=observer) for t in [source, target]), timeout=GC_TIMEOUT)
    inserts.check_result(source=other.name)
    other.check()
    other.drop()


def test_gc_after_last_table_drop(started_cluster):
    zk = started_cluster.get_kazoo_client("zoo1")

    def remaining_objects_for(uuids):
        return [name for name in storage.objects() if any(uuid in name for uuid in uuids)]

    # Wait for any tables from earlier tests to be purged before testing the last-table-drop case.
    wait_until(
        "previous tables are purged",
        lambda: not zk.exists(f"{CATALOG_ROOT}/tables") or not zk.get_children(f"{CATALOG_ROOT}/tables"),
        timeout=GC_TIMEOUT,
    )
    wait_until(
        "previous blobsets are purged",
        lambda: not zk.exists(f"{CATALOG_ROOT}/blobsets") or not zk.get_children(f"{CATALOG_ROOT}/blobsets"),
        timeout=GC_TIMEOUT,
    )

    # 1. Drop the last SharedCatalogMergeTree table on all servers: background GC must purge it without SYSTEM SCMT GC.
    table = Table("last_drop", "k UInt64", merges_executor="local")
    table_uuid = table.uuid
    node1.query(f"INSERT INTO {table.name} SELECT number FROM numbers(100)")
    assert zk.exists(f"{CATALOG_ROOT}/tables/{table_uuid}")
    table_blobsets = set(zk.get_children(f"{CATALOG_ROOT}/blobsets"))
    assert table_blobsets
    table_uuids = table_blobsets | {table_uuid}
    assert remaining_objects_for(table_uuids)

    table.drop()

    wait_until(
        "dropped table catalog is purged by background GC without SYSTEM SCMT GC",
        lambda: not zk.exists(f"{CATALOG_ROOT}/tables/{table_uuid}"),
        timeout=60,
    )
    wait_until(
        "dropped table blobsets are purged by background GC",
        lambda: not (table_blobsets & set(zk.get_children(f"{CATALOG_ROOT}/blobsets"))),
        timeout=60,
    )
    wait_until(
        "dropped table objects are purged by background GC",
        lambda: not remaining_objects_for(table_uuids),
        timeout=60,
    )

    # 2. Restart all GC-eligible servers with no SharedCatalogMergeTree tables while a dropped table is still unpurged.
    table2 = Table("last_drop_restart", "k UInt64", merges_executor="local")
    table2_uuid = table2.uuid
    node1.query(f"INSERT INTO {table2.name} SELECT number FROM numbers(100)")
    assert zk.exists(f"{CATALOG_ROOT}/tables/{table2_uuid}")
    table2_blobsets = set(zk.get_children(f"{CATALOG_ROOT}/blobsets"))
    assert table2_blobsets
    table2_uuids = table2_blobsets | {table2_uuid}
    assert remaining_objects_for(table2_uuids)

    # Hold GC with the latch so the dropped table stays unpurged across the drop and restarts.
    zk.ensure_path(f"{CATALOG_ROOT}/gc")
    zk.create(f"{CATALOG_ROOT}/gc/latch", b"test pause")
    table2.drop()
    assert zk.exists(f"{CATALOG_ROOT}/tables/{table2_uuid}")

    for node in QUERY_NODES:
        node.restart_clickhouse()

    # Release the latch: the restarted servers have no SharedCatalogMergeTree tables, yet must elect a GC leader and purge.
    zk.delete(f"{CATALOG_ROOT}/gc/latch")

    wait_until(
        "dropped table catalog is purged after restart without tables",
        lambda: not zk.exists(f"{CATALOG_ROOT}/tables/{table2_uuid}"),
        timeout=60,
    )
    wait_until(
        "dropped table blobsets are purged after restart without tables",
        lambda: not (table2_blobsets & set(zk.get_children(f"{CATALOG_ROOT}/blobsets"))),
        timeout=60,
    )
    wait_until(
        "dropped table objects are purged after restart without tables",
        lambda: not remaining_objects_for(table2_uuids),
        timeout=60,
    )


def test_orphan_scan(started_cluster):
    """GC leaves only objects that no node in Keeper leads to, and the orphan scan deletes exactly those."""
    zk = started_cluster.get_kazoo_client("zoo1")
    # Also so that the GC leader knows the disk: a new leader learns of it from a table or a blobset.
    table = Table("orphans", "k UInt64", merges_executor="local")

    def objects_without_table():
        return {name for name in storage.objects() if table.uuid not in name}

    # The tests above killed servers in the middle of everything. All their tables are purged, and nothing is left of them.
    wait_until("nothing is left of the previous tests", lambda: not objects_without_table(), timeout=ORPHAN_TIMEOUT)

    leader = wait_until("GC has a leader", gc_leader)
    [writer, victim] = [node for node in QUERY_NODES if node is not leader]
    with ThreadPoolExecutor() as executor:
        # 1. A writer that GC declares dead goes on after GC has deleted its blobset.
        writer.query("SYSTEM ENABLE FAILPOINT scmt_insert_pause_before_blob_write")
        insert = executor.submit(writer.query_and_get_error, f"INSERT INTO {table.name} SELECT number FROM numbers(10)")
        writer.query("SYSTEM WAIT FAILPOINT scmt_insert_pause_before_blob_write PAUSE", timeout=120)
        [blobset] = table.blobsets()
        with PartitionManager() as partition:
            partition.drop_instance_zk_connections(writer)
            wait_until("GC deletes the blobset of the writer", lambda: not table.blobsets(node=leader))
        # GC waits, so that the scan does not delete one orphan before the other one exists.
        latch = f"{CATALOG_ROOT}/gc/latch"
        zk.create(latch, b"test pause")
        writer.query("SYSTEM DISABLE FAILPOINT scmt_insert_pause_before_blob_write")
        assert insert.result(timeout=120) != ""

        # 2. A server is killed while it checks the storage with an object that it removes at once.
        if storage.has_probes:
            victim.query("SYSTEM ENABLE FAILPOINT scmt_meta_store_pause_after_probe")
            create = executor.submit(
                victim.query_and_get_answer_with_error,
                "CREATE TABLE default.killed (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'shared'",
            )
            victim.query("SYSTEM WAIT FAILPOINT scmt_meta_store_pause_after_probe PAUSE", timeout=120)
            victim.stop_clickhouse(kill=True)
            create.result(timeout=120)
        # Before the start of the server, whose disks check their storage with objects of their own.
        orphans = objects_without_table()
        if storage.has_probes:
            victim.start_clickhouse()

    probes = {name for name in orphans if name.startswith("shared:meta/probes/")}
    assert len(probes) == (1 if storage.has_probes else 0), orphans
    late = orphans - probes
    assert any(name.startswith(f"shared:{blobset}/") for name in late), orphans
    assert all(blobset in name for name in late), orphans

    zk.delete(latch)
    wait_until(
        f"a scan finds exactly {orphans}", lambda: orphans in storage.orphan_candidates("shared").values(), timeout=ORPHAN_TIMEOUT
    )
    wait_until("the orphans are deleted", lambda: not objects_without_table(), timeout=ORPHAN_TIMEOUT)
    assert not zk.exists(latch)
    table.check()
    table.drop()
    wait_until("the storage is empty", lambda: not storage.objects(), timeout=ORPHAN_TIMEOUT)


def test_zombie_node_after_last_table_drop(started_cluster):
    zk = started_cluster.get_kazoo_client("zoo1")
    zombie_root = "/clickhouse/scmt_zombie"

    # 1. Root removed with no tables: Context drops the zombie node, and CREATE TABLE starts a new one.
    zombie_node.query(
        "CREATE TABLE default.z_t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k "
        "SETTINGS disk = 'zombie_shared', merges_executor = 'local'"
    )
    zombie_node.query("INSERT INTO default.z_t SELECT number FROM numbers(10)")
    zombie_node.query("DROP TABLE default.z_t SYNC")

    zk.delete(zombie_root, recursive=True)
    wait_until(
        "zombie_node detects zombie after root removal",
        lambda: zombie_node.contains_in_log("this process is a zombie"),
        timeout=60,
    )
    wait_until(
        "zombie_node drops zombie CatalogNode when no table uses it",
        lambda: zombie_node.query("SELECT count() FROM system.scmt_gc").strip() == "0",
        timeout=60,
    )

    zombie_node.query(
        "CREATE TABLE default.z_t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k "
        "SETTINGS disk = 'zombie_shared', merges_executor = 'local'"
    )
    zombie_node.query("INSERT INTO default.z_t SELECT number FROM numbers(10)")
    assert zombie_node.query("SELECT count() FROM default.z_t") == "10\n"
    zombie_node.query("DROP TABLE default.z_t SYNC")

    # 2. Takeover by another process with no tables: release the zombie and do NOT take the record back by itself.
    [node_name] = zk.get_children(f"{zombie_root}/nodes")
    node_path = f"{zombie_root}/nodes/{node_name}"
    raw = zk.get(node_path)[0].decode()
    fake_process = "00000000-0000-0000-0000-000000000001"
    taken_over = "\n".join(
        f"process: {fake_process}" if line.startswith("process: ") else line
        for line in raw.splitlines()
    ) + "\n"
    zk.set(node_path, taken_over.encode())

    wait_until(
        "zombie_node detects takeover",
        lambda: zombie_node.contains_in_log(f"is owned by process {fake_process}: this process is a zombie"),
        timeout=60,
    )
    wait_until(
        "zombie_node drops zombie CatalogNode after takeover",
        lambda: zombie_node.query("SELECT count() FROM system.scmt_gc").strip() == "0",
        timeout=60,
    )
    # Give startup/zombie tasks time to run if they were going to; the node must stay unstarted and not steal the record.
    time.sleep(2)
    assert zombie_node.query("SELECT count() FROM system.scmt_gc").strip() == "0"
    assert fake_process in zk.get(node_path)[0].decode()

    # A new CREATE TABLE starts a new CatalogNode and takes over the record.
    zombie_node.query(
        "CREATE TABLE default.z_t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k "
        "SETTINGS disk = 'zombie_shared', merges_executor = 'local'"
    )
    zombie_node.query("INSERT INTO default.z_t SELECT number FROM numbers(10)")
    assert zombie_node.query("SELECT count() FROM default.z_t") == "10\n"

    # 3. A zombie that a table still uses stays a zombie; once the table is dropped, the node is released.
    prev_zombies = zombie_node.count_in_log("this process is a zombie")
    zk.delete(zombie_root, recursive=True)
    wait_until(
        "zombie_node detects zombie while table exists",
        lambda: zombie_node.count_in_log("this process is a zombie") > prev_zombies,
        timeout=60,
    )
    error = zombie_node.query_and_get_error("SYSTEM SCMT GC")
    assert "zombie" in error, error

    zombie_node.query("DETACH TABLE default.z_t PERMANENTLY SYNC")
    wait_until(
        "zombie_node drops zombie CatalogNode after its last table is detached",
        lambda: zombie_node.query("SELECT count() FROM system.scmt_gc").strip() == "0",
        timeout=60,
    )
