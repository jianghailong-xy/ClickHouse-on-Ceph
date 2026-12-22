# `SharedCatalogMergeTree` on several servers: two query nodes and two merge workers over one shared catalog and one object
# storage. One module-scoped cluster for the multi-node tests of the engine (work items `P1.24` and `P2.10` of
# `design/clickhouse-on-ceph-plan.md`).
#
# P2.10, the merge service (design sections 5.5, 8 and 9.2):
# - `kill -9` of the scheduler leader, of the other worker, and of both, while they hold claims and inserts go on;
# - a merge that takes longer than 10 minutes commits although inserts into its partition never stop;
# - metadata-only and layout-changing `ALTER`s while a merge is in progress.
#
# What one server can show is in the stateless tests (`06254`, `06255`, `06304`, `06315`).

import threading
import time

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)


def add_node(name, extra_configs):
    return cluster.add_instance(
        name,
        main_configs=["configs/config.xml"] + extra_configs,
        macros={"replica": name},
        with_zookeeper=True,
        # A catalog node refuses to start without these features, which the harness turns on and off at random.
        keeper_required_feature_flags=["create_if_not_exists", "check_not_exists"],
        with_minio=True,
        stay_alive=True,
    )


node1 = add_node("node1", [])
node2 = add_node("node2", [])
worker1 = add_node("worker1", ["configs/merge_worker.xml"])
worker2 = add_node("worker2", ["configs/merge_worker.xml"])
QUERY_NODES = [node1, node2]
WORKERS = [worker1, worker2]

CATALOG_ROOT = "/clickhouse/scmt"

LONG_MERGE_SECONDS = 600


@pytest.fixture(scope="module")
def started_cluster():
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


class Table:
    """A table of the merge service in a `Replicated` database of its own, on all nodes."""

    def __init__(self, database, columns, settings=""):
        self.database = database
        self.name = f"{database}.t"
        self.filter = f"database = '{database}' AND table = 't'"
        node1.query(
            f"CREATE DATABASE {database} ON CLUSTER all_nodes "
            f"ENGINE = Replicated('/clickhouse/databases/{database}', 's1', '{{replica}}')"
        )
        node1.query(
            f"CREATE TABLE {self.name} ({columns}) ENGINE = SharedCatalogMergeTree ORDER BY k "
            f"SETTINGS disk = 'shared', merges_executor = 'service', min_bytes_for_wide_part = 0 {settings}"
        )
        for node in [node2] + WORKERS:
            node.query(f"SYSTEM SYNC DATABASE REPLICA {database}")
        self.uuid = node1.query(
            f"SELECT uuid FROM system.tables WHERE database = '{database}' AND name = 't'"
        ).strip()

    def drop(self):
        node1.query(f"DROP DATABASE {self.database} ON CLUSTER all_nodes SYNC")

    def scheduler(self):
        """The worker that leads the scheduler election of the table, None without candidates."""
        zk = cluster.get_kazoo_client("zoo1")
        path = f"{CATALOG_ROOT}/tables/{self.uuid}/leaders/scheduler"
        candidates = sorted(zk.get_children(path), key=lambda name: int(name.rsplit("-", 1)[1]))
        if not candidates or zk.exists(f"{path}/{candidates[0]}") is None:
            return None
        record = zk.get(f"{path}/{candidates[0]}")[0].decode()
        return next(worker for worker in WORKERS if worker.name in record)

    def assignments(self, condition="1"):
        """Assignment name -> (result part, owner node, attempts)."""
        rows = node1.query(
            "SELECT assignment, result_part_name, owner_node, attempts FROM system.merge_assignments "
            f"WHERE {self.filter} AND ({condition})"
        )
        return {row.split("\t")[0]: tuple(row.split("\t")[1:]) for row in rows.splitlines()}

    def owned_by(self, worker):
        return self.assignments(f"owner_node LIKE '%{worker.name}%'")

    def active_parts(self):
        return int(node1.query(f"SELECT count() FROM system.parts WHERE {self.filter} AND active"))

    def executions(self, worker, part):
        """The finished executions of the merge into `part` on `worker`: [(error code, duration)]."""
        worker.query("SYSTEM FLUSH LOGS part_log")
        rows = worker.query(
            f"SELECT error, duration_ms FROM system.part_log WHERE {self.filter} "
            f"AND event_type = 'MergeParts' AND part_name = '{part}' ORDER BY event_time_microseconds"
        )
        return [tuple(map(int, row.split("\t"))) for row in rows.splitlines()]

    def check(self):
        """The catalog has no violated invariant, no node skipped a log entry, and only the workers merged."""
        # No attempt of a dead or failed owner is left: GC abandoned and deleted its blobset.
        wait_until(
            "all merges end and all abandoned blobsets are deleted",
            lambda: not self.assignments()
            and node1.query(f"SELECT count() FROM system.scmt_blobsets WHERE table = '{self.uuid}' AND state != 'committed'")
            == "0\n",
        )
        assert node1.query(f"SYSTEM CHECK SCMT CATALOG {self.name}") == ""
        for node in QUERY_NODES + WORKERS:
            assert (
                node.query(f"SELECT status, skipped_groups FROM system.scmt_catalog WHERE {self.filter}")
                == "running\t0\n"
            ), node.name
        for node in QUERY_NODES:
            node.query("SYSTEM FLUSH LOGS part_log")
            assert (
                node.query(
                    f"SELECT count() FROM system.part_log WHERE {self.filter} AND event_type IN ('MergeParts', 'MutatePart')"
                )
                == "0\n"
            ), node.name


class Inserts:
    """Continuous inserts from both query nodes. Every row has its own `k`, and the last column is made from it."""

    ROWS = 100

    def __init__(self, table, retry_on=None):
        self.table = table
        # An error after which the insert is known not to be committed. Any other error fails the test.
        self.retry_on = retry_on
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.blocks = 0
        self.retries = 0
        self.errors = []
        self.threads = [
            threading.Thread(target=self.run, args=(index, node)) for index, node in enumerate(QUERY_NODES)
        ]

    def run(self, index, node):
        block = index
        while not self.stop.wait(0.2):
            query = (
                f"INSERT INTO {self.table.name} (k, a) "
                f"SELECT number AS k, k FROM numbers({block * self.ROWS}, {self.ROWS})"
            )
            try:
                error = node.query_and_get_answer_with_error(query)[1]
            except Exception as e:
                error = repr(e)
            with self.lock:
                if not error:
                    self.blocks += 1
                    block += len(self.threads)
                elif self.retry_on and self.retry_on in error:
                    self.retries += 1
                else:
                    self.errors.append(f"{node.name}: {error}")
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

    def check_result(self, extra_rows=0):
        """Every acknowledged row is there exactly once, on every query node."""
        assert not self.errors, self.errors
        rows = self.blocks * self.ROWS + extra_rows
        for node in QUERY_NODES:
            query = f"SELECT count(), uniqExact(k), countIf(toString(a) != toString(k)) FROM {self.table.name}"
            # The other node may still have to apply the last inserts.
            wait_until(
                f"{node.name} has {rows} rows",
                lambda: int(node.query(f"SELECT count() FROM {self.table.name}")) >= rows,
            )
            assert node.query(query) == f"{rows}\t{rows}\t0\n", node.name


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
        assert table.active_parts() >= parts + 30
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
