#!/usr/bin/env python3
"""Keeper sizing measurement of the shared catalog (work item `P1.25`). See README.md."""

import argparse
import json
import os
import re
import shutil
import subprocess
import time

from run import Keeper, four_letter, fsync_latency_ms, pressure

HERE = os.path.dirname(os.path.abspath(__file__))


class Client:
    """The process of `scmt_keeper_bench`: one command per line, one line of JSON per answer."""

    def __init__(self, binary, keeper, errors):
        self.keeper = keeper
        self.process = subprocess.Popen([binary], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors, text=True)

    def __call__(self, command, **arguments):
        self.process.stdin.write(" ".join([command] + [f"{k}={v}" for k, v in arguments.items()]) + "\n")
        self.process.stdin.flush()
        answer = self.process.stdout.readline()
        if not answer:
            raise RuntimeError(f"`{command}` failed, see client.err.log")
        return json.loads(answer)

    def connect(self, nodes=8):
        # All sessions go to the leader, as `run.py` does; with one server there is no choice.
        self("connect", hosts=f"127.0.0.1:{self.keeper.leader_port()}", nodes=nodes)

    def close(self):
        self.process.stdin.close()
        self.process.wait()


class Sizing:
    def __init__(self, args):
        self.args = args
        self.work = os.path.abspath(args.work_dir)
        os.makedirs(self.work, exist_ok=True)
        self.output = open(os.path.join(self.work, "sizing.jsonl"), "a")
        self.errors = open(os.path.join(self.work, "client.err.log"), "a")
        self.context = {}

    def record(self, step, **row):
        row = {"step": step, **self.context, **row, "time": time.strftime("%Y-%m-%d %H:%M:%S"),
               "load_average": os.getloadavg()[0], "pressure": pressure()}
        self.output.write(json.dumps(row) + "\n")
        self.output.flush()
        print(json.dumps(row), flush=True)

    def start(self, servers=1, settings=None, force_sync=True):
        keeper = Keeper(self.args.keeper_binary, os.path.join(self.work, "keeper"), servers, force_sync, settings)
        keeper.start()
        client = Client(self.args.bench_binary, keeper, self.errors)
        client.connect()
        return keeper, client

    @staticmethod
    def stop(keeper, client):
        client.close()
        keeper.stop()

    def restart(self, keeper, client, label, **row):
        """Memory while running, then after a restart, which loads the last snapshot and replays the log."""
        live = keeper.memory()
        client("disconnect")
        keeper.stop()
        directory = os.path.join(self.work, "keeper", "1")
        size = lambda name: sum(e.stat().st_size for e in os.scandir(os.path.join(directory, name)) if e.is_file())
        disk = {"snapshots": size("snapshots"), "log": size("log")}
        seconds = keeper.start()
        self.record("memory", label=label, live=live, restarted=keeper.memory(), restart_seconds=seconds, disk_bytes=disk, **row)
        client.connect()

    def load(self, keeper, client, label, **arguments):
        """One load; Keeper's CPU time and packets are over the whole command."""
        def counters():
            with open(f"/proc/{keeper.processes[0].pid}/stat") as f:
                fields = f.read().rsplit(")", 1)[1].split()
            mntr = dict(line.split("\t", 1) for line in four_letter(keeper.ports[0], "mntr").splitlines() if "\t" in line)
            return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK"), int(mntr["zk_packets_received"])
        cpu, packets = counters()
        started = time.monotonic()
        answer = client("load", **arguments)
        seconds = time.monotonic() - started
        cpu_after, packets_after = counters()
        self.record("load", label=label, arguments=arguments, keeper_cpu_cores=(cpu_after - cpu) / seconds,
                    keeper_requests_per_second=(packets_after - packets) / seconds, **{k: answer[k] for k in answer if k != "command"})
        return answer

    # Scenarios

    def memory_scenario(self):
        """Memory per active part, by the shape of the inserts and by what is left of the log and of the deduplication."""
        shapes = [("one part per insert", 1, {}), ("16 parts per insert", 16, {}),
                  ("one part per insert, LSMT storage", 1, {"use_lsmt_storage": 1, "block_cache_size": 268435456})]
        for name, buckets, settings in shapes:
            self.context = {"scenario": "memory", "shape": name}
            keeper, client = self.start(settings=settings)
            try:
                client("tables", count=100)
                self.restart(keeper, client, "tables")
                self.record("populate", answer=client("populate", parts=self.args.parts, buckets=buckets))
                self.restart(keeper, client, "parts, deduplication, log", parts=self.args.parts)
                self.record("truncate", answer=client("truncate"))
                self.restart(keeper, client, "parts, deduplication", parts=self.args.parts)
                self.record("dedup_clean", answer=client("dedup_clean"))
                self.restart(keeper, client, "parts", parts=self.args.parts)
            finally:
                self.stop(keeper, client)

    def growth_scenario(self):
        """Commit latency and capacity against the number of parts. The load keeps the number of parts constant."""
        self.context = {"scenario": "growth"}
        keeper, client = self.start()
        try:
            self.record("disk", fsync_ms=fsync_latency_ms(self.work))
            client("tables", count=100)  # hold the parts
            client("tables", count=100)  # take the load
            active = {"first": 100, "tables": 100}
            parts = 0
            for target in [0] + self.args.growth:
                if target > parts:
                    self.record("populate", answer=client("populate", parts=target - parts, tables=100))
                    client("truncate")
                    parts = target
                self.context["parts"] = parts
                self.restart(keeper, client, "before the load")
                self.load(keeper, client, "warm-up", **active, seconds=10, inserters=64)
                for repetition in range(self.args.repetitions):
                    self.context["repetition"] = repetition
                    for rate in (100, 500, 1000):
                        self.load(keeper, client, "open loop", **active, seconds=self.args.seconds, inserters=256, rate=rate)
                    for inserters in (1, 16, 128):
                        self.load(keeper, client, "closed loop", **active, seconds=self.args.seconds, inserters=inserters)
                del self.context["repetition"]
            for count in (1000, 10000):
                for _ in range(5):
                    self.record("attach", answer=client("attach", parts=count))
        finally:
            self.stop(keeper, client)

    def target_scenario(self):
        """The target of the design in one Keeper: 500,000 parts, 10,000 tables, 50 query nodes."""
        self.context = {"scenario": "target", "parts": self.args.parts}
        keeper, client = self.start()
        try:
            client("tables", count=self.args.tables)
            self.restart(keeper, client, "tables", tables=self.args.tables)
            self.record("populate", answer=client("populate", parts=self.args.parts, first=100, tables=self.args.tables - 100))
            client("truncate")
            self.restart(keeper, client, "tables, parts")
            active = {"first": 0, "tables": 100}
            seconds = self.args.seconds
            self.load(keeper, client, "no readers", **active, seconds=seconds, inserters=256, rate=500)
            self.load(keeper, client, "no readers", **active, seconds=seconds, inserters=128)
            self.record("readers", answer=client("readers", nodes=self.args.nodes), memory=keeper.memory())
            self.record("watches", answer=client("watches"), memory=keeper.memory())
            for repetition in range(self.args.repetitions):
                self.context["repetition"] = repetition
                self.load(keeper, client, "readers, no updates", **active, seconds=seconds, inserters=256, rate=500)
                for interval, share in ((60, 0.2), (30, 0.2), (60, 1.0)):
                    self.load(keeper, client, f"reader updates every {interval} s, share {share}", **active, seconds=max(seconds, interval),
                              inserters=256, rate=500, reader_interval=interval, reader_share=share)
                self.load(keeper, client, "capacity: lifecycle of inserts", **active, seconds=seconds, inserters=128)
                self.load(keeper, client, "capacity: with reader updates every 60 s, share 0.2", **active, seconds=60,
                          inserters=128, reader_interval=60, reader_share=0.2)
                self.load(keeper, client, "capacity: reader updates only", **active, seconds=seconds, inserters=0, width=0,
                          reader_interval=0.001, reader_share=1.0)
                for polls in self.args.polls:
                    self.load(keeper, client, f"idle polls {polls}/s", **active, seconds=seconds, inserters=256, rate=500, polls=polls)
            del self.context["repetition"]
            self.record("memory", label="after the loads", live=keeper.memory())
        finally:
            self.stop(keeper, client)

    def tailers_scenario(self):
        """The cost of the log appliers: every commit is read by every node that serves the table."""
        for nodes in (0, 3, 10):
            self.context = {"scenario": "tailers", "nodes": nodes}
            keeper, client = self.start()
            try:
                client("tables", count=100)
                if nodes:
                    client("tailers", nodes=nodes)
                for rate in (100, 500):
                    self.load(keeper, client, "open loop", seconds=self.args.seconds, inserters=256, rate=rate)
                self.load(keeper, client, "closed loop", seconds=self.args.seconds, inserters=128)
                self.load(keeper, client, "one insert at a time", seconds=self.args.seconds, inserters=1)
            finally:
                self.stop(keeper, client)

    def collector_scenario(self):
        """One GC thread, as the engine has: how many removed parts per second it collects while inserts run."""
        self.context = {"scenario": "collector"}
        keeper, client = self.start()
        try:
            client("tables", count=10)  # few tables: the merges start at once
            for rate in (25, 50, 100, 200):
                self.load(keeper, client, "one collector", seconds=self.args.seconds, inserters=256, rate=rate, collectors=1)
        finally:
            self.stop(keeper, client)

    def variants_scenario(self):
        """What the disk, replication and two Keeper settings change."""
        variants = [("one server", 1, {}, True), ("no fsync", 1, {}, False), ("three servers on one host", 3, {}, True),
                    ("LSMT storage", 1, {"use_lsmt_storage": 1, "block_cache_size": 268435456}, True),
                    ("batched log entries", 1, {"write_log_entry_version": 1}, True)]
        for name, servers, settings, force_sync in variants:
            self.context = {"scenario": "variants", "variant": name}
            keeper, client = self.start(servers, settings, force_sync)
            try:
                client("tables", count=100)
                client("tables", count=100)
                self.record("populate", answer=client("populate", parts=min(100000, self.args.parts), tables=100))
                client("truncate")
                active = {"first": 100, "tables": 100, "seconds": self.args.seconds}
                self.load(keeper, client, "warm-up", **{**active, "seconds": 10}, inserters=64)
                for repetition in range(self.args.repetitions):
                    self.context["repetition"] = repetition
                    self.load(keeper, client, "open loop", **active, inserters=256, rate=500)
                    for inserters in (1, 128):
                        self.load(keeper, client, "closed loop", **active, inserters=inserters)
            finally:
                self.stop(keeper, client)

    def pauses_scenario(self):
        """Whether the longest commits come from the snapshots of Keeper: the same load with and without them."""
        for name, settings in (("default", {}), ("no snapshots", {"snapshot_distance": 1000000000}),
                               ("batched log entries", {"write_log_entry_version": 1})):
            self.context = {"scenario": "pauses", "variant": name, "parts": self.args.parts}
            keeper, client = self.start(settings=settings)
            try:
                client("tables", count=100)
                client("tables", count=100)
                client("populate", parts=self.args.parts, tables=100)
                client("truncate")
                for repetition in range(self.args.repetitions + 1):
                    self.context["repetition"] = repetition
                    self.load(keeper, client, "open loop", first=100, tables=100, seconds=self.args.seconds, inserters=256, rate=1000)
            finally:
                self.stop(keeper, client)

    def engine_scenario(self):
        """The same quantities with a real server: Keeper data per part, and the requests of idle tables."""
        directory = os.path.join(self.work, "server")
        for idle in (False, True):
            self.context = {"scenario": "engine"}
            shutil.rmtree(directory, ignore_errors=True)
            os.makedirs(directory)
            with open(os.path.join(HERE, "server.xml")) as f:
                config = f.read().replace("@DIR@", directory).replace("@GC_INTERVAL_MS@", "30000" if idle else "0")
            with open(os.path.join(directory, "config.xml"), "w") as f:
                f.write(config)
            keeper = Keeper(self.args.keeper_binary, os.path.join(self.work, "keeper"), 1)
            keeper.start()
            server = subprocess.Popen([self.args.keeper_binary, "server", "-C", os.path.join(directory, "config.xml")],
                                      cwd=directory, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            def query(text, **kwargs):
                run = subprocess.run([self.args.keeper_binary, "client", "--port", "19000", "-q", text],
                                     capture_output=True, text=True, **kwargs)
                if run.returncode:
                    raise RuntimeError(run.stderr[-2000:])
                return run.stdout.strip()
            try:
                for _ in range(300):
                    if server.poll() is not None:
                        raise RuntimeError("the server exited, see server.err.log")
                    if subprocess.run([self.args.keeper_binary, "client", "--port", "19000", "-q", "SELECT 1"], capture_output=True).returncode == 0:
                        break
                    time.sleep(0.2)  # polling for readiness of another process
                disk = (f"disk = disk(name = 'sizing', type = object_storage, object_storage_type = local_blob_storage, "
                        f"metadata_type = local, path = '{directory}/blobs/')")
                (self.engine_idle if idle else self.engine_parts)(keeper, query, disk)
            finally:
                server.terminate()
                server.wait()
                keeper.stop()

    def engine_parts(self, keeper, query, disk):
        query("CREATE TABLE t (k UInt64, v String) ENGINE = SharedCatalogMergeTree ORDER BY k "
              f"SETTINGS {disk}, parts_to_throw_insert = 1000000, parts_to_delay_insert = 1000000, max_bytes_to_merge_at_max_space_in_pool = 1")
        query("SYSTEM STOP MERGES t")
        query("INSERT INTO t VALUES (1, 'x')")
        before = keeper.memory()
        count = 5000
        run = subprocess.run(
            [self.args.keeper_binary, "benchmark", "--port", "19000", "-c", "16", "-i", str(count),
             "--query", "INSERT INTO t VALUES (rand64(), toString(rand64()))"],
            capture_output=True, text=True)
        if run.returncode:
            raise RuntimeError(run.stderr[-2000:])
        after = keeper.memory()
        parts = int(query("SELECT count() FROM system.parts WHERE table = 't' AND active")) - 1
        uuid = query("SELECT uuid FROM system.tables WHERE name = 't' AND database = 'default'")
        root = f"/clickhouse/scmt/tables/{uuid}"
        sizes = {}
        for name, path in (("part record", f"{root}/parts"), ("log entry", f"{root}/log"), ("blobset", "/clickhouse/scmt/blobsets"),
                           ("metadata", root)):
            condition = "name = 'metadata'" if name == "metadata" else "1"
            sizes[name] = float(query(f"SELECT avg(length(value)) FROM system.zookeeper WHERE path = '{path}' AND {condition}"))
        dedup = int(query(f"SELECT sum(numChildren) FROM system.zookeeper WHERE path = '{root}/dedup'") or 0)
        self.record("engine_parts", parts=parts, inserts=count, dedup_hashes=dedup, average_value_bytes=sizes,
                    znodes_per_part=(after["znodes"] - before["znodes"]) / parts,
                    approximate_bytes_per_part=(after["approximate_data_size"] - before["approximate_data_size"]) / parts)

    def engine_idle(self, keeper, query, disk):
        def packets():
            mntr = dict(line.split("\t", 1) for line in four_letter(keeper.ports[0], "mntr").splitlines() if "\t" in line)
            return int(mntr["zk_packets_received"])
        tables = 0
        for target in (0, 100, 500):
            for i in range(tables, target):
                query(f"CREATE TABLE idle_{i} (k UInt64, v String) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS {disk}")
            tables = target
            time.sleep(self.args.idle_seconds / 4)  # the tables settle
            before, started = packets(), time.monotonic()
            events = query("SELECT event, value FROM system.events WHERE event LIKE 'ZooKeeper%'")
            time.sleep(self.args.idle_seconds)  # the measurement interval
            seconds = time.monotonic() - started
            after = query("SELECT event, value FROM system.events WHERE event LIKE 'ZooKeeper%'")
            parse = lambda text: {k: int(v) for k, v in (line.split("\t") for line in text.splitlines())}
            old, new = parse(events), parse(after)
            self.record("engine_idle", tables=tables, keeper_requests_per_second=(packets() - before) / seconds,
                        client_events_per_second={k: (new[k] - old.get(k, 0)) / seconds for k in new
                                                  if new[k] != old.get(k, 0) and not re.search("Microseconds|Bytes", k)})


def main():
    names = [name[:-len("_scenario")] for name in dir(Sizing) if name.endswith("_scenario")]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--keeper-binary", required=True, help="a release `clickhouse` binary")
    parser.add_argument("--bench-binary", required=True, help="`scmt_keeper_bench` of the same tree")
    parser.add_argument("--work-dir", required=True, help="directory for Keeper data, logs and results")
    parser.add_argument("--scenarios", nargs="+", choices=names, default=names)
    parser.add_argument("--parts", type=int, default=500000)
    parser.add_argument("--growth", type=int, nargs="+", default=[100000, 250000, 500000, 1000000])
    parser.add_argument("--tables", type=int, default=10000)
    parser.add_argument("--nodes", type=int, default=50)
    parser.add_argument("--polls", type=int, nargs="+", default=[2000, 10000, 100000], help="re-checks of idle tables per second")
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--idle-seconds", type=int, default=120, help="how long to count the requests of a server with idle tables")
    args = parser.parse_args()
    args.keeper_binary = os.path.abspath(args.keeper_binary)
    args.bench_binary = os.path.abspath(args.bench_binary)
    sizing = Sizing(args)
    version = subprocess.run([args.keeper_binary, "local", "--path", os.path.join(sizing.work, "local"), "-q", "SELECT value FROM system.build_options WHERE name = 'GIT_HASH'"],
                             capture_output=True, text=True, check=True).stdout.strip()
    sizing.record("start", git_hash=version, arguments=vars(args))
    for scenario in args.scenarios:
        getattr(sizing, scenario + "_scenario")()
        sizing.context = {}
    sizing.record("done")


if __name__ == "__main__":
    main()
