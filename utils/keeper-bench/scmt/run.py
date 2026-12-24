#!/usr/bin/env python3
"""Keeper capacity prototype of the shared catalog (work item `P0.9`). See README.md."""

import argparse
import json
import os
import re
import shutil
import socket
import subprocess
import time

import gen

HERE = os.path.dirname(os.path.abspath(__file__))

# Request generators for `commit.yaml`. `@W@` is the weight.
INTENT = """    multi:
      weight: @W@
      create:
        path: "/bench_gen/blobsets"
        name_length: 36
        data: {random_string: {size: 250}}
        remove_factor: 0.5
      create_1:
        path: "/bench_gen/refs"
        name_length: 36
        remove_factor: 0.5
      create_2:
        path: "/bench_gen/attempts"
        name_length: 36
        data: {random_string: {size: 40}}
        remove_factor: 0.5
"""

INSERT = """    multi_1:
      weight: @W@
      set:
        path: {children_of: "/bench_gen/existing"}
        data: {random_string: {size: 250}}
      set_1:
        path: {children_of: "/bench_gen/existing"}
        data: {random_string: {size: 8}}
      set_2:
        path: {children_of: "/bench_gen/existing"}
        data: {random_string: {size: 8}}
      set_3:
        path: {children_of: "/bench_gen/existing"}
        data: {random_string: {size: 8}}
      create:
        path: "/bench_gen/dedup"
        name_length: 32
        data: {random_string: {size: 100}}
        remove_factor: 0.5
      create_1:
        path: "/bench_gen/parts"
        name_length: 36
        data: {random_string: {size: 150}}
        remove_factor: 0.5
      create_2:
        path: "/bench_gen/refs"
        name_length: 36
        data: {random_string: {size: 150}}
        remove_factor: 0.5
      create_3:
        path: "/bench_gen/log"
        name_length: 16
        data: {random_string: {size: 500}}
        remove_factor: 0.5
      create_4:
        path: "/bench_gen/log"
        name_length: 16
        data: {random_string: {size: 500}}
        remove_factor: 0.5
"""

# `M-READER-UPDATE` batched by `P0.7`: one `multi` of 100 `set`s of 200 bytes.
READERS = """    multi_2:
      weight: @W@
      size: 100
      set:
        path: {children_of: "/bench_gen/readers"}
        data: {random_string: {size: 200}}
"""

WORKLOADS = {
    # name: (requests, operations per request on average)
    "commit": (INTENT.replace("@W@", "1") + INSERT.replace("@W@", "1"), 6),
    "readers": (READERS.replace("@W@", "1"), 100),
    # Reader updates are 10% of the operations: 150 commit requests (900 operations) per reader `multi`.
    "mixed": (INTENT.replace("@W@", "75") + INSERT.replace("@W@", "75") + READERS.replace("@W@", "1"), None),
}


def pressure():
    """Share of the last 10 seconds in which some task waited for the resource (Linux PSI), in percent."""
    result = {}
    for resource in ("cpu", "io", "memory"):
        with open(f"/proc/pressure/{resource}") as f:
            result[resource] = float(re.search(r"some avg10=([\d.]+)", f.read())[1])
    return result


def fsync_latency_ms(directory, writes=200):
    """Median time of a 4 KiB write followed by `fdatasync` on the disk that holds Keeper's data."""
    path = os.path.join(directory, "fsync-probe")
    times = []
    with open(path, "wb", buffering=0) as f:
        for _ in range(writes):
            started = time.monotonic()
            f.write(b"x" * 4096)
            os.fdatasync(f.fileno())
            times.append(1000 * (time.monotonic() - started))
    os.remove(path)
    return sorted(times)[writes // 2]


def four_letter(port, command):
    with socket.create_connection(("127.0.0.1", port), timeout=60) as s:
        s.sendall(command.encode())
        chunks = []
        while chunk := s.recv(65536):
            chunks.append(chunk)
    return b"".join(chunks).decode()


class Keeper:
    def __init__(self, binary, directory, servers, force_sync=True, settings=None):
        self.binary = binary
        self.directory = directory
        self.ports = [19181 + i for i in range(servers)]
        self.processes = []
        shutil.rmtree(directory, ignore_errors=True)
        raft = "\n".join(
            f"<server><id>{i + 1}</id><hostname>127.0.0.1</hostname><port>{19291 + i}</port></server>"
            for i in range(servers))
        with open(os.path.join(HERE, "keeper.xml")) as f:
            template = f.read()
        for i, port in enumerate(self.ports):
            path = os.path.join(directory, str(i + 1))
            os.makedirs(path)
            with open(os.path.join(path, "keeper.xml"), "w") as f:
                f.write(template.replace("@DIR@", path).replace("@PORT@", str(port))
                        .replace("@ID@", str(i + 1)).replace("@FORCE_SYNC@", str(force_sync).lower()).replace("@SERVERS@", raft)
                        .replace("@SETTINGS@", "".join(f"<{k}>{v}</{k}>" for k, v in (settings or {}).items())))

    def start(self):
        started = time.monotonic()
        for i in range(len(self.ports)):
            path = os.path.join(self.directory, str(i + 1))
            self.processes.append(subprocess.Popen(
                [self.binary, "keeper", "-C", os.path.join(path, "keeper.xml")],
                cwd=path, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        for port in self.ports:
            while True:
                if any(p.poll() is not None for p in self.processes):
                    raise RuntimeError("Keeper exited, see keeper.err.log")
                if time.monotonic() - started > 900:
                    raise RuntimeError("Keeper did not start")
                try:
                    if "zk_server_state" in four_letter(port, "mntr"):
                        break
                except OSError:
                    pass
                time.sleep(0.2)  # polling for readiness of another process
        return time.monotonic() - started

    def stop(self):
        for p in self.processes:
            p.terminate()
        for p in self.processes:
            p.wait()
        self.processes = []

    def leader_port(self):
        for port in self.ports:
            if re.search(r"zk_server_state\s+(leader|standalone)", four_letter(port, "mntr")):
                return port
        raise RuntimeError("No leader")

    def memory(self):
        """Resident set of the first server and Keeper's own counters."""
        mntr = dict(line.split("\t", 1) for line in four_letter(self.ports[0], "mntr").splitlines() if "\t" in line)
        with open(f"/proc/{self.processes[0].pid}/status") as f:
            status = dict(line.split(":", 1) for line in f if ":" in line)
        kib = lambda key: int(status[key].split()[0]) * 1024
        return {
            "rss": kib("VmRSS"),
            "peak_rss": kib("VmHWM"),
            "swapped": kib("VmSwap"),
            "znodes": int(mntr["zk_znode_count"]),
            "approximate_data_size": int(mntr["zk_approximate_data_size"]),
        }


class Bench:
    def __init__(self, args):
        self.args = args
        self.work = os.path.abspath(args.work_dir)
        os.makedirs(self.work, exist_ok=True)
        self.results = []
        self.output = open(os.path.join(self.work, "results.jsonl"), "a")

    def record(self, **row):
        row["load_average"] = os.getloadavg()[0]
        row["pressure"] = pressure()
        self.output.write(json.dumps(row) + "\n")
        self.output.flush()
        print(json.dumps(row), flush=True)

    def replay(self, keeper, name, fill, sessions=16):
        """Write a request log with `fill`, replay it, and require that every request succeeded."""
        path = os.path.join(self.work, name + ".parquet")
        log = gen.Log(self.args.binary, path)
        fill(log)
        log.close()
        config = os.path.join(self.work, "replay.yaml")
        with open(config, "w") as f:
            f.write(f"concurrency: {sessions}\nreport_delay: 0\nconnections:\n  operation_timeout_ms: 600000\n"
                    f"  session_timeout_ms: 600000\n  host: \"127.0.0.1:{keeper.leader_port()}\"\n"
                    f"output:\n  file: \"{self.work}/replay.json\"\n")
        started = time.monotonic()
        run = subprocess.run(
            [self.args.binary, "keeper-bench", "--config", config, "--input-request-log", path],
            capture_output=True, text=True)
        seconds = time.monotonic() - started
        summary = re.search(r"Write requests: (\d+) total, (\d+) with unexpected", run.stderr)
        if run.returncode != 0 or not summary or int(summary[1]) != log.requests or int(summary[2]) != 0:
            raise RuntimeError(f"Replay {name} failed ({log.requests} requests expected):\n{run.stderr[-4000:]}")
        with open(f"{self.work}/replay.json") as f:
            report = json.load(f)
        os.remove(path)
        return {"requests": log.requests, "operations": log.operations, "seconds": seconds, "report": report}

    def generate(self, keeper, workload, concurrency, seconds, **extra):
        with open(os.path.join(HERE, "commit.yaml")) as f:
            template = f.read()
        requests, per_request = WORKLOADS[workload]
        config = os.path.join(self.work, workload + ".yaml")
        report_path = os.path.join(self.work, "generate.json")
        with open(config, "w") as f:
            f.write(template.replace("@HOST@", f"127.0.0.1:{keeper.leader_port()}").replace("@REQUESTS@", requests))
            f.write(f"\nconcurrency: {concurrency}\ntimelimit: {seconds}\nwarmup_seconds: 3\nreport_delay: 0\n"
                    f"output:\n  file: \"{report_path}\"\n")
        if os.path.exists(report_path):
            os.remove(report_path)
        run = subprocess.run([self.args.binary, "keeper-bench", "--config", config], capture_output=True, text=True)
        if run.returncode != 0 or not os.path.exists(report_path):
            raise RuntimeError(f"keeper-bench failed:\n{run.stderr[-4000:]}")
        with open(report_path) as f:
            report = json.load(f)
        write = report["write_results"]
        percentiles = {k: v for item in write["percentiles"] for k, v in item.items()}
        row = {
            "workload": workload, "concurrency": concurrency, "seconds": seconds,
            "requests_per_second": write["requests_per_second"],
            "p50_ms": percentiles["50.00"], "p99_ms": percentiles["99.00"], "p999_ms": percentiles["99.90"],
            "errors": report["errors"], "ignored_errors": report.get("ignored_errors", 0),
            "mib_per_second": write["bytes_per_second"] / 2 ** 20,
        }
        if per_request:
            row["operations_per_second"] = write["requests_per_second"] * per_request
        self.record(step="generate", **row, **extra)

    def latency_and_capacity(self, keeper, parts):
        for concurrency in (1, 16, 128):
            self.generate(keeper, "commit", concurrency, self.args.seconds, parts=parts)

    def settle(self, keeper, label, **extra):
        """Memory while running, then after a restart, which loads the snapshot and replays the log."""
        live = keeper.memory()
        keeper.stop()
        load_seconds = keeper.start()
        self.record(step="memory", label=label, live=live, restarted=keeper.memory(),
                    restart_seconds=load_seconds, **extra)

    def parts_scenario(self):
        keeper = Keeper(self.args.binary, os.path.join(self.work, "keeper"), 1)
        keeper.start()
        try:
            tables = self.args.tables
            self.replay(keeper, "base", lambda log: gen.base(log, tables), sessions=1)
            self.settle(keeper, "empty", parts=0)
            self.latency_and_capacity(keeper, 0)
            done = 0
            for target in self.args.parts:
                step = max(1, min(25000, target - done))
                seconds = 0
                for start in range(done, target, step):
                    def fill(log, start=start):
                        for i in range(start, min(start + step, target)):
                            gen.insert(log, i % 16, i, tables)
                    seconds += self.replay(keeper, "insert", fill)["seconds"]
                self.record(step="populate", parts=target, commits_per_second=(target - done) / seconds,
                            operations_per_second=12 * (target - done) / seconds)
                done = target
                self.settle(keeper, "parts+log", parts=done)
                self.latency_and_capacity(keeper, done)
            for k in (1000, 10000):
                for rep in range(5):
                    operations = []
                    result = self.replay(keeper, "attach", lambda log: operations.append(gen.attach(log, k, rep, done)), 1)
                    # Two requests: the operation record and the commit; the commit is the slower one.
                    maximum = max(v for item in result["report"]["write_results"]["percentiles"] for v in item.values())
                    self.record(step="attach", parts_in_commit=k, operations=operations[0], latency_ms=maximum)
            self.record(step="disk", fsync_ms=fsync_latency_ms(self.work))
            for workload in ("commit", "mixed", "readers"):
                self.generate(keeper, workload, 128, self.args.sustained_seconds, parts=done, sustained=True)
            self.record(step="memory", label="after sustained load", live=keeper.memory(), parts=done)
        finally:
            keeper.stop()

    def steady_scenario(self):
        """Memory per part without the log window, and per log entry."""
        keeper = Keeper(self.args.binary, os.path.join(self.work, "keeper"), 1)
        keeper.start()
        try:
            tables, parts = self.args.tables, self.args.steady_parts
            self.replay(keeper, "base", lambda log: gen.base(log, tables), sessions=1)
            self.settle(keeper, "steady empty", parts=0)
            for start in range(0, parts, 25000):
                def fill(log, start=start):
                    for i in range(start, min(start + 25000, parts)):
                        gen.insert(log, i % 16, i, tables)
                self.replay(keeper, "insert", fill)
            self.settle(keeper, "steady parts+log", parts=parts)
            self.replay(keeper, "log-delete", lambda log: gen.log_delete(log, parts, tables))
            self.settle(keeper, "steady parts", parts=parts)
        finally:
            keeper.stop()

    def tables_scenario(self):
        """Per-table nodes, and the reader nodes of the 10,000-table row of protocol section 10.4.1."""
        keeper = Keeper(self.args.binary, os.path.join(self.work, "keeper"), 1)
        keeper.start()
        try:
            self.replay(keeper, "base", lambda log: gen.base(log, 0), sessions=1)
            self.settle(keeper, "no tables")
            tables, nodes = 10000, 50
            self.replay(keeper, "tables", lambda log: [gen.table_nodes(log, t) for t in range(tables)])
            self.settle(keeper, "tables", tables=tables)
            self.replay(keeper, "readers", lambda log: gen.readers(log, nodes, tables))
            self.settle(keeper, "tables+readers", tables=tables, reader_nodes=nodes * tables)
            for workload in ("commit", "mixed", "readers"):
                self.generate(keeper, workload, 128, self.args.sustained_seconds,
                              reader_nodes=nodes * tables, sustained=True)
        finally:
            keeper.stop()

    def sync_scenario(self):
        """The same short load with and without `force_sync`, to separate the cost of the disk."""
        for force_sync in (True, False):
            keeper = Keeper(self.args.binary, os.path.join(self.work, "keeper"), 1, force_sync)
            keeper.start()
            try:
                self.record(step="disk", fsync_ms=fsync_latency_ms(self.work))
                for concurrency in (1, 16, 128):
                    self.generate(keeper, "commit", concurrency, self.args.seconds, force_sync=force_sync)
                for workload in ("commit", "readers"):
                    self.generate(keeper, workload, 128, self.args.sustained_seconds,
                                  force_sync=force_sync, sustained=True)
            finally:
                keeper.stop()

    def cluster_scenario(self):
        """Three servers on one machine: the cost of Raft replication, not of separate hosts."""
        keeper = Keeper(self.args.binary, os.path.join(self.work, "keeper"), 3)
        keeper.start()
        try:
            for concurrency in (1, 16, 128):
                self.generate(keeper, "commit", concurrency, self.args.seconds, servers=3)
            for workload in ("commit", "mixed", "readers"):
                self.generate(keeper, workload, 128, self.args.sustained_seconds, servers=3, sustained=True)
        finally:
            keeper.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, help="a release `clickhouse` binary")
    parser.add_argument("--work-dir", required=True, help="directory for Keeper data, logs and results")
    parser.add_argument("--scenarios", nargs="+", default=["steady", "tables", "parts", "sync", "cluster"],
                        choices=["steady", "tables", "parts", "sync", "cluster"])
    parser.add_argument("--parts", type=int, nargs="+", default=[100000, 250000, 500000])
    parser.add_argument("--steady-parts", type=int, default=200000)
    parser.add_argument("--tables", type=int, default=100)
    parser.add_argument("--seconds", type=int, default=20)
    parser.add_argument("--sustained-seconds", type=int, default=120)
    args = parser.parse_args()
    args.binary = os.path.abspath(args.binary)
    bench = Bench(args)
    version = subprocess.run([args.binary, "local", "-q",
                              "SELECT value FROM system.build_options WHERE name = 'GIT_HASH'"],
                             capture_output=True, text=True, check=True).stdout.strip()
    bench.record(step="start", git_hash=version, time=time.strftime("%Y-%m-%d %H:%M:%S"), arguments=vars(args))
    for scenario in args.scenarios:
        getattr(bench, scenario + "_scenario")()
    bench.record(step="done", time=time.strftime("%Y-%m-%d %H:%M:%S"))


if __name__ == "__main__":
    main()
