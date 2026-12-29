#!/usr/bin/env python3
"""`P4.1`: logical hash ranges against physical buckets (decision D3). See ../README.md for the method and the decision rule.

Usage (as root on the benchmark machine, with the Ceph cluster of design/rados-vs-rgw/scripts/run_rados_bench.sh running):
    bench.py start | resume | recover | stop | env | load | tpch_load | recompress | layout | explain | verify | clickbench | tpch | shards |
             merge | insert | drop_ins  [...]
`resume` starts the servers on the existing data. `recover` writes the results of the finished queries of an interrupted run from the query
logs; PREFIX is the query ID prefix of that run. `recompress` rewrites the tables with the codec of CODEC.

Environment: WORK [/work/p41], OUT [$WORK/results], REPO [$WORK/repo], CH [$WORK/bin/clickhouse], HITS (rows of hits to load; 0: all),
COLD (cold runs) [3], HOT (hot rounds) [5], REPS (repetitions of load, merge and insert) [3, insert 5], INSERTS (INSERTs per repetition) [400],
CODEC (default: chosen by the size of a part), BUCKETS [16], LAYOUTS, MERGE_PARTS [10], QUERIES (numbers of the queries, for a smoke test).
"""
import concurrent.futures as cf
import hashlib
import http.client
import os
import random
import re
import shutil
import socket
import subprocess
import sys
import time
import urllib.parse
import xml.etree.ElementTree as et

E = os.environ.get
HERE = os.path.dirname(os.path.abspath(__file__))
WORK = E("WORK", "/work/p41")
OUT = E("OUT", f"{WORK}/results")
REPO = E("REPO", f"{WORK}/repo")
CH = E("CH", f"{WORK}/bin/clickhouse")
HITS = int(E("HITS", "0"))
COLD = int(E("COLD", "3"))
HOT = int(E("HOT", "5"))
REPS = int(E("REPS", "3"))
INSERT_REPS = int(E("INSERT_REPS", "5"))
INSERTS = int(E("INSERTS", "400"))
ONLY = E("QUERIES", "").split()  # numbers of the queries to run, for a smoke test
MERGE_PARTS = int(E("MERGE_PARTS", "10"))

NODES = 4
BUCKETS = int(E("BUCKETS", "16"))
TCP, HTTP, INTER, KEEPER, RAFT = 9100, 8200, 9200, 9181, 9234
# logical: `bucket_count = 1` and the sharding hash as the prefix of the sorting key. buckets: the sharding hash modulo 16 as the partition key.
# plain: neither, the reference of what a table that cannot be split costs. Only logical and buckets are judged.
LAYOUTS = E("LAYOUTS", "logical buckets plain").split()
# CODEC pins the codec of hits, the tables of TPC-H and merge_t; without it the size of a part chooses it (README.md, "Codec").
CODEC = E("CODEC", "")
SETTINGS = "storage_policy = 'rados_cache', bucket_count = 1"


def log(*args):
    print(time.strftime("%FT%TZ", time.gmtime()), *args, file=sys.stderr, flush=True)


def query(text, node=1, **params):
    """Runs one statement over HTTP and returns the body. Any error is an exception: nothing is retried or skipped."""
    connection = http.client.HTTPConnection("127.0.0.1", HTTP + node, timeout=3600)
    connection.request("POST", "/?" + urllib.parse.urlencode({"wait_end_of_query": 1, "max_execution_time": 3000, **params}), text.encode())
    response = connection.getresponse()
    body = response.read().decode(errors="replace")
    connection.close()
    if response.status != 200:
        raise RuntimeError(f"node {node}: {body[:2000]}\n{text[:500]}")
    return body


def rows(text, node=1, **params):
    return [line.split("\t") for line in query(text, node, **params).splitlines()]


def every_node(text):
    with cf.ThreadPoolExecutor(NODES) as pool:
        return list(pool.map(lambda node: query(text, node), range(1, NODES + 1)))


def drop_caches():
    def drop(node):
        for cache in ("MARK", "UNCOMPRESSED", "PRIMARY INDEX", "QUERY CONDITION", "QUERY", "PAGE", "FILESYSTEM"):
            query(f"SYSTEM DROP {cache} CACHE", node)

    with cf.ThreadPoolExecutor(NODES + 1) as pool:
        # The OSD serves reads from the cache of BlueStore otherwise.
        ceph = pool.submit(subprocess.run, ["ceph", "tell", "osd.*", "cache", "drop"], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        list(pool.map(drop, range(1, NODES + 1)))
        ceph.result()
    subprocess.run(["sync"], check=True)
    with open("/proc/sys/vm/drop_caches", "w") as f:
        f.write("3")


# Servers


def render(template, target, **values):
    text = open(f"{HERE}/{template}").read()
    for name, value in values.items():
        text = text.replace(f"@{name}@", str(value))
    os.makedirs(os.path.dirname(target), exist_ok=True)
    with open(target, "w") as f:
        f.write(text)


def spawn(command, directory, cpus=None):
    os.makedirs(f"{directory}/log", exist_ok=True)
    prefix = ["taskset", "-c", cpus] if cpus else []
    process = subprocess.Popen(prefix + command, cwd=directory, stdout=open(f"{directory}/log/stdout.log", "w"), stderr=subprocess.STDOUT, start_new_session=True)
    with open(f"{WORK}/pids", "a") as f:
        f.write(f"{process.pid}\n")


def keeper_is_up():
    with socket.create_connection(("127.0.0.1", KEEPER), timeout=5) as connection:
        connection.sendall(b"ruok")
        return connection.recv(4) == b"imok"


def spawn_all():
    spawn([CH, "keeper", "--config-file", f"{WORK}/run/keeper/config.xml"], f"{WORK}/run/keeper")
    for n in range(1, NODES + 1):
        directory = f"{WORK}/run/node{n}"
        # vCPUs i and i + 8 are the two threads of one core: a node has two whole cores.
        i = 2 * (n - 1)
        spawn([CH, "server", "--config-file", f"{directory}/etc/config.xml"], directory, cpus=f"{i},{i + 1},{i + 8},{i + 9}")


def start():
    if os.path.exists(f"{WORK}/pids"):
        raise RuntimeError(f"{WORK}/pids exists: run `stop` first")
    shutil.rmtree(f"{WORK}/run", ignore_errors=True)
    tenant = f"run{int(time.time())}"
    render("keeper.xml", f"{WORK}/run/keeper/config.xml", DIR=f"{WORK}/run/keeper", KEEPER=KEEPER, RAFT=RAFT)
    clusters = "\n".join(
        f"<s{n}>" + "".join(f"<shard><replica><host>127.0.0.1</host><port>{TCP + i}</port></replica></shard>" for i in range(1, n + 1)) + f"</s{n}>"
        for n in range(1, NODES + 1))
    for n in range(1, NODES + 1):
        directory = f"{WORK}/run/node{n}"
        os.makedirs(f"{directory}/etc/users.d")
        shutil.copy(f"{REPO}/programs/server/config.xml", f"{directory}/etc/config.xml")
        shutil.copy(f"{REPO}/programs/server/users.xml", f"{directory}/etc/users.xml")
        # Every node has 4 of the 16 vCPUs. The rest of the settings are the defaults.
        with open(f"{directory}/etc/users.d/bench.xml", "w") as f:
            f.write("<clickhouse><profiles><default><max_threads>4</max_threads></default></profiles></clickhouse>\n")
        render("node.xml", f"{directory}/etc/config.d/node.xml", DIR=directory, WORK=WORK, N=n, TCP=TCP + n, HTTP=HTTP + n, INTER=INTER + n,
               KEEPER=KEEPER, MEMORY=11_000_000_000, SCHEDULER="true" if n == 1 else "false", CLUSTERS=clusters, TENANT=tenant)
    spawn_all()
    wait_ready()
    for layout in LAYOUTS:
        for n in range(1, NODES + 1):
            query(f"CREATE DATABASE {layout} ENGINE = Replicated('/clickhouse/databases/{layout}', '{{shard}}', '{{replica}}')", n)
    log("servers are up, tenant", tenant)


def resume():
    """Starts the servers of an interrupted run on their data."""
    if os.path.exists(f"{WORK}/pids"):
        if any(os.path.exists(f"/proc/{int(pid)}") for pid in open(f"{WORK}/pids")):
            raise RuntimeError("servers are running")
        os.remove(f"{WORK}/pids")
    spawn_all()
    wait_ready()
    for layout in LAYOUTS:
        query(f"SYSTEM SYNC DATABASE REPLICA {layout}")
    log("servers are up again")


def wait_ready():
    deadline = time.time() + 120
    for n in range(1, NODES + 1):
        while True:
            try:
                query("SELECT 1", n)
                if not keeper_is_up():
                    raise ConnectionError("Keeper does not serve requests yet")
                break
            except (OSError, http.client.HTTPException):
                if time.time() > deadline:
                    raise
                time.sleep(0.2)


def stop():
    pids = [int(line) for line in open(f"{WORK}/pids")]
    for pid in reversed(pids):
        try:
            os.kill(pid, 15)
        except ProcessLookupError:
            pass
    while any(os.path.exists(f"/proc/{pid}") for pid in pids):
        time.sleep(0.2)
    os.remove(f"{WORK}/pids")


def env():
    def sh(command):
        return subprocess.run(command, shell=True, check=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True).stdout.rstrip()

    with open(f"{OUT}/env.txt", "w") as f:
        for name, command in (
            ("date_utc", "date -u +%FT%TZ"), ("commit of the binary", f"cat {WORK}/bin/COMMIT"), ("binary sha256", f"sha256sum {CH}"),
            ("build", f"{CH} local -q \"SELECT name, value FROM system.build_options WHERE name IN ('BUILD_TYPE', 'GIT_HASH', 'USE_RADOS', 'CXX_COMPILER')\""),
            ("uname", "uname -a"), ("cpu", "lscpu | grep -E 'Model name|^CPU\\(s\\)|Thread|Core|Hypervisor'"), ("cpu siblings", "cat /sys/devices/system/cpu/cpu0/topology/thread_siblings_list"),
            ("memory", "grep -E 'MemTotal|MemAvailable' /proc/meminfo"), ("disks", f"df -hT {WORK} /var/lib/ceph"),
            ("ceph", "ceph versions; ceph osd pool ls detail")):
            f.write(f"{name}:\n{sh(command)}\n")
        f.write(f"parameters: NODES={NODES} BUCKETS={BUCKETS} LAYOUTS={LAYOUTS} HITS={HITS} COLD={COLD} HOT={HOT} REPS={REPS} "
                f"INSERT_REPS={INSERT_REPS} INSERTS={INSERTS} MERGE_PARTS={MERGE_PARTS}\n")


# Tables


def keys(layout, hash_column, sorting_key):
    """The clauses that differ between the layouts. hash_column = None: a small table, not split in any layout."""
    if layout == "plain" or hash_column is None:
        return f"ORDER BY ({sorting_key})"
    if layout == "logical":
        return f"ORDER BY (sipHash64({hash_column}), {sorting_key})"
    return f"PARTITION BY sipHash64({hash_column}) % {BUCKETS} ORDER BY ({sorting_key})"


# How the shards read hits. buckets_key is the table of buckets with the filter that the logical layout needs, on the key.
READS = {"logical": "logical", "buckets": "buckets", "buckets_key": "buckets", "plain": "plain"}


def bounds(read, shards):
    """The bounds of the shards, as `getCustomKeyFilterForParallelReplica` computes them for `custom_key_range`."""
    size = BUCKETS if READS[read] == "buckets" else 1 << 64
    return [size * i // shards for i in range(shards + 1)]


def shard_filter(read, shards, shard):
    lower, upper = bounds(read, shards)[shard - 1:shard + 1]
    if read == "buckets":
        # The bucket list of design section 7.4 selects partitions. It is not a condition on the rows.
        return f"_partition_value.1 IN ({', '.join(map(str, range(lower, upper)))})"
    key = f"sipHash64(UserID) % {BUCKETS}" if read == "buckets_key" else "sipHash64(UserID)"
    conditions = ([f"{key} >= {lower}"] if shard > 1 else []) + ([f"{key} < {upper}"] if shard < shards else [])
    return " AND ".join(conditions)


def recompress():
    """Rewrites the loaded tables with CODEC."""
    for table in ["hits", *TPCH_HASH]:
        for layout in LAYOUTS:
            query(f"ALTER TABLE {layout}.{table} MODIFY SETTING default_compression_codec = '{CODEC}'", distributed_ddl_task_timeout=300)
            query(f"OPTIMIZE TABLE {layout}.{table} FINAL", optimize_skip_merged_partitions=0)
            wait_parts(layout, table)
            codecs = query(f"SELECT DISTINCT default_compression_codec FROM system.parts WHERE active AND database = '{layout}' AND table = '{table}'").split()
            if codecs != [CODEC]:
                raise RuntimeError(f"{layout}.{table}: {codecs}")
    log("recompressed with", CODEC)


def split():
    """`d<n>_<read>.hits` on node 1 is a `Distributed` table over n shards. On shard i it reads the view `v<n>_<read>.hits`, which has the
    filter of that shard."""
    for shards in range(2, NODES + 1):
        for read, layout in READS.items():
            for shard in range(1, shards + 1):
                query(f"CREATE DATABASE IF NOT EXISTS v{shards}_{read} ENGINE = Atomic", shard)
                query(f"CREATE OR REPLACE VIEW v{shards}_{read}.hits AS SELECT * FROM {layout}.hits WHERE {shard_filter(read, shards, shard)}", shard)
            query(f"CREATE DATABASE IF NOT EXISTS d{shards}_{read} ENGINE = Atomic")
            query(f"CREATE OR REPLACE TABLE d{shards}_{read}.hits AS {layout}.hits ENGINE = Distributed(s{shards}, v{shards}_{read}, hits)")


def database(read, shards):
    return READS[read] if shards == 1 else f"d{shards}_{read}"


def hits_schema():
    text = "".join(line for line in open(f"{REPO}/design/perf-baseline/scripts/sql/hits_columns.sql") if not line.startswith("--"))
    columns, sorting_key = re.fullmatch(r"\s*\((.*),\s*PRIMARY KEY \((.*?)\)\s*\)\s*", text, re.S).groups()
    return columns, sorting_key


def create(layout, table, columns, hash_column, sorting_key, extra=""):
    query(f"DROP TABLE IF EXISTS {layout}.{table} SYNC", distributed_ddl_task_timeout=300)
    query(f"CREATE TABLE {layout}.{table} ({columns}) ENGINE = SharedCatalogMergeTree {keys(layout, hash_column, sorting_key)} SETTINGS {SETTINGS}{extra}",
          distributed_ddl_task_timeout=300)


def optimize(layout, table):
    query(f"OPTIMIZE TABLE {layout}.{table} FINAL", optimize_throw_if_noop=0)


def wait_parts(layout, table):
    """All nodes have applied the last commit of node 1."""
    text = f"SELECT sum(rows), count() FROM system.parts WHERE database = '{layout}' AND table = '{table}' AND active"
    while len(set(every_node(text))) != 1:
        time.sleep(0.1)


PART_SUM = "SELECT count(), sum(rows), sum(bytes_on_disk), sum(primary_key_bytes_in_memory) FROM system.parts WHERE active AND database = '{}' AND table = '{}'"


def load():
    columns, sorting_key = hits_schema()
    limit = f" LIMIT {HITS}" if HITS else ""
    with open(f"{OUT}/load.tsv", "w") as f:
        f.write("layout\trep\trows\tseconds\trows_per_second\tcpu_seconds\tparts_written\trados_write_requests\n")
        for rep in range(1, REPS + 1):
            for layout in rotate(LAYOUTS, rep):
                create(layout, "hits", columns, "UserID", sorting_key)
                query_id = f"p41-load-{layout}-{rep}-{time.time_ns()}"
                begin = time.time()
                query("INSERT INTO hits SELECT * FROM file('hits.native', Native)" + limit, database=layout, query_id=query_id)
                seconds = time.time() - begin
                query("SYSTEM FLUSH LOGS")
                written, cpu, requests = rows(f"SELECT written_rows, ProfileEvents['OSCPUVirtualTimeMicroseconds'] / 1e6, ProfileEvents['RadosWriteRequests'] "
                                              f"FROM system.query_log WHERE type = 'QueryFinish' AND query_id = '{query_id}'")[0]
                parts = rows(f"SELECT count() FROM system.part_log WHERE event_type = 'NewPart' AND query_id = '{query_id}'")[0][0]
                f.write(f"{layout}\t{rep}\t{written}\t{seconds:.3f}\t{int(written) / seconds:.0f}\t{cpu}\t{parts}\t{requests}\n")
                f.flush()
                log("load", layout, rep, f"{seconds:.1f} s, {parts} parts")
                # The merges of this copy must not run into the load of the next one.
                optimize(layout, "hits")
    for layout in LAYOUTS:
        wait_parts(layout, "hits")
    split()


TPCH_HASH = {"lineitem": "l_orderkey", "orders": "o_orderkey", "customer": "c_custkey", "part": "p_partkey", "partsupp": "ps_partkey",
             "supplier": "s_suppkey", "nation": None, "region": None}


def tpch_load():
    text = "".join(line for line in open(f"{REPO}/tests/benchmarks/tpc-h/init.sql") if not line.startswith("--"))
    tables = re.findall(r"CREATE TABLE (\w+) \((.*?)\)\s*PRIMARY KEY \((.*?)\);", text, re.S)

    def one(layout, node):
        for name, columns, sorting_key in tables:
            create(layout, name, columns, TPCH_HASH[name], sorting_key)
            query(f"INSERT INTO {layout}.{name} SELECT * FROM file('tpch/{name}.tbl', CSV)", node, format_csv_delimiter="|",
                  input_format_defaults_for_omitted_fields=1, input_format_csv_empty_as_default=1)
            wait_parts(layout, name)
            optimize(layout, name)

    # Not a measurement: every layout is loaded by a node of its own, at the same time.
    with cf.ThreadPoolExecutor(NODES) as pool:
        list(pool.map(one, LAYOUTS, range(1, NODES + 1)))
    for layout in LAYOUTS:
        for name, _, _ in tables:
            wait_parts(layout, name)
    log("TPC-H loaded")


def layout():
    with open(f"{OUT}/layout.tsv", "w") as f:
        f.write("layout\ttable\tparts\trows\tbytes_on_disk\tprimary_key_bytes_in_memory\n")
        for table in ["hits"] + [t for t, column in TPCH_HASH.items() if column]:
            for name in LAYOUTS:
                f.write(f"{name}\t{table}\t" + query(PART_SUM.format(name, table)))
    with open(f"{OUT}/shard_rows.tsv", "w") as f:
        f.write("layout\tshards\trows_per_shard\n")
        for name in LAYOUTS:
            for shards in range(2, NODES + 1):
                counts = [query(f"SELECT count() FROM v{shards}_{name}.hits", shard).strip() for shard in range(1, shards + 1)]
                f.write(f"{name}\t{shards}\t" + ",".join(counts) + "\n")


def explain():
    """What the filter of a shard selects, and where a ClickBench query runs."""
    with open(f"{OUT}/explain.txt", "w") as f:
        for read in READS:
            f.write(f"== {read}, shard 2 of 4: {shard_filter(read, 4, 2)}\n" + query("EXPLAIN indexes = 1 SELECT uniq(URL) FROM hits", 2, database=f"v4_{read}"))
            f.write("-- the initiator\n" + query("EXPLAIN SELECT SearchPhrase, uniq(UserID) AS u FROM hits GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10", database=f"d4_{read}"))


# Queries


def rotate(items, by):
    by %= len(items)
    return items[by:] + items[:by]


def clickbench_queries():
    root = et.parse(f"{REPO}/tests/performance/clickbench.xml").getroot()
    return [" ".join(re.sub(r"\bRefresh\b", "IsRefresh", q.text.replace("{table}", "hits")).split()) for q in root.findall("query")]


def tpch_queries():
    """A query may have several statements (15 creates and drops a view); the measured one is the SELECT."""
    result = []
    for n in range(1, 23):
        text = open(f"{REPO}/tests/benchmarks/tpc-h/queries/query_{n:02d}.sql").read()
        text = "\n".join(line for line in text.splitlines() if not line.strip().startswith("--"))
        result.append([statement.strip() for statement in text.split(";") if statement.strip()])
    return result


def run_set(name, queries, shards, layouts, cold):
    """Per query: `cold` runs of every layout with all caches dropped, then one warm-up and HOT rounds that alternate between the layouts,
    so that a drift of the machine hits all of them."""
    extra = {"join_use_nulls": 1} if name == "tpch" else {}
    prefix = f"p41-{name}-{time.time_ns()}"
    runs = []

    def run(layout, number, kind, rep):
        statements = queries[number - 1]
        for i, statement in enumerate([statements] if isinstance(statements, str) else statements):
            query_id = f"{prefix}-{layout}-{shards}-{number}-{kind}-{rep}-{i}"
            query(statement, database=database(layout, shards), query_id=query_id, default_format="Null", **extra)
            runs.append(query_id)

    for number in range(1, len(queries) + 1):
        if ONLY and str(number) not in ONLY:
            continue
        order = rotate(layouts, number)
        for rep in range(1, cold + 1):
            for layout in rotate(order, rep):
                drop_caches()
                run(layout, number, "cold", rep)
        for layout in order:
            run(layout, number, "warmup", 0)
        for rep in range(1, HOT + 1):
            for layout in rotate(order, rep):
                run(layout, number, "hot", rep)
        log(name, f"{shards} shards, query {number}")

    collect(name, prefix, len(runs))


def collect(name, prefix, expected):
    """Writes the runs of one `run_set` from the query logs of the nodes."""
    every_node("SYSTEM FLUSH LOGS")
    # The time is that of the initiator; the counters are summed over the initiator and the shards. The shards of a query with a `LIMIT`
    # and no `ORDER BY` are cancelled when the initiator has enough rows: their last record is not a `QueryFinish`.
    path = f"{OUT}/{name}_runs.tsv"
    counters = {}
    for lines in every_node(f"""
        SELECT initial_query_id, countIf(type = 'QueryStart' AND NOT is_initial_query), sum(ProfileEvents['SelectedMarks']), sum(ProfileEvents['SelectedRows']), sum(ProfileEvents['RadosReadRequests']),
            sum(ProfileEvents['RadosReadBytes']), sum(ProfileEvents['OSCPUVirtualTimeMicroseconds'])
        FROM system.query_log WHERE startsWith(initial_query_id, '{prefix}') GROUP BY 1"""):
        for line in lines.splitlines():
            query_id, *values = line.split("\t")
            counters[query_id] = [a + int(b) for a, b in zip(counters.get(query_id, [0] * 6), values)]
    times = dict(rows(f"""SELECT query_id, dateDiff('microsecond', query_start_time_microseconds, event_time_microseconds)
        FROM system.query_log WHERE type = 'QueryFinish' AND is_initial_query AND startsWith(query_id, '{prefix}')"""))
    if len(times) != expected:
        raise RuntimeError(f"{len(times)} of {expected} runs are in the query log")
    # The DDL of TPC-H 15, on its view, is not part of the measurement: its SELECT is the second of three statements.
    times = {query_id: time for query_id, time in times.items() if name != "tpch" or "-1-15-" not in query_id[len(prefix):] or query_id.endswith("-1")}
    shards_of = lambda query_id: int(query_id[len(prefix) + 1:].split("-")[1])
    if wrong := [query_id for query_id in times if shards_of(query_id) > 1 and counters[query_id][0] != shards_of(query_id) - 1]:
        raise RuntimeError(f"not split between the shards: {wrong[:5]}")
    header = not os.path.exists(path)
    with open(path, "a") as f:
        if header:
            f.write("set\tlayout\tshards\tquery\tkind\trep\tmicroseconds\tremote_queries\tselected_marks\tselected_rows\trados_read_requests\trados_read_bytes\tcpu_microseconds\n")
        totals = {}
        for query_id in sorted(times):
            key = tuple(query_id[len(prefix) + 1:].split("-")[:5])
            values = [int(times[query_id])] + counters[query_id]
            totals[key] = [a + b for a, b in zip(totals.get(key, [0] * 7), values)]
        for key, values in totals.items():
            f.write("\t".join([name, *key, *map(str, values)]) + "\n")


def recover():
    """The runs of a `clickbench` or `tpch` phase that did not write its file; PREFIX is that of its query ids."""
    prefix = E("PREFIX")
    if prefix.startswith("p41-tpch-"):
        collect("tpch", prefix, sum(map(len, tpch_queries())) * len(LAYOUTS) * (COLD + 1 + HOT))
    else:
        collect("clickbench", prefix, len(clickbench_queries()) * len(READS) * (COLD + 1 + HOT))


def clickbench():
    run_set("clickbench", clickbench_queries(), 4, list(READS), COLD)


def shards():
    """How the hot times scale; not judged."""
    for n in (1, 2, 3):
        run_set("shards", clickbench_queries(), n, LAYOUTS, 0)


def tpch():
    run_set("tpch", tpch_queries(), 1, LAYOUTS, COLD)


def verify():
    """The layouts and the split between shards do not change results: every table and shard count gives the same rows, and every query the
    same answer, except where the query itself leaves the order of equal rows open."""
    checks = "SELECT count(), sum(cityHash64(WatchID, UserID, URL, EventTime, Title)), uniqExact(UserID) FROM hits"
    sets = {"clickbench": (clickbench_queries(), (1, 4)), "tpch": (tpch_queries(), (1,))}

    def ask(task):
        name, number, layout, n = task
        extra = {"join_use_nulls": 1} if name == "tpch" else {}
        statements = checks if name == "rows" else sets[name][0][number - 1]
        texts = [query(statement, database=database(layout, n), **extra)
                 for statement in ([statements] if isinstance(statements, str) else statements)]
        # TPC-H 15 creates and drops a view; the output of that is not an answer.
        return texts[len(texts) // 2]

    def ask_without_limit(task):
        """All rows that the LIMIT of a ClickBench query chooses from, in any order."""
        _, number, layout, n = task
        statement = re.sub(r"( ORDER BY (?!.* GROUP BY ).*?)? LIMIT \d+( OFFSET \d+)?$", "", sets["clickbench"][0][number - 1].rstrip("; "))
        return "\n".join(sorted(query(statement, database=database(layout, n)).splitlines()))

    tasks = [("rows", 1, layout, n) for layout in READS for n in range(1, NODES + 1)]
    for name, (queries, counts) in sets.items():
        tasks += [(name, number, layout, n) for number in range(1, len(queries) + 1) for layout in (READS if name == "clickbench" else LAYOUTS) for n in counts]
    with cf.ThreadPoolExecutor(3) as pool:
        answers = dict(zip(tasks, pool.map(ask, tasks)))
    with open(f"{OUT}/verify.txt", "w") as f:
        for name, number in dict.fromkeys(task[:2] for task in tasks):
            group = {f"{layout}/{n}": text for (a, b, layout, n), text in answers.items() if (a, b) == (name, number)}
            same = len(set(group.values())) == 1
            verdict = "same" if same else "DIFFERENT"
            if not same and name == "clickbench":
                with cf.ThreadPoolExecutor(3) as pool:
                    if len(set(pool.map(ask_without_limit, [task for task in tasks if task[:2] == (name, number)]))) == 1:
                        verdict, same = "same without LIMIT (rows with equal sort keys)", True
            f.write(f"{name}\t{number}\t{verdict}\n")
            if name == "rows" or not same:
                for key, text in group.items():
                    f.write(f"    {key}\t{hashlib.md5(text.encode()).hexdigest()}\t{text[:300]!r}\n")


# Writes


def merge():
    columns, sorting_key = hits_schema()
    limit = f" AND WatchID % 1000 < {HITS // 10000}" if HITS else ""
    with open(f"{OUT}/merge.tsv", "w") as f:
        f.write("layout\trep\tparts_before\tparts_after\trows\toptimize_seconds\tmerges\tmerge_seconds_total\tuncompressed_mib\tmib_per_merge_second\tcpu_seconds\n")
        for rep in range(1, REPS + 1):
            for layout in rotate(LAYOUTS, rep):
                # Background merges cannot take the parts before the measured `OPTIMIZE ... FINAL` (as in `P0.11`).
                create(layout, "merge_t", columns, "UserID", sorting_key, ", max_bytes_to_merge_at_max_space_in_pool = 1" + (f", default_compression_codec = '{CODEC}'" if CODEC else ""))
                for j in range(MERGE_PARTS):
                    query(f"INSERT INTO {layout}.merge_t SELECT * FROM plain.hits WHERE WatchID % 20 = {j}{limit}", max_insert_block_size=100000000,
                          min_insert_block_size_rows=100000000, min_insert_block_size_bytes=0, max_threads=1, max_insert_threads=1)
                before = rows(PART_SUM.format(layout, "merge_t"))[0]
                uuid = query(f"SELECT uuid FROM system.tables WHERE database = '{layout}' AND name = 'merge_t'").strip()
                drop_caches()
                begin = time.time()
                optimize(layout, "merge_t")
                seconds = time.time() - begin
                after = rows(PART_SUM.format(layout, "merge_t"))[0]
                every_node("SYSTEM FLUSH LOGS")
                # The scheduler may give the merges to any node.
                logs = [rows(f"""SELECT count(), sum(duration_ms) / 1000, sum(read_bytes) / 1048576, sum(ProfileEvents['OSCPUVirtualTimeMicroseconds']) / 1e6
                    FROM system.part_log WHERE event_type = 'MergeParts' AND error = 0 AND table_uuid = '{uuid}'""", n)[0] for n in range(1, NODES + 1)]
                merges, busy, mib, cpu = (sum(float(line[i]) for line in logs) for i in range(4))
                f.write(f"{layout}\t{rep}\t{before[0]}\t{after[0]}\t{after[1]}\t{seconds:.3f}\t{merges:.0f}\t{busy:.3f}\t{mib:.1f}\t{mib / busy:.2f}\t{cpu:.2f}\n")
                f.flush()
                log("merge", layout, rep, f"{before[0]} -> {after[0]} parts, {seconds:.1f} s, {merges:.0f} merges of {busy:.1f} s in all")
    for layout in LAYOUTS:
        query(f"DROP TABLE {layout}.merge_t SYNC")


# As in `P0.11`: name, rows per INSERT, settings. 4 clients.
INSERT_WORKLOADS = (("sync_10rows", 10, []), ("strictsync_10rows", 10, ["--async_insert=0"]), ("strictsync_1000rows", 1000, ["--async_insert=0"]))


def insert():
    columns, sorting_key = "ts DateTime, k UInt64, s String, x Float64", "k, ts"
    for layout in LAYOUTS:
        create(layout, "ins", columns, "k", sorting_key, ", parts_to_throw_insert = 100000, parts_to_delay_insert = 100000")
    with open(f"{OUT}/insert.tsv", "w") as f:
        f.write("layout\tworkload\trep\tinserts\trows\tseconds\tp50_ms\tp95_ms\tp99_ms\tmean_ms\tparts_written\trados_write_requests\n")
        for name, count, extra in INSERT_WORKLOADS:
            for rep in range(1, INSERT_REPS + 1):
                rnd = random.Random(f"{name} {rep}")
                text = "".join(
                    "INSERT INTO ins (ts, k, s, x) VALUES " + ",".join(
                        f"({1700000000 + rnd.randrange(86400 * 30)},{rnd.randrange(1 << 62)},'{rnd.randrange(1 << 40):x}',{rnd.random():.6f})"
                        for _ in range(count)) + "\n" for _ in range(INSERTS))
                for layout in rotate(LAYOUTS, rep):
                    query(f"TRUNCATE TABLE {layout}.ins SYNC")
                    query("SYSTEM FLUSH LOGS")
                    prefix = f"p41-insert-{layout}-{name}-{rep}-{time.time_ns()}-"
                    since = query("SELECT now64(6)").strip()
                    requests = "SELECT value FROM system.events WHERE event = 'RadosWriteRequests'"
                    before = int(query(requests) or 0)
                    begin = time.time()
                    result = subprocess.run(
                        [CH, "benchmark", "--port", str(TCP + 1), "--database", layout, "-c", "4", "-i", str(INSERTS), "--delay", "0", "--query_id_prefix", prefix, *extra],
                        input=text, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                    seconds = time.time() - begin
                    if result.returncode:
                        raise RuntimeError(result.stdout[-2000:])
                    written = int(query(requests)) - before
                    query("SYSTEM FLUSH LOGS")
                    done, p50, p95, p99, mean = rows(f"""SELECT count(), quantileExact(0.5)(t), quantileExact(0.95)(t), quantileExact(0.99)(t), round(avg(t), 3) FROM
                        (SELECT dateDiff('microsecond', query_start_time_microseconds, event_time_microseconds) / 1000 AS t
                        FROM system.query_log WHERE type = 'QueryFinish' AND startsWith(query_id, '{prefix}'))""")[0]
                    total = int(query(f"SELECT count() FROM {layout}.ins"))
                    if int(done) != INSERTS or total != INSERTS * count:
                        raise RuntimeError(f"{layout} {name}: {done} INSERTs, {total} rows")
                    parts = query(f"SELECT count() FROM system.part_log WHERE event_type = 'NewPart' AND database = '{layout}' AND table = 'ins' AND event_time_microseconds >= '{since}'").strip()
                    f.write(f"{layout}\t{name}\t{rep}\t{done}\t{total}\t{seconds:.3f}\t{p50}\t{p95}\t{p99}\t{mean}\t{parts}\t{written}\n")
                    f.flush()
                    log("insert", layout, name, rep, f"p50 {p50} ms, p99 {p99} ms, {parts} parts")


def drop_ins():
    for layout in LAYOUTS:
        query(f"DROP TABLE {layout}.ins SYNC")


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    for phase in sys.argv[1:]:
        log("phase", phase)
        {f.__name__: f for f in (start, resume, recover, stop, env, load, tpch_load, layout, explain, verify, clickbench, tpch, shards, merge, insert, drop_ins, recompress)}[phase]()
