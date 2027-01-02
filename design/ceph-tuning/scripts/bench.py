#!/usr/bin/env python3
"""`P3.5`: small files and caches on Ceph. See ../README.md for the method.

Usage (as root on the benchmark machine, with the cluster of design/scmt-hot-paths/scripts/start_bench_ceph.sh running):
    bench.py start | spawn | restart | stop | source | env | layout | buffers | omap | manifests | ingest | cache | fill | scan | scan_background | scan_load | load_parts  [...]
`start` begins with an empty Keeper and a new RADOS tenant; `restart` (or `spawn` after `stop`) keeps both and applies GC.

Environment: WORK [/work/p35], OUT [$WORK/results], REPO [$WORK/repo], CH [$WORK/bin/clickhouse], HITS_DIR (directory of hits.native),
GC (settings of `shared_catalog.gc`: "name=value name=value"), DELAY_MS (added to every reply of the OSD) [0], REPS [3], and for single phases
the variables named there.
"""
import collections
import concurrent.futures as cf
import http.client
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import threading
import time
import urllib.parse
import xml.etree.ElementTree as et

E = os.environ.get
HERE = os.path.dirname(os.path.abspath(__file__))
WORK = E("WORK", "/work/p35")
OUT = E("OUT", f"{WORK}/results")
REPO = E("REPO", f"{WORK}/repo")
CH = E("CH", f"{WORK}/bin/clickhouse")
HITS_DIR = E("HITS_DIR", "/work/p41/data")
DELAY_MS = E("DELAY_MS", "0")
REPS = int(E("REPS", "3"))
RUN = f"{WORK}/run"
MIB = 1 << 20


def log(*args):
    print(time.strftime("%FT%TZ", time.gmtime()), *args, file=sys.stderr, flush=True)


def query(text, **params):
    """Runs one statement over HTTP and returns the body. Any error is an exception: nothing is retried or skipped."""
    connection = http.client.HTTPConnection("127.0.0.1", 8201, timeout=7200)
    connection.request("POST", "/?" + urllib.parse.urlencode({"wait_end_of_query": 1, "async_insert": 0, **params}), text.encode())
    response = connection.getresponse()
    body = response.read().decode(errors="replace")
    connection.close()
    if response.status != 200:
        raise RuntimeError(f"{body[:2000]}\n{text[:500]}")
    return body


def rows(text, **params):
    return [line.split("\t") for line in query(text, **params).splitlines()]


_ids = iter(range(1 << 60))


def measured(text, **params):
    """Runs a statement and returns its ID for `finished`."""
    query_id = f"p35-{os.getpid()}-{next(_ids)}"
    query(text, query_id=query_id, **params)
    return query_id


EVENTS = ("RadosReadRequests", "RadosWriteRequests", "RadosMetadataRequests", "RadosReadBytes", "RadosWriteBytes", "OSCPUVirtualTimeMicroseconds")


def finished(ids):
    """{query ID: (milliseconds, memory, {event: value})}"""
    deadline = time.time() + 30
    while True:
        # A query is logged only after its response was sent.
        query("SYSTEM FLUSH LOGS query_log")
        result = {}
        for query_id, ms, memory, *events in rows(
                "SELECT query_id, query_duration_ms, memory_usage, " + ", ".join(f"ProfileEvents['{e}']" for e in EVENTS) +
                f" FROM system.query_log WHERE type = 'QueryFinish' AND query_id LIKE 'p35-{os.getpid()}-%'"):
            result[query_id] = (int(ms), int(memory), dict(zip(EVENTS, map(int, events))))
        missing = [i for i in ids if i not in result]
        if not missing:
            return result
        if time.time() > deadline:
            raise RuntimeError(f"not in the query log: {missing[:3]}")
        time.sleep(0.1)


def drop_caches():
    for cache in ("MARK", "UNCOMPRESSED", "PRIMARY INDEX", "QUERY CONDITION", "QUERY", "PAGE", "FILESYSTEM"):
        query(f"SYSTEM DROP {cache} CACHE")
    drop_osd_cache()


def drop_osd_cache():
    """The OSD serves reads from the cache of BlueStore otherwise."""
    subprocess.run(["ceph", "tell", "osd.*", "cache", "drop"], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run(["sync"], check=True)
    with open("/proc/sys/vm/drop_caches", "w") as f:
        f.write("3")


def median(values):
    return statistics.median(values)


class Table:
    """A TSV file of results, flushed after every row."""

    def __init__(self, name, *columns):
        path = f"{OUT}/{name}{'' if DELAY_MS == '0' else '-delay' + DELAY_MS}.tsv"
        new = not os.path.exists(path)
        self.file = open(path, "a")
        if new:
            self.row(*columns)

    def row(self, *values):
        self.file.write("\t".join(f"{v:.3f}" if isinstance(v, float) else str(v) for v in values) + "\n")
        self.file.flush()


def set_delay():
    """Delays the packets that leave the ports of the OSD, so that every request takes longer by DELAY_MS."""
    subprocess.run("tc qdisc del dev lo root", shell=True, stderr=subprocess.DEVNULL)
    if DELAY_MS != "0":
        # The ports 16800-16831.
        for command in ("qdisc add dev lo root handle 1: prio bands 4", f"qdisc add dev lo parent 1:4 handle 40: netem delay {DELAY_MS}ms limit 1000000",
                        "filter add dev lo protocol ip parent 1: prio 1 u32 match ip sport 16800 0xffe0 flowid 1:4"):
            subprocess.run(["tc", *command.split()], check=True)


# The server

_started = {}


def spawn():
    gc = dict(item.split("=") for item in E("GC", "interval_ms=0").split())
    text = open(f"{HERE}/server.xml").read()
    for name, value in {"DIR": RUN, "FILES": HITS_DIR, "TENANT": tenant(), "GC": "\n".join(f"<{k}>{v}</{k}>" for k, v in gc.items())}.items():
        text = text.replace(f"@{name}@", value)
    os.makedirs(f"{RUN}/etc/config.d", exist_ok=True)
    os.makedirs(f"{RUN}/log", exist_ok=True)
    shutil.copy(f"{REPO}/programs/server/config.xml", f"{RUN}/etc/config.xml")
    shutil.copy(f"{REPO}/programs/server/users.xml", f"{RUN}/etc/users.xml")
    with open(f"{RUN}/etc/config.d/server.xml", "w") as f:
        f.write(text)
    process = subprocess.Popen([CH, "server", "--config-file", f"{RUN}/etc/config.xml"], cwd=RUN, stdout=open(f"{RUN}/log/stdout.log", "w"),
                               stderr=subprocess.STDOUT, start_new_session=True)
    _started[process.pid] = process
    with open(f"{WORK}/pid", "w") as f:
        f.write(str(process.pid))
    deadline = time.time() + 600
    while True:
        try:
            query("SELECT 1")
            break
        except (OSError, http.client.HTTPException):
            if time.time() > deadline or process.poll() is not None:
                raise RuntimeError("the server did not start")
            time.sleep(0.2)
    log("server is up, tenant", tenant(), gc)


def tenant():
    return open(f"{RUN}/tenant").read()


def start():
    if os.path.exists(f"{WORK}/pid"):
        raise RuntimeError("run `stop` first")
    shutil.rmtree(RUN, ignore_errors=True)
    os.makedirs(RUN)
    with open(f"{RUN}/tenant", "w") as f:
        f.write(f"run{int(time.time())}")
    spawn()


def stop():
    pid = int(open(f"{WORK}/pid").read())
    try:
        os.kill(pid, 15)
        # A server that this process started stays a zombie until it is waited for.
        while os.path.exists(f"/proc/{pid}") and not (pid in _started and _started[pid].poll() is not None):
            time.sleep(0.2)
    except ProcessLookupError:
        pass
    os.remove(f"{WORK}/pid")


def restart():
    stop()
    spawn()


def env():
    def sh(command):
        return subprocess.run(command, shell=True, check=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True).stdout.rstrip()

    with open(f"{OUT}/env.txt", "w") as f:
        for name, command in (
            ("date_utc", "date -u +%FT%TZ"), ("commit of the binary", f"cat {WORK}/bin/COMMIT"), ("binary sha256", f"sha256sum {CH}"),
            ("build", f"{CH} local -q \"SELECT name, value FROM system.build_options WHERE name IN ('BUILD_TYPE', 'USE_RADOS', 'CXX_COMPILER')\""),
            ("uname", "uname -a"), ("cpu", "lscpu | grep -E 'Model name|^CPU\\(s\\)|Thread|Core|Hypervisor'"),
            ("memory", "grep -E 'MemTotal|MemAvailable' /proc/meminfo"), ("disks", f"df -hT {WORK} /var/lib/ceph"),
            ("ceph", "ceph versions; ceph osd pool ls detail"),
            ("osd", "ceph config show-with-defaults osd.0 | grep -E '^(osd_memory_target|bluestore_cache_autotune|bluestore_min_alloc_size_ssd|osd_op_num_shards_ssd) ' | tr -s ' '")):
            f.write(f"{name}:\n{sh(command)}\n")


# Data


def hits_schema():
    text = "".join(line for line in open(f"{REPO}/design/perf-baseline/scripts/sql/hits_columns.sql") if not line.startswith("--"))
    return re.fullmatch(r"\s*\((.*),\s*PRIMARY KEY \((.*?)\)\s*\)\s*", text, re.S).groups()


def source():
    """10 million rows of hits on the local disk, in the order of the file."""
    columns, _ = hits_schema()
    query(f"CREATE OR REPLACE TABLE src ({columns}) ENGINE = MergeTree ORDER BY tuple()")
    query("INSERT INTO src SELECT * FROM file('hits.native', Native)")
    query("OPTIMIZE TABLE src FINAL")
    log("source", rows("SELECT sum(rows), sum(data_uncompressed_bytes) FROM system.parts WHERE active AND table = 'src'"))


WIDE, COMPACT = "min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0", "min_bytes_for_wide_part = 1000000000000"
FULL, PACKED = "min_bytes_for_full_part_storage_on_object_storage = 0", "min_bytes_for_full_part_storage_on_object_storage = 1000000000000"
LAYOUTS = {
    "scmt_compact": ("SharedCatalogMergeTree", COMPACT),
    "scmt_wide": ("SharedCatalogMergeTree", WIDE),
    "mt_packed_compact": ("MergeTree", f"{COMPACT}, {PACKED}"),
    "mt_packed_wide": ("MergeTree", f"{WIDE}, {PACKED}"),
    "mt_full_compact": ("MergeTree", f"{COMPACT}, {FULL}"),
    "mt_full_wide": ("MergeTree", f"{WIDE}, {FULL}"),
}


# No background merges: a merge happens only when the benchmark asks for it.
ONLY_OPTIMIZE = "max_bytes_to_merge_at_max_space_in_pool = 1"


def create_hits(table, layout_settings, engine="SharedCatalogMergeTree", policy="rados", extra=""):
    columns, sorting_key = hits_schema()
    query(f"DROP TABLE IF EXISTS {table} SYNC")
    settings = ", ".join(s for s in (f"storage_policy = '{policy}'", layout_settings, extra) if s)
    query(f"CREATE TABLE {table} ({columns}) ENGINE = {engine} ORDER BY ({sorting_key}) SETTINGS {settings}")


def insert_part(table, part, part_rows):
    """One part with the rows [part * part_rows, (part + 1) * part_rows) of the source."""
    return measured(f"INSERT INTO {table} SELECT * FROM src WHERE _part_offset >= {part * part_rows} AND _part_offset < {(part + 1) * part_rows}",
                    max_insert_threads=1, max_threads=4, min_insert_block_size_rows=part_rows, min_insert_block_size_bytes=0, max_insert_block_size=part_rows,
                    min_insert_block_size_rows_for_materialized_views=0, max_partitions_per_insert_block=0)


def rados_objects():
    """Objects of the tenant in both pools."""
    import rados
    counts = []
    with rados.Rados(conffile="/etc/ceph/ceph.conf") as cluster:
        for pool in ("clickhouse-data", "clickhouse-meta"):
            with cluster.open_ioctx(pool) as ioctx:
                ioctx.set_namespace(f"p35/{tenant()}")
                counts.append(sum(1 for _ in ioctx.list_objects()))
    return counts


def part_sum(table):
    return [int(x) for x in rows("SELECT count(), sum(rows), sum(bytes_on_disk), sum(data_uncompressed_bytes) FROM system.parts "
                                 f"WHERE active AND database = 'default' AND table = '{table}'")[0]]


# The shapes of reads that differ between the layouts: everything, one narrow column, one string column, a few columns with a filter, and a
# range of the primary key.
READS = {
    "all_columns": "SELECT * FROM {} FORMAT Null",
    "one_integer": "SELECT uniq(WatchID) FROM {}",
    "one_string": "SELECT uniq(URL) FROM {}",
    "five_columns": "SELECT RegionID, sum(AdvEngineID), count() AS c, avg(ResolutionWidth), uniq(UserID) FROM {} WHERE EventDate >= '2013-07-01' GROUP BY RegionID ORDER BY c DESC LIMIT 10",
    "key_range": "SELECT Title, count() FROM {} WHERE CounterID = 62 GROUP BY Title ORDER BY count() DESC LIMIT 10",
}


def layout():
    """Parts of one size in every layout: insert, objects, cold and hot reads, and the merge of all of them into one part.
    SIZES: rows per part. TOTAL: rows per table, with 2 to 40 parts."""
    sizes = [int(x) for x in E("SIZES", "1000 5000 20000 50000 150000 500000 1000000").split()]
    total = int(E("TOTAL", "1000000"))
    layouts = E("ONLY", "scmt_compact scmt_wide").split()
    inserts = Table("layout_insert", "layout", "part_rows", "rep", "parts", "part_uncompressed_bytes", "part_bytes", "insert_ms_median", "insert_ms_max",
                    "cpu_ms_median", "memory_mib_median", "write_requests_per_part", "data_objects_per_part", "meta_objects_per_part")
    reads = Table("layout_read", "layout", "part_rows", "parts", "query", "cold_ms", "hot_ms", "read_requests", "read_bytes")
    merges = Table("layout_merge", "layout", "result", "part_rows", "parts", "rep", "ms", "read_requests", "write_requests", "read_bytes", "memory_mib")
    for size in sizes:
        parts = min(40, max(2, total // size))
        for rep in range(1, REPS + 1):
            for name in layouts if rep % 2 else layouts[::-1]:
                engine, settings = LAYOUTS[name]
                create_hits("t", settings, engine, extra=ONLY_OPTIMIZE)
                before = rados_objects()
                ids = [insert_part("t", p, size) for p in range(parts)]
                after = rados_objects()
                log_of = finished(ids)
                active, _, disk, uncompressed = part_sum("t")
                if active != parts:
                    raise RuntimeError(f"{active} parts instead of {parts}")
                times = [log_of[i][0] for i in ids]
                inserts.row(name, size, rep, parts, uncompressed // parts, disk // parts, float(median(times)), max(times),
                            median(log_of[i][2]["OSCPUVirtualTimeMicroseconds"] for i in ids) / 1000, median(log_of[i][1] for i in ids) / MIB,
                            sum(log_of[i][2]["RadosWriteRequests"] for i in ids) / parts, (after[0] - before[0]) / parts, (after[1] - before[1]) / parts)
                if rep == 1:
                    for read, text in READS.items():
                        cold, hot = [], []
                        for _ in range(REPS):
                            drop_caches()
                            cold.append(measured(text.format("t")))
                            hot.append(measured(text.format("t")))
                        log_of = finished(cold + hot)
                        reads.row(name, size, parts, read, float(median(log_of[i][0] for i in cold)), float(median(log_of[i][0] for i in hot)),
                                  median(log_of[i][2]["RadosReadRequests"] for i in cold), median(log_of[i][2]["RadosReadBytes"] for i in cold))
                merge(merges, name, name.rsplit("_", 1)[1], size, parts, rep)
                if name == "scmt_compact":
                    # Compact sources, and a wide result: what a threshold between the two sizes does.
                    for variant, extra in (("wide", ""), ("wide_horizontal", "allow_vertical_merges_from_compact_to_wide_parts = 0")):
                        create_hits("t", settings, engine, extra=", ".join(filter(None, (ONLY_OPTIMIZE, extra))))
                        for p in range(parts):
                            insert_part("t", p, size)
                        query(f"ALTER TABLE t MODIFY SETTING {WIDE}")
                        merge(merges, name, variant, size, parts, rep)
                log("layout", name, size, rep)
    query("DROP TABLE t SYNC")


def merge(results, name, result, size, parts, rep):
    drop_caches()
    query("OPTIMIZE TABLE t FINAL")
    query("SYSTEM FLUSH LOGS part_log")
    found = rows("SELECT duration_ms, ProfileEvents['RadosReadRequests'], ProfileEvents['RadosWriteRequests'], ProfileEvents['RadosReadBytes'], peak_memory_usage / 1048576, "
                 "part_type, length(merged_from) FROM system.part_log WHERE event_type = 'MergeParts' AND table = 't' AND error = 0 "
                 "AND table_uuid = (SELECT uuid FROM system.tables WHERE database = 'default' AND name = 't')")
    if len(found) != 1 or found[0][5].lower() != result.split('_')[0] or int(found[0][6]) != parts:
        raise RuntimeError(f"unexpected merges: {found}")
    results.row(name, result, size, parts, rep, *found[0][:5])


# Keys of the meta pool


def meta_objects(prefixes=("manifests/", "journals/", "commits/")):
    """{kind: [(number of omap keys, bytes of omap keys and values, bytes of data)]} of the tenant."""
    import rados
    result = collections.defaultdict(list)
    with rados.Rados(conffile="/etc/ceph/ceph.conf") as cluster, cluster.open_ioctx("clickhouse-meta") as ioctx:
        ioctx.set_namespace(f"p35/{tenant()}")

        def inspect(key):
            keys = size = 0
            for name, value in omap_of(rados, ioctx, key):
                keys += 1
                size += len(name) + len(value)
            return keys, size, ioctx.stat(key)[0]

        names = [o.key for o in ioctx.list_objects()]
        with cf.ThreadPoolExecutor(16) as pool:
            for name, found in zip(names, pool.map(inspect, names)):
                result[next((p.strip("/") for p in prefixes if p in name), "other")].append(found)
    return result


def omap_of(rados, ioctx, key):
    last = ""
    while True:
        with rados.ReadOpCtx() as op:
            values, _ = ioctx.get_omap_vals(op, last, "", 1000)
            ioctx.operate_read_op(op, key)
            page = list(values)
        yield from page
        if len(page) < 1000:
            return
        last = page[-1][0]


def physical_omap():
    """(omap bytes of the OSD, metadata bytes of the OSD) after a compaction, as the OSD reports them."""
    subprocess.run(["ceph", "tell", "osd.0", "compact"], check=True, stdout=subprocess.DEVNULL)
    subprocess.run(["ceph", "osd", "deep-scrub", "osd.0"], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(30)
    node = json.loads(subprocess.run(["ceph", "osd", "df", "-f", "json"], check=True, stdout=subprocess.PIPE).stdout)["nodes"][0]
    return node["kb_used_omap"] * 1024, node["kb_used_meta"] * 1024


def omap():
    """Logical bytes in the meta pool per part, by the number of columns and the limit for values in the omap. Parts are deleted first, so the
    objects are those of the table under test only: GC must not have run since `start`."""
    out = Table("omap", "columns", "layout", "inline_limit", "kind", "objects_per_part", "omap_keys_per_part", "omap_bytes_per_part", "data_bytes_per_part")
    parts = 10
    for count in [int(x) for x in E("COLUMNS", "10 105 300 1000").split()]:
        for name in ("scmt_compact", "scmt_wide"):
            for limit in (65536, 4096) if count >= 105 else (65536,):
                settings = f"{LAYOUTS[name][1]}, manifest_inline_value_max_bytes = {limit}"
                if count == 105:
                    create_hits("o", settings, extra=ONLY_OPTIMIZE)
                else:
                    # Names as long as those of hits, and its share of strings.
                    columns = ", ".join(f"column_number_{i} {'String' if i % 4 == 3 else 'UInt64'} DEFAULT toString(k * {i})" if i % 4 == 3
                                        else f"column_number_{i} UInt64 DEFAULT k * {i}" for i in range(count - 1))
                    query("DROP TABLE IF EXISTS o SYNC")
                    query(f"CREATE TABLE o (k UInt64, {columns}) ENGINE = SharedCatalogMergeTree ORDER BY k "
                          f"SETTINGS storage_policy = 'rados', {settings}, {ONLY_OPTIMIZE}")
                before = meta_objects()
                for p in range(parts):
                    if count == 105:
                        insert_part("o", p, 1000)
                    else:
                        query(f"INSERT INTO o (k) SELECT number + {p * 1000} FROM numbers(1000)")
                after = meta_objects()
                for kind in sorted(after):
                    delta = [sum(x[i] for x in after[kind]) - sum(x[i] for x in before[kind]) for i in range(3)]
                    objects = len(after[kind]) - len(before[kind])
                    if objects:
                        out.row(count, name, limit, kind, objects / parts, *(d / parts for d in delta))
    query("DROP TABLE o SYNC")


def manifests():
    """D6: the manifest of a real part as an omap and as a plain object with the same bytes, in the same pool, with the same client."""
    import rados
    out = Table("manifests", "layout", "form", "operation", "state", "operations", "p50_ms", "p95_ms", "operations_per_s")
    objects = int(E("OBJECTS", "2000"))
    with rados.Rados(conffile="/etc/ceph/ceph.conf") as cluster, cluster.open_ioctx("clickhouse-meta") as source_ctx, cluster.open_ioctx("clickhouse-meta") as ioctx:
        source_ctx.set_namespace(f"p35/{tenant()}")
        ioctx.set_namespace("p35-manifests")

        def run(layout, form, operation, state, function):
            times, start = [], time.perf_counter()
            for i in range(objects):
                begin = time.perf_counter()
                function(i)
                times.append(1000 * (time.perf_counter() - begin))
            times.sort()
            out.row(layout, form, operation, state, objects, times[objects // 2], times[objects * 95 // 100], objects / (time.perf_counter() - start))

        for layout in ("scmt_compact", "scmt_wide"):
            create_hits("m", LAYOUTS[layout][1], extra=ONLY_OPTIMIZE)
            known = {o.key for o in source_ctx.list_objects()}
            insert_part("m", 0, 5000)
            manifest = next(o.key for o in source_ctx.list_objects() if "manifests/" in o.key and o.key not in known)
            pairs = list(omap_of(rados, source_ctx, manifest))
            payload = source_ctx.read(manifest, source_ctx.stat(manifest)[0]) if source_ctx.stat(manifest)[0] else b""
            keys, values = tuple(k for k, _ in pairs), tuple(v for _, v in pairs)
            small = tuple(k for k in keys if k[:2] == "s/" or k == "h")
            plain = b"".join(k.encode() + v for k, v in pairs) + payload

            def write_omap(i):
                with rados.WriteOpCtx() as op:
                    op.new(rados.LIBRADOS_CREATE_EXCLUSIVE)
                    if payload:
                        op.write_full(payload)
                    ioctx.set_omap(op, keys, values)
                    ioctx.operate_write_op(op, f"omap{i}")

            def write_plain(i):
                with rados.WriteOpCtx() as op:
                    op.new(rados.LIBRADOS_CREATE_EXCLUSIVE)
                    op.write_full(plain)
                    ioctx.operate_write_op(op, f"plain{i}")

            def read_omap(i):
                if sum(1 for _ in omap_of(rados, ioctx, f"omap{i}")) != len(keys):
                    raise RuntimeError("wrong manifest")

            def read_small(i):
                with rados.ReadOpCtx() as op:
                    found, _ = ioctx.get_omap_vals_by_keys(op, small)
                    ioctx.operate_read_op(op, f"omap{i}")
                    if sum(1 for _ in found) != len(small):
                        raise RuntimeError("wrong manifest")

            def read_plain(i):
                if len(ioctx.read(f"plain{i}", len(plain) + 1)) != len(plain):
                    raise RuntimeError("wrong manifest")

            for form, write, reads in (("omap", write_omap, (("read_all", read_omap), ("read_small_files", read_small))), ("plain", write_plain, (("read_all", read_plain),))):
                for o in [o.key for o in ioctx.list_objects()]:
                    ioctx.remove_object(o)
                run(layout, form, "create", "", write)
                for operation, read in reads:
                    drop_osd_cache()
                    run(layout, form, operation, "cold", read)
                    run(layout, form, operation, "warm", read)
            log("manifests", layout, len(keys), len(plain))
        for o in [o.key for o in ioctx.list_objects()]:
            ioctx.remove_object(o)
    query("DROP TABLE m SYNC")


# Ingestion with background merges


def events(*names):
    found = dict(rows("SELECT event, value FROM system.events"))
    return [int(found.get(name, 0)) for name in names]


def parallel(clients, function, items):
    with cf.ThreadPoolExecutor(clients) as pool:
        return list(pool.map(function, items))


def wait_for_merges(table):
    """Until the parts have not changed for 15 seconds and nothing is merged. Returns the time of the last change."""
    last, since = None, time.time()
    while True:
        now = rows(f"SELECT groupArray(name) FROM (SELECT name FROM system.parts WHERE active AND table = '{table}' ORDER BY name) "
                   f"UNION ALL SELECT [toString(count())] FROM system.merges WHERE table = '{table}' HAVING count() > 0")
        if now != last or len(now) > 1:
            last, since = now, time.time()
        elif time.time() - since > 15:
            return since
        time.sleep(0.5)


def ingest():
    """10 million rows of hits in inserts of ROWS rows by 4 clients, with background merges, for several values of `min_bytes_for_wide_part`
    and of `allow_vertical_merges_from_compact_to_wide_parts`."""
    out = Table("ingest", "min_bytes_for_wide_part", "vertical_from_compact", "insert_rows", "rep", "insert_s", "quiet_s", "insert_ms_median", "write_requests", "read_requests", "written_mib",
                "parts", "wide_parts")
    reads = Table("ingest_read", "min_bytes_for_wide_part", "vertical_from_compact", "rep", "query", "cold_ms", "hot_ms", "read_requests")
    size = int(E("ROWS", "50000"))
    names = ("RadosWriteRequests", "RadosReadRequests", "RadosWriteBytes")
    for rep in range(1, REPS + 1):
        for variant in E("THRESHOLDS", "10485760:1 10485760:0 104857600:0 1073741824:0").split():
            threshold, vertical = variant.split(":")
            create_hits("g", f"min_bytes_for_wide_part = {threshold}, allow_vertical_merges_from_compact_to_wide_parts = {vertical}")
            drop_caches()
            before, begin = events(*names), time.time()
            ids = parallel(4, lambda p: insert_part("g", p, size), range(10_000_000 // size))
            inserted = time.time() - begin
            quiet = wait_for_merges("g") - begin
            used = [a - b for a, b in zip(events(*names), before)]
            log_of = finished(ids)
            parts, wide = rows("SELECT count(), countIf(part_type = 'Wide') FROM system.parts WHERE active AND table = 'g'")[0]
            out.row(threshold, vertical, size, rep, inserted, quiet, float(median(log_of[i][0] for i in ids)), used[0], used[1], used[2] / MIB, parts, wide)
            for read, text in READS.items():
                cold, hot = [], []
                for _ in range(3):
                    drop_caches()
                    cold.append(measured(text.format("g")))
                    hot.append(measured(text.format("g")))
                log_of = finished(cold + hot)
                reads.row(threshold, vertical, rep, read, float(median(log_of[i][0] for i in cold)), float(median(log_of[i][0] for i in hot)), median(log_of[i][2]["RadosReadRequests"] for i in cold))
            log("ingest", variant, rep)
    query("DROP TABLE g SYNC")


# Caches


def cache():
    """The 43 queries of ClickBench without a cache of data, with a `cache` disk, and with the page cache of the server."""
    out = Table("cache", "table", "cache", "query", "cold_ms", "hot_ms", "cold_read_requests", "hot_read_requests")
    queries = [q.strip().rstrip(";") for q in open(f"{REPO}/ci/jobs/scripts/clickbench/queries.sql") if q.strip()]
    if len(queries) != 43:
        raise RuntimeError(f"{len(queries)} queries")
    shapes = {"merged": (10_000_000, 1_000_000), "small_parts": (10_000_000, 50_000)}
    for shape in E("SHAPES", "merged small_parts").split():
        total, size = shapes[shape]
        for policy in ("rados", "rados_cache"):
            create_hits(f"c_{policy}", "", policy=policy, extra=ONLY_OPTIMIZE)
            parallel(4, lambda p: insert_part(f"c_{policy}", p, size), range(total // size))
            if shape == "merged":
                query(f"OPTIMIZE TABLE c_{policy} FINAL")
        for name, policy, params in (("none", "rados", {}), ("disk", "rados_cache", {"enable_filesystem_cache": 1}), ("page", "rados", {"use_page_cache_for_disks_without_file_cache": 1})):
            for number, text in enumerate(queries):
                text = re.sub(r"\bhits\b", f"c_{policy}", text)
                drop_caches()
                cold = measured(text, **params)
                hot = [measured(text, **params) for _ in range(REPS)]
                log_of = finished([cold, *hot])
                best = min(hot, key=lambda i: log_of[i][0])
                out.row(shape, name, number, float(log_of[cold][0]), float(log_of[best][0]), log_of[cold][2]["RadosReadRequests"], log_of[best][2]["RadosReadRequests"])
            log("cache", shape, name)
    query("DROP TABLE c_rados SYNC")
    query("DROP TABLE c_rados_cache SYNC")


# Many objects


def pool_objects():
    pools = json.loads(subprocess.run(["ceph", "df", "-f", "json"], check=True, stdout=subprocess.PIPE).stdout)["pools"]
    return [next(p["stats"]["objects"] for p in pools if p["name"] == name) for name in ("clickhouse-data", "clickhouse-meta")]


def fill():
    """INSERTS inserts of 1000 wide parts with about 100 objects each."""
    out = Table("fill", "inserts", "parts", "seconds", "data_objects", "meta_objects", "omap_bytes", "metadata_bytes")
    count = int(E("INSERTS", "104"))
    columns = ", ".join(f"c{i} UInt8 DEFAULT k + {i}" for i in range(48))
    query("DROP TABLE IF EXISTS many SYNC")
    query(f"CREATE TABLE many (p UInt32, k UInt64, {columns}) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k "
          f"SETTINGS storage_policy = 'rados', {WIDE}, {ONLY_OPTIMIZE}, max_parts_in_total = 1000000, auto_statistics_types = ''")
    begin = time.time()
    parallel(8, lambda i: query(f"INSERT INTO many (p, k) SELECT {i * 1000} + number % 1000, number FROM numbers(2000)", max_partitions_per_insert_block=0, max_insert_threads=1),
             range(count))
    elapsed = time.time() - begin
    sizes = physical_omap()
    out.row(count, part_sum("many")[0], elapsed, *pool_objects(), *sizes)
    log("fill", elapsed, pool_objects())


def gc_state(*columns):
    return rows(f"SELECT {', '.join(columns)} FROM system.scmt_gc")[0]


SCAN = ("orphan_scans_finished", "orphan_objects_scanned", "orphan_scan_ms", "orphan_candidates", "orphan_objects_unattributed", "errors", "latched")


def scan():
    """A whole scan in one round, by the number of threads and the size of a slice."""
    out = Table("scan", "threads", "objects_per_slice", "rep", "data_objects", "meta_objects", *SCAN, "round_ms")
    for rep in range(1, int(E("SCAN_REPS", "2")) + 1):
        for variant in E("VARIANTS", "1:10000 4:10000 8:10000 16:10000 4:100000 4:1000").split():
            threads, per_slice = variant.split(":")
            os.environ["GC"] = f"interval_ms=0 orphan_scan_interval_ms=1 orphan_scan_objects_per_round=1000000000 orphan_scan_threads={threads} orphan_scan_objects_per_slice={per_slice}"
            restart()
            query("SELECT count() FROM many")
            drop_osd_cache()
            query("SYSTEM SCMT GC")
            out.row(threads, per_slice, rep, *pool_objects(), *gc_state(*SCAN, "round_ms"))
            log("scan", variant, gc_state(*SCAN))


def scan_background():
    """The scan as the background rounds do it with the default settings, for at most LIMIT seconds."""
    out = Table("scan_background", "label", "seconds", "rounds", "objects_scanned", "finished")
    # A scan is due at once; the scans before this one were finished a moment ago.
    os.environ["GC"] = "orphan_scan_interval_ms=1"
    restart()
    begin, rounds, scanned, seen, done = time.time(), 0, 0, None, 0
    while not done and time.time() - begin < int(E("LIMIT", "1800")):
        line = subprocess.run(f"grep -c 'GC round' {RUN}/log/server.log", shell=True, stdout=subprocess.PIPE, text=True).stdout.strip()
        state = gc_state("last_round", "generation", "orphan_objects_scanned", "orphan_scans_finished", "round_ms")
        if (line, state) != seen and state[2] not in ("\\N",):
            if seen is None or seen[1] != state:
                rounds, scanned, done = rounds + 1, scanned + int(state[2]), int(state[3])
            seen = (line, state)
        time.sleep(0.05)
    out.row(E("LABEL", "new"), time.time() - begin, rounds, scanned, done)


def scan_load():
    """Latency of inserts and of cold reads with and without a scan at the same time."""
    out = Table("scan_load", "threads", "scan", "operation", "operations", "p50_ms", "p95_ms", "scan_ms")
    for threads in E("THREADS", "4 16").split():
        os.environ["GC"] = f"interval_ms=0 orphan_scan_interval_ms=1 orphan_scan_objects_per_round=1000000000 orphan_scan_threads={threads}"
        restart()
        query("SELECT count() FROM many")
        create_hits("w", LAYOUTS["scmt_compact"][1], extra=ONLY_OPTIMIZE)
        insert_part("w", 0, 1_000_000)
        for scanning in (0, 1):
            thread = threading.Thread(target=lambda: query("SYSTEM SCMT GC"))
            if scanning:
                thread.start()
            ids = collections.defaultdict(list)
            begin, part = time.time(), 200
            while time.time() - begin < 40:
                ids["insert"].append(insert_part("w", part, 5000))
                part += 1
                query("SYSTEM DROP MARK CACHE")
                ids["read"].append(measured("SELECT Title, count() FROM w WHERE CounterID = 62 GROUP BY Title ORDER BY count() DESC LIMIT 10 SETTINGS max_threads = 4"))
            if scanning:
                overlap = thread.is_alive()
                thread.join()
                if not overlap:
                    log("the scan ended before the load")
            log_of = finished(ids["insert"] + ids["read"])
            for operation, found in ids.items():
                times = sorted(log_of[i][0] for i in found)
                out.row(threads, scanning, operation, len(times), float(times[len(times) // 2]), float(times[len(times) * 95 // 100]), gc_state("orphan_scan_ms")[0] if scanning else 0)
    query("DROP TABLE w SYNC")


def load_parts():
    """PARTS small parts of hits: what they add to the omap of the OSD, and how long a server with cold caches loads them."""
    out = Table("load_parts", "label", "parts", "insert_s", "omap_bytes_per_part", "metadata_bytes_per_part", "rep", "load_s", "read_requests", "metadata_requests")
    parts = int(E("PARTS", "5000"))
    create_hits("l", LAYOUTS["scmt_compact"][1], extra=f"{ONLY_OPTIMIZE}, parts_to_throw_insert = 1000000, parts_to_delay_insert = 1000000")
    before, begin = physical_omap(), time.time()
    parallel(8, lambda p: insert_part("l", p, 1000), range(parts))
    elapsed = time.time() - begin
    added = [(a - b) / parts for a, b in zip(physical_omap(), before)]
    for rep in range(1, REPS + 1):
        stop()
        drop_osd_cache()
        spawn()
        begin = time.time()
        if part_sum("l")[0] != parts:
            query("SELECT count() FROM l")
        if int(query("SELECT count() FROM l")) != parts * 1000:
            raise RuntimeError("wrong table")
        out.row(E("LABEL", "new"), parts, elapsed, *added, rep, time.time() - begin, *events("RadosReadRequests", "RadosMetadataRequests"))
    query("DROP TABLE l SYNC")


def buffers():
    """Reads of a few columns from compact parts of ROWS rows, by the size of the read buffer."""
    out = Table("buffers", "layout", "part_rows", "buffer", "query", "cold_ms", "hot_ms", "read_requests", "read_bytes")
    size = int(E("ROWS", "50000"))
    for name in E("ONLY", "scmt_compact scmt_wide").split():
        create_hits("b", LAYOUTS[name][1], extra=ONLY_OPTIMIZE)
        for p in range(10):
            insert_part("b", p, size)
        for buffer in [int(x) for x in E("BUFFERS", "1048576 262144 65536 16384").split()]:
            for read, text in READS.items():
                cold, hot = [], []
                for _ in range(REPS):
                    drop_caches()
                    cold.append(measured(text.format("b"), max_read_buffer_size_remote_fs=buffer))
                    hot.append(measured(text.format("b"), max_read_buffer_size_remote_fs=buffer))
                log_of = finished(cold + hot)
                out.row(name, size, buffer, read, float(median(log_of[i][0] for i in cold)), float(median(log_of[i][0] for i in hot)),
                        median(log_of[i][2]["RadosReadRequests"] for i in cold), median(log_of[i][2]["RadosReadBytes"] for i in cold))
    query("DROP TABLE b SYNC")

PHASES = {name: f for name, f in globals().items() if name in
          "start spawn restart stop env source layout buffers omap manifests ingest cache fill scan scan_background scan_load load_parts".split()}


def main():
    os.makedirs(OUT, exist_ok=True)
    set_delay()
    for phase in sys.argv[1:]:
        log("phase", phase)
        PHASES[phase]()


if __name__ == "__main__":
    main()
