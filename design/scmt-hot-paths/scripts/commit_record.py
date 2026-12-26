#!/usr/bin/env python3
"""Latency of INSERT into SharedCatalogMergeTree with and without a commit record in the meta store.
commit_record.py <clickhouse> <workdir> <out.tsv> [rounds]. One server with an embedded Keeper; the modes alternate in random order.
Needs a binary with `results/2026-12-26-gcp-commit-record/measurement.patch`, MinIO in build/env/bin/minio, and the Ceph of
`ci/jobs/scripts/functional_tests/setup_ceph.sh`. Run it from the root of the repository."""
import os, random, shutil, subprocess, sys, time

CH, W, OUT = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), sys.argv[3]
ROUNDS = int(sys.argv[4]) if len(sys.argv) > 4 else 4
REPO = os.getcwd()
PORT = 19401
shutil.rmtree(W, ignore_errors=True)
for d in ("etc/config.d", "data", "log", "tmp", "minio/test"):
    os.makedirs(f"{W}/{d}")
minio = subprocess.Popen([f"{REPO}/build/env/bin/minio", "server", "--address", "127.0.0.1:19411", f"{W}/minio"],
    env={**os.environ, "MINIO_ROOT_USER": "clickhouse", "MINIO_ROOT_PASSWORD": "clickhouse"}, stdout=open(f"{W}/log/minio.log", "w"), stderr=subprocess.STDOUT)
disk = lambda name, url, key, secret: f"""<{name}><type>s3</type><metadata_type>local</metadata_type><endpoint>{url}</endpoint>
<access_key_id>{key}</access_key_id><secret_access_key>{secret}</secret_access_key></{name}>"""
open(f"{W}/etc/config.xml", "w").write(open(f"{REPO}/programs/server/config.xml").read().replace("/var/lib/clickhouse/", f"{W}/data/"))
shutil.copy(f"{REPO}/programs/server/users.xml", f"{W}/etc/users.xml")
open(f"{W}/etc/config.d/bench.xml", "w").write(f"""<clickhouse>
<logger><level>information</level><log>{W}/log/server.log</log><errorlog>{W}/log/server.err.log</errorlog><console>0</console></logger>
<tcp_port>{PORT}</tcp_port><http_port>19402</http_port><interserver_http_port>19403</interserver_http_port>
<mysql_port remove="1"/><postgresql_port remove="1"/><tcp_with_proxy_port remove="1"/>
<path>{W}/data/</path><tmp_path>{W}/tmp/</tmp_path><max_server_memory_usage>8000000000</max_server_memory_usage>
<memory_worker_use_cgroup>0</memory_worker_use_cgroup>
<storage_configuration><disks>{disk("minio", "http://127.0.0.1:19411/test/scmt/", "clickhouse", "clickhouse")}
{disk("rgw", "http://127.0.0.1:18080/clickhouse/scmt/", "clickhouse", "clickhouse_ceph_secret")}</disks></storage_configuration>
<query_log replace="1"><database>system</database><table>query_log</table><flush_interval_milliseconds>500</flush_interval_milliseconds></query_log>
<zookeeper><node><host>127.0.0.1</host><port>19404</port></node></zookeeper>
<shared_catalog><gc><interval_ms>0</interval_ms></gc></shared_catalog>
<keeper_server><tcp_port>19404</tcp_port><server_id>1</server_id><log_storage_path>{W}/data/klog</log_storage_path><snapshot_storage_path>{W}/data/ksnap</snapshot_storage_path>
<raft_configuration><server><id>1</id><hostname>127.0.0.1</hostname><port>19405</port></server></raft_configuration></keeper_server>
</clickhouse>""")
server = subprocess.Popen([CH, "server", "--config-file", f"{W}/etc/config.xml", "--", "--listen_host=127.0.0.1"], cwd=f"{W}/data",
    stdout=open(f"{W}/log/stdout.log", "w"), stderr=subprocess.STDOUT)
def q(sql, check=True):
    r = subprocess.run([CH, "client", "--port", str(PORT), "-q", sql], capture_output=True, text=True)
    if check and r.returncode:
        raise Exception(sql + "\n" + r.stderr[-2000:])
    return r.stdout if r.returncode == 0 else None
try:
    end = time.time() + 60
    while q("SELECT 1", False) is None:
        assert server.poll() is None and time.time() < end, "the server did not start"
        time.sleep(0.3)
    MODES = ["m0", "m1", "m2", "m3"]
    for d in ("minio", "rgw"):
        for m in MODES:
            q(f"CREATE TABLE ins_{d}_{m} (k UInt64, v UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k "
              f"SETTINGS disk = '{d}', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1, parts_to_delay_insert = 1000000, parts_to_throw_insert = 1000000")
    seq = 0
    out = open(OUT, "w")
    print("disk", "clients", "mode", "round", "load", "query_us", "marker_us", sep="\t", file=out)
    n = 0
    def run(clients, tables, r):
        """One stream of inserts into `tables`, one per query."""
        global seq, n
        n += 1
        qs = "".join(f"INSERT INTO {t} (k, v) VALUES ({seq + i}, {i})\n" for i, t in enumerate(tables))
        seq += len(tables)
        prefix = f"b{n}-"
        p = subprocess.run([CH, "benchmark", "--port", str(PORT), "--concurrency", str(clients), "--iterations", str(len(tables)), "--delay", "0",
            "--query_id_prefix", prefix, "--async_insert", "0"], input=qs, capture_output=True, text=True)
        assert p.returncode == 0, p.stderr[-2000:]
        if r:
            runs.append((prefix, clients, len(tables), r, open("/proc/loadavg").read().split()[0]))
    runs = []
    for d in ("minio", "rgw"):
        # One client: every mode in one shuffled stream, so that a slow moment of the host hits all of them alike.
        for r in range(ROUNDS + 1):
            tables = [f"ins_{d}_{m}" for m in MODES for _ in range(5 if r == 0 else 50)]
            random.shuffle(tables)
            run(1, tables, r)
        # Several clients: one table per batch, because the inserts into one table wait for one log applier.
        for clients, count in ((4, 40), (16, 96)):
            for r in range(ROUNDS + 1):
                for m in random.sample(MODES, len(MODES)):
                    run(clients, [f"ins_{d}_{m}"] * count, r)
    q("SYSTEM FLUSH LOGS query_log")
    for prefix, clients, count, r, load in runs:
        rows = q(f"SELECT extract(query, 'ins_([a-z]+)_'), extract(query, '_(m[0-9]) '), dateDiff('us', query_start_time_microseconds, event_time_microseconds), "
                 f"ProfileEvents['SharedCatalogMarkerMicroseconds'], type FROM system.query_log WHERE startsWith(query_id, '{prefix}') AND type != 'QueryStart'").split("\n")[:-1]
        assert len(rows) == count and all(x.endswith("QueryFinish") for x in rows), (prefix, len(rows), rows[:3])
        for x in rows:
            d, m, us, marker, _ = x.split("\t")
            print(d, clients, m, r, load, us, marker, sep="\t", file=out)
    out.close()
    print(q("SELECT name, value FROM system.build_options WHERE name IN ('GIT_HASH', 'BUILD_TYPE')"))
finally:
    server.terminate(); server.wait(60); minio.terminate(); minio.wait(20)
