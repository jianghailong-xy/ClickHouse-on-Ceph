"""Generate `keeper-bench` request logs (replay mode) for the catalog protocol.

Each request is one `multi` with the operation list of design/clickhouse-on-ceph-protocol.md,
written as `TabSeparated` rows and converted to Parquet by `clickhouse local`, so that the column
types are the ones `keeper-bench` reads. Node data sizes are those of design section 6.
"""

import hashlib
import os
import subprocess
import uuid

CREATE, REMOVE, SET, CHECK, MULTI, CHECK_ABSENT = 1, 2, 5, 13, 14, 501

ROOT = "/clickhouse/scmt"
NODE = "node-1"
PARTITIONS = 32

# Data sizes in bytes (design section 6; section 5.3 for the log record).
BLOBSET = 250
PART = 150
REF = 150
DEDUP = 100
LOG = 500
READER = 200
METADATA = 4096

LOCAL_CONFIG = os.path.join(os.path.dirname(os.path.abspath(__file__)), "local.xml")

STRUCTURE = (
    "hostname String, request_event_time DateTime64(6), thread_id UInt64, session_id Int64, xid Int64,"
    " has_watch UInt8, op_num Int32, path String, data String, is_ephemeral UInt8, is_sequential UInt8,"
    " response_event_time DateTime64(6), error Nullable(Int32), requests_size UInt64, version Nullable(Int64)"
)


def uid(kind, i):
    return str(uuid.UUID(bytes=hashlib.md5(f"{kind}{i}".encode()).digest()))


def table_path(t):
    return f"{ROOT}/tables/{uid('table', t)}"


def data(n):
    return "x" * n


def create(path, size=0, seq=False):
    return (CREATE, path, data(size), seq)


def set_(path, size=0):
    return (SET, path, data(size), False)


def remove(path):
    return (REMOVE, path, "", False)


def check(path):
    return (CHECK, path, "", False)


def check_absent(path):
    return (CHECK_ABSENT, path, "", False)


class Log:
    def __init__(self, binary, path):
        self.process = subprocess.Popen(
            [binary, "local", "--config-file", LOCAL_CONFIG, "--input-format", "TSV", "--structure", STRUCTURE,
             "--query", f"INSERT INTO FUNCTION file('{path}', 'Parquet') SELECT * FROM table"
             " SETTINGS engine_file_truncate_on_insert = 1, max_threads = 1, max_insert_threads = 1"],
            stdin=subprocess.PIPE, text=True)
        self.requests = 0
        self.operations = 0

    def _row(self, session, op, path, value, seq, size):
        self.process.stdin.write(
            f"h\t2026-01-01 00:00:00\t0\t{session}\t0\t0\t{op}\t{path}\t{value}\t0\t{int(seq)}"
            f"\t2026-01-01 00:00:00\t0\t{size}\t\\N\n")

    def multi(self, session, ops):
        self._row(session, MULTI, "", "", False, len(ops))
        for op, path, value, seq in ops:
            self._row(session, op, path, value, seq, 0)
        self.requests += 1
        self.operations += len(ops)

    def single(self, session, request):
        op, path, value, seq = request
        self._row(session, op, path, value, seq, 0)
        self.requests += 1
        self.operations += 1

    def close(self):
        self.process.stdin.close()
        if self.process.wait() != 0:
            raise RuntimeError("clickhouse local failed")


def table_nodes(log, t):
    """The persistent nodes of one table (protocol section 4.1)."""
    p = table_path(t)
    ops = [create(p, 8), create(p + "/metadata", METADATA)]
    for name in ("layout_version", "mutation_fence", "table_fence", "bucket_map"):
        ops.append(create(f"{p}/{name}", 8))
    ops += [create(p + "/log"), create(p + "/snapshot", 100), create(p + "/gc_horizon", 16)]
    for name in ("parts", "fences", "patch_fences", "dedup", "readers", "ops", "merges", "merges/queue", "leaders"):
        ops.append(create(f"{p}/{name}"))
    ops += [create(f"{p}/dedup/p{q}") for q in range(PARTITIONS)]
    log.multi(0, ops)


def base(log, tables):
    for path in ("/clickhouse", ROOT, ROOT + "/tables", ROOT + "/blobsets", ROOT + "/nodes",
                 f"{ROOT}/nodes/{NODE}", f"{ROOT}/nodes/{NODE}/attempts"):
        log.single(0, create(path))
    for t in range(tables):
        table_nodes(log, t)


def insert(log, session, i, tables):
    """`M-INTENT` (3 operations) and `M-INSERT` of one part with one deduplication hash (9 operations)."""
    t = i % tables
    p = table_path(t)
    b, u, q = uid("blobset", i), uid("part", i), (i // tables) % PARTITIONS
    attempt = f"{ROOT}/nodes/{NODE}/attempts/{b}"
    blob = f"{ROOT}/blobsets/{b}"
    log.multi(session, [create(blob, BLOBSET), create(blob + "/refs"), create(attempt, 40)])
    log.multi(session, [
        set_(blob, BLOBSET),
        remove(attempt),
        check(f"{p}/dedup/p{q}"),  # `create-if-absent` in the protocol; replay cannot express it
        create(f"{p}/dedup/p{q}/{hashlib.md5(u.encode()).hexdigest()}", DEDUP),
        check(p + "/layout_version"),
        create(f"{p}/parts/{u}", PART),
        create(f"{blob}/refs/{u}", REF),
        create(p + "/log/entry-", LOG, seq=True),
        create(p + "/log/entry-", LOG, seq=True),
    ])


def log_delete(log, parts, tables, batch=100):
    """`M-LOG-DELETE`: remove every log entry written for parts [0, parts)."""
    for t in range(tables):
        count = 2 * len(range(t, parts, tables))
        for start in range(0, count, batch):
            log.multi(t % 16, [remove(f"{table_path(t)}/log/entry-{s:010d}")
                               for s in range(start, min(start + batch, count))])


def readers(log, nodes, tables):
    """Stand-ins for `T/readers/<r>` of `nodes` query nodes: persistent, because a replay session ends."""
    for n in range(nodes):
        for start in range(0, tables, 100):
            log.multi(n % 16, [create(f"{table_path(t)}/readers/{uid('reader', n)}", READER)
                               for t in range(start, min(start + 100, tables))])


def attach(log, k, rep, existing):
    """`M-OP-COMMIT-ATTACH` of `k` parts into table 0, one `multi` (protocol section 9.4).

    The new parts reference the blobsets of the `existing` populated parts, repeating them if `k` is larger."""
    p = table_path(0)
    o = f"{p}/ops/{uid('op', f'{k}-{rep}')}"
    log.single(0, create(o, 300))
    ops = [set_(o, 300), check(p + "/layout_version"), check_absent(p + "/fences/p0"), check(p + "/table_fence")]
    for j in range(k):
        u = uid("attached", f"{k}-{rep}-{j}")
        ops += [create(f"{p}/parts/{u}", PART), create(f"{ROOT}/blobsets/{uid('blobset', j % existing)}/refs/{u}", REF)]
    ops += [create(p + "/log/entry-", LOG, seq=True) for _ in range(k + 1)]
    log.multi(0, ops)
    return len(ops)
