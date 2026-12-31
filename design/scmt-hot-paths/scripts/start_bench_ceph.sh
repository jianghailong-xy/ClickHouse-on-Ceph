#!/usr/bin/env bash
# Starts a fresh Ceph cluster for the `rados` runs of run_benchmarks.sh, as root, on a machine that has the Ceph daemons installed: one
# monitor, one manager and one BlueStore OSD without replication (setup_ceph.sh), with the data in $CEPH_DIR on the file system of a fast disk.
#
# Usage: start_bench_ceph.sh <results directory>
#   CEPH_DIR       new directory for the data of the daemons; it must not exist
#   CEPH_OSD_SIZE  size of the BlueStore block file [100G]
#   PG_NUM         placement groups of the data pool and of the meta pool [32]
set -euo pipefail

REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
OUT=$1
CEPH_DIR=${CEPH_DIR:?}
PG_NUM=${PG_NUM:-32}

if [[ -e "$CEPH_DIR" ]]; then
    echo "$CEPH_DIR exists: name a new directory" >&2
    exit 1
fi
if pgrep -x 'ceph-mon|ceph-mgr|ceph-osd|radosgw' > /dev/null || mountpoint -q /var/lib/ceph; then
    echo "A Ceph cluster is running here, or /var/lib/ceph is mounted" >&2
    exit 1
fi
mkdir -p "$CEPH_DIR/lib" /var/lib/ceph "$OUT"
mount --bind "$CEPH_DIR/lib" /var/lib/ceph
# start_ceph.sh expects a fresh container: outside one, the bootstrap files of an earlier start are still there.
rm -f /tmp/monmap /tmp/ceph.mon.keyring
CEPH_MEMORY_LIMITED=0 CEPH_OSD_SIZE=${CEPH_OSD_SIZE:-100G} "$REPO/ci/jobs/scripts/functional_tests/setup_ceph.sh" "$OUT/ceph.log"
for pool in clickhouse-data clickhouse-meta; do
    ceph osd pool set "$pool" pg_num "$PG_NUM"
    ceph osd pool set "$pool" pgp_num "$PG_NUM"
done
until ceph pg stat | grep -qE "^[0-9]+ pgs: [0-9]+ active\+clean;"; do sleep 1; done
{ ceph versions; ceph -s; ceph osd pool ls detail; } | tee "$OUT/ceph.txt"
