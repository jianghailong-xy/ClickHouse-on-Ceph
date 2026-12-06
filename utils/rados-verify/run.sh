#!/usr/bin/env bash
# P1R.4: runs the librados verification harness against the single-host Ceph cluster of P1R.2.
#
#   utils/rados-verify/run.sh <build dir> [container name]
#
# The container (default p1r4-ceph) runs `clickhouse/ceph-single-host` (ci/docker/integration/ceph), the Reef
# cluster of the integration tests, for example:
#
#   docker run -d --name p1r4-ceph --hostname ceph1 --cpus=2 --memory=2500m \
#       -e CEPH_RGW_PORT=0 -v "$PWD/tmp/p1r4/ceph-export:/export" clickhouse/ceph-single-host:latest
#
# The harness binary links against nothing but libc and libdl, so it is copied into the container and runs
# against the cluster's own Reef librados. It creates and removes only objects with the "p1r4/" prefix and
# the quota pool below, which is deleted afterwards.
set -euo pipefail

BUILD_DIR="$1"
CONTAINER="${2:-p1r4-ceph}"
QUOTA_POOL="p1r4-quota"

docker exec "$CONTAINER" ceph osd pool create "$QUOTA_POOL" 8 8
docker exec "$CONTAINER" ceph osd pool set-quota "$QUOTA_POOL" max_bytes 1048576

cleanup()
{
    docker exec "$CONTAINER" ceph osd pool delete "$QUOTA_POOL" "$QUOTA_POOL" --yes-i-really-really-mean-it >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker cp "$BUILD_DIR/utils/rados-verify/rados_verify" "$CONTAINER":/tmp/rados_verify
docker exec "$CONTAINER" /tmp/rados_verify /etc/ceph/ceph.conf clickhouse-data clickhouse-meta "$QUOTA_POOL"
