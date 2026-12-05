#!/usr/bin/env bash
# Starts the single-host Ceph cluster of `ci/docker/integration/ceph/start_ceph.sh` for a stateless test run with
# the optional `rados` configuration (`tests/config/install.sh --rados`, plan item P1R.2), and waits until it serves
# reads and writes.
#
# The cluster listens on 127.0.0.1 with ports outside Ceph's defaults, so that it does not collide with a Ceph cluster
# of the host: monitor 13300, OSD and manager 16800-16899, RADOS Gateway 18080 (`tests/config/config.d/rados.xml`
# names the gateway). The client files (`ceph.conf`, keyrings) go to CEPH_EXPORT_DIR, by default /etc/ceph, where
# librados looks for them.
#
# If the Ceph daemons are installed (`ceph-mon`), they run here, as root; otherwise the `clickhouse/ceph-single-host`
# image runs in Docker on the host network.
#
# Usage: setup_ceph.sh [log file]    (default ./ci/tmp/ceph.log)
# Stop: setup_ceph.sh --stop

set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd -P)"
CONTAINER_NAME="${CEPH_CONTAINER_NAME:-clickhouse-stateless-ceph}"
IMAGE="${CEPH_IMAGE:-clickhouse/ceph-single-host:${DOCKER_CEPH_TAG:-latest}}"
EXPORT_DIR="${CEPH_EXPORT_DIR:-/etc/ceph}"
TIMEOUT="${CEPH_START_TIMEOUT:-300}"

export CEPH_BIND_ADDR=127.0.0.1
export CEPH_MON_PORT=13300
export CEPH_OSD_PORTS=16800-16899
export CEPH_RGW_PORT=18080

if [ "${1:-}" = "--stop" ]; then
    if command -v ceph-mon > /dev/null; then
        pkill -f "start_ceph.sh" || true
    else
        docker rm -f "$CONTAINER_NAME" > /dev/null 2>&1 || true
    fi
    exit 0
fi

LOG="${1:-./ci/tmp/ceph.log}"
mkdir -p "$(dirname "$LOG")" "$EXPORT_DIR"
# Never overwrite the configuration of another Ceph cluster, such as one of the host: `start_ceph.sh` marks its own.
if [ -f "$EXPORT_DIR/ceph.conf" ] && [ ! -f "$EXPORT_DIR/.clickhouse-test-cluster" ]; then
    echo "$EXPORT_DIR/ceph.conf belongs to another Ceph cluster; set CEPH_EXPORT_DIR to another directory" >&2
    exit 1
fi
rm -f "$EXPORT_DIR/ready"

if command -v ceph-mon > /dev/null; then
    echo "Starting the Ceph daemons of this machine, log $LOG"
    CEPH_EXPORT_DIR="$EXPORT_DIR" setsid "$REPO_DIR/ci/docker/integration/ceph/start_ceph.sh" > "$LOG" 2>&1 &
    pid=$!
    is_running() { kill -0 "$pid" 2> /dev/null; }
else
    echo "Starting $IMAGE in Docker as $CONTAINER_NAME, log $LOG"
    docker rm -f "$CONTAINER_NAME" > /dev/null 2>&1 || true
    docker run -d --name "$CONTAINER_NAME" --network host \
        -e CEPH_BIND_ADDR -e CEPH_MON_PORT -e CEPH_OSD_PORTS -e CEPH_RGW_PORT \
        -v "$(cd "$EXPORT_DIR" && pwd -P):/export" "$IMAGE" > /dev/null
    (docker logs -f "$CONTAINER_NAME" > "$LOG" 2>&1 &)
    is_running() { [ "$(docker inspect --format '{{.State.Running}}' "$CONTAINER_NAME" 2> /dev/null)" = "true" ]; }
fi

deadline=$((SECONDS + TIMEOUT))
until [ -f "$EXPORT_DIR/ready" ]; do
    if ! is_running; then
        echo "Ceph exited before it was ready, see $LOG" >&2
        tail -n 30 "$LOG" >&2
        exit 1
    fi
    if [ $SECONDS -ge $deadline ]; then
        echo "Ceph was not ready after ${TIMEOUT}s, see $LOG" >&2
        tail -n 30 "$LOG" >&2
        exit 1
    fi
    sleep 1
done
echo "Ceph is ready after ${SECONDS}s: $(grep '^mon_host' "$EXPORT_DIR/ceph.conf"), gateway at 127.0.0.1:$CEPH_RGW_PORT"
