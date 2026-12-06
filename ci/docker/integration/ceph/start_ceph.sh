#!/usr/bin/env bash
# Bootstraps a single-host Ceph cluster for the tests of the `rados` disk (design/clickhouse-on-ceph.md, plan item
# P1R.2): one monitor, one manager, one BlueStore OSD on a sparse file, and optionally one RADOS Gateway. All daemons run
# in the foreground of this one container; the container exits when any of them exits.
#
# It does what `cephadm bootstrap` does for a single host, without cephadm's container orchestration, which cannot
# run inside a compose service. The binaries come from the official `quay.io/ceph/ceph` image (see the Dockerfile).
#
# Clients get their configuration from CEPH_EXPORT_DIR, which is meant to be a volume shared with them:
#   ceph.conf                                  - `mon_host` and the cluster settings,
#   ceph.client.admin.keyring                  - the admin user,
#   ceph.client.clickhouse-query.keyring       - the query/insert role of design section 4.10,
#   ceph.client.clickhouse-gc.keyring          - the GC role of design section 4.10,
#   rgw.env                                    - the RADOS Gateway endpoint and its S3 credentials,
#   ready                                      - written last, when the pools serve reads and writes,
#   .clickhouse-test-cluster                   - marks the directory as written by this script.
#
# Environment (all optional):
#   CEPH_BIND_ADDR     IPv4 address the daemons listen on (default: the address of the container's host name)
#   CEPH_MON_PORT      msgr2 port of the monitor (default 3300)
#   CEPH_OSD_PORTS     port range of the OSD and manager, "min-max" (default 6800-7300)
#   CEPH_OSD_SIZE      size of the sparse BlueStore block file (default 8G)
#   CEPH_RGW_PORT      port of the RADOS Gateway; 0 disables it (default 8080)
#   CEPH_RGW_ACCESS_KEY, CEPH_RGW_SECRET_KEY, CEPH_RGW_BUCKET
#                      S3 user and bucket created in the gateway (defaults clickhouse, clickhouse_ceph_secret, clickhouse)
#   CEPH_DATA_POOL, CEPH_META_POOL
#                      pools of the `rados` disk, design section 4.3 (defaults clickhouse-data, clickhouse-meta)
#   CEPH_EXPORT_DIR    where the client files go (default /export)
#   CEPH_START_TIMEOUT seconds within which the cluster must be ready (default 300)
#   CEPH_MEMORY_LIMITED
#                      1 (default) keeps the OSD caches small for test machines

set -euo pipefail

# The IPv4 address of the host name: a network with IPv6 lists that address as well.
BIND_ADDR="${CEPH_BIND_ADDR:-$(hostname -i | tr ' ' '\n' | grep -m1 -E '^[0-9]+(\.[0-9]+){3}$' || true)}"
MON_PORT="${CEPH_MON_PORT:-3300}"
OSD_PORTS="${CEPH_OSD_PORTS:-6800-7300}"
OSD_SIZE="${CEPH_OSD_SIZE:-8G}"
RGW_PORT="${CEPH_RGW_PORT:-8080}"
RGW_ACCESS_KEY="${CEPH_RGW_ACCESS_KEY:-clickhouse}"
RGW_SECRET_KEY="${CEPH_RGW_SECRET_KEY:-clickhouse_ceph_secret}"
RGW_BUCKET="${CEPH_RGW_BUCKET:-clickhouse}"
DATA_POOL="${CEPH_DATA_POOL:-clickhouse-data}"
META_POOL="${CEPH_META_POOL:-clickhouse-meta}"
EXPORT_DIR="${CEPH_EXPORT_DIR:-/export}"
MEMORY_LIMITED="${CEPH_MEMORY_LIMITED:-1}"
NAME="${CEPH_DAEMON_NAME:-ceph1}"

if [ -z "$BIND_ADDR" ]; then
    echo "start_ceph: cannot determine the address to listen on; set CEPH_BIND_ADDR" >&2
    exit 1
fi

log()
{
    echo "start_ceph: $(date -u '+%Y-%m-%d %H:%M:%S') $*"
}

# Any daemon that exits takes the whole container down, so a broken cluster is never reported as ready.
PIDS=()
cleanup()
{
    for pid in "${PIDS[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
}
trap cleanup EXIT
trap 'exit 143' TERM INT

start_daemon()
{
    "$@" &
    PIDS+=("$!")
}

# Startup, readiness included, must finish within this many seconds.
deadline=$((SECONDS + ${CEPH_START_TIMEOUT:-300}))

# A key that `ceph auth` or `ceph osd new` has just created is not always accepted by the monitor at once: a daemon that
# authenticates with it too early fails with `handle_auth_bad_method` and exits. Wait until the monitor accepts it.
wait_for_key()
{
    local name="$1" keyring="$2"
    until ceph -n "$name" -k "$keyring" --connect-timeout 10 mon stat > /dev/null 2>&1; do
        [ $SECONDS -lt $deadline ] || { log "the monitor did not accept the key of $name"; exit 1; }
        sleep 1
    done
}

FSID=$(uuidgen)
mkdir -p /etc/ceph /var/log/ceph /var/run/ceph "$EXPORT_DIR"
rm -f "$EXPORT_DIR/ready"
# Marks the client files as this script's, so that `setup_ceph.sh` may replace them.
touch "$EXPORT_DIR/.clickhouse-test-cluster"

log "fsid $FSID, monitor $BIND_ADDR:$MON_PORT, OSD ports $OSD_PORTS, gateway port $RGW_PORT"

cat > /etc/ceph/ceph.conf <<EOF
[global]
fsid = $FSID
mon_host = [v2:$BIND_ADDR:$MON_PORT]
public_addr = $BIND_ADDR
ms_bind_msgr1 = false
ms_bind_port_min = ${OSD_PORTS%-*}
ms_bind_port_max = ${OSD_PORTS#*-}
auth_cluster_required = cephx
auth_service_required = cephx
auth_client_required = cephx
auth_allow_insecure_global_id_reclaim = false
# One OSD: every pool has one replica, and placement does not need distinct hosts.
osd_pool_default_size = 1
osd_pool_default_min_size = 1
osd_crush_chooseleaf_type = 0
mon_allow_pool_size_one = true
mon_allow_pool_delete = true
mon_warn_on_pool_no_redundancy = false
# The gateway creates about ten pools; keep the placement group count of the single OSD bounded.
osd_pool_default_pg_autoscale_mode = off
osd_pool_default_pg_num = 8
osd_pool_default_pgp_num = 8
mon_max_pg_per_osd = 1000
# The test machine's disk is shared with everything else; its free space is not this cluster's concern.
mon_data_avail_warn = 1
mon_data_avail_crit = 0
log_to_stderr = false
err_to_stderr = true
log_file = /var/log/ceph/\$cluster-\$name.log

[osd]
osd_objectstore = bluestore
bluestore_block_create = true
bluestore_block_size = $(numfmt --from=iec "$OSD_SIZE")
EOF

if [ "$MEMORY_LIMITED" = "1" ]; then
    cat >> /etc/ceph/ceph.conf <<EOF
osd_memory_target = 939524096
bluestore_cache_autotune = false
bluestore_cache_size = 134217728
EOF
fi

if [ "$RGW_PORT" != "0" ]; then
    cat >> /etc/ceph/ceph.conf <<EOF

[client.rgw.$NAME]
rgw_frontends = beast endpoint=$BIND_ADDR:$RGW_PORT
rgw_thread_pool_size = 64
EOF
fi

log "creating the monitor"
ceph-authtool --create-keyring /tmp/ceph.mon.keyring --gen-key -n mon. --cap mon 'allow *' > /dev/null
ceph-authtool --create-keyring /etc/ceph/ceph.client.admin.keyring --gen-key -n client.admin \
    --cap mon 'allow *' --cap osd 'allow *' --cap mds 'allow *' --cap mgr 'allow *' > /dev/null
ceph-authtool /tmp/ceph.mon.keyring --import-keyring /etc/ceph/ceph.client.admin.keyring > /dev/null
monmaptool --create --addv "$NAME" "[v2:$BIND_ADDR:$MON_PORT]" --fsid "$FSID" /tmp/monmap > /dev/null
mkdir -p "/var/lib/ceph/mon/ceph-$NAME"
ceph-mon --mkfs -i "$NAME" --monmap /tmp/monmap --keyring /tmp/ceph.mon.keyring
start_daemon ceph-mon -f -i "$NAME"

# The monitor answers once it has formed its quorum of one.
ceph --connect-timeout 60 mon stat > /dev/null

log "creating the manager"
mkdir -p "/var/lib/ceph/mgr/ceph-$NAME"
ceph auth get-or-create "mgr.$NAME" mon 'allow profile mgr' osd 'allow *' mds 'allow *' \
    -o "/var/lib/ceph/mgr/ceph-$NAME/keyring"
wait_for_key "mgr.$NAME" "/var/lib/ceph/mgr/ceph-$NAME/keyring"
start_daemon ceph-mgr -f -i "$NAME"

log "creating the OSD"
OSD_UUID=$(uuidgen)
OSD_SECRET=$(ceph-authtool --gen-print-key)
OSD_ID=$(echo "{\"cephx_secret\": \"$OSD_SECRET\"}" | ceph osd new "$OSD_UUID" -i -)
OSD_DIR="/var/lib/ceph/osd/ceph-$OSD_ID"
mkdir -p "$OSD_DIR"
ceph-authtool --create-keyring "$OSD_DIR/keyring" --name "osd.$OSD_ID" --add-key "$OSD_SECRET" > /dev/null
wait_for_key "osd.$OSD_ID" "$OSD_DIR/keyring"
ceph-osd -i "$OSD_ID" --mkfs --osd-uuid "$OSD_UUID"
start_daemon ceph-osd -f -i "$OSD_ID"

log "creating the pools $DATA_POOL and $META_POOL"
for pool in "$DATA_POOL" "$META_POOL"; do
    ceph osd pool create "$pool" 8 8 replicated
    ceph osd pool set "$pool" size 1 --yes-i-really-mean-it
    ceph osd pool application enable "$pool" rados
done

# The roles of design section 4.10. RADOS caps cannot tell writes from deletions, so both have the same caps here;
# the separation is the distinct user. Plan item P1R.11 refines them (per-tenant namespaces).
for role in clickhouse-query clickhouse-gc; do
    ceph auth get-or-create "client.$role" mon 'allow r' \
        osd "allow rwx pool=$DATA_POOL, allow rwx pool=$META_POOL" \
        -o "/etc/ceph/ceph.client.$role.keyring"
done

log "waiting for the OSD and the placement groups"
until [ "$(ceph osd stat -f json | python3 -c 'import json, sys; print(json.load(sys.stdin)["num_up_osds"])')" = "1" ]; do
    [ $SECONDS -lt $deadline ] || { log "the OSD did not come up"; exit 1; }
    sleep 1
done

# A write through the query user proves that the pools are served and the user's caps work.
until echo probe | timeout 30 rados -n client.clickhouse-query -p "$DATA_POOL" put start_ceph_probe - 2>/dev/null; do
    [ $SECONDS -lt $deadline ] || { log "a write to $DATA_POOL did not succeed"; exit 1; }
    sleep 1
done
rados -n client.clickhouse-query -p "$DATA_POOL" rm start_ceph_probe

: > "$EXPORT_DIR/rgw.env"
if [ "$RGW_PORT" != "0" ]; then
    log "creating the RADOS Gateway"
    RGW_DIR="/var/lib/ceph/radosgw/ceph-rgw.$NAME"
    mkdir -p "$RGW_DIR"
    ceph auth get-or-create "client.rgw.$NAME" mon 'allow rw' osd 'allow rwx' -o "$RGW_DIR/keyring"
    wait_for_key "client.rgw.$NAME" "$RGW_DIR/keyring"
    start_daemon radosgw -f -n "client.rgw.$NAME" --keyring "$RGW_DIR/keyring"
    radosgw-admin user create --uid=clickhouse --display-name=ClickHouse \
        --access-key="$RGW_ACCESS_KEY" --secret-key="$RGW_SECRET_KEY" > /dev/null

    RGW_URL="http://$BIND_ADDR:$RGW_PORT"
    until curl -sf -o /dev/null "$RGW_URL"; do
        [ $SECONDS -lt $deadline ] || { log "the gateway did not answer"; exit 1; }
        sleep 1
    done
    # S3 bucket creation needs a request signed with AWS Signature Version 4; the image has neither an S3 client nor a
    # curl that signs correctly (7.76), so it is signed here.
    python3 - "$RGW_URL" "$RGW_BUCKET" "$RGW_ACCESS_KEY" "$RGW_SECRET_KEY" <<'PYTHON'
import datetime, hashlib, hmac, sys, urllib.parse, urllib.request

url, bucket, access_key, secret_key = sys.argv[1:]
host = urllib.parse.urlparse(url).netloc
now = datetime.datetime.now(datetime.timezone.utc)
amz_date, date = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
payload_hash = hashlib.sha256(b"").hexdigest()
signed_headers = "host;x-amz-content-sha256;x-amz-date"
canonical_request = f"PUT\n/{bucket}\n\nhost:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n\n{signed_headers}\n{payload_hash}"
scope = f"{date}/us-east-1/s3/aws4_request"
string_to_sign = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n" + hashlib.sha256(canonical_request.encode()).hexdigest()
key = ("AWS4" + secret_key).encode()
for part in (date, "us-east-1", "s3", "aws4_request"):
    key = hmac.new(key, part.encode(), hashlib.sha256).digest()
signature = hmac.new(key, string_to_sign.encode(), hashlib.sha256).hexdigest()
request = urllib.request.Request(f"{url}/{bucket}", method="PUT", headers={
    "x-amz-date": amz_date,
    "x-amz-content-sha256": payload_hash,
    "Authorization": f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
})
urllib.request.urlopen(request).read()
PYTHON

    cat > "$EXPORT_DIR/rgw.env" <<EOF
CEPH_RGW_URL=$RGW_URL
CEPH_RGW_BUCKET=$RGW_BUCKET
CEPH_RGW_ACCESS_KEY=$RGW_ACCESS_KEY
CEPH_RGW_SECRET_KEY=$RGW_SECRET_KEY
EOF
fi

# Without Docker (`setup_ceph.sh` on a machine with the Ceph daemons) the export directory can be /etc/ceph itself.
if [ ! /etc/ceph -ef "$EXPORT_DIR" ]; then
    cp /etc/ceph/ceph.conf /etc/ceph/ceph.client.*.keyring "$EXPORT_DIR/"
fi
# Clients run as other users (the server of the stateless tests runs as `clickhouse`).
chmod 644 "$EXPORT_DIR"/*
ceph -s
echo "$FSID" > "$EXPORT_DIR/ready"
log "ready"

# Exit, and stop the others, as soon as one daemon exits.
set +e
wait -n "${PIDS[@]}"
status=$?
log "a daemon exited with status $status"
exit "$status"
