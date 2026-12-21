#!/usr/bin/env bash
# Tags: rados, no-fasttest
# rados: needs the Ceph cluster of the optional `rados` configuration (`tests/config/install.sh --rados`,
# `clickhouse-test --rados`, ci/jobs/scripts/functional_tests/setup_ceph.sh) and a glibc build with ENABLE_RADOS.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

CEPH_CONF_DIR="${CEPH_EXPORT_DIR:-/etc/ceph}"
TENANT="${CLICKHOUSE_DATABASE}_unreferenced"
WORK="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_rados_unreferenced"
rm -rf "$WORK"
mkdir -p "$WORK/root"
config="$WORK/config.xml"
cat > "$config" <<XML
<clickhouse>
    <path>$WORK/root/</path>
    <logger>
        <console>0</console>
        <log>$WORK/disks.log</log>
        <level>information</level>
    </logger>
    <storage_configuration>
        <disks>
            <rados_unreferenced>
                <type>object_storage</type>
                <object_storage_type>rados</object_storage_type>
                <metadata_type>local</metadata_type>
                <ceph_conf>$CEPH_CONF_DIR/ceph.conf</ceph_conf>
                <client_name>client.clickhouse-query</client_name>
                <keyring>$CEPH_CONF_DIR/ceph.client.clickhouse-query.keyring</keyring>
                <data_pool>clickhouse-data</data_pool>
                <namespace_prefix>stateless</namespace_prefix>
                <tenant>$TENANT</tenant>
                <stripe_size>1000</stripe_size>
                <op_timeout_ms>30000</op_timeout_ms>
            </rados_unreferenced>
        </disks>
    </storage_configuration>
</clickhouse>
XML

function disks()
{
    $CLICKHOUSE_BINARY disks -C "$config" --disk rados_unreferenced --query "$1"
}

metadata="$WORK/root/disks/rados_unreferenced"
function rados_cli()
{
    if command -v ceph-mon > /dev/null; then
        rados -c "$CEPH_CONF_DIR/ceph.conf" -k "$CEPH_CONF_DIR/ceph.client.admin.keyring" -p clickhouse-data -N "stateless/$TENANT" "$@"
    else
        docker exec "${CEPH_CONTAINER_NAME:-clickhouse-stateless-ceph}" \
            rados -c /export/ceph.conf -k /export/ceph.client.admin.keyring -p clickhouse-data -N "stateless/$TENANT" "$@"
    fi
}

# Keep a hidden, nested file and an orphaned striped file in the same namespace.
disks "mkdir .hidden"
head -c 3500 /dev/zero > "$WORK/data"
disks "write .hidden/live" < "$WORK/data"
disks "write orphan" < "$WORK/data"
live=$(disks "list-objects --file .hidden/live")
orphan=$(disks "list-objects --file orphan")

function cleanup()
{
    if [ -f "$WORK/orphan.metadata" ]; then
        mv "$WORK/orphan.metadata" "$metadata/orphan"
    fi
    disks "remove orphan"
    disks "remove .hidden/live"
    disks "remove --recursive .hidden"
    rm -rf "$WORK"
}
trap cleanup EXIT

# Every stripe is referenced, and the namespace layout record is excluded.
disks "list-unreferenced-objects" > "$WORK/actual"
test ! -s "$WORK/actual"
echo "no unreferenced objects"

# Simulate a failed write with physical objects but without committed local metadata.
mv "$metadata/orphan" "$WORK/orphan.metadata"
printf '%s\n' "$orphan" "$orphan.1" "$orphan.2" "$orphan.3" | sort > "$WORK/expected"
disks "list-unreferenced-objects" | sort > "$WORK/actual"
diff -u "$WORK/expected" "$WORK/actual"
echo "unreferenced head and stripes"

# A failed write can leave stripes without a head. A live object with a missing
# head still references its stripes according to the local metadata.
rados_cli rm "$orphan"
rados_cli rm "$live"
printf '%s\n' "$orphan.1" "$orphan.2" "$orphan.3" | sort > "$WORK/expected"
disks "list-unreferenced-objects" | sort > "$WORK/actual"
diff -u "$WORK/expected" "$WORK/actual"
echo "unreferenced stripes without a head"
