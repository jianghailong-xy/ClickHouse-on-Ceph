#!/usr/bin/env bash
# Tags: rados, no-fasttest
# rados: needs the Ceph cluster of the optional `rados` configuration (`tests/config/install.sh --rados`,
# `clickhouse-test --rados`, ci/jobs/scripts/functional_tests/setup_ceph.sh) and a glibc build with ENABLE_RADOS.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./catalog_meta_store_conformance.lib
. "$CUR_DIR"/catalog_meta_store_conformance.lib

# The layout of the catalog meta store in the meta pool (plan item P1R.14; design/clickhouse-on-ceph.md section 5.15), as the `rados` tool
# sees it: a map is the omap of one object, a monotonic value changes only with an atomic comparison, and the snapshots of a
# table have an index.
CEPH_CONF_DIR="${CEPH_EXPORT_DIR:-/etc/ceph}"
TENANT="${CLICKHOUSE_DATABASE}_${RANDOM}_meta_store"
META_STORE_STORAGE="
                <object_storage_type>rados</object_storage_type>
                <ceph_conf>$CEPH_CONF_DIR/ceph.conf</ceph_conf>
                <client_name>client.clickhouse-query</client_name>
                <keyring>$CEPH_CONF_DIR/ceph.client.clickhouse-query.keyring</keyring>
                <data_pool>clickhouse-data</data_pool>
                <meta_pool>clickhouse-meta</meta_pool>
                <namespace_prefix>stateless</namespace_prefix>
                <tenant>$TENANT</tenant>
                <op_timeout_ms>30000</op_timeout_ms>"

meta_store_config

function rados_cli()
{
    if command -v ceph-mon > /dev/null; then
        rados -c "$CEPH_CONF_DIR/ceph.conf" -k "$CEPH_CONF_DIR/ceph.client.admin.keyring" -p clickhouse-meta -N "stateless/$TENANT" "$@"
    else
        docker exec "${CEPH_CONTAINER_NAME:-clickhouse-stateless-ceph}" \
            rados -c /export/ceph.conf -k /export/ceph.client.admin.keyring -p clickhouse-meta -N "stateless/$TENANT" "$@"
    fi
}

echo "a journal is one object, whatever number of writers it has"
printf 'blob1\troot\n' | meta_store map-append journals/b
printf 'blob2\troot\n' | meta_store map-append journals/b
rados_cli ls
rados_cli listomapvals journals/b | grep -v '^$'

echo "more entries than one request returns"
seq -f '%06g' 1 5000 | sed 's/$/\troot/' > "$META_STORE_WORK/entries"
meta_store map-append journals/large < "$META_STORE_WORK/entries"
echo "written: $(rados_cli listomapkeys journals/large | wc -l)"
meta_store map-read journals/large | cmp - "$META_STORE_WORK/entries" && echo "read: same"

echo "a map with entries is created once"
printf 'h\theader\na/1\tpart\n' | meta_store map-create snapshots/t/10-1/all
printf 'h\tother\n' | meta_store map-create snapshots/t/10-1/all
meta_store map-read snapshots/t/10-1/all

echo "the index of the snapshots of a table"
printf 'x' | meta_store put snapshots/t/10-1/root.bin
rados_cli listomapkeys snapshots/t
# An object without an entry, which only a former leader leaves behind after the purge: a listing of all snapshots finds it.
rados_cli rmomapkey snapshots/t 10-1/root.bin
echo "of the table: $(meta_store list snapshots/t)"
meta_store list snapshots | sort
echo "by pages:" "$(meta_store list snapshots --page-size 1 | sort | tr '\n' ' ')"

echo "a generation"
meta_store raise gc_state/g --value 99
rados_cli listomapvals gc_state/g | grep -v '^$'
meta_store raise gc_state/g --value 100
meta_store raise gc_state/g --value 99
meta_store monotonic gc_state/g
# 9 is above 10 as text without the leading zeros.
for i in {1..12}; do
    meta_store raise gc_state/g --value "$((i * 90))" &
done
wait
meta_store monotonic gc_state/g
rados_cli setomapval gc_state/g value 1081
echo "a damaged value: exit code $(meta_store monotonic gc_state/g > /dev/null 2>&1; echo $?)"

echo "a disk without a meta pool"
cp "$META_STORE_WORK/config.xml" "$META_STORE_WORK/with_pool.xml"
sed -i '/<meta_pool>/d' "$META_STORE_WORK/config.xml"
meta_store list journals 2>&1 | grep -o 'has no `meta_pool`' | head -1
cp "$META_STORE_WORK/with_pool.xml" "$META_STORE_WORK/config.xml"
# `readonly` is a setting of the object storage, `read_only` of the disk.
for i in readonly read_only; do
    sed "s|<object_storage_type>rados</object_storage_type>|&<$i>1</$i>|" "$META_STORE_WORK/with_pool.xml" > "$META_STORE_WORK/config.xml"
    echo "a disk with $i"
    printf 'x' | meta_store put manifests/m 2>&1 | grep -o 'TABLE_IS_READ_ONLY' | head -1
    echo "journals: $(meta_store list journals | wc -l), manifests: $(meta_store list manifests | wc -l)"
done
cp "$META_STORE_WORK/with_pool.xml" "$META_STORE_WORK/config.xml"

for i in journals snapshots; do
    meta_store remove-directory "$i"
done
rados_cli rm gc_state/g
echo "left: $(rados_cli ls | wc -l)"
rm -rf "$META_STORE_WORK"
