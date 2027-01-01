#!/usr/bin/env bash
# Tags: rados, no-fasttest
# rados: needs the Ceph cluster of the optional `rados` configuration (`tests/config/install.sh --rados`,
# `clickhouse-test --rados`, ci/jobs/scripts/functional_tests/setup_ceph.sh) and a glibc build with ENABLE_RADOS.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The test is about the disk, which also other engines use: the tables are `MergeTree` ones also where the test runner
# replaces the engine in the statements. The disks here have no `meta_pool`, which `SharedCatalogMergeTree` needs.
TABLE_ENGINE="MergeTree"

# A server with the `filesystem_isolation` of the default configuration (`best_effort`, programs/server/config.xml) and
# a `rados` disk, without any `filesystem_isolation_paths`: the isolation keeps visible what the disk needs after it
# (librados and its plugins, loaded with `dlopen`; the Ceph configuration and the keyrings), so the disk works.

CEPH_CONF_DIR="${CEPH_EXPORT_DIR:-/etc/ceph}"
work="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_rados_isolation"
# In a directory that nothing else of the configuration names.
gc_dir="${work}_gc"
rm -rf "$work" "$gc_dir"
mkdir -p "$work" "$gc_dir"
cp "$CEPH_CONF_DIR/ceph.client.clickhouse-gc.keyring" "$gc_dir/gc.keyring"

pid=""
function cleanup()
{
    if [ -n "$pid" ]; then
        kill "$pid" 2>/dev/null
        wait "$pid" 2>/dev/null
    fi
    rm -rf "$work" "$gc_dir"
}
trap cleanup EXIT

cat > "$work/config.xml" <<EOF
<clickhouse>
    <logger>
        <level>information</level>
        <log>$work/server.log</log>
        <errorlog>$work/server.err.log</errorlog>
        <console>0</console>
    </logger>
    <listen_host>127.0.0.1</listen_host>
    <tcp_port>0</tcp_port>
    <path>$work/data/</path>
    <tmp_path>$work/data/tmp/</tmp_path>
    <user_files_path>$work/data/user_files/</user_files_path>
    <filesystem_isolation>best_effort</filesystem_isolation>
    <storage_configuration>
        <disks>
            <rados>
                <type>object_storage</type>
                <object_storage_type>rados</object_storage_type>
                <metadata_type>local</metadata_type>
                <ceph_conf>$CEPH_CONF_DIR/ceph.conf</ceph_conf>
                <client_name>client.clickhouse-query</client_name>
                <keyring>$CEPH_CONF_DIR/ceph.client.clickhouse-query.keyring</keyring>
                <gc_client_name>client.clickhouse-gc</gc_client_name>
                <gc_keyring>$(realpath "$gc_dir")/gc.keyring</gc_keyring>
                <data_pool>clickhouse-data</data_pool>
                <namespace_prefix>stateless</namespace_prefix>
            </rados>
        </disks>
        <policies>
            <rados>
                <volumes>
                    <main>
                        <disk>rados</disk>
                    </main>
                </volumes>
            </rados>
        </policies>
    </storage_configuration>
    <users>
        <default>
            <password></password>
            <profile>default</profile>
            <quota>default</quota>
            <networks><ip>127.0.0.1</ip></networks>
        </default>
    </users>
    <profiles><default/></profiles>
    <quotas><default/></quotas>
</clickhouse>
EOF

# The isolation keeps the working directory visible, so it must not be a parent of the directory with the keyring.
work=$(realpath "$work")
(cd "$work" && exec $CLICKHOUSE_BINARY server --config-file="$work/config.xml" > "$work/stdout.log" 2>&1) &
pid=$!

port=""
for _ in {1..1200}; do
    port=$(grep -oE 'Listening for native protocol \(tcp\): 127\.0\.0\.1:[0-9]+' "$work/server.log" 2>/dev/null | head -n1 | grep -oE '[0-9]+$')
    [ -n "$port" ] && break
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.1
done

if [ -z "$port" ]; then
    echo "The server did not start"
    grep -m1 -oE 'Code: [0-9]+\. DB::Exception: [^/]*' "$work/server.err.log" | sed 's/ *$//'
    exit 1
fi

for _ in {1..100}; do
    $CLICKHOUSE_CLIENT_BINARY --host 127.0.0.1 --port "$port" -q "SELECT 1" >/dev/null 2>&1 && break
    sleep 0.1
done

# A container can forbid the namespaces, as the default AppArmor profile of Docker does: then there is nothing to test.
if grep -q 'the filesystem cannot be isolated: ' "$work/server.log"; then
    echo "@@SKIP@@: the filesystem cannot be isolated here"
    exit 0
fi
echo "isolated: $(grep -c 'Isolated the filesystem of this process' "$work/server.log")"
client=($CLICKHOUSE_CLIENT_BINARY --host 127.0.0.1 --port "$port")
"${client[@]}" -q "SELECT name, type, object_storage_type FROM system.disks WHERE name = 'rados'"
"${client[@]}" -q "CREATE TABLE t (n UInt64) ENGINE = $TABLE_ENGINE ORDER BY n SETTINGS storage_policy = 'rados'"
"${client[@]}" -q "INSERT INTO t SELECT number FROM numbers(1000)"
"${client[@]}" -q "SELECT count(), sum(n) FROM t"
"${client[@]}" -q "DROP TABLE t SYNC"
# The root directory of the server: `P3.2` reads the keyring of the garbage collection when the first catalog table is used.
server_pid=$pid
while child=$(pgrep -P "$server_pid" | head -n1) && [ -n "$child" ]; do server_pid=$child; done
test -r "/proc/$server_pid/root$(realpath "$gc_dir")/gc.keyring" && echo "sees the keyring of the garbage collection"
