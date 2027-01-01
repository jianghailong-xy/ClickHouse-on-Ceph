#!/usr/bin/env bash
# Tags: rados, no-fasttest
# rados: needs the Ceph cluster of the optional `rados` configuration (`tests/config/install.sh --rados`,
# `clickhouse-test --rados`, ci/jobs/scripts/functional_tests/setup_ceph.sh) and a glibc build with ENABLE_RADOS.
# no-fasttest: the container of the fast test does not allow the namespaces of the isolation.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The test is about the disk, which also other engines use: the tables are `MergeTree` ones also where the test runner
# replaces the engine in the statements. The disks here have no `meta_pool`, which `SharedCatalogMergeTree` needs.
TABLE_ENGINE="MergeTree"

# A `rados` disk defined in a query (`disk(...)`) on a server with the `filesystem_isolation` of the default
# configuration (`best_effort`, programs/server/config.xml) and no `rados` disk in its configuration: the isolation does
# not know the disk, so neither librados nor the Ceph files are visible, and the disk says so in one exception naming
# `filesystem_isolation_paths`, rather than failing with `CANNOT_DLOPEN` (design/clickhouse-on-ceph.md section 4.2).
# With the paths it asks for, the disk works; a `ceph_conf` outside of them is still reported.

CEPH_CONF_DIR="${CEPH_EXPORT_DIR:-/etc/ceph}"
work="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_rados_query_disk_isolation"
# Outside of every path of the server: invisible to it once it is isolated.
hidden="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_rados_query_disk_hidden"
rm -rf "$work" "$hidden"
mkdir -p "$work" "$hidden"
cp "$CEPH_CONF_DIR/ceph.conf" "$hidden/ceph.conf"

pid=""
port=""
function stop_server()
{
    if [ -n "$pid" ]; then
        kill "$pid" 2>/dev/null
        wait "$pid" 2>/dev/null
        pid=""
    fi
}
function cleanup()
{
    stop_server
    rm -rf "$work" "$hidden"
}
trap cleanup EXIT

# Starts a server in `$work/$1` with the `filesystem_isolation_paths` elements given in `$2`.
function start_server()
{
    local dir="$work/$1"
    mkdir -p "$dir"
    cat > "$dir/config.xml" <<EOF
<clickhouse>
    <logger>
        <level>information</level>
        <log>$dir/server.log</log>
        <errorlog>$dir/server.err.log</errorlog>
        <console>0</console>
    </logger>
    <listen_host>127.0.0.1</listen_host>
    <tcp_port>0</tcp_port>
    <path>$dir/data/</path>
    <tmp_path>$dir/data/tmp/</tmp_path>
    <user_files_path>$dir/data/user_files/</user_files_path>
    <filesystem_isolation>best_effort</filesystem_isolation>
    <filesystem_isolation_paths>$2</filesystem_isolation_paths>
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

    $CLICKHOUSE_BINARY server --config-file="$dir/config.xml" > "$dir/stdout.log" 2>&1 &
    pid=$!

    port=""
    for _ in {1..1200}; do
        port=$(grep -oE 'Listening for native protocol \(tcp\): 127\.0\.0\.1:[0-9]+' "$dir/server.log" 2>/dev/null | head -n1 | grep -oE '[0-9]+$')
        [ -n "$port" ] && break
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.1
    done

    if [ -z "$port" ]; then
        echo "The server did not start"
        grep -m1 -oE 'Code: [0-9]+\. DB::Exception: [^/]*' "$dir/server.err.log" | sed 's/ *$//'
        exit 1
    fi

    for _ in {1..100}; do
        $CLICKHOUSE_CLIENT_BINARY --host 127.0.0.1 --port "$port" -q "SELECT 1" >/dev/null 2>&1 && break
        sleep 0.1
    done
    # A container can forbid the namespaces, as the default AppArmor profile of Docker does: then there is nothing to test.
    if grep -q 'the filesystem cannot be isolated: ' "$dir/server.log"; then
        echo "@@SKIP@@: the filesystem cannot be isolated here"
        exit 0
    fi
    echo "isolated: $(grep -c 'Isolated the filesystem of this process' "$dir/server.log")"
}

function client()
{
    $CLICKHOUSE_CLIENT_BINARY --host 127.0.0.1 --port "$port" "$@"
}

function create_table()
{
    client -q "
        CREATE TABLE $1 (n UInt64) ENGINE = $TABLE_ENGINE ORDER BY n
        SETTINGS disk = disk(
            name = '$1', type = 'object_storage', object_storage_type = 'rados', metadata_type = 'local',
            ceph_conf = '$2', client_name = 'client.clickhouse-query',
            keyring = '$CEPH_CONF_DIR/ceph.client.clickhouse-query.keyring', data_pool = 'clickhouse-data',
            namespace_prefix = 'stateless', tenant = '${CLICKHOUSE_DATABASE}_isolation'
        )" 2>&1
}

function contains()
{
    if [[ "$1" == *"$2"* ]]; then echo 1; else echo 0; fi
}

echo "no paths"
start_server no_paths ""
error=$(create_table t_no_paths "$CEPH_CONF_DIR/ceph.conf")
echo "INVALID_CONFIG_PARAMETER: $(contains "$error" "(INVALID_CONFIG_PARAMETER)")"
echo "CANNOT_DLOPEN: $(contains "$error" "CANNOT_DLOPEN")"
echo "names filesystem_isolation_paths: $(contains "$error" '`filesystem_isolation_paths`')"
echo "names the library: $(contains "$error" "Cannot load librados.so.2")"
# The server masks the values of the arguments of `disk(...)` in the message.
echo "names ceph_conf: $(contains "$error" "; \`ceph_conf\` [HIDDEN]; ")"
echo "names the keyring: $(contains "$error" "; the keyring [HIDDEN]. ")"
stop_server

# The paths the exception asks for, as far as they exist here, and the directory of `ceph.conf` and of the keyring.
paths=""
for path in /lib /lib64 /usr/lib /usr/lib64 /usr/local/lib /etc/ld.so.cache "$CEPH_CONF_DIR"; do
    [ -e "$path" ] && paths+="<read_only>$path</read_only>"
done

echo "with the paths"
start_server with_paths "$paths"
error=$(create_table t_hidden_conf "$hidden/ceph.conf")
echo "INVALID_CONFIG_PARAMETER: $(contains "$error" "(INVALID_CONFIG_PARAMETER)")"
echo "only ceph_conf: $(contains "$error" "Not visible: \`ceph_conf\` [HIDDEN]. ")"
create_table t "$CEPH_CONF_DIR/ceph.conf"
client -q "INSERT INTO t SELECT number FROM numbers(1000)"
client -q "SELECT count(), sum(n) FROM t"
client -q "DROP TABLE t SYNC"
