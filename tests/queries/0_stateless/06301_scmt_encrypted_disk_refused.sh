#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
#
# P1.23: encrypted object-storage disks are rejected both when creating a `SharedCatalogMergeTree` table
# (directly or above a `cache` disk) and when `CatalogNode` GC resolves a blobset's disk (`BAD_ARGUMENTS`,
# leaving the blobset record and backing object files intact).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_enc"
blob_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_enc_blobs/"
blob_path2="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_enc_blobs2/"
# Inside of the directory of the custom disks: an encrypted disk checks the path of the metadata too, whose default is in the data directory of the server.
metadata_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_enc_metadata/"
metadata_path2="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_enc_metadata2/"
gc_blob_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_enc_gc_blobs/"
isolated_root="/clickhouse/scmt_enc_refused_${CLICKHOUSE_TEST_UNIQUE_NAME}"
# Every `clickhouse-local` has the same all-zero server UUID: under the default `/clickhouse/sessions`, concurrent tests
# would share one session node, and those that create it at the same time fail with `Node exists`.
sessions_root="/clickhouse/scmt_test_sessions_${CLICKHOUSE_TEST_UNIQUE_NAME}"

keeper_host=$($CLICKHOUSE_CLIENT -q "SELECT host FROM system.zookeeper_connection WHERE name = 'default'")
keeper_port=$($CLICKHOUSE_CLIENT -q "SELECT port FROM system.zookeeper_connection WHERE name = 'default'")
keeper_identity=""
env -u CLICKHOUSE_KEEPER_IDENTITY ${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port" -q "ls '/clickhouse'" 2>&1 | grep -q "Not authenticated" && keeper_identity="clickhouse:withauth"
keeper_client=(${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port")
[ -n "$keeper_identity" ] && keeper_client+=(--identity "$keeper_identity")
identity_xml=""
[ -n "$keeper_identity" ] && identity_xml="<identity>${keeper_identity}</identity>"

cleanup()
{
    "${keeper_client[@]}" -q "rmr '${isolated_root}'" >/dev/null 2>&1 || true
    "${keeper_client[@]}" -q "rmr '${sessions_root}'" >/dev/null 2>&1 || true
    rm -rf "$work_dir" "$blob_path" "$blob_path2" "$metadata_path" "$metadata_path2" "$gc_blob_path"
}
trap cleanup EXIT

rm -rf "$work_dir" "$blob_path" "$blob_path2" "$metadata_path" "$metadata_path2" "$gc_blob_path"
mkdir -p "$work_dir/node1" "$work_dir/node2" "$gc_blob_path"

enc_disk="${CLICKHOUSE_TEST_UNIQUE_NAME}_enc_disk"
raw_disk="${CLICKHOUSE_TEST_UNIQUE_NAME}_raw_disk"
cache_disk="${CLICKHOUSE_TEST_UNIQUE_NAME}_cache_disk"
enc_disk2="${CLICKHOUSE_TEST_UNIQUE_NAME}_enc_disk2"
raw_disk2="${CLICKHOUSE_TEST_UNIQUE_NAME}_raw_disk2"
cache_path="${CLICKHOUSE_TEST_UNIQUE_NAME}_enc_cache/"

out1=$($CLICKHOUSE_CLIENT -q "
    CREATE TABLE scmt_enc (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS disk = disk(name = '${enc_disk}', type = 'encrypted', key = '1234567812345678',
        disk = disk(name = '${raw_disk}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', metadata_path = '${metadata_path}', path = '${blob_path}'))
" 2>&1 || true)
echo "$out1" | grep -q "SUPPORT_IS_DISABLED" && echo "create_encrypted_refused=1" || echo "create_encrypted_refused=0 ($out1)"

out2=$($CLICKHOUSE_CLIENT -q "
    CREATE TABLE scmt_enc_cached (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS disk = disk(name = '${enc_disk2}', type = 'encrypted', key = '1234567812345678',
        disk = disk(name = '${cache_disk}', type = 'cache', path = '${cache_path}', max_size = '16Mi', max_file_segment_size = '4Mi',
            disk = disk(name = '${raw_disk2}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', metadata_path = '${metadata_path2}', path = '${blob_path2}')))
" 2>&1 || true)
echo "$out2" | grep -q "SUPPORT_IS_DISABLED" && echo "create_cached_encrypted_refused=1" || echo "create_cached_encrypted_refused=0 ($out2)"

cat > "$work_dir/node1/config.xml" <<EOF
<clickhouse>
    <zookeeper>
        <node>
            <host>${keeper_host}</host>
            <port>${keeper_port}</port>
        </node>
        ${identity_xml}
        <sessions_path>${sessions_root}</sessions_path>
    </zookeeper>
    <shared_catalog>
        <root>${isolated_root}</root>
        <node_id>${CLICKHOUSE_TEST_UNIQUE_NAME}-node1</node_id>
        <gc_leader_eligible>0</gc_leader_eligible>
    </shared_catalog>
    <custom_local_disks_base_directory>${CLICKHOUSE_DISKS_FILES}</custom_local_disks_base_directory>
    <storage_configuration>
        <disks>
            <scmt_enc_gc_disk>
                <type>local_blob_storage</type>
                <path>${gc_blob_path}</path>
            </scmt_enc_gc_disk>
        </disks>
    </storage_configuration>
</clickhouse>
EOF

cat > "$work_dir/node2/config.xml" <<EOF
<clickhouse>
    <logger>
        <level>warning</level>
        <console>1</console>
    </logger>
    <zookeeper>
        <node>
            <host>${keeper_host}</host>
            <port>${keeper_port}</port>
        </node>
        ${identity_xml}
        <sessions_path>${sessions_root}</sessions_path>
    </zookeeper>
    <shared_catalog>
        <root>${isolated_root}</root>
        <node_id>${CLICKHOUSE_TEST_UNIQUE_NAME}-node2</node_id>
        <gc_leader_eligible>1</gc_leader_eligible>
        <gc>
            <interval_ms>0</interval_ms>
            <old_parts_lifetime_ms>0</old_parts_lifetime_ms>
        </gc>
    </shared_catalog>
    <custom_local_disks_base_directory>${CLICKHOUSE_DISKS_FILES}</custom_local_disks_base_directory>
    <storage_configuration>
        <disks>
            <scmt_enc_gc_raw>
                <type>local_blob_storage</type>
                <path>${gc_blob_path}</path>
            </scmt_enc_gc_raw>
            <scmt_enc_gc_disk>
                <type>encrypted</type>
                <disk>scmt_enc_gc_raw</disk>
                <key>1234567812345678</key>
            </scmt_enc_gc_disk>
        </disks>
    </storage_configuration>
</clickhouse>
EOF

${CLICKHOUSE_BINARY} local --config-file "$work_dir/node1/config.xml" --path "$work_dir/node1/data" -q "
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'scmt_enc_gc_disk';
    INSERT INTO d.t SETTINGS async_insert = 0, insert_keeper_fault_injection_probability = 0 SELECT number FROM numbers(10);
    TRUNCATE TABLE d.t;
"

blobsets_before=$("${keeper_client[@]}" -q "ls '${isolated_root}/blobsets'" | wc -w)
# GC keeps its state and the records of what it deleted in the meta store.
files_before=$(find "$gc_blob_path" -type f ! -path "*/scmt/meta/gc_state/*" ! -path "*/scmt/meta/tombstones/*" ! -path "*/scmt/meta/orphans/*" | wc -l)
if [ "$blobsets_before" -lt 1 ] || [ "$files_before" -lt 1 ]; then
    echo "setup_failed blobsets_before=${blobsets_before} files_before=${files_before}"
    exit 1
fi

${CLICKHOUSE_BINARY} local --config-file "$work_dir/node2/config.xml" --path "$work_dir/node2/data" \
    --logger.level=error --logger.console=1 \
    -q "SYSTEM SCMT GC" > "$work_dir/gc.log" 2>&1 || true

grep -q "is not an unencrypted object storage" "$work_dir/gc.log" && echo "gc_encrypted_error_logged=1" || {
    echo "gc_encrypted_error_logged=0"
    cat "$work_dir/gc.log"
}

blobsets_after=$("${keeper_client[@]}" -q "ls '${isolated_root}/blobsets'" | wc -w)
files_after=$(find "$gc_blob_path" -type f ! -path "*/scmt/meta/gc_state/*" ! -path "*/scmt/meta/tombstones/*" ! -path "*/scmt/meta/orphans/*" | wc -l)
[ "$blobsets_after" -eq "$blobsets_before" ] && echo "gc_blobset_kept=1" || echo "gc_blobset_kept=0 (${blobsets_before} -> ${blobsets_after})"
[ "$files_after" -eq "$files_before" ] && echo "gc_files_preserved=1" || echo "gc_files_preserved=0 (${files_before} -> ${files_after})"
