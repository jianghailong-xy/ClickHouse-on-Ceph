#!/usr/bin/env bash
# Tags: rados, no-fasttest
# rados: needs the Ceph cluster of the optional `rados` configuration (`tests/config/install.sh --rados`,
# `clickhouse-test --rados`, ci/jobs/scripts/functional_tests/setup_ceph.sh) and a glibc build with ENABLE_RADOS.
#
# P3.1: `CHECK TABLE` of a `SharedCatalogMergeTree` table on a `rados` disk. A missing, truncated or changed object is a failed part. An
# access that Ceph refuses or interrupts, or a disk that is not the one of the part, is an exception and says nothing about the data.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06367_scmt_local_catalog.lib
. "$CUR_DIR"/06367_scmt_local_catalog.lib
# shellcheck source=./scmt_rados_node.lib
. "$CUR_DIR"/scmt_rados_node.lib

# A user of its own, whose capabilities the test changes.
cephx_user="${CLICKHOUSE_TEST_UNIQUE_NAME}"
keyring="$node_dir/keyring"
all_blobs="allow rwx pool=clickhouse-data"

function cleanup()
{
    ceph_cli auth rm "client.${cephx_user}" > /dev/null 2>&1
    drop_rados_catalog
}
trap cleanup EXIT

ceph_cli auth get-or-create "client.${cephx_user}" mon 'allow r' osd "${all_blobs}, allow rwx pool=clickhouse-meta" > "$keyring" 2> /dev/null
rados_config ""

# A blob of one file has 40 KB in stripes of 4 KB.
node "CREATE DATABASE d ENGINE = Atomic; CREATE TABLE d.t (p UInt8, k UInt64 CODEC(NONE)) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS ${disk_definition}, min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, max_bytes_to_merge_at_max_space_in_pool = 1,
        replace_long_file_name_to_hash = 0"
declare -a manifest_of blob_of
for p in 1 2 3 4 5 6 7; do
    before=$(manifests)
    node "INSERT INTO d.t SELECT $p, number FROM numbers(5000)"
    manifest_of[p]=$(comm -13 <(echo "$before") <(manifests))
    blob_of[p]=$(manifest_files "${manifest_of[p]}" | awk -F'\t' '$2 == "k.bin" { print $3 }')
done

# The error code of the exception, or the results of the check.
# Which request Ceph refuses first is not fixed: the read of a manifest or a request for a blob, which are in different pools.
function check_fails()
{
    local single_value
    for single_value in 0 1; do
        [ -z "$2" ] || client_addresses > "$node_dir/known_addresses"
        node "$2 CHECK TABLE d.t SETTINGS check_query_single_value_result = ${single_value}" 2>&1 | grep -oE '^blocklisting|^blocklist failed.*|^[01]$|^[0-9]+_[0-9_]+\s[01]|\([A-Z_]+\)|'"$1" \
            | sed -E 's/^RADOS [a-z ]+ of$/RADOS request refused/' | sort -u
    done
}

echo "-- healthy"
node "CHECK TABLE d.t SETTINGS check_query_single_value_result = 1"

echo "-- Ceph refuses the reads of the blobs"
ceph_cli auth caps "client.${cephx_user}" mon 'allow r' osd "allow r pool=clickhouse-data object_prefix .ch, allow rwx pool=clickhouse-meta" > /dev/null 2>&1
check_fails 'Operation not permitted' ""
ceph_cli auth caps "client.${cephx_user}" mon 'allow r' osd "${all_blobs}, allow rwx pool=clickhouse-meta" > /dev/null 2>&1
node "CHECK TABLE d.t SETTINGS check_query_single_value_result = 1"

echo "-- Ceph puts the client on its blocklist"
# The addresses of the processes that Ceph has a session with.
function client_addresses()
{
    ceph_cli tell 'mon.*' sessions --format json 2> /dev/null < /dev/null \
        | grep -oE '"entity_name":"client.'"${cephx_user}"'","addrs":\{"addrvec":\[\{"type":"[a-z0-9]+","addr":"[^"]+","nonce":[0-9]+' \
        | sed -E 's|.*"addr":"([^"]+)","nonce":([0-9]+)|\1/\2|' | sort -u
}
# The query that runs before the check puts this process on the list: it finds the address by the user, which only this test has.
mkdir -p "$node_dir/data/user_scripts"
cat > "$node_dir/data/user_scripts/blocklist.sh" <<SCRIPT
#!/usr/bin/env bash
$(declare -p ceph_exec admin)
$(declare -f ceph_cli client_addresses)
cephx_user=${cephx_user}
# Ceph may still know the sessions of the processes before this one: wait for an address that it did not know before.
addresses=""
while [ -z "\$(comm -13 "$node_dir/known_addresses" <(echo "\$addresses"))" ]; do
    [ \$SECONDS -lt 50 ] || { echo "blocklist failed: the monitor has no session of this process"; exit 0; }
    addresses=\$(client_addresses)
done
for address in \$addresses; do
    ceph_cli osd blocklist add "\$address" 600 2>&1 < /dev/null | grep -qE '^blocklisting' || { echo "blocklist failed: \$address"; exit 0; }
done
# A placement group refuses the client once it has applied the epoch of the OSD map that has the entry. The OSD has received
# the map before that (\`newest_map\` of its status), so each placement group is asked.
epoch=\$(ceph_cli osd dump --format json 2> /dev/null < /dev/null | grep -oE '"epoch":[0-9]+' | head -n 1 | grep -oE '[0-9]+')
function behind()
{
    local applied
    applied=\$(ceph_cli tell "\$1" query --format json 2> /dev/null < /dev/null | grep -oE '"epoch": *[0-9]+' | head -n 1 | grep -oE '[0-9]+')
    [ "\${applied:-0}" -ge "\$epoch" ] || echo "\$1"
}
pgs=\$(for pool in clickhouse-data clickhouse-meta; do
    ceph_cli pg ls-by-pool "\$pool" --format json 2> /dev/null < /dev/null | grep -oE '"pgid":"[0-9a-f.]+"' | cut -d'"' -f4
done)
[ -n "\$epoch" ] && [ -n "\$pgs" ] || { echo "blocklist failed: no state of the cluster"; exit 0; }
while [ -n "\$pgs" ]; do
    [ \$SECONDS -lt 100 ] || { echo "blocklist failed: placement groups without the OSD map \$epoch:" \$pgs; exit 0; }
    pgs=\$(for pg in \$pgs; do behind "\$pg" & done; wait)
done
echo blocklisting
SCRIPT
chmod +x "$node_dir/data/user_scripts/blocklist.sh"
check_fails 'RADOS [a-z ]+ of' "SELECT count() FROM d.t; SELECT * FROM executable('blocklist.sh', 'TabSeparated', 'result String', SETTINGS max_command_execution_time = 120, command_read_timeout = 120000);"
node "CHECK TABLE d.t SETTINGS check_query_single_value_result = 1"

echo "-- the disk has another data pool than the one the parts were written to"
data_pool=clickhouse-meta
rados_config ""
check_fails 'is not the one that the part was written to' ""
data_pool=clickhouse-data
rados_config ""
node "CHECK TABLE d.t SETTINGS check_query_single_value_result = 1"

echo "-- damaged objects"
rados_cli data rm "${blob_of[2]}"
rados_cli data rm "${blob_of[3]}.5"
rados_cli data truncate "${blob_of[4]}.5" 100
head -c 4096 /dev/zero | rados_cli data put "${blob_of[5]}.5" -
echo "a read of the part with the missing stripe: $(node "SELECT sum(k) FROM d.t WHERE p = 3" 2>&1 | grep -o 'SCMT_BLOB_MISSING' | sort -u)"
rados_cli meta rm "${manifest_of[6]}"
rados_cli meta setomapval "${manifest_of[7]}" s/count.txt I4999
node "CHECK TABLE d.t SETTINGS check_query_single_value_result = 0" \
    | awk -F'\t' '{split($1, name, "_"); print "partition " name[1] ": " ($2 ? "passed" : "failed") (index($3, "does not exist in the object storage") ? ", missing blob" : "")}' | sort
node "CHECK TABLE d.t SETTINGS check_query_single_value_result = 1"
