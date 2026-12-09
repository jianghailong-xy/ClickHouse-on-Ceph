#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `remove -r` of `clickhouse disks` (`DiskObjectStorage::removeSharedRecursiveWithLimit`) on `plain_rewritable` removes
# directories with virtual ancestors (no `prefix.path` of their own), such as those of `mkdir --parents` or of a move to
# a missing parent. A virtual directory disappears with its last subdirectory, so the removal of the directory itself
# must not fail, whether it is in the same batch as its subdirectory (the default limit) or in a later one (a limit of
# one path per batch).

TESTDIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_plain_rewritable_remove"
rm -rf "$TESTDIR"
mkdir -p "$TESTDIR/default_limit" "$TESTDIR/limit_1"
trap 'rm -rf "$TESTDIR"' EXIT
cat > "$TESTDIR/config.xml" <<XML
<clickhouse>
    <path>$TESTDIR/root/</path>
    <storage_configuration>
        <disks>
            <default_limit>
                <type>object_storage</type>
                <object_storage_type>local</object_storage_type>
                <metadata_type>plain_rewritable</metadata_type>
                <path>$TESTDIR/default_limit/</path>
            </default_limit>
            <limit_1>
                <type>object_storage</type>
                <object_storage_type>local</object_storage_type>
                <metadata_type>plain_rewritable</metadata_type>
                <path>$TESTDIR/limit_1/</path>
                <remove_shared_recursive_file_limit>1</remove_shared_recursive_file_limit>
            </limit_1>
        </disks>
    </storage_configuration>
</clickhouse>
XML

function disks()
{
    clickhouse-disks -C "$TESTDIR/config.xml" --disk "$disk" --query "$1"
}

for disk in default_limit limit_1; do
    echo "# $disk"
    disks "mkdir --parents a/b/c"
    printf "x" | disks "write a/b/c/f"
    disks "remove -r a"; echo "remove -r of virtual ancestors: $?"
    disks "mkdir --parents m/src"
    disks "write m/src/f" < /dev/null
    disks "cd m; move src x/y/z"
    disks "list --recursive m"
    disks "remove -r m"; echo "remove -r after a move to a missing parent: $?"
    # Real and virtual directories side by side: `r` and `r/real` are real, `r/v` is virtual.
    disks "mkdir r; mkdir r/real; mkdir --parents r/v/w"
    disks "remove -r r"; echo "remove -r of a mixed tree: $?"
    echo "left: $(disks "list ." | wc -l)"
    disks "remove -r missing" 2>&1 | grep -o "doesn't exist"
done
