#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `clickhouse disks --query` exits with 0 when its commands succeed, and with the error code of the last failed
# command otherwise, so that a script can tell that a command failed. The interactive mode only reports errors.

TESTDIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_disks_exit_code"
rm -rf "$TESTDIR"
mkdir -p "$TESTDIR/disk"
trap 'rm -rf "$TESTDIR"' EXIT
cat > "$TESTDIR/config.xml" <<XML
<clickhouse>
    <path>$TESTDIR/disk/</path>
</clickhouse>
XML

function disks()
{
    clickhouse-disks -C "$TESTDIR/config.xml" --query "$1"
}

echo "-- success"
printf "abc" | disks "write f"; echo "write: $?"
disks "read f"; echo "read: $?"
disks "mkdir d; list ."; echo "two commands: $?"

echo "-- failure"
# FILE_DOESNT_EXIST (107).
disks "read missing" 2>&1 | grep -o "FILE_DOESNT_EXIST"; echo "read of a missing file: ${PIPESTATUS[0]}"
# BAD_ARGUMENTS (36): a directory without --recursive, and an unknown option.
disks "remove d" 2>&1 | grep -o "Is a directory"; echo "remove of a directory: ${PIPESTATUS[0]}"
disks "read --no-such-option f" > /dev/null 2>&1; echo "unknown option: $?"
# An unknown command.
disks "no-such-command" > /dev/null 2>&1; echo "unknown command: $?"

echo "-- a failed command among others"
# The commands after the failed one still run; the exit code tells that one of them failed.
disks "read missing; read f" 2> /dev/null; echo "failure, then success: $?"
disks "read f; remove d" 2> /dev/null; echo "success, then failure: $?"
disks "remove d; read missing" 2> /dev/null; echo "two failures, the code of the last: $?"
disks "list ." ; echo "nothing changed: $?"

echo "-- interactive mode"
printf "read missing\nread f\n" | clickhouse-disks -C "$TESTDIR/config.xml" --test-mode 2>&1 | grep -c "^Error: "; echo "errors only: ${PIPESTATUS[1]}"
