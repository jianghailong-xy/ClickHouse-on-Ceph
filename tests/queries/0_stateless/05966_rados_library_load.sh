#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test build does not enable the `rados` disk.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# In a glibc build with the `rados` disk (`USE_RADOS`) the real server binary must load `librados` and report its
# version; in every other build `RadosAPI` must refuse with `SUPPORT_IS_DISABLED`.
# A glibc `USE_RADOS` build without `librados.so.2` installed fails with `CANNOT_DLOPEN`, which fails this test.
enabled=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.build_options WHERE name = 'USE_RADOS'")

if [ "$enabled" = "1" ]
then
    $CLICKHOUSE_CLIENT -q "SELECT match(radosLibraryVersion(), '^[0-9]+\.[0-9]+\.[0-9]+$')" | sed 's/^1$/OK/'
else
    $CLICKHOUSE_CLIENT -q "SELECT radosLibraryVersion()" 2>&1 | grep -q 'SUPPORT_IS_DISABLED' && echo OK
fi
