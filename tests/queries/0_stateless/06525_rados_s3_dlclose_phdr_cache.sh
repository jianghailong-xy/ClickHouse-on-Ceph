#!/usr/bin/env bash
# Tags: rados, no-fasttest
# rados: needs a glibc build with ENABLE_RADOS and `librados.so.2` installed.
#
# Regression test for S3 and `rados` coexistence in `USE_RADOS` builds (design/clickhouse-on-ceph.md section 4.2):
# `S3::ClientFactory` initializes `aws-c-common`, which loads `libnuma.so.1` via `dlopen` and calls `dlclose` at
# shutdown. Unloading `libnuma.so.1` would unmap program headers cached by `updatePHDRCache` and fault the unwinder
# or LeakSanitizer, while keeping `dlclose` a no-op requires refreshing `phdr_cache` at exit when `libnuma.so.1` is
# loaded after `RadosAPI::refreshLoadedObjects`. Exercise both initialization orders in `clickhouse-local`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_LOCAL --multiquery -q "
    CREATE TABLE t_s3 (x UInt64) ENGINE = S3('http://127.0.0.1:1/bucket/key.csv', 'CSV');
    SELECT match(radosLibraryVersion(), '^[0-9]+\.[0-9]+\.[0-9]+$');
"

$CLICKHOUSE_LOCAL --multiquery -q "
    SELECT match(radosLibraryVersion(), '^[0-9]+\.[0-9]+\.[0-9]+$');
    CREATE TABLE t_s3 (x UInt64) ENGINE = S3('http://127.0.0.1:1/bucket/key.csv', 'CSV');
"
