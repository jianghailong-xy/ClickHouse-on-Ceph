#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./object_storage_conformance.lib
. "$CUR_DIR"/object_storage_conformance.lib

# The object storage conformance suite (plan item P1R.9) on `local_blob_storage`, in a directory of its own.
CONFORMANCE_STORAGE="
                <object_storage_type>local_blob_storage</object_storage_type>
                <path>$CONFORMANCE_WORK/blobs/</path>"

# Every file in the directory of the storage.
function conformance_storage_objects()
{
    find "$CONFORMANCE_WORK/blobs" -type f
}

run_object_storage_conformance
