#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs S3 (MinIO)

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./object_storage_conformance.lib
. "$CUR_DIR"/object_storage_conformance.lib

# The object storage conformance suite (plan item P1R.9) on `s3` (MinIO), in a key prefix of its own. Uploads larger
# than 1 MiB use multipart upload with parts of 5 MiB (the smallest that S3 accepts), so the largest file has three parts.
CONFORMANCE_STORAGE="
                <object_storage_type>s3</object_storage_type>
                <endpoint>http://localhost:11111/test/${CLICKHOUSE_DATABASE}_${RANDOM}_conformance/</endpoint>
                <access_key_id>clickhouse</access_key_id>
                <secret_access_key>clickhouse</secret_access_key>
                <s3_max_single_part_upload_size>1048576</s3_max_single_part_upload_size>
                <s3_min_upload_part_size>5242880</s3_min_upload_part_size>"

# S3 has no objects below the logical ones.
function conformance_storage_objects()
{
    conformance_disks "list-objects"
}

run_object_storage_conformance
