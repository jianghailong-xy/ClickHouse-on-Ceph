#!/usr/bin/env bash
# P1.26. Run on an exclusive benchmark machine with no ClickHouse or MinIO services.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../../../.."

if [[ $# != 5 ]]; then
    echo "Usage: $0 BASELINE_BINARY CANDIDATE_BINARY MINIO_BINARY CANDIDATE_SHA NEW_RESULT_DIRECTORY" >&2
    exit 2
fi

baseline=$(realpath -e "$1")
candidate=$(realpath -e "$2")
minio=$(realpath -e "$3")
candidate_sha=$4
[[ $candidate_sha =~ ^[0-9a-f]{40}$ ]]
mkdir "$5"
out=$(realpath -e "$5")
scratch=$(mktemp -d "$out/.data.XXXXXX")
baseline_sha=f13004719e490fbc448d3e444ed897abe149ffdd
baseline_digest=ff6a03097e6337d4b2fb42017bcab6ba1714c7639f70170b40b68c30bfed1448
runs=10
tests=(ceph/shared_merge_tree system_clusters_replicated_databases)
report=$out
phase=initial
server_pid=
minio_pid=

stop_processes()
{
    local pid
    for pid in "$server_pid" "$minio_pid"; do
        if [[ -n $pid ]]; then
            kill -TERM "$pid" 2>/dev/null || true
            wait "$pid" 2>/dev/null || true
        fi
    done
    server_pid=
    minio_pid=
}
cleanup()
{
    stop_processes
    rm -rf -- "$scratch"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

printf '%s  %s\n' "$baseline_digest" "$baseline" | sha256sum --check
minio_version=$("$minio" --version)
[[ $minio_version == *RELEASE.2026-08-04T00-00-00Z* ]]
python3 -c 'import clickhouse_driver, scipy'
{
    date -u +%FT%TZ
    uname -a
    lscpu
    free -m
    df -hT "$out"
    lsblk -d -o NAME,ROTA,SIZE,MODEL
    printf 'baseline=%s\ncandidate=%s\nmeasured_runs_per_query=%s\n' "$baseline_sha" "$candidate_sha" "$runs"
    printf '%s\n' 'confirmation: reverse the order, with the same sample count, for flagged workloads only'
    printf '%s\n' 'test_order: ceph/shared_merge_tree, system_clusters_replicated_databases'
    printf '%s\n' 'min_relative_change=0.10 alpha=0.01'
    sha256sum "$baseline" "$candidate" "$minio"
    printf '%s\n' "$minio_version"
    python3 -c 'import clickhouse_driver, scipy; print(clickhouse_driver.__version__, scipy.__version__)'
} > "$out/environment.txt"

wait_for()
{
    local pid=$1 deadline=$((SECONDS + 120))
    shift
    until "$@" >/dev/null 2>&1; do
        kill -0 "$pid" && (( SECONDS < deadline )) || return 1
        sleep 0.2
    done
    kill -0 "$pid"
}

measure()
{
    local label=$1 binary=$2 expected_sha=$3 work="$scratch/$phase/$1" actual_sha test
    mkdir -p "$work/ch/etc/config.d" "$work/ch/log" "$work/minio/perf-baseline"
    # The stock config has absolute paths beyond the main data directory, including access control.
    # Keep them inside the fresh benchmark directory so the runner can operate without root.
    sed "s|/var/lib/clickhouse/|$work/ch/data/|g" programs/server/config.xml > "$work/ch/etc/config.xml"
    cp programs/server/users.xml "$work/ch/etc/"
    sed -e "s|\${WORK}|$work|g" -e 's|${S3_CACHE_SIZE}|2Gi|g' -e 's|${MAX_SERVER_MEMORY}|5000000000|g' \
        design/perf-baseline/scripts/server/config.d/perf_baseline.xml > "$work/ch/etc/config.d/perf_baseline.xml"
    sed -i "s|$work/ch/log/clickhouse-server|$report/$label.clickhouse-server|g" "$work/ch/etc/config.d/perf_baseline.xml"
    cp "$work/ch/etc/config.d/perf_baseline.xml" "$report/$label.config.xml"
    MINIO_ROOT_USER=clickhouse MINIO_ROOT_PASSWORD=clickhouse GOMEMLIMIT=1GiB \
        "$minio" server --address 127.0.0.1:11111 --console-address 127.0.0.1:11112 "$work/minio" > "$report/$label.minio.log" 2>&1 &
    minio_pid=$!
    wait_for "$minio_pid" curl --max-time 1 --fail http://127.0.0.1:11111/minio/health/live
    "$binary" server --config-file "$work/ch/etc/config.xml" -- --listen_host=127.0.0.1 > "$report/$label.server.log" 2>&1 &
    server_pid=$!
    wait_for "$server_pid" "$binary" client --host 127.0.0.1 --connect_timeout 1 -q 'SELECT 1'

    "$binary" client --host 127.0.0.1 -q \
        "SELECT name, value FROM system.build_options WHERE name IN ('BUILD_TYPE', 'CXX_COMPILER', 'GIT_HASH', 'SYSTEM') ORDER BY name" \
        > "$report/$label.build.tsv"
    actual_sha=$(awk -F '\t' '$1 == "GIT_HASH" {print $2}' "$report/$label.build.tsv")
    if [[ $actual_sha != "$expected_sha" ]]; then
        echo "$label binary reports $actual_sha, expected $expected_sha" >&2
        return 1
    fi
    for test in "${tests[@]}"; do
        python3 tests/performance/scripts/perf.py "tests/performance/$test.xml" \
            --host 127.0.0.1 --binary "$binary" --min-runs "$runs" --cap "$runs" --cap-fast "$runs" \
            > "$report/$label.${test##*/}.tsv" 2> "$report/$label.${test##*/}.log"
    done
    stop_processes
}

# The reference and candidate use fresh data, never run concurrently and use the same ports.
measure baseline "$baseline" "$baseline_sha"
measure candidate "$candidate" "$candidate_sha"

compare_test()
{
    local name=$1 rc=0 file="$report/comparison.$1.tsv"
    python3 tests/performance/scripts/compare_perf_tsv.py --guard --min-relative-change 0.10 --alpha 0.01 \
        --min-samples-for-ttest "$runs" --baseline "$report/baseline.$name.tsv" --contender "$report/candidate.$name.tsv" \
        > "$file" || rc=$?
    cat "$file"
    if (( rc != 0 )); then
        # A slowdown can be confirmed in the opposite order. Missing or invalid measurements cannot.
        awk -F '\t' 'NR > 1 && $9 == "slower" { slower = 1 }
            NR > 1 && ($9 == "missing" || $9 == "incomplete") { invalid = 1 }
            END { exit !(slower && !invalid) }' "$file" || return 2
        return 1
    fi
}

flagged=()
for test in "${tests[@]}"; do
    rc=0
    compare_test "${test##*/}" || rc=$?
    case $rc in
        1) flagged+=("$test") ;;
        2) exit 1 ;;
    esac
done

(( ${#flagged[@]} > 0 )) || exit 0
phase=confirmation
report="$out/$phase"
mkdir "$report"
tests=("${flagged[@]}")
printf 'Confirming flagged workloads in candidate-first order: %s\n' "${tests[*]}"
measure candidate "$candidate" "$candidate_sha"
measure baseline "$baseline" "$baseline_sha"

status=0
for test in "${tests[@]}"; do
    name=${test##*/}
    rc=0
    compare_test "$name" || rc=$?
    (( rc != 2 )) || exit 1
    awk -F '\t' '
        FNR == 1 { next }
        NR == FNR { if ($9 == "slower") first[$1, $2] = 1; next }
        ($1, $2) in first {
            if ($9 == "slower") {
                print "Confirmed regression: " $2
                failed = 1
            } else {
                print "Initial slowdown not confirmed: " $2
            }
        }
        END { exit failed }
    ' "$out/comparison.$name.tsv" "$report/comparison.$name.tsv" || status=1
done
exit "$status"
