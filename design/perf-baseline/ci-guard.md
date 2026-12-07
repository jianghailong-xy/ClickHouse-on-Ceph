# Shared-engine CI guard (`P1.26`) {#ceph-performance-guard}

The **Ceph performance guard** builds a selected revision in Release mode and compares it with the exact
[`P0.11` binary](README.md#pinned-commit). Dispatch it manually for a reviewed branch in the repository, or
push the reviewed revision to a dedicated `ceph-perf/**` branch in that repository. Neither pull request event
triggers the guard. The reference never advances with the base branch.

## Runner {#runner}

Use a dedicated, repository-scoped Linux x86-64 runner labeled `ceph-performance-nvme` on the
[`P0.11` hardware](README.md#hardware), with its workspace and results directory on the local NVMe.
Run one job at a time, and do not run other services or benchmarks alongside it. Install Git, CMake, Ninja,
`ccache`, Clang 23 and its LLVM tools, `curl`, and Python 3 with `clickhouse-driver` and SciPy. Place the
published `P0.11` binary at `/work/perf/bin/clickhouse` and the pinned MinIO binary at `/work/perf/bin/minio`.
The script verifies the baseline SHA-256 and the MinIO release before starting a server. No remote datasets
or storage credentials are needed. Keep ports 9000, 8123, 9181, 9234, 11111 and 11112 free.

Run the runner service under an unprivileged account. Keep `ch-ceph-bench` stopped between runs. Start it with
`gcloud compute instances start ch-ceph-bench --project=celtic-list-479906-a4 --zone=us-central1-a` and confirm
that the NVMe is mounted at `/work` before enabling work on the runner. After collecting the result, stop it
with `gcloud compute instances stop ch-ceph-bench --project=celtic-list-479906-a4 --zone=us-central1-a --discard-local-ssd=false`.
Manual dispatch becomes available after the workflow lands on `master`, the default branch. Until then,
start a hosted verification run by pushing the reviewed revision to a `ceph-perf/**` branch in the fork.

## Coverage and verdict {#coverage-and-verdict}

| Workload | What it exercises |
|---|---|
| `ceph/shared_merge_tree.xml` | Partition pruning and full reads over 256 wide parts containing 1,048,576 deterministic rows per engine. Tests the shared `MergeTreeData` and part metadata/storage paths on local `MergeTree` and on `ReplicatedMergeTree` using MinIO with a 2 GiB filesystem cache. |
| `system_clusters_replicated_databases.xml` | Keeper-backed `DatabaseReplicated` cluster-state lookup across 100 databases, with and without a cluster filter. |

The same XML and server settings are used for both revisions. ClickHouse (with embedded Keeper) and MinIO run
on loopback. The baseline goes first, the candidate second, each with a fresh data directory. After the harness
warms each query, it takes ten timed samples per query and revision. A median slowdown of at least 10% with
Welch's t-test at `p ≤ 0.01` triggers a confirmation run of that workload with fresh data in candidate-first order.
The guard fails only if the same query crosses both cutoffs again. The separate reports preserve an initial
flag even when it is not confirmed. This controls for the run-to-run spread seen in the short S3 full scan
without loosening the threshold. Failed queries, invalid or missing samples, and empty comparisons fail
immediately in either order.

The workflow uploads both sets of raw `perf.py` TSVs, the comparison with medians and min–max ranges,
the server settings, build and harness logs, binary hashes, and a description of the machine. The runner
builds the checked-out commit with `ninja` and uses its persistent `ccache` entries across jobs. The build log
records the checkout SHA and cache statistics, and the harness verifies the running binary's Git hash. The gate covers
only the named workloads. It does not substitute for the new-engine targets of `P0.12` or the full benchmark of
`P6.6`.

## Reproduce {#reproduce}

After building the candidate in-tree with the options in the workflow, run on the dedicated machine:

```sh
bash ci/jobs/scripts/perf/ceph_guard.sh \
  /work/perf/bin/clickhouse build/programs/clickhouse /work/perf/bin/minio \
  "$(git rev-parse HEAD)" build/ceph-guard-repro > build/ceph-guard-repro.log 2>&1
```

Choose a new results directory each time. To replay the verdict for the shared `MergeTree` workload:

```sh
python3 tests/performance/scripts/compare_perf_tsv.py \
  --guard --min-relative-change 0.10 --alpha 0.01 --min-samples-for-ttest 10 \
  --baseline build/ceph-guard-repro/baseline.shared_merge_tree.tsv \
  --contender build/ceph-guard-repro/candidate.shared_merge_tree.tsv
```
