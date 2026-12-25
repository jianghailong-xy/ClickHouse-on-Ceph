# Keeper capacity prototype of the shared catalog (`P0.9`)

`keeper-bench` workload of `design/clickhouse-on-ceph-protocol.md` with the node sizes of design §6. Results and
method: `design/keeper-capacity/report.md`.

```bash
python3 utils/keeper-bench/scmt/run.py --binary build/programs/clickhouse --work-dir build/keeper-capacity \
    > build/keeper-capacity.log 2>&1
```

It starts its own Keeper servers on `127.0.0.1` (ports 19181–19183 and 19291–19293), **deletes `<work-dir>/keeper`**,
and appends one JSON row per measurement to `<work-dir>/results.jsonl`. Needs a release `clickhouse` binary, Python 3,
Linux with pressure stall information, and about 4 GiB of free memory. The full run takes about an hour.

| File | Content |
|------|---------|
| `run.py` | driver and scenarios (`--scenarios steady tables parts sync cluster`), generator request mixes |
| `gen.py` | request logs for `keeper-bench` replay mode: the exact protocol writes |
| `commit.yaml` | template of the closed-loop generator configuration |
| `keeper.xml`, `local.xml` | server configuration; both account only their own process memory, not the cgroup's |

## Sizing measurement (`P1.25`)

`sizing.py` measures one Keeper with the transactions of the engine itself: `scmt_keeper_bench` links `dbms` and calls
`InsertCommit`, `MergeCommit`, `CatalogLogTailer` and the other commit classes, and repeats the writes of the GC and of the
readers. Results: `design/keeper-capacity/sizing.md`.

```bash
cmake build -DENABLE_SCMT_KEEPER_BENCH=1
ninja -C build clickhouse scmt_keeper_bench > build/build.log 2>&1
python3 utils/keeper-bench/scmt/sizing.py --keeper-binary <clickhouse> --bench-binary <scmt_keeper_bench> \
    --work-dir <directory on the disk to measure> > sizing.log 2>&1
```

It uses the same ports as `run.py` and port 19000, **deletes `<work-dir>/keeper` and `<work-dir>/server`**, and appends one
JSON row per measurement to `<work-dir>/sizing.jsonl`. The full run needs about 16 cores, 16 GiB of free memory and two hours;
nothing else should run on the machine.

| Scenario | Question |
|----------|----------|
| `memory` | bytes per active part, by shape of the inserts, before and after truncation of the log |
| `growth` | commit latency and capacity at up to 1,000,000 parts |
| `target` | 500,000 parts, 10,000 tables and 50 nodes together: reader updates, re-checks of idle tables |
| `tailers` | cost of the nodes that follow the log |
| `collector` | removed parts per second of one GC thread |
| `variants` | disk without `fsync`, three servers, LSMT storage, batched log entries |
| `pauses` | whether the longest commits come from the snapshots of Keeper |
| `engine` | the same quantities with a real server: bytes per part, requests of idle tables |
