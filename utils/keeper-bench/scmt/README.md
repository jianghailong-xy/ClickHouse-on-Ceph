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
