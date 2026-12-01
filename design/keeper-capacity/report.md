# Keeper capacity prototype (`P0.9`)

Run of 2026-12-01, 20:08–21:04. Raw rows: `results.jsonl` in this directory. Workload and driver:
`utils/keeper-bench/scmt/`.

## Summary

| Question | Result |
|----------|--------|
| Memory per active part, log truncated | **about 2.2 KB** resident (design §6 estimated 1–1.5 KB) |
| Memory per log entry in the window | about 0.9 KB |
| 500,000 parts with their log entries (two per part) | 2.1 GiB resident after a restart |
| Commit latency against part count (0 to 500,000) | no growth visible; the noise of this host would hide a moderate one |
| `ATTACH` final commit, 1,000 parts (3,005 operations) | median 43 ms (5 runs, 32–83 ms) |
| `ATTACH` final commit, 10,000 parts (30,005 operations) | median 500 ms (5 runs, 322–574 ms) |
| Sustained write operations per second, one server, `force_sync` on | 5,400–36,000, depending on the load mix and the state of the host |
| `reader_position_update_interval` | the rule of protocol §10.4.1 changes the default from 30 s to **60 s** |

The memory numbers are reliable. **The throughput and latency numbers are not capacity limits of Keeper:** the host
was shared with unrelated heavy work throughout (see below). Treat them as what was sustained here, and re-measure on
dedicated hardware (`P1.25`).

## Conditions

- One workstation: 24 cores (Intel Core Ultra 7 270K Plus), 14 GiB of RAM with about 8 GiB usable, Linux 7.2.12,
  Keeper data on an ext4 NVMe disk (`CT1000P510SSD8`). Median 4 KiB write plus `fdatasync`: 4.3–5.8 ms.
- Load average 17–82 during the run. Linux pressure stall information: some task waiting for I/O up to 87% of the
  time, for memory up to 71%. Every row of `results.jsonl` records both.
- Release build of this tree, `GIT_HASH` `bfb561c0b6a2` (no Keeper source differs from this branch). Client and
  server on the same machine.
- Default coordination settings except the timeouts; `force_sync` on unless stated.

## Method

- **Layout and memory.** `keeper-bench` replay mode sends the writes of the protocol: `M-INTENT` (3 operations) and
  `M-INSERT` of one part with one deduplication hash (9 operations), with real paths, UUIDs, sequential log nodes, and
  the node data sizes of design §6 (blobset 250 B, part 150 B, reference 150 B, deduplication 100 B, log node 500 B).
  The run fails unless every request succeeds. Memory is the resident set after a Keeper restart, minus the same
  measurement without the parts. 100 tables; 5 persistent nodes remain per part.
- **Latency and throughput.** `keeper-bench` generator mode, closed loop, 16 sessions, 1, 16, or 128 requests in
  flight. Requests are `multi`s: the commit mix (3 and 9 operations, 6 on average), reader updates (100 `set`s of
  200 B), or both with reader updates at 10% of the operations.

Differences from the protocol, all forced by `keeper-bench`:

- replay sends `check` and `set` without the expected version, and uses a `check` where the protocol has
  `create-if-absent`;
- the generator has no `check`, sequential `create`, or versioned operations: a `set` of 8 bytes stands for each
  `check`, and log nodes have random names;
- reader nodes are persistent, because a replay session ends;
- steady-state references carry 150 B (design §6), although the protocol stores no data in them, so memory per part
  is overstated by about 150 B;
- one deduplication node per part, as if every part were inside the deduplication window.

These test cost, not protocol correctness. No check, fence, rule R1, or horizon rule of the protocol was changed.

## Memory

Resident set after a restart, MiB:

| State | Without | With | Per item |
|-------|---------|------|----------|
| 200,000 parts, log deleted | 220 | 646 | 2.2 KB per part |
| the same parts with 400,000 log entries | 646 | 982 | 0.9 KB per log entry |
| 100,000 / 250,000 / 500,000 parts with log | 204 | 605 / 1,192 / 2,169 | 4.1 KB per part and its two log entries |
| 10,000 tables (49–50 nodes each, `metadata` 4 KiB, 32 partitions) | 200 | 396 | 20 KB per table |
| 500,000 reader nodes (50 query nodes × 10,000 tables) | 396 | 669 | 0.57 KB per reader node |

Keeper's `zk_approximate_data_size` grows by about 1.7 KB per part. While running, the resident set peaked at
2.5 GiB with 500,000 parts, and parts of the process were swapped out; budget about twice the steady size.

At about 2.2 KB per part, 500,000 parts take 1.1 GB without the log window and 1 million take 2.2 GB. This meets the
trigger of risk R3 ("more than 1.5 KB per part"). One Keeper cluster can still hold the 500,000-part target; the
estimate in design §6 is corrected.

## Commit latency

Commit mix, 20 s per row, milliseconds (p50 / p99). One commit is two requests.

| Parts | 1 in flight | 16 in flight | 128 in flight |
|-------|-------------|--------------|---------------|
| 0 | 18 / 233 | 113 / 668 | 15 / 288 |
| 100,000 | 21 / 182 | 184 / 1,222 | 67 / 713 |
| 250,000 | 6 / 92 | 102 / 788 | 21 / 191 |
| 500,000 | 6 / 61 | 31 / 325 | 24 / 394 |

The differences between rows follow the load of the host, not the part count.

The effect of the disk, empty Keeper, 128 in flight, 90 s: with `force_sync` 15,900 commit-mix operations per second
and 23,900 reader-update operations per second; without it 33,500 and 177,000. With one request in flight and no
`fsync`, p50 5.7 ms and p99 6.3 ms.

Three servers on the same machine (they share one disk, so this shows replication overhead and disk contention, not a
real cluster): 8,600 commit-mix, 13,500 mixed, and 16,000 reader-update operations per second.

## Sustained write capacity and the reader interval

90 s, 128 requests in flight, one server, `force_sync` on, operations per second:

| State | Commit mix | Mixed (10% reader updates) | Reader updates only |
|-------|------------|----------------------------|---------------------|
| 10,000 tables and 500,000 reader nodes | 8,300 | 5,700 | 25,700 |
| 100 tables and 500,000 parts | 5,400 | 7,100 | 36,000 |

(Mixed operations are requests per second × 6.62.)

The rule of protocol §10.4.1: reader updates must stay below 10% of the sustained write capacity at the target
(`N`, `T`). The 10,000-table row (`N` = 50, `a` = 0.2) costs 3,333 operations per second at `Δ` = 30 s, so it needs a
capacity of 33,300. With the target's 10,000 tables and 500,000 reader nodes this run sustained at most 25,700, so
**the default becomes 60 s**. (Reader updates alone reached 36,000 with 500,000 parts and no reader nodes, which is not
the target state.)

At 60 s the row costs 1,667 operations per second and needs 16,700. The reader-only capacity at the target state
(25,700) meets that; the commit mix (8,300) and the mixed load (5,700) do not. This run cannot decide whether such a
deployment needs several Keeper clusters. The worst row (`a` = 1.0, 8,333 operations per second at 60 s, needing
83,000) exceeds every measurement taken with `force_sync` on.

## Not established

- Capacity on dedicated hardware, or of a cluster on separate hosts.
- Whether latency grows moderately with the part count.
- The cost of watches, of heartbeats, of GC writes, and of reads: the workload has only writes.
- Merges, drops, and the other writes of protocol §12.3 as separate loads.
