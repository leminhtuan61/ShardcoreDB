# Published benchmark results

Every number quoted in the READMEs traces back to a file here. Each directory holds what
`bench/run.sh` wrote for one invocation: `results.csv` (one row per run, target and test),
`summary.md` (the printed table) and `env.txt` (kernel, Docker, image digests, parameters).
The per-step raw files (`memtier.json`, logs, `/proc` snapshots) are not committed; rerun the
harness to regenerate them.

Runs recorded before the project was renamed to ShardcoreDB name the server `overkilldb` in
their recorded files (target names, image names, directory names); the READMEs call it
`shardcoredb`.

## 2027-01-02-docker-desktop-release-0.1.0

Replication on version 0.1.0 (`558477c`): a plain server, one replicated node and three
nodes with the data directory on the virtual disk, 3 trios per cell with a reference load
before each; one replicated node with and without a sync; failover with the leader killed,
20 runs; the start of a node; an hour of a cluster under faults and a campaign of 30 runs
with cut links: the source of
[`docs/benchmarks.md`](../../docs/benchmarks.md#replication-three-nodes-one-replicated-node-and-the-plain-server).
`tables.py` prints every table.

## 2027-01-02-docker-desktop-release

The figures of version 0.1.0 (`main` at `558477c`), taken with `bench/release.py`: the throughput
of the last commit before commands on several keys were atomic across shards, of 0.1.0 and of
0.1.0 with `--multi-key split`; ShardcoreDB against Valkey 9.2.2 at pipeline 1 on 1, 2 and 4
cores; memory per key, with Dragonfly; latency with a hot key; and a snapshot under load: the
source of [`docs/benchmarks.md`](../../docs/benchmarks.md#version-010-2027-01-02). Its README
names the cells that ran on a slower machine.

## 2027-01-01-docker-desktop-spare-batches

Why the bound on a thread's spare batches costs a plain server throughput with 4096-byte
values at 4 cores, and the repair: builds of ShardcoreDB with the old limit, 4, 8 and 16 MiB,
and 16 MiB with surplus batches handed back, in three interleaved invocations of 5 or 6 runs
per build, with the resident memory of each build and the counts of freed batches and page
faults: the source of
[`docs/benchmarks.md`](../../docs/benchmarks.md#the-bound-on-spare-batches-cause-and-repair-2027-01-01).

## 2026-12-31-docker-desktop-longrun

Two hours of overwrites and expiry on 2 server cores, one run per server: ShardcoreDB
(`main` at `77b89fe`, the binary of the combined figures) and Valkey 9.2.2, each in an
invocation of its own with no other container running: the source of
[`docs/benchmarks.md`](../../docs/benchmarks.md#a-two-hour-run-with-overwrites-and-expiry-2026-12-31).
Per-second throughput and latency, the sampler's memory readings and one sample a minute
of the host and the VM are committed; `tables.py` prints the 5-minute medians, the drift
and every dip. It replaces the disturbed run in `2026-12-28-docker-desktop-expiry/`.

## 2026-12-31-docker-desktop-output-limit

A plain server (no `--peers`) before and after the hard output limit is looked at after
every reply (`84fa363` against the change), builds of ShardcoreDB only, 3 runs per build,
interleaved, pipeline 16: `get`, `set`, `mixed` and `mget16` at 1 and 2 cores, `mget16`
and `mset16` at 4 cores: the source of
[`docs/benchmarks.md`](../../docs/benchmarks.md#the-hard-output-limit-looked-at-after-every-reply-2026-12-31).
Its README names both binaries by their sha256.

## 2026-12-31-docker-desktop-plain-cost-repeat

Two measurements of the two directories around this one, taken again with 5 runs per build
and the same binaries: the bound on a thread's spare batches (`9e2a975` against `ea5c8c3`)
with 4096-byte and with 32-byte values, and the 4-core cell of the hard output limit looked
at after every reply (`84fa363` against `7bc82f0`), all at pipeline 16: the source of
[`docs/benchmarks.md`](../../docs/benchmarks.md#two-of-these-measurements-repeated-2026-12-31).
Its README names every binary by its sha256 and says which cells are client-bound.

## 2026-12-31-docker-desktop-plain-cost

A plain server (no `--peers`) before and after three changes, builds of ShardcoreDB only,
3 runs per build, interleaved: the output-buffer check of replicated nodes (`e86c67d`
against `1993490`), the `replication` feature compiled in (`1993490`, default build
against the build with the feature), both at 1 and 2 cores and pipeline 16 and at 1 core
and pipeline 1; and the bound on a thread's spare batches (`9e2a975` against `ea5c8c3`)
with 4096-byte values at 2 and 4 cores, pipeline 16 and 64: the source of
[`docs/benchmarks.md`](../../docs/benchmarks.md#a-plain-server-before-and-after-three-changes-2026-12-31).
Its README names every binary by its sha256.

## 2026-12-30-docker-desktop-combined

`main` at `77b89fe` after four performance changes (multi-key commands as one message per
shard, prefetch hints for batched lookups, io_uring deferred task running, hot keys) against
`main` just before the first of them (`83d3e5b`) and against Valkey 9.2.2, in one day on one
machine: 1, 2 and 4 server cores, pipeline 1 and 16, eight tests, 3 runs per server
interleaved; memory at 1,000,000 keys, the churn steps of the memory suite, and `get` and
`mget16` on a store that went through mass deletes: the source of
[`docs/benchmarks.md`](../../docs/benchmarks.md#the-four-performance-changes-together-2026-12-30).
One directory per invocation; its README gives the commands, the conditions, the test order
and the client-bound cells, and `tables.py` prints every table.

## 2026-12-30-docker-desktop-write-cost

The replicated write path before and after a write is copied and parsed less often:
replication off, one replicated node and three nodes (`get` and `set`, pipeline 1 and 16,
1 server thread, 3 to 6 runs per side), and profiles of a leader and a follower on both
sides as time per operation: the source of
[`docs/benchmarks.md`](../../docs/benchmarks.md#the-replicated-write-path-2026-12-30). One
CSV file with the rows of all 48 invocations; its README gives the commands, the
conditions and what each file holds.

## 2026-12-30-docker-desktop-cluster

Three replicated nodes against one replicated node and against replication off (`get`,
`set`, `mixed`, pipeline 1 and 16, 1 and 4 server threads, `--wal-sync always` and `never`,
3 runs), three nodes with snapshots during the run, the time until writes are accepted
again after the leader's container is stopped, and a profile of a leader and a follower:
the source of
[`docs/benchmarks.md`](../../docs/benchmarks.md#three-replicated-nodes-2026-12-30). One CSV
file with the rows of all 72 invocations instead of one directory per invocation; its
README gives the commands, the conditions and what each file holds.

## 2026-12-28-docker-desktop-index

The index lookup path: a perf profile of a lookup, the storage microbenchmarks at
10,000,000 keys before and after (criterion, in the Docker Desktop VM and on macOS, two
sessions) and the throughput of ShardcoreDB before and after against Valkey 9.2.2 on 2 and
4 server cores (`get` and `mixed`, pipeline 1 and 16, 3 runs, interleaved): the source of
[`docs/benchmarks.md`](../../docs/benchmarks.md#faster-index-lookups-2026-12-28). Its README
gives every command, the binaries measured, and the runs that were discarded.

## 2026-12-24-docker-desktop-snapshot

The storage microbenchmarks at 10,000,000 keys (criterion, inside the Docker Desktop VM and
natively on macOS) and the cost of one snapshot under load for ShardcoreDB and Valkey 9.2.2
(the `snapshot` test of `run.sh`, 2 server cores, 3 runs per server, interleaved): the source of
[`docs/benchmarks.md`](../../docs/benchmarks.md#storage-microbenchmarks-and-snapshot-cost-2026-12-24)
and of that part of the top-level README. Its README gives every command, the run that was
discarded and why, and what each file holds.

## 2026-12-23-docker-desktop-1c, -2c, -4c

ShardcoreDB against Valkey 9.2.2 on 1, 2 and 4 server cores, with the `hw` profile (5 runs of
60 s per test, targets interleaved) inside the Docker Desktop Linux VM on an Apple M1 Pro
laptop: the source of the tables in [`docs/benchmarks.md`](../../docs/benchmarks.md#local-results-2026-12-23)
and in the top-level README. One directory per server core count, one subdirectory per
invocation of `run.sh`, each with its `results.csv`, `summary.md`, `env.txt`, preflight report,
`threads.csv` and `INFO memory` replies; the README of each directory gives the command of
every invocation. `2026-12-23-docker-desktop-2c/tables.py` prints every published table from
the files of all three.

These replace the throughput figures of the earlier directories below, which were taken
with an older harness and older builds of the server.

## 2026-12-20-m1pro-docker-desktop

Local baseline on a MacBook (Apple M1 Pro) inside the Docker Desktop Linux VM. Noisy by
nature; see [`../README.md`](../README.md#how-noisy-this-is).

| Path | What it is |
|---|---|
| `baseline-c/`, `baseline-d/` | the two invocations of `make baseline` behind the published table (4 targets, 2 runs each) |
| `combined-c-d.md` | both of the above as one 4-run table (`report.py baseline-c baseline-d`) |
| `baseline-a/`, `baseline-b/` | two earlier invocations with the same settings, before `redis-1t` existed |
| `combined-a-b-c-d.md` | all four invocations as one table (8 runs per target, 4 for `redis-1t`) |
| `experiments/smoke/` | 4+4 core split, 5 s tests, 200K keys: shows memtier near saturation |
| `experiments/exp-split-2-6/` | first run with the 2+6 split (Redis still at `io-threads 2`) |
| `experiments/exp-iot-1` … `-4/` | `io-threads` sweep for Redis and Valkey on 2 cores |
| `experiments/exp-vk-2c-iot2/` | Valkey `io-threads 2` on 2 cores, with its end-of-run `INFO` |
| `experiments/exp-3c/` | all three on 3 server cores (Valkey `io-threads 3`, Redis 4, Dragonfly 3), with Valkey's `INFO` |
| `experiments/exp-vk-3c-iot2/` | Valkey `io-threads 2` on 3 cores |
| `experiments/mem-4000000/`, `mem-9000000/`, `mem-16000000/` | load-only runs for memory per key, with each server's `INFO memory` |

Experiments were single runs of 5–15 s per test unless their `env.txt` says otherwise. The
files in `baseline-a/` and `baseline-b/` and in the experiments older than `redis-1t` were
regenerated from their raw data with the current `report.py`, so all CSVs share one schema.
