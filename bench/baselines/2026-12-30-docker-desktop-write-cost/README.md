# 2026-12-30-docker-desktop-write-cost

The replicated write path before and after a write is copied and parsed less often:
replication off (A), one replicated node (B0) and three nodes (C), `get` and `set` at
pipeline 1 and 16 on one server thread, and sampled profiles of a leader and a follower on
both sides. The tables and what they show are in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#the-replicated-write-path-2026-12-30).

Measured on a laptop: Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop with a Linux VM of
8 vCPUs and 7.7 GB (kernel 6.4.16-linuxkit), the load generator (memtier 2.6.2) in the same
VM. **Laptop VM figures, and relative ones**: the nodes run in one VM and reach each other
over loopback, and their data directories are tmpfs, so there is no network and no disk in
any number here.

## Files

| File | What it holds |
|---|---|
| `results.csv` | one row per invocation and test: side (`before`, `after`), configuration, pipeline, repeat, throughput, latency percentiles, RSS and CPU of the server the load ran against (the leader for C), memtier's CPU, and the sha256 of the server binary |
| `conditions.csv` | per invocation: when it ended, the host's load average and the CPU of every other container at its start and at its end |
| `profile/` | `<side>-<b0\|c>-p<pipeline>[-leader\|-follower].txt`: the `set` test under `perf`. Each file has the node's CPU time per operation by category and its self time by symbol |
| `tables.py` | makes the tables of the section from `results.csv`: `python3 tables.py` |

## Commands

One invocation per side, configuration, pipeline depth and repeat, in a checkout of the
side's source:

```sh
common="TARGETS=shardcoredb RUNS=1 DURATION=7 WARMUP=3 KEYS=1000000 PERF=0 \
  TESTS='get set' CLIENT_CPUS=4-7 SERVER_CPUS=0 PIPELINE=<1|16>"
# A
env $common ./bench/run.sh
# B0
env $common COMPOSE_OVERRIDE=bench/docker-compose.replicated.yml \
  SHARDCOREDB_WAL_SYNC=always SHARDCOREDB_RAFT_SNAPSHOT_BYTES=1099511627776 ./bench/run.sh
# C: the nodes on vCPUs 0, 1 and 2
env $common COMPOSE_OVERRIDE=bench/docker-compose.cluster.yml SHARDCOREDB_NODES=3 \
  SHARDCOREDB_NODE2_CPUS=1 SHARDCOREDB_NODE3_CPUS=2 \
  SHARDCOREDB_WAL_SYNC=always SHARDCOREDB_RAFT_SNAPSHOT_BYTES=1099511627776 ./bench/run.sh
```

Every invocation starts fresh servers on empty data directories and loads 1,000,000 keys.
The tests are 7 s long, not 10: a replicated node keeps every entry in its log file (tmpfs,
so memory) and in memory, and three of them fill the VM in a longer run.

Order: repeat 1 all of before, then all of after; repeat 2 after first; repeat 3 before
first. Repeats 5 to 7 are B0 and C at pipeline 16 only, the two sides alternating. Repeat 4
of C stands for its repeat 1.

## Conditions

The machine is shared. For every invocation a lock directory kept other benchmark runs off
the machine, and the one other container running in the VM (`scdb-safety-fixes`) was paused
from before the invocation to after it; `conditions.csv` lists it with its CPU, which is 0
in every row. The Mac itself was not idle: its 1-minute load average was between 3.1 and
6.7 at the start of an invocation (median 4.5), from other applications, and the preflight
warns about it in every `env.txt`.

The invocations ran in four slots of 9 to 13 minutes. The first slot (repeat 1 of A and
B0) was slower than the later ones on both sides on `set` at pipeline 16; its rows are in
the file and in the ranges.

Source: before is `main` at `1cdaaa1`; after is the change on top of it. `main` moved to
`b3484a3` afterwards; neither side was measured again. The harness of
both sides had the one-line change to `bench/run.sh` that this directory's commit makes
(the wait for a leader accepts the fields `INFO replication` now has after
`peers_connected`); without it no three-node invocation starts on that `main`. Server
binaries (sha256, in `results.csv`): before `a8e61da3…` (A) and `4a23ff02…` (B0, C); after
`7f1eb1d5…` (A) and `6e65c84e…` (B0, C).

## Profiles

Hand-started nodes with the same options as the harness gives them, the binary built with
`RUSTFLAGS="-C force-frame-pointers=yes"`, the leader moved to vCPU 0 and the followers to
1 and 2, memtier as above for 3 s of `set` to warm up and 8 s measured, during which
`perf record -F 1999 -e cpu-clock -g -p <pid>` ran for 4 s on the leader and on one
follower. From `perf script -F comm,ip,sym` every sample is put into one category: by the
kernel function in its stack if it has one (page fault, TCP send or receive, the log
file's write, `fallocate` or sync on the kernel worker thread), otherwise by the first
function of the server in it. A category's time per operation is its share of the node's
samples times the node's CPU time per operation (from its cgroup, over the 8 s). Minor
page faults are the difference of the process's count over the same 8 s.

The three-node runs at pipeline 16 ended with under 200 MB free in the VM, and the leader
was node 1 before and node 2 after. Sampling slows a run: the throughput in a file's first
line is not a measurement.
