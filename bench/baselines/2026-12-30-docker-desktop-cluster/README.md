# 2026-12-30-docker-desktop-cluster

Three replicated nodes (C) against one replicated node (B0) and against replication off
(A): `get`, `set` and `mixed` at pipeline 1 and 16, on 1 and 4 server threads, with
`--wal-sync always` and `never`, three runs per case; C once more with snapshots during the
run; the time a client goes without an accepted write when the leader's container is
stopped; and a sampled profile of a leader and a follower. The tables and what they show
are in [`docs/benchmarks.md`](../../../docs/benchmarks.md#three-replicated-nodes-2026-12-30).

Measured on a laptop: Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop with a Linux VM of
8 vCPUs and 7.7 GB (kernel 6.4.16-linuxkit), the load generator (memtier 2.6.2) in the same
VM. **Laptop VM figures, and relative ones**: all three nodes run in one VM and reach each
other over loopback, and their data directories are tmpfs, so there is no network and no
disk in any number here.

## Files

| File | What it holds |
|---|---|
| `results.csv` | one row per invocation and test: configuration, server threads, pipeline, repeat, throughput, latency percentiles, RSS and CPU of the server the load ran against (the leader for C), memtier's CPU |
| `conditions.csv` | per invocation: when it ended, the host's load average and the CPU of every other container at its start and at its end |
| `nodes.csv` | per step of the C runs: which node led, CPU of the leader and of the two followers (from the containers' cgroups), snapshots taken (`raft_compactions`), writes refused under backlog, apply holds |
| `failover-<how>.csv`, `failover-<how>.env.txt` | `bench/failover.sh` with `HOW=stop`, `kill` and `pause`, three runs each |
| `profile/` | `perf report` of the `set` test, flat, by symbol: `<case>-<service>.txt`. `c1p16` and `c1p1` are three nodes with one thread at pipeline 16 and 1, `c4p16` three nodes with four threads, `b1p16` one replicated node. The leader was `shardcoredb` in `c1p16` and `c4p16` and `shardcoredb-2` in `c1p1`; the other file of each case is a follower |
| `tables.py` | makes the tables of the section from the three CSV files: `python3 tables.py` |

Configurations in the CSV files: `A` replication off (default build); `B0a`, `B0n` one
replicated node with `--wal-sync always` and `never`; `Ca`, `Cn` three nodes with `always`
and `never`; `Cs` three nodes, `always`, `--raft-snapshot-bytes 16777216`. Every other
replicated configuration ran with `--raft-snapshot-bytes 1099511627776`, which no run
reaches, so that no snapshot falls into a measurement.

## Commands

One invocation per configuration, server thread count, pipeline depth and repeat, with
`<cpus>` = `0` for one thread and `0-3` for four:

```sh
common="TARGETS=shardcoredb RUNS=1 DURATION=10 WARMUP=3 KEYS=1000000 PERF=0 \
  TESTS='get set mixed' CLIENT_CPUS=4-7 SERVER_CPUS=<cpus> PIPELINE=<1|16>"
# A
env $common ./bench/run.sh
# B0
env $common COMPOSE_OVERRIDE=bench/docker-compose.replicated.yml \
  SHARDCOREDB_WAL_SYNC=<always|never> SHARDCOREDB_RAFT_SNAPSHOT_BYTES=1099511627776 ./bench/run.sh
# C; with one thread the nodes run on vCPUs 0, 1 and 2, with four threads all on 0-3
env $common COMPOSE_OVERRIDE=bench/docker-compose.cluster.yml SHARDCOREDB_NODES=3 \
  SHARDCOREDB_NODE2_CPUS=<1|0-3> SHARDCOREDB_NODE3_CPUS=<2|0-3> \
  SHARDCOREDB_WAL_SYNC=<always|never> SHARDCOREDB_RAFT_SNAPSHOT_BYTES=<1099511627776|16777216> ./bench/run.sh
# Failover, one thread per node on vCPUs 0, 1 and 2
HOW=<stop|kill|pause> RUNS=3 SERVER_CPUS=0 SHARDCOREDB_NODE2_CPUS=1 SHARDCOREDB_NODE3_CPUS=2 \
  CLIENT_CPUS=4-7 ./bench/failover.sh
```

The six configurations of one thread count, pipeline depth and repeat ran one after the
other, in an order that changes with the repeat. Every invocation starts fresh servers on
empty data directories and loads 1,000,000 keys.

## Conditions

The machine is shared. For every invocation a lock directory kept other benchmark runs off
the machine, and the containers of other jobs in the VM were paused (`docker pause`) from
before the invocation to after it; `conditions.csv` lists them with their CPU, which is 0
in every row. One more container, `scdb-safety-fixes`, was running and idle (0% CPU) during
the last eleven invocations. The Mac itself was not idle: its 1-minute load average was
between 3.3 and 13.6 at the start of an invocation (median 6.6), from other
applications, and the preflight warns about it and about the paused containers in every
`env.txt`. The first attempt at the whole matrix ran while those containers were busy and
is not here: the same case differed 3 to 10 times between repeats. Eleven invocations in
which a paused container still showed one busy CPU were repeated as well.

No request was answered with an error in any measured step or load (memtier prints one
line per error reply; `run.sh` counts them for the cluster), the node that led a step led
it in the same terms from its start to its end, no write was refused under backlog and
apply was never held (`nodes.csv`).

Source: `main` at `e626112` with the harness of this directory's commit. `main` moved after
these runs: up to `44be198` the only change to the server is a clock offset for tests in
builds with the `replication` feature (one more check per reading of the wall clock when
its environment variable is not set), which was not measured again; `env.txt` of every
invocation recorded the sha256 of the server binary: `8bdada45…` without the `replication`
feature (A), `8b2317d1…` with it (B0, C).
