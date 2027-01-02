# Replication on version 0.1.0, 2027-01-02

The source of
[Replication: three nodes, one replicated node and the plain server](../../../docs/benchmarks.md#replication-three-nodes-one-replicated-node-and-the-plain-server)
in `docs/benchmarks.md`. `main` at `558477cab8f3f812da07cc431d4bb8d7b2c410d2`, measured with
`bench/verify.sh`, `bench/failover.sh`, `bench/node-start.sh`, `linearizability/soak.sh` and
`linearizability/campaign.sh` as they are at that commit.

**Limits.** One laptop (Apple M1 Pro), Docker Desktop 24.0.6 (VM with 8 vCPUs and 7.7 GB,
kernel 6.4.16-linuxkit), a virtual disk, all three nodes and the load generator on one host
with loopback between them.

## What ran, and when

| When (local) | What |
|---|---|
| 08:27 to 09:15 | Throughput and latency: A, B0, C; `get`, `set`, `mixed`; pipeline 1 and 16; 1 and 2 threads per node; data directory in the writable layer of the containers; 3 trios per cell, 36 invocations, all on the first attempt |
| 09:16 to 09:22 | Failover: the leader killed, 20 runs |
| 09:22 to 09:25 | Start of a node, 5 starts per case |
| 09:25 to 10:26 | `linearizability/soak.sh 1h` in the development container, its files on the volume of the container |
| 10:27 to 11:09 | `linearizability/campaign.sh -mix partition,partition-oneway,partition-leader,partition-flap -runs 30 -duration 60s` |
| 11:10 to 11:27 | The log and the sync: A, B0 with `--wal-sync never`, B0 with `always`; `set`, `mixed`; pipeline 1 and 16; 1 thread; 3 trios per cell, 18 invocations, all on the first attempt |

A is the default build (sha256 of the binary `292a65ce…65df91`), started with `--port`,
`--bind`, `--threads` and `--exact-queue-size` only: no log, no data directory, nothing is
synced. B0 and C are the build with the feature `replication` (`51c46d5c…5d81a6`).

The throughput cells ran repeat by repeat over the four cells, so the three trios of a cell
lie 16 minutes apart. The last part ran `bench/run.sh` directly with the settings of
`verify.sh`, which fixes `--wal-sync always`.

## The machine

No other container ran; two of another piece of work and the development container were
paused. The load average of the Mac was 3.5 to 8.8 during the throughput cells. A malware
scan of macOS (`XProtectRemediator`) ended at 08:26, before the first cell; no process of
it was seen afterwards (looked for every 5 s until 10:26 and every 10 s during the last
part).

The reference (`get`, pipeline 16, a plain server on one core, 100,000 keys, 5 s) was 1.89
to 2.05 million/s before every trio of the first part and 2.27 to 2.41 million/s during the
last part: the machine was 16 to 23% faster at 11:10 than at 08:27 to 09:15. Inside each
part the reference stayed within 10% of its median, so no trio is marked. Figures of the
two parts are not divided by each other.

## What does not count, and what was left out

- Every cell with **client-bound** in `tables.md`: all cells of the plain server and all
  `get` cells with 2 threads per node, where the load generator had two vCPUs. No ratio is
  given with them.
- Left out: the tmpfs medium; failover by `pause` and by `MEMBER REMOVE`; no cell was
  repeated, as none was marked.
- The hour under faults has no cut links; the campaign covers them.

## Files

| File | What it holds |
|---|---|
| `tables.md` | Every table, as `tables.py` prints it |
| `results.csv` | A row per invocation and test of the first part: throughput, percentiles, CPU of the server or of the leader and the followers, CPU of the load generator |
| `conditions.csv` | Date, attempt, load average and other containers at the start and the end of every invocation |
| `reference.csv`, `reference-sync.csv` | The reference before every trio and at the end of each part |
| `sync.csv` | The rows of the last part |
| `failover.csv` | The 20 runs |
| `start/` | `start.csv` and the `env.txt` of `node-start.sh` |
| `soak/` | `summary.txt`, `events.log`, `faults.tsv`, `samples.tsv`, `load.tsv` of the hour |
| `campaign-partition/runs.tsv` | The 30 runs of the campaign |

`python3 tables.py` prints the tables from these files; `python3 tables.py --collect
bench/results/verify-558477c` makes the files again from what the scripts wrote. The raw
files per step (`memtier.json`, logs of the nodes, `INFO`) are not committed.
