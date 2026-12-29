# 2026-12-28-docker-desktop-restart

Restart time from a snapshot of 10,000,000 keys, and the cost of one snapshot under load
measured again after the snapshot fix (PR #37), ShardcoreDB against Valkey 9.2.2 (one
process, `io-threads 2`) on 2 cores, 3 runs per server interleaved. Server: `main` at
`b3ee5f0`. The figures before the fix are in
[`../2026-12-24-docker-desktop-snapshot/`](../2026-12-24-docker-desktop-snapshot/README.md).

Measured on a laptop: Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop 24.0.6 with a Linux
VM of 8 vCPUs and 7.7 GB (kernel 6.4.16-linuxkit), the load generator (memtier 2.6.2) in the
same VM on the vCPUs the server does not have. These are laptop VM figures; they say nothing
about more than 4 cores or about real Linux hardware. The tables and what they show are in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#restart-from-a-snapshot).

## Before every measurement

A lock directory kept other benchmark runs of this project off the machine for the length of
each invocation. `docker ps` showed no container before it started; the harness then ran one
database server at a time (the containers of each invocation are listed at its start and end
in `env.txt`). `caffeinate -s -i` kept the Mac awake, and `pmset -g log` showed no sleep or
wake in the range of any invocation listed here. The preflight ran with `STRICT=1` and gave no
warning (`preflight.txt`): the VM's 1-minute load average was below 1 at the start and the VM
paged nothing; its swap held about 290 MB from earlier, which the preflight records without a
warning. The Mac itself was not idle: its 1-minute load average was 3 to 10 from other applications and
it was using 10 to 12 GB of swap. `conditions.txt` in each directory has the start and end time,
the macOS load average and swap, the power source and the containers before and after.

| Invocation | Local time, 2026-12-28 | macOS load average (1 min) at start / end |
|---|---|---|
| `restart-10m/` | 14:37:40 to 14:43:04 | 5.34 / 3.15 |
| `snapshot-2c-p1/` | 14:43:07 to 15:03:50 | 3.15 / 5.16 |

## Files

Each invocation directory holds what `bench/run.sh` wrote: `results.csv` (one row per run,
server and step), `summary.md`, `env.txt` (kernel, Docker, image digests, parameters, the
source commit, the machine state), `preflight.txt`, `hostinfo.txt`, `threads.csv` (CPU time
and context switches of every server thread per step), `info-memory.txt` (`INFO memory` after
the load) and `conditions.txt`. The per-step raw files are not committed, except: for `restart-10m/` (written by `bench/restart.sh`), `restart.csv` (one row per
restart), and under `raw/` the load, `SAVE` and files of each server (`prepare/<server>/`) and,
per restart, the server's log, its `INFO` and the time of the first `+PONG`
(`run<N>/<server>-<cache>/`); for `snapshot-2c-p1/`, as in the 2026-12-24 directory,
`snapshot.csv` and `snapshot-summary.csv` (written by `bench/snapshot_report.py`) and under
`raw/run<N>/<server>/snapshot/` the sampler, `BGSAVE` times, `INFO persistence` after the load
(with `snapshot_copied_keys` and `snapshot_backpressure_waits`), the snapshot's files and
memtier's per-second figures

The `source` line of `env.txt` names a commit of the branch that added these tests, made on
`b3ee5f0`; those commits change only `bench/`, so the server built from them is that of
`b3ee5f0`.

## Commands

From the repository root, in this order:

```sh
STRICT=1 PREFLIGHT_WAIT=300 RUNS=3 KEYS=10000000 RUN_ID=restart-10m ./bench/restart.sh
# The same command as the 2026-12-24 snapshot round:
PROFILE=hw STRICT=1 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 \
  RUNS=3 KEYS=10000000 TARGETS="shardcoredb valkey-io2" TESTS=snapshot RUN_ID=snapshot-2c-p1 ./bench/run.sh

# The tables:
cat bench/baselines/2026-12-28-docker-desktop-restart/restart-10m/summary.md
python3 bench/snapshot_report.py --no-write bench/baselines/2026-12-28-docker-desktop-restart/snapshot-2c-p1
```

## Discarded and notes

Nothing was discarded. "Cold" restarts drop the VM's page cache (`echo 3 >
/proc/sys/vm/drop_caches` in a privileged container); the VM's disk is a file on the Mac,
which macOS may still hold in its own cache, so they are not cold reads from the SSD.
