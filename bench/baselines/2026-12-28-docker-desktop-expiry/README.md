# 2026-12-28-docker-desktop-expiry

ShardcoreDB against Valkey 9.2.2 (one process, `io-threads 2`) on 2 cores: 5,000,000 keys
expiring at one instant under the `mixed` load (3 runs per server interleaved), and a run of
two hours with overwrites and expiry (one run per server). Server: `main` at `b3ee5f0`.

Measured on a laptop: Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop 24.0.6 with a Linux
VM of 8 vCPUs and 7.7 GB (kernel 6.4.16-linuxkit), the load generator (memtier 2.6.2) in the
same VM on the vCPUs the server does not have. These are laptop VM figures; they say nothing
about more than 4 cores or about real Linux hardware. The tables and what they show are in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#mass-expiry-under-load).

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
| `expiry-2c/` | 12:19:03 to 12:43:29 | 5.39 / 5.11 |

## Files

Each invocation directory holds what `bench/run.sh` wrote: `results.csv` (one row per run,
server and step), `summary.md`, `env.txt` (kernel, Docker, image digests, parameters, the
source commit, the machine state), `preflight.txt`, `hostinfo.txt`, `threads.csv` (CPU time
and context switches of every server thread per step), `info-memory.txt` (`INFO memory` after
the load) and `conditions.txt`. The per-step raw files are not committed, except
for the `expiry` and `longrun` steps, under `raw/run<N>/<server>/<step>/`: `samples.txt` (the sampler: RSS, DBSIZE, `used_memory`, `log_dead_bytes`), `memtier-timeseries.json`
(memtier's per-second figures), `meta`, `client.times` and `info_memory.*`, and next to them the
server's `info_end.txt` and `server.log`. `expiry-summary.csv`, `expiry.csv` (one row per second)
and `longrun.csv` are written by `bench/timeline_report.py`.

The `source` line of `env.txt` names a commit of the branch that added these tests, made on
`b3ee5f0`; those commits change only `bench/`, so the server built from them is that of
`b3ee5f0`.

## Commands

From the repository root, in this order:

```sh
PROFILE=hw STRICT=1 RUNS=3 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 \
  KEYS=1000000 EXPIRY_KEYS=5000000 TARGETS="shardcoredb valkey-io2" TESTS=expiry RUN_ID=expiry-2c ./bench/run.sh
PART_6B_CMD

python3 bench/timeline_report.py bench/baselines/2026-12-28-docker-desktop-expiry/expiry-2c
```

## Discarded and notes

Nothing was discarded.
