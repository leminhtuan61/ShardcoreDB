# 2026-12-28-docker-desktop-gaps

The cells missing from the 2026-12-23 tables: pipeline 16 on 1 core, and latency at a fixed rate
for `set` and `mixed` on 2 and 4 cores at 50% and 80% of Valkey's closed-loop peaks from those
tables. ShardcoreDB against Valkey 9.2.2 as one process (`io-threads` 1, 2 and 3 on 1, 2 and 4
cores), 5 runs of 60 s per server interleaved, as in the 2026-12-23 round. Server: `main` at
`b3ee5f0`.

Measured on a laptop: Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop 24.0.6 with a Linux
VM of 8 vCPUs and 7.7 GB (kernel 6.4.16-linuxkit), the load generator (memtier 2.6.2) in the
same VM on the vCPUs the server does not have. These are laptop VM figures; they say nothing
about more than 4 cores or about real Linux hardware. The tables and what they show are in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#cells-missing-from-the-2026-12-23-tables).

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
| `main-1c-p16/` | 12:43:41 to 13:07:21 | 4.55 / 3.89 |
| `lat-2c-p1-set-mixed/` | 13:09:33 to 13:53:16 | 2.98 / 4.26 |
| `lat-4c-p1-set-mixed/` | 13:53:33 to 14:37:38 | 3.54 / 5.71 |

## Files

Each invocation directory holds what `bench/run.sh` wrote: `results.csv` (one row per run,
server and step), `summary.md`, `env.txt` (kernel, Docker, image digests, parameters, the
source commit, the machine state), `preflight.txt`, `hostinfo.txt`, `threads.csv` (CPU time
and context switches of every server thread per step), `info-memory.txt` (`INFO memory` after
the load) and `conditions.txt`. The per-step raw files are not committed.

The `source` line of `env.txt` names a commit of the branch that added these tests, made on
`b3ee5f0`; those commits change only `bench/`, so the server built from them is that of
`b3ee5f0`.

## Commands

From the repository root, in this order:

```sh
PROFILE=hw STRICT=1 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-0 CLIENT_CPUS=1-7 PIPELINE=16 \
  TARGETS="shardcoredb valkey-io1" TESTS="get set" RUN_ID=main-1c-p16 ./bench/run.sh
PROFILE=hw STRICT=1 THREADS=6 CLIENTS=25 FIXED_RATE=1 CLOSED_LOOP=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 \
  TARGETS="shardcoredb valkey-io2" TESTS="set mixed" RATE_TESTS="set mixed" \
  RATE_PEAKS="set=150162 mixed=146977" RUN_ID=lat-2c-p1-set-mixed ./bench/run.sh
PROFILE=hw STRICT=1 THREADS=6 CLIENTS=25 FIXED_RATE=1 CLOSED_LOOP=0 SERVER_CPUS=0-3 CLIENT_CPUS=4-7 PIPELINE=1 \
  TARGETS="shardcoredb valkey-io3" TESTS="set mixed" RATE_TESTS="set mixed" \
  RATE_PEAKS="set=268165 mixed=262500" RUN_ID=lat-4c-p1-set-mixed ./bench/run.sh

python3 bench/compare.py bench/baselines/2026-12-28-docker-desktop-gaps/*/
```

The peaks are Valkey's median closed-loop `set` and `mixed` ops/s at 2 and 4 cores in
[`../2026-12-23-docker-desktop-2c/`](../2026-12-23-docker-desktop-2c/README.md) and `-4c/`.

## Discarded and notes

Nothing was discarded.
