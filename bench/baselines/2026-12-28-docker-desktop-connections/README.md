# 2026-12-28-docker-desktop-connections

ShardcoreDB against Valkey 9.2.2 (one process, `io-threads 2`, `maxclients` 20000) on 2 cores
with 1,002, 5,004 and 10,002 connections, and with connections closed and opened again every
4 requests, 3 runs per server interleaved, 30 s per test. Server: `main` at `1c7d3ee`.

Measured on a laptop: Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop 24.0.6 with a Linux
VM of 8 vCPUs and 7.7 GB (kernel 6.4.16-linuxkit), the load generator (memtier 2.6.2) in the
same VM on the vCPUs the server does not have. These are laptop VM figures; they say nothing
about more than 4 cores or about real Linux hardware. The tables and what they show are in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#many-connections-and-connection-churn).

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
| `conns-1002-2c/` | 11:31:00 to 11:40:49 | 6.34 / 5.60 |
| `conns-5004-2c-b/` | 11:45:42 to 11:56:10 | 6.02 / 5.81 |
| `conns-10002-2c-b/` | 11:56:12 to 12:08:50 | 5.59 / 7.69 |
| `churn-2c/` | 12:08:52 to 12:18:30 | 7.32 / 6.18 |

## Files

Each invocation directory holds what `bench/run.sh` wrote: `results.csv` (one row per run,
server and step), `summary.md`, `env.txt` (kernel, Docker, image digests, parameters, the
source commit, the machine state), `preflight.txt`, `hostinfo.txt`, `threads.csv` (CPU time
and context switches of every server thread per step), `info-memory.txt` (`INFO memory` after
the load) and `conditions.txt`. The per-step raw files are not committed.

The `source` line of `env.txt` names a commit of the branch that added these tests:
`5a532c3` and `da61b12` were made on `1c7d3ee`, before the snapshot fix was merged, and
`1a9d8f6` and later on `b3ee5f0`. Those commits change only `bench/`, so the server built
from them is that of the `main` commit named above.

## Commands

From the repository root, in this order:

```sh
PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=167 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 \
  VALKEY_MAXCLIENTS=20000 TARGETS="shardcoredb valkey-io2" TESTS="get set" RUN_ID=conns-1002-2c ./bench/run.sh
PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=834 KEYS=1000800 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 \
  PIPELINE=1 VALKEY_MAXCLIENTS=20000 TARGETS="shardcoredb valkey-io2" TESTS="get set" RUN_ID=conns-5004-2c-b ./bench/run.sh
PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=1667 KEYS=1000200 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 \
  PIPELINE=1 VALKEY_MAXCLIENTS=20000 TARGETS="shardcoredb valkey-io2" TESTS="get set" RUN_ID=conns-10002-2c-b ./bench/run.sh
PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 \
  TARGETS="shardcoredb valkey-io2" TESTS="get get-churn" RUN_ID=churn-2c ./bench/run.sh

python3 bench/compare.py --threads bench/baselines/2026-12-28-docker-desktop-connections/*/
```

## Discarded and notes

**Discarded:** a first invocation with 5,004 connections and `KEYS=1000000` (`conns-5004-2c`,
11:40 to 11:42) stopped during ShardcoreDB's load: DBSIZE was 1,000,601. With 1,000,000 keys
over 5,004 connections every connection gets 199.8 keys, memtier's key pattern `P` rounds that
up and writes past the end of the range. Nothing was measured; its files are not committed.
The 5,004 and 10,002 connection invocations were run again with a key count that every
connection divides evenly (`-b`).
