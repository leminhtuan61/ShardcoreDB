# 2026-12-28-docker-desktop-multikey

ShardcoreDB against Valkey 9.2.2 (one process, `io-threads` 2 on 2 cores and 3 on 4 cores) with
`MGET`, `EXISTS` and `DEL` of 1, 4 and 16 keys, 3 runs per server interleaved, 30 s per test
(the `del<N>` steps end when their keys are gone). ShardcoreDB does not implement `MSET`; it
was not measured. Server: `main` at `1c7d3ee`.

Measured on a laptop: Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop 24.0.6 with a Linux
VM of 8 vCPUs and 7.7 GB (kernel 6.4.16-linuxkit), the load generator (memtier 2.6.2) in the
same VM on the vCPUs the server does not have. These are laptop VM figures; they say nothing
about more than 4 cores or about real Linux hardware. The tables and what they show are in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#multi-key-commands-across-shards).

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
| `multikey-2c/` | 10:29:04 to 10:59:29 | 5.58 / 4.58 |
| `multikey-4c/` | 10:59:31 to 11:26:09 | 4.58 / 6.94 |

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
T="get mget4 mget16 exists4 exists16 del1 del4 del16"
PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 \
  TARGETS="shardcoredb valkey-io2" TESTS="$T" RUN_ID=multikey-2c ./bench/run.sh
PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-3 CLIENT_CPUS=4-7 PIPELINE=1 \
  TARGETS="shardcoredb valkey-io3" TESTS="$T" RUN_ID=multikey-4c ./bench/run.sh

python3 bench/compare.py --threads bench/baselines/2026-12-28-docker-desktop-multikey/*/
```

## Discarded and notes

Nothing was discarded.
