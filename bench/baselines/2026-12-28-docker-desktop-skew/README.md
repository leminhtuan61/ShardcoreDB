# 2026-12-28-docker-desktop-skew

ShardcoreDB against Valkey 9.2.2 (one process, `io-threads` 2 on 2 cores and 3 on 4 cores) with
keys from a Zipf distribution and with one hot key, 3 runs per server interleaved, 30 s per
test. Server: `main` at `1c7d3ee`.

Measured on a laptop: Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop 24.0.6 with a Linux
VM of 8 vCPUs and 7.7 GB (kernel 6.4.16-linuxkit), the load generator (memtier 2.6.2) in the
same VM on the vCPUs the server does not have. These are laptop VM figures; they say nothing
about more than 4 cores or about real Linux hardware. The tables and what they show are in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#skewed-and-hot-keys).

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
| `skew-2c/` | 08:11:29 to 08:46:27 | 8.50 / 5.93 |
| `skew-2c-p16/` | 08:46:47 to 09:13:55 | 4.51 / 5.16 |
| `skew-4c-p16/` | 09:13:58 to 09:41:42 | 5.16 / 8.38 |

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
T="get mixed get-zipf-e0.99 mixed-zipf-e0.99 get-zipf-e1.2 mixed-zipf-e1.2 get-zipf-e1.5 mixed-zipf-e1.5 get-hot set-hot"
PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 \
  TARGETS="shardcoredb valkey-io2" TESTS="$T" RUN_ID=skew-2c ./bench/run.sh
T="get set get-zipf-e0.99 mixed-zipf-e0.99 get-zipf-e1.5 mixed-zipf-e1.5 get-hot set-hot"
PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=16 \
  TARGETS="shardcoredb valkey-io2" TESTS="$T" RUN_ID=skew-2c-p16 ./bench/run.sh
PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-3 CLIENT_CPUS=4-7 PIPELINE=16 \
  TARGETS="shardcoredb valkey-io3" TESTS="$T" RUN_ID=skew-4c-p16 ./bench/run.sh

# The tables, with the CPU of every server thread:
python3 bench/compare.py --threads bench/baselines/2026-12-28-docker-desktop-skew/*/
```

## Discarded and notes

Nothing was discarded. Run 1 of ShardcoreDB's `get-hot` in `skew-2c/` (178,561 ops/s, against
282,864 and 290,385 in runs 2 and 3) had a second with no request answered and 80 involuntary
context switches per second on a pinned thread (`threads.csv`): the VM stopped the server's
threads. No sleep or wake was logged. It is kept and shows in the range.
