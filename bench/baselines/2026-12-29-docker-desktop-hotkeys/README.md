# 2026-12-29-docker-desktop-hotkeys

Hot keys (reads of the most read keys answered from read-only copies on every thread) against
the same server without them and against Valkey 9.2.2 (one process, `io-threads` 2 on 2 cores
and 3 on 4 cores), at pipeline 1. Three servers interleaved in every invocation:

- `shardcoredb`: the branch with hot keys, built from the commit on the `source` line of
  `env.txt` (`de1f891`, the change on `main` at `c471d1c`).
- `shardcoredb-base`: `main` at `c471d1c` (`SHARDCOREDB_BASE_REF`, see below).
- `valkey-io2` or `valkey-io3`.

3 runs per server, 30 s per test after the warm-up. `env.txt` records the sha256 of both
ShardcoreDB binaries.

Measured on a laptop: Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop 24.0.6 with a Linux
VM of 8 vCPUs and 7.7 GB (kernel 6.4.16-linuxkit), the load generator (memtier 2.6.2) in the
same VM on the vCPUs the server does not have. These are laptop VM figures; they say nothing
about more than 4 cores or about real Linux hardware. The tables and what they show are in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#hot-keys-2026-12-29).

## Before every measurement

A lock directory shared by every benchmark run on the machine kept other runs off it for the
length of both invocations. Just before they started, a container of another project's build
was running in the VM; the runs started only after it had exited, and `docker ps` showed no
container at the start of either invocation (`conditions.txt`). The harness then ran one
database server at a time. `caffeinate -s -i` kept the Mac awake, and `pmset -g log` showed no
sleep or wake from 08:59 to 09:54. The preflight ran with `STRICT=1` and gave no warning
(`preflight.txt`): it waited up to 60 s for the VM's 1-minute load average to fall below 1,
and the VM paged nothing (its swap held about 300 MB from earlier, which the preflight records
without a warning). The Mac itself was not idle: its 1-minute load average was 3 to 8 from
other applications, with 6 to 7 GB of swap in use. `conditions.txt` in each directory has the
start and end time, the macOS load average and swap, the power source and the containers.

| Invocation | Local time, 2026-12-29 | macOS load average (1 min) at start / end |
|---|---|---|
| `hotkeys-2c-p1/` | 08:59:28 to 09:26:20 | 3.48 / 5.01 |
| `hotkeys-4c-p1/` | 09:26:20 to 09:53:45 | 5.01 / 7.46 |

## Files

Each invocation directory holds what `bench/run.sh` wrote: `results.csv` (one row per run,
server and step), `summary.md`, `env.txt` (kernel, Docker, image digests, parameters, the
source commit, the sha256 of the ShardcoreDB binaries, the machine state), `preflight.txt`,
`threads.csv` (CPU time and context switches of every server thread per step) and
`conditions.txt`. The per-step raw files are not committed.

## Commands

From the repository root, on the branch with hot keys at `de1f891`, in this order:

```sh
T="get mixed get-zipf-e1.5 get-hot mixed-hot"
PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 \
  SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 SHARDCOREDB_BASE_REF=c471d1c \
  TARGETS="shardcoredb shardcoredb-base valkey-io2" TESTS="$T" RUN_ID=hotkeys-2c-p1 \
  caffeinate -s -i ./bench/run.sh
PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 \
  SERVER_CPUS=0-3 CLIENT_CPUS=4-7 PIPELINE=1 SHARDCOREDB_BASE_REF=c471d1c \
  TARGETS="shardcoredb shardcoredb-base valkey-io3" TESTS="$T" RUN_ID=hotkeys-4c-p1 \
  caffeinate -s -i ./bench/run.sh

# The tables, with the CPU of every server thread:
python3 bench/compare.py --threads bench/baselines/2026-12-29-docker-desktop-hotkeys/*/
```

## Discarded and notes

Nothing was discarded from these two invocations. The pipeline-16 cells were measured earlier
on the same change before it was moved onto the reworked multi-key dispatch of `main`; that
move changed the path the held replies take, so they are not published here and will be
measured again.
