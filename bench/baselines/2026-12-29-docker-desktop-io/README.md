# 2026-12-29-docker-desktop-io

The io_uring network path before and after deferred task running: this branch
(`shardcoredb`), `main` built by the `shardcoredb-base` target, and Valkey 9.2.2 (one
process, `io-threads` 1, 2 and 3 on 1, 2 and 4 cores) in every invocation, 3 runs per server
interleaved, 30 s per test.

Measured on a laptop: Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop 24.0.6 with a Linux
VM of 8 vCPUs and 7.7 GB (kernel 6.4.16-linuxkit), the load generator (memtier 2.6.2) in the
same VM on the vCPUs the server does not have. These are laptop VM figures; they say nothing
about more than 4 cores or about real Linux hardware. The tables and what they show are in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#the-io_uring-network-path-2026-12-29).

## Builds

| Invocations | `shardcoredb` (this branch) | `shardcoredb-base` (`main`) |
|---|---|---|
| `2c-p1/`, `2c-p16/` | `dced11c`, an earlier commit of this branch: deferred task running, reply lengths written by hand, with a `reserve` before each length that was removed afterwards | `c56622c` |
| `1c-p1/`, `1c-p16/`, `churn-2c/` | `250e49b` and `9c1084f` (the same source): deferred task running and reply lengths written by hand | `c56622c` |
| `4c-p1/`, `4c-p16/`, `conns-1002-2c/`, `1c-p16-b/` | `d848ff2`: deferred task running only, on top of `c471d1c` | `c471d1c`, which writes reply lengths by hand (#41) |

`c56622c` and `83d3e5b` have the same `crates/`. Between `c56622c` and `c471d1c` the server
changed only in the multi-key commands (#41), which includes writing reply lengths by hand;
the replication crate added since is not linked into the server. `env.txt` names the
source and, from `1c-p1/` on, the sha256 of both binaries. The `RUN_ID` of each invocation was its directory name with `io-` in front.

## Before every measurement

A lock directory kept other benchmark runs of this project off the machine for the length of
each invocation, and `docker ps` showed no container before it started; the harness then
ran one database server at a time (the containers of each invocation are listed in
`env.txt`). The preflight ran with `STRICT=1` and gave no warning (`preflight.txt`): the VM's
1-minute load average was below 1 at the start and the VM paged nothing (its swap held about
290 MB from earlier). `caffeinate -s -i` kept the Mac awake, and `pmset -g log` showed no sleep
in the range of any invocation. The Mac had been asleep until 07:09:11 on 2026-12-29, 40 s
before `1c-p1/` started: from then until 07:44:37 it was in a maintenance wake (DarkWake,
display off), held awake by `caffeinate`, so `1c-p1/`, `1c-p16/` and the start of
`churn-2c/` ran in that state. The servers were interleaved, so the comparison between them
holds, but `1c-p16-b/`, run with the Mac fully awake, is faster for all three servers. The Mac itself was not idle: other applications kept its
1-minute load average between 4 and 20 (the start and end values are in `env.txt`).

| Invocation | Local time |
|---|---|
| `2c-p1/` | 2026-12-28 21:27 to 21:44 |
| `2c-p16/` | 2026-12-28 21:44 to 22:02 |
| `1c-p1/` | 2026-12-29 07:09 to 07:27 |
| `1c-p16/` | 2026-12-29 07:27 to 07:44 |
| `churn-2c/` | 2026-12-29 07:44 to 07:52 |
| `4c-p1/` | 2026-12-29 10:10 to 10:27 |
| `4c-p16/` | 2026-12-29 10:27 to 10:45 |
| `conns-1002-2c/` | 2026-12-29 10:45 to 10:54 |
| `1c-p16-b/` | 2026-12-29 10:55 to 11:03 |

## Files

Each invocation directory holds what `bench/run.sh` wrote: `results.csv` (one row per run,
server and step), `summary.md`, `env.txt`, `preflight.txt`, `threads.csv` (CPU time and
context switches of every server thread per step). The per-step raw files are not committed.
`profile.md` has the profile behind the table of where the time goes, and how it was taken.

## Commands

From the repository root, in this order. `SHARDCOREDB_BASE_REF` was the default (`main`,
then `c56622c`) for the first five and `c471d1c` for the rest.

```sh
for p in 1 16; do
  PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=$p \
    TARGETS="shardcoredb shardcoredb-base valkey-io2" TESTS="get set mixed" RUN_ID=io-2c-p$p ./bench/run.sh
done
for p in 1 16; do
  PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0 CLIENT_CPUS=1-7 PIPELINE=$p \
    TARGETS="shardcoredb shardcoredb-base valkey-io1" TESTS="get set mixed" RUN_ID=io-1c-p$p ./bench/run.sh
done
PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 \
  TARGETS="shardcoredb shardcoredb-base valkey-io2" TESTS="get-churn" RUN_ID=io-churn-2c ./bench/run.sh

export SHARDCOREDB_BASE_REF=c471d1c
for p in 1 16; do
  PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-3 CLIENT_CPUS=4-7 PIPELINE=$p \
    TARGETS="shardcoredb shardcoredb-base valkey-io3" TESTS="get set mixed" RUN_ID=io-4c-p$p ./bench/run.sh
done
PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=167 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 \
  VALKEY_MAXCLIENTS=20000 TARGETS="shardcoredb shardcoredb-base valkey-io2" TESTS="get" RUN_ID=io-conns-1002-2c ./bench/run.sh
PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0 CLIENT_CPUS=1-7 PIPELINE=16 \
  TARGETS="shardcoredb shardcoredb-base valkey-io1" TESTS="get" RUN_ID=io-1c-p16-b ./bench/run.sh

for d in bench/baselines/2026-12-29-docker-desktop-io/*/; do python3 bench/compare.py --threads "$d"; done
```

`compare.py` is run on one directory at a time because `1c-p16/` and `1c-p16-b/` are the same
cell against two builds of `main`, and it would merge them.

## Discarded and notes

- The first 2-core invocations ran before the harness recorded the sha256 of the binaries.
  Their `shardcoredb-base` image was later checked against two clean builds of `c56622c`
  without any cache: the binary was the same, so they measured `c56622c`.
- Between the 2-core and the 1-core invocations a `reserve` before each reply length was
  removed from the branch: a microbenchmark showed it made the encoder slower, by about 1 ns
  per reply.
- Before `4c-p1/`, a container of another task of this project (a coverage run) started in
  the VM after the lock was taken; it was stopped before the invocation began, and the
  preflight found the VM idle.
