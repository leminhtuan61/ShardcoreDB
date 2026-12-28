# 2026-12-28-docker-desktop-index

Measurements of the index lookup path on a laptop (Apple M1 Pro, 16 GB, macOS 14.5, Docker
Desktop 24.0.6 with a Linux VM of 8 vCPUs and 7.7 GB, Linux 6.4.16-linuxkit): a profile of
a lookup, the storage microbenchmarks before and after, and the throughput of the server
before and after against Valkey 9.2.2. These are laptop figures; they say nothing about
real Linux hardware or more than 4 server cores. The tables and what they show are in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#faster-index-lookups-2026-12-28).

| Directory | What it is |
|---|---|
| `profile/` | perf of `get_hit` on `main` in the VM: `before-get_hit.report.txt` (by function), `before-get_hit.annotate.txt` (the instructions of the three hot functions with at least 0.5% of their samples), `before-get_hit.run.txt` (the benchmark's output) |
| `micro-session1/` | criterion output of `benches/store.rs`, before and variant A, 3 runs each on Linux and macOS, run in the order linux-before-1, linux-a-1, macos-before-1, macos-a-1, linux-before-2, ... |
| `micro-session2/` | the same for before, A and B (what is shipped), in the order linux-before-1, linux-a-1, linux-b-1, macos-before-1, macos-a-1, macos-b-1, linux-before-2, ... |
| `micro-discarded/` | the logs of four runs that were stopped and are not used (see below) |
| `throughput-<cores>c-p<pipeline>/` | `bench/run.sh` results: `results.csv`, `summary.md`, `env.txt`, `preflight.txt`, `threads.csv` |

Per microbenchmark run, `<run>/store/<benchmark>/10000000/new/` holds criterion's
`estimates.json`, `sample.json`, `tukey.json` and `benchmark.json`, and `<run>.log` the
program's output (load time, bytes per key, criterion's summary) with the state of the
machine at its start and end: the macOS and VM load averages, and the running containers
with their CPU use. In the logs the shipped version B of session 2 is still called
`after`, and A of session 1 as well; the directories are named by version.

## Versions

| Name | Commit | What |
|---|---|---|
| before | `main`: `c56622c` in session 1, `9a944f8` in session 2 (the storage crate is the same in both, and as in `b3ee5f0`) | |
| A | `main` plus one cache line per index group, and the prefetch hints | tried and not kept |
| B | `main` plus the prefetch hints, the index layout unchanged | the change this directory is about |

## Before every measurement

A lock directory kept other measurements off the machine; it is shared by every
benchmark on the laptop. Before each session the binaries were built, then the session
waited until no container ran, no other process used more than half a core, the macOS
1-minute load average was below 8 and swap was not growing; the state at the start and end
of every run is in its log. `caffeinate -s -i` kept the laptop awake, and `pmset -g log`
shows no sleep or wake in the range of any session.

- Session 1: 19:43 to 19:57 local time. macOS load average 2 to 4.4 at the start of the
  runs, no container running.
- Session 2: 20:20 to 20:42. macOS load average 3 to 7, no container running; a browser
  was playing a video. Another program ran a build and tests on macOS until about 20:19:30,
  while this session's binaries were built and before its first measured run (20:20:31).
- The Mac was using 13.4 to 15.6 GB of swap throughout; RSS on macOS is therefore not
  usable (it reads below the memory the process holds) and is not quoted.

**Discarded:** a first attempt at session 1 began at 19:28 and was stopped at 19:34. The
macOS load average was 78 to 103 and other jobs used several cores in the VM and on macOS;
`get_hit` before read 559 ns against 262 ns in the quiet session. Its logs are in
`micro-discarded/` and none of its figures is used.

## Throughput session

2026-12-29, lock taken at 01:58:55 and released at 03:10:00. The images were built first
(01:59 to 02:14). The laptop then went into idle sleep at 02:17:37 while the session waited
for a quiet machine (`pmset`: Maintenance Sleep, DarkWake at 02:30:15); no run had started.
The session was resumed at 02:30:52 with `caffeinate -s -i` around all of it, and `pmset -g
log` shows no sleep or wake from 02:30:20 to the end. Measured runs: 02:33:43 to 03:10:00.
macOS load average 3.7 to 9 at the start of each invocation; no container but the
harness's own ran (an exited development container of another branch was left alone);
the Mac was using 14.3 to 14.8 GB of swap, and the preflight saw nothing paged in the VM.

| Target | Built from | Image | sha256 of `/usr/local/bin/shardcoredb` |
|---|---|---|---|
| `shardcoredb` | this branch | `3d29921fc99d`, built 2026-12-29 01:59 | `fa3ce30cd5ae802ccc0e0d83686e3281b37874537db214ab6d23e26669123d27` |
| `shardcoredb-base` | `c56622c` (`main` then had the same crates as `9a944f8`) | `868aa9d14372`, built 2026-12-28 12:20 | `a2641b4982883832bab9d453508e9e537ee2650eafd48ee87fce05a2e4f3a81a` |

The base image was older than the session: the layer cache of an earlier build was reused.
Because of a cache bug fixed since, a reused base image could have held a binary of other
sources, so its binary was checked afterwards: two builds of `c56622c` with
`docker build --no-cache` and fresh cargo caches gave the same sha256, so it is the
`c56622c` server and the `shardcoredb-base` figures stand.

## Commands

From the repository root. `$BASE` is a checkout of `main`, `$A` one of variant A.

```sh
# The profile (VM, main): the benchmark binary built by cargo bench in the shardcoredb-dev
# image, profiled from the harness's tools image, pinned to vCPU 2.
docker run --rm --privileged --cpuset-cpus 2 -v shardcoredb-dev-target:/target -v "$PWD/out:/out" \
  scbench-tools:local sh -c 'perf record -F 9999 -e cpu-clock -D 12000 -o /out/before-get_hit.data \
    /target/base/release/.../store-<hash> --bench --profile-time 25 "^store/get_hit/"'
perf report -i before-get_hit.data --stdio --no-children --percent-limit 1
perf annotate -i before-get_hit.data --stdio

# One microbenchmark run in the VM (pinned to vCPU 2), for each of $BASE, $A and this checkout:
docker run --rm --cpuset-cpus 2 --security-opt seccomp=unconfined -v "$SRC:/work" -w /work \
  -v shardcoredb-dev-target:/target -v shardcoredb-dev-cargo-registry:/usr/local/cargo/registry \
  -e CARGO_TARGET_DIR=/target/<version> -e CRITERION_HOME=/work/bench/results/micro/linux-<version>-<run> \
  shardcoredb-dev cargo bench -p shardcoredb-storage --features bench --bench store
# and on macOS:
(cd "$SRC" && CRITERION_HOME=.../macos-<version>-<run> caffeinate -s -i \
  cargo bench -p shardcoredb-storage --features bench --bench store)
# Tables:
python3 bench/criterion_table.py micro-session2/{linux,macos}-{before,a,b}-{1,2,3}

# Throughput, one invocation per row of the table, in this order (2c-p1, 2c-p16, 4c-p1,
# 4c-p16); for 4 cores SERVER_CPUS=0-3 CLIENT_CPUS=4-7 and valkey-io3:
PROFILE=hw STRICT=1 THREADS=6 CLIENTS=25 RUNS=3 DURATION=20 WARMUP=5 FIXED_RATE=0 \
  SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 TARGETS="shardcoredb shardcoredb-base valkey-io2" \
  TESTS="get mixed" RUN_ID=index-2c-p1 ./bench/run.sh
```
