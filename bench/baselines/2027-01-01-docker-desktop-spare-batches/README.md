# 2027-01-01-docker-desktop-spare-batches

Why the bound on the emptied batches a thread keeps (#97) costs a plain ShardcoreDB server
throughput with 4096-byte values at 4 cores, and two ways to repair it. Builds of
ShardcoreDB only, every server started without `--peers`, interleaved, each run on a fresh
server. What the figures show is in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#the-bound-on-spare-batches-cause-and-repair-2027-01-01);
the tables are in [`tables.md`](tables.md), the output of [`tables.py`](tables.py).

**These are laptop figures**: Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop 24.0.6 with a
Linux VM of 8 vCPUs and 7.7 GB (kernel 6.4.16-linuxkit), the load generator (memtier 2.6.2)
in the same VM on the vCPUs the server does not have. They say nothing about more than 4
cores or about real Linux hardware.

## Builds

`main` is `63641ef8d7cdc64079da0b6f990ede1f7a43b3d2`; the crates of the commits after it up
to the change are the same. The other builds are that commit with what is named here, in
`crates/shardcoredb/src/worker.rs`.

| Build | What a thread may keep of emptied batches | Binary, sha256 |
|---|---|---|
| `old` | `MAX_SPARE_BYTES = 64 * MAX_IDLE_CAPACITY`: 64 batches of up to 1 MiB, as before #97 | `35ac127675d9800b48d092d830c4810db232cc01d6c96d5d006b4620b32a64a1` |
| `main` | 4 MiB | `572523f955769ce568d629b3afc78f20f8ba83b86f30f325a75e2fc5cd0f3040` |
| `8 MiB` | `MAX_SPARE_BYTES = 8 * MAX_IDLE_CAPACITY` | `f6444a00900438b0c15d2c21650c4a79d0a3891a388e7a6ce2cf479339fbc12a` |
| `16 MiB`, first invocation | `MAX_SPARE_BYTES = 16 * MAX_IDLE_CAPACITY` | `cd392429f1a12fe3271fc71d5ca7b23bc260d4742adb6edfc8f12d4845bf4d89` |
| `16 MiB`, second invocation | the same, with a longer comment (line numbers are in the binary) | `4129bdb2cf7a520f07e21ce610f50ac5c85bfa7565d40d056f5d0b21b68d69d9` |
| `hand-back` | the change: 16 MiB, and surplus batches go back to their thread | `c6b540a9279d55d3543cbacd57687c9a760288091e61acd15bb97394cf43befa` |

The binary of the change was built again from the commit of the pull request and has the
same sha256. `env.txt` names commits that were made for the measurement only and are not in
the repository's history; the table says what is in them.

## Invocations

150 connections, 30 s per test, pipeline 16, `PROFILE=hw STRICT=1`. Local time, 2027-01-01.

| Directory | Cell | Builds | Tests | Runs | Time | macOS load (1 min): lowest, mean, highest |
|---|---|---|---|---:|---|---|
| `4c-p16-v4096-1/` | 4 cores, 4096-byte values, 250,000 keys | `old`, `main`, `16 MiB`, `hand-back` | `get set mixed` | 5 | 00:38 to 01:16 | 5.2, 19.1, 29.8 |
| `4c-p16-v4096-2/` | the same | `main`, `8 MiB`, `16 MiB` | `get set mixed` | 5 | 03:25 to 03:54 | 4.7, 13.2, 34.7 |
| `4c-p16-v4096-3/` | the same | `old`, `main`, `8 MiB`, `hand-back` | `get mixed` | 6 | 07:35 to 08:07 | 6.7, 23.5, 68.6 |
| `memory-1/` | memory, 4 cores, 4096-byte values | `old`, `main`, `hand-back` | `get set mixed` | 1 | 01:23 to 01:28 | 7.4, 24.7, 33.0 |
| `memory-2/` | the same | `old`, `main`, `16 MiB` | the same | 2 | 03:55 to 04:06 | 7.3, 15.2, 31.1 |
| `memory-3/` | the same | `8 MiB`, `hand-back` | the same | 1 | 08:08 to 08:11 | 5.9, 11.5, 17.0 |

The third invocation has no `set`: the loss is smallest there, and the time went into a
sixth run. The throughput of the change with 32-byte values was not measured, nor were 2
cores. In the `memory` directories `binaries.txt` names the binaries, and `change`,
`const8` and `const16` in `memory.tsv` are `hand-back`, `8 MiB` and `16 MiB`.

## Conditions

- **The laptop was in use.** Every invocation started with the 1-minute load average of
  macOS below 8. During the 4-core cells it was above 8 in most samples; a 4-core cell
  keeps all 8 vCPUs busy and brings it there by itself, but not to 30 and more.
- **One run is visibly disturbed**: the first of `4c-p16-v4096-2/`, `16 MiB` (`get` 388,010
  ops/s where the other four are 518,460 to 564,309, `mixed` 258,576, `set` 393,821). The
  load of the Mac went from 8.4 to 34.7 in that minute. It is in every figure; nothing was
  discarded.
- A lock directory shared by every benchmark on the machine was held for every invocation.
  The containers of other work were paused; none was in state running at the start, at the
  end or in any once-a-minute sample.
- AC power, lid open, `caffeinate -s -i`; `pmset -g log` showed no sleep, wake, thermal or
  CPU limit event inside any invocation. The preflight gave no warning.
- memtier used 70% or more of its vCPUs in the cells with a dagger in `tables.md`.

`conditions.txt` in each directory has the load, swap, power source, containers with their
memory, the power events and the sha256 of the binaries; `host-samples.tsv` has one sample a
minute.

## Counts of freed batches and page faults

From builds with counters (batches freed, and `minflt` of `/proc/self/stat`), which are not
in the repository, with the limit set at the start and the hand-back switched off except in
the last column. The machine was in use and nothing was held back for these runs, so their
throughput says nothing. Per 1,000 requests, median [lowest..highest].

4096-byte values, 250,000 keys, 4 threads, 150 connections, pipeline 16, 8 s per test:

| | `old` (5 runs) | 4 MiB (5) | 8 MiB (3) | 16 MiB (5) | `hand-back` (2) |
|---|---:|---:|---:|---:|---:|
| get: batches freed | 7.4 [5.6..11.2] | 10.0 [5.3..10.1] | 9.9 [9.4..10.1] | 11.0 [2.7..12.9] | 2.9 [2.5..3.3] |
| get: MiB freed | 2.2 [1.7..2.6] | 3.0 [2.5..3.1] | 2.9 [2.8..3.0] | 2.6 [1.4..3.0] | 1.5 [1.4..1.6] |
| get: page faults | 240 [199..249] | 307 [260..339] | 271 [220..313] | 287 [156..299] | 200 [141..259] |
| set: batches freed | 5.0 [1.4..7.1] | 6.8 [5.7..7.0] | 5.3 [4.8..6.6] | 5.4 [1.6..7.8] | 0.9 [0.8..1.0] |
| set: MiB freed | 1.8 [0.9..2.1] | 2.3 [1.8..2.6] | 2.2 [2.2..2.4] | 2.0 [1.1..2.3] | 0.6 [0.6..0.7] |
| set: page faults | 87 [68..170] | 138 [48..166] | 92 [70..152] | 119 [66..141] | 50 [39..61] |
| mixed: batches freed | 7.8 [5.6..9.9] | 9.8 [6.6..11.4] | 9.2 [6.8..10.2] | 9.3 [5.2..11.4] | 2.2 [1.8..2.6] |
| mixed: MiB freed | 2.0 [1.7..2.4] | 2.8 [2.4..3.2] | 2.7 [2.3..2.9] | 2.3 [1.6..2.8] | 1.1 [1.1..1.2] |
| mixed: page faults | 113 [58..125] | 188 [127..206] | 114 [102..177] | 108 [84..121] | 98 [59..138] |

32-byte values, 1,000,000 keys, one run of 7 s per test:

| | `old` | 4 MiB | 16 MiB | `hand-back` |
|---|---:|---:|---:|---:|
| get: batches freed | 4.2 | 7.3 | 2.8 | 0.2 |
| get: page faults | 0.03 | 0.04 | 0.07 | 0.04 |
| set: batches freed | 3.4 | 6.4 | 4.0 | 0.1 |
| set: page faults | 0.04 | 0.16 | 0.14 | 0.05 |
| mixed: batches freed | 3.3 | 6.3 | 3.8 | 0.1 |
| mixed: page faults | 0.07 | 0.03 | 0.00 | 0.00 |
| mget16: batches freed | 3.8 | 3.6 | 3.7 | 0.1 |
| mget16: page faults | 10 | 16 | 12 | 6 |

With 32-byte values `get`, `set` and `mixed` free batches only because there are 64 already,
never because of their bytes; `mget16` reaches 4 MiB. The difference between `old` and 4 MiB
in the first three is therefore not the bound but the noise of single runs.

## Commands

From the repository root, `crates/` being those of the build that is the target
`shardcoredb`; `old`, `c8` and `c16` are commits of `main` with the one line of the table
above:

```sh
C="PROFILE=hw STRICT=1 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 PIPELINE=16 SHARDCOREDB_BASE_REF=63641ef8d7cdc64079da0b6f990ede1f7a43b3d2"
L="VALUE_BYTES=4096 KEYS=250000 SERVER_CPUS=0-3 CLIENT_CPUS=4-7"
# 4c-p16-v4096-1: shardcoredb = hand-back
env $C $L RUNS=5 SHARDCOREDB_BASE2_REF=$old SHARDCOREDB_BASE3_REF=$c16 TARGETS="shardcoredb shardcoredb-base shardcoredb-base2 shardcoredb-base3" TESTS="get set mixed" ./bench/run.sh
# 4c-p16-v4096-2: shardcoredb = 16 MiB
env $C $L RUNS=5 SHARDCOREDB_BASE3_REF=$c8 TARGETS="shardcoredb shardcoredb-base shardcoredb-base3" TESTS="get set mixed" ./bench/run.sh
# 4c-p16-v4096-3: shardcoredb = hand-back
env $C $L RUNS=6 SHARDCOREDB_BASE2_REF=$old SHARDCOREDB_BASE3_REF=$c8 TARGETS="shardcoredb shardcoredb-base shardcoredb-base2 shardcoredb-base3" TESTS="get mixed" ./bench/run.sh

python3 bench/baselines/2027-01-01-docker-desktop-spare-batches/tables.py > bench/baselines/2027-01-01-docker-desktop-spare-batches/tables.md
```

The images had tags of their own (`scdb-spare-*`, in `docker-compose.yml` and in the line of
`run.sh` that reads the sha256), because other work used the harness's tags, and were built
before the measurements with `cargo build -j 4`.

The memory runs start one container per build with the flags of the harness (4 threads on
CPUs 0 to 3), load 250,000 keys of 4096 bytes, run memtier on CPUs 4 to 7 with 150
connections and pipeline 16 for 30 s each of `get`, `set` and `mixed`, read `VmRSS` of the
server twice a second, and once more 10 s after the last step.

## How a difference is read

As in the earlier baselines: a build is "ahead" only when every run of it is above every run
of the other and the ratio of the medians differs from 1 by more than the larger of the two
run-to-run spreads ((highest - lowest) / median); every other cell is "overlap". "Rounds
above" in `tables.md` counts the rounds in which one build was above the other and is no part
of that rule.
