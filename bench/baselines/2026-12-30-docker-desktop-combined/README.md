# 2026-12-30-docker-desktop-combined

One set of figures for `main` after four performance changes, taken in one day on one
machine: multi-key commands as one message per shard (#41), prefetch hints for batched index
lookups (#51), io_uring deferred task running (#57) and hot keys (#38). Three servers,
interleaved in every throughput invocation:

- `shardcoredb`: `main` at `77b89fe` (the `source` line of every `env.txt`), default build:
  the `replication` feature off, hot keys at their defaults. It also contains the index
  segments that shrink below half full (#82) and the cleaner fix on refused writes (#84).
- `shardcoredb-base`: `main` at `83d3e5b` (`SHARDCOREDB_BASE_REF=83d3e5b`), the first parent of
  the merge of #41 (`58b9b1a`), so the last commit of `main` before the first of the four
  changes. It has no `MSET`: `mset16` is skipped for it (`info-memory.txt` holds its error
  reply) and has no base column.
- Valkey 9.2.2, one process, `io-threads` 1, 2 and 3 on 1, 2 and 4 cores (`valkey-io1`,
  `valkey-io2`, `valkey-io3`), the values the earlier baselines use.

Every `env.txt` and `conditions.txt` records the same two binaries (sha256):
`shardcoredb` `54124d98…d60356`, `shardcoredb-base` `b9a28a0d…c8cad2`.

**These are laptop figures**: Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop 24.0.6 with a
Linux VM of 8 vCPUs and 7.7 GB (kernel 6.4.16-linuxkit), the load generator (memtier 2.6.2)
in the same VM on the vCPUs the server does not have. They say nothing about more than 4
cores or about real Linux hardware. The tables and what they show are in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#the-four-performance-changes-together-2026-12-30);
[`tables.md`](tables.md) is the full output of [`tables.py`](tables.py), with latency, RSS and
CPU for every server and cell.

## Invocations

| Directory | What | Local time, 2026-12-30 | macOS load (1 min): at start, mean and highest during | Other containers, all paused |
|---|---|---|---|---|
| `mem-static/` | memory suite, static: 1,000,000 keys, 32-byte and mixed values, `shardcoredb` and `valkey`, 3 repeats | 12:25:54 to 12:29:04 | 6.7, not sampled | none |
| `mem-churn/` | memory suite, churn, `shardcoredb` only, 3 repeats | 12:29:07 to 12:34:54 | 4.7, not sampled | none |
| `1c-p1/` | 1 core, pipeline 1 | 13:16:01 to 13:57:23 | 7.2, 5.1, 7.2 | 2 (805 MiB) |
| `1c-p16/` | 1 core, pipeline 16 | 14:14:32 to 14:52:46 | 6.3, 4.9, 7.7 | 2 (539 MiB) |
| `2c-p1/` | 2 cores, pipeline 1 | 15:09:21 to 15:49:16 | 7.5, 7.6, 12.5 | 2, then 1 (542, then 217 MiB) |
| `2c-p16/` | 2 cores, pipeline 16 | 16:35:51 to 17:15:18 | 5.0, 6.7, 11.5 | 3, then 1 (356 MiB at the end) |
| `4c-p1/` | 4 cores, pipeline 1 | 18:05:54 to 18:44:55 | 2.2, 10.2, 14.5 | 4 (2.76 GiB) |
| `4c-p16/` | 4 cores, pipeline 16 | 19:35:12 to 20:13:35 | 3.8, 8.8, 12.2 | 4 (1.86 GiB) |
| `afterdel-1/` to `-3/`, `fresh-2/`, `fresh-3/` | after deletes, `shardcoredb` only, 2 cores, pipeline 1, one run per invocation, alternating | 21:00:48 to 21:17:23 | 5.4 to 7.0 at the starts; means 6.3 to 11.7, highest 14.0 | 4 |
| `afterdel-6/`, `fresh-7/`, `afterdel-7/` | the same, three more invocations | 23:20:17 to 23:27:32 | 6.0 to 7.0 at the starts; means 6.9 to 7.1, highest 8.5 | 3 |

`conditions.txt` in each directory has the exact times, the macOS load average and swap, the
power source, `docker ps`, the paused containers with their memory, the free memory of the
VM, the `pmset -g log` check, the load and the containers sampled once a minute during the
invocation, and the sha256 of the server binaries in the images.

## Conditions

- **The lock.** A lock directory shared by every benchmark run on the machine was held for
  each slot: 12:18:54 to 12:34:57 (builds, a short trial run, memory), 13:15:00 to 13:57:30,
  14:12:30 to 14:52:50, 15:07:50 to 15:49:20, 16:34:20 to 17:15:22, 18:00:22 to 18:45:00,
  19:30:01 to 20:13:40, 20:58:40 to 21:17:34, 23:16:23 to 23:27:41. Between two slots the
  lock was free for 15 minutes up to the slot of `2c-p1/` and for 45 minutes from then on. A
  first try at `1c-p1/` held the lock from 12:49:57 to 13:00:00, and a slot from 22:02:34 to
  22:31:23 was meant for more after-deletes invocations; neither measured anything (see
  the notes).
- **Other containers.** Other work shares the VM. From `1c-p1/` on, its containers were
  paused (`docker pause`) while the lock was held: no container other than those of the
  harness was in state running at the start or the end of any invocation, nor in any of the
  once-a-minute samples. Paused containers use no CPU but keep their memory: 0.2 to 2.8 GiB;
  the VM had 6.3 to 7.2 GB available at the start and the end of every invocation. During
  the two memory invocations no other container existed.
- **Load of the Mac.** An invocation started only with the 1-minute load average of macOS
  below 8. The Mac was not idle: other applications ran all day, and 8.9 to 9.3 GB of its
  swap were in use. During the 1-core invocations the load stayed between 3.5 and 7.7.
  During the 2-core invocations it was above 8 in 17 and 6 of 40 samples, during the 4-core
  invocations in 35 and 32 of 39: the benchmark itself keeps up to 8 vCPUs busy there
  (server threads plus 6 memtier threads), and its share of the load cannot be separated
  from that of other applications. The after-deletes invocations are short, and the load
  moved more between them: `afterdel-3/` ran at 11.7 on average.
- **The VM.** The preflight ran with `STRICT=1` and gave no warning in any committed
  invocation (`preflight.txt`): after waiting up to 75 s the VM's 1-minute load average was
  below 1 and the VM paged nothing (its swap held about 460 MB from earlier). The three
  invocations after 23:16 ran with the limit of that check at 3 instead of 1
  (`PREFLIGHT_MAX_LOAD=3`), and two of them started with the VM's load average at 2.2 and
  2.3 while no container was running: see the notes.
- **Power.** AC power; `caffeinate -s -i` ran for every slot; `pmset -g log` showed no sleep,
  wake, thermal or CPU limit event inside any invocation, and `pmset -g therm` recorded no
  thermal or performance warning.
- **Client-bound cells.** memtier used 70% or more of its vCPUs in at least one run in: at 2
  cores and pipeline 1, `get`, `set`, `mixed`, `get-zipf-e1.5` for both ShardcoreDB builds and
  `get-hot` for `shardcoredb`; at 2 cores and pipeline 16, `get-zipf-e1.5` for `shardcoredb`,
  `get-hot` for both builds and `mixed-hot` for the base; at 4 cores and pipeline 1, every
  cell of every server except Valkey in `mset16`; at 4 cores and pipeline 16, every cell of
  both builds, and Valkey in `get`, `mixed`, `get-zipf-e1.5`, `get-hot` and `mixed-hot`. No
  cell at 1 core. Such a row is a lower bound for that server.

## Test order

Every server of a throughput invocation, in a fresh container each run: load 1,000,000 keys,
10 s of warm-up, then `get`, `set`, `mixed`, `mget16`, `get-zipf-e1.5` (preceded by the load
of the Zipf key set), `get-hot`, `mixed-hot` (preceded by the load of the hot key), `mset16`.
`mset16` is last because the base build skips it and it adds up to 1,000,000 keys: every
earlier test then sees the same history on all three servers. No test deletes keys. Within a
run the servers follow each other as `shardcoredb`, `shardcoredb-base`, Valkey.

The after-deletes invocations run `get`, `mget16` on a freshly loaded server (`fresh-*`), or
`del1`, `del4`, `del16`, `get`, `mget16` (`afterdel-*`); each `del<N>` loads 2,400,000 keys
of its own and deletes every one of them.

## Commands

From the repository root at `77b89fe`, in this order:

```sh
# Memory (2 server cores, the default split).
STRICT=1 PREFLIGHT_WAIT=300 VALUE_CONTENT=random HEADROOM_MB=2048 PARTS=static KEY_COUNTS=1000000 \
  CELLS="32:ttl mixed:ttl" REPS=3 TARGETS="shardcoredb valkey" RUN_ID=combined-mem-static ./bench/memory.sh
STRICT=1 PREFLIGHT_WAIT=300 VALUE_CONTENT=random HEADROOM_MB=2048 PARTS=churn REPS=3 \
  TARGETS="shardcoredb" RUN_ID=combined-mem-churn ./bench/memory.sh

# Throughput: <server cpus> <client cpus> <valkey target> are
# 0 1-7 valkey-io1, 0-1 2-7 valkey-io2 and 0-3 4-7 valkey-io3; pipeline 1, then 16.
T="get set mixed mget16 get-zipf-e1.5 get-hot mixed-hot mset16"
PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 \
  SERVER_CPUS=0 CLIENT_CPUS=1-7 PIPELINE=1 SHARDCOREDB_BASE_REF=83d3e5b \
  TARGETS="shardcoredb shardcoredb-base valkey-io1" TESTS="$T" RUN_ID=combined-1c-p1 ./bench/run.sh

# After deletes, alternating, RUN_ID=combined-fresh-<i> and combined-afterdel-<i>.
A="PROFILE=hw STRICT=1 RUNS=1 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 TARGETS=shardcoredb DEL_KEYS=2400000"
env $A TESTS="get mget16" RUN_ID=combined-fresh-2 ./bench/run.sh        # fresh-7: with PREFLIGHT_MAX_LOAD=3 PREFLIGHT_WAIT=120
env $A TESTS="del1 del4 del16 get mget16" RUN_ID=combined-afterdel-2 ./bench/run.sh

# The tables (tables.md is this output), and the harness's own comparison per cell.
python3 bench/baselines/2026-12-30-docker-desktop-combined/tables.py
for d in bench/baselines/2026-12-30-docker-desktop-combined/[124]c-p*/; do python3 bench/compare.py "$d"; done
```

The directory of an invocation is its `RUN_ID` without `combined-`.

## Files

Each throughput directory holds what `bench/run.sh` wrote: `results.csv` (one row per run,
server and step), `summary.md`, `env.txt`, `preflight.txt`, `threads.csv`, and with them
`conditions.txt` and `info-memory.txt`: the `INFO memory` reply of every server after the
load and before and after every measured step, under `== <run>/<server>/<step>` headings.
The two memory directories hold `results.csv`, `summary.md`, `env.txt`, `preflight.txt`,
`conditions.txt` and the raw readings under `mem/`. The per-step raw files of `run.sh` are
not committed.

## How a difference is read

`tables.py` gives every figure as the median of the runs with the lowest and the highest
run. Two servers differ in a cell only when every run of one is above every run of the
other and the ratio of the medians differs from 1 by more than the larger of the two
run-to-run spreads ((highest - lowest) / median); every other cell is "overlap".
`bench/compare.py` applies the first condition only.

## Discarded and notes

- A trial run (5 s per test, 200,000 keys) built both images and checked that every test
  runs on every server. It is not committed.
- `4c-p16/`: the first start ended at the strict preflight after 2.5 minutes, before any
  server ran; its report was not kept. The second start, the committed one, had no warning.
- `fresh-1/` and `fresh-6/` ended at the strict preflight (the VM paged one page during the
  2 s sample) and measured nothing.
- `fresh-4/`, `afterdel-4/`, `fresh-5/` and `afterdel-5/` (22:02 to 22:31) ended at the strict
  preflight as well: the VM's 1-minute load average stayed at 2.0 to 2.2 through the 300 s
  wait, against a limit of 1, while five containers of other work were paused and none was
  running. What kept it there was not established; tasks of paused containers may count
  in the load average. The last three invocations were therefore started with
  `PREFLIGHT_MAX_LOAD=3 PREFLIGHT_WAIT=120`; everything else in their command is as above.
- The after-deletes cell therefore has 3 fresh and 5 after-delete invocations, numbered as
  they were started.
- `afterdel-3/` ran while the macOS load average was 11.7 on average (highest 14.0); it is
  the lowest run of both tests after the deletes. It is kept.
- `main` moved during the day, from `77b89fe` to `3e4eec3` (#87 to #93). Every invocation
  measured `77b89fe`; the later `main` was not measured.
- Nothing else was discarded.
