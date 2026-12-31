# 2026-12-31-docker-desktop-output-limit

What it costs a plain ShardcoreDB server (one started without `--peers`) that the hard
output limit is looked at after every reply, and not once per iteration of a thread's loop.
Two builds of ShardcoreDB, interleaved in every invocation, each run on a fresh server.

- `before` is `84fa363`, the commit the change starts from.
- `after` is the change: the limit is looked at after every result that another thread
  sends back and when the input of a receive buffer has been parsed, and a connection that
  has been given up frees its replies once.

| Build | Target of `run.sh` | Commit | Binary, sha256 |
|---|---|---|---|
| `before` | `shardcoredb-base` | `84fa3634b3ae487997bad5677eb3f18212e096bf` | `c217455bf05462d64db07ae3771576f0b8dde9afc31dd46bb93effdad56294f4` |
| `after` | `shardcoredb` | `62d026b6adcb9b226606e09521c24d1224a7ab0b` | `514264f138516ba34ca03aa7e627a8cdda0d6d9b803c20b3d70f5f15d6e8dc24` |

The commits and hashes are in `env.txt` and `conditions.txt` of every invocation. The
commit of `after` is the change as it was when measured; it was rebased afterwards onto
commits that change documentation only, so the commit in the history has another id and
the same `crates/`, `Cargo.toml` and `Cargo.lock`.

**These are laptop figures**: Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop 24.0.6 with a
Linux VM of 8 vCPUs and 7.7 GB (kernel 6.4.16-linuxkit), the load generator (memtier 2.6.2)
in the same VM on the vCPUs the server does not have. They say nothing about more than 4
cores or about real Linux hardware. The tables are in [`tables.md`](tables.md), the output
of [`tables.py`](tables.py); what they show is in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#the-hard-output-limit-looked-at-after-every-reply-2026-12-31).

## Invocations

150 connections, pipeline 16, 1,000,000 keys, 32-byte values, 3 runs per build, 30 s per
test, `PROFILE=hw STRICT=1`.

| Directory | Cell | Tests | Local time, 2026-12-31 | macOS load (1 min): at start, lowest, mean, highest during | Other containers, all paused |
|---|---|---|---|---|---|
| `1c-p16/` | 1 core | `get set mixed mget16` | 09:56:36 to 10:10:45 | 7.2, 4.1, 5.1, 6.5 | 3, then 2 (1.40 GiB, then 1.11 GiB) |
| `2c-p16/` | 2 cores | the same | 10:10:52 to 10:25:46 | 5.0, 3.3, 6.5, 7.7 | 2 (1.11 GiB) |
| `4c-p16/` | 4 cores | `mget16 mset16` | 10:25:54 to 10:34:58 | 5.5, 4.8, 9.9, 24.8 | 2 (1.11 GiB) |

The check is on the path of results that come back from other threads, so the 4-core cell
has the two tests in which every command is split over the threads. With 1 core nothing
comes from another thread; that cell measures the check after each receive buffer.

`conditions.txt` in each directory has the exact times, the macOS load average and swap, the
power source, `docker ps`, the paused containers with their memory, the free memory of the
VM, the `pmset -g log` check, a summary of the once-a-minute samples (`host-samples.tsv`)
and the sha256 of the server binaries in the images.

## Conditions

- **The lock.** A lock directory shared by every benchmark run on the machine was held from
  09:53:14 to 10:35:05. The 1-minute load average of macOS was 81 when it was taken (other
  work was building); the first invocation started 3 minutes later, when the containers of
  other work were paused and the load average was below 8.
- **Other containers.** Other work shares the VM; its containers were paused while the
  lock was held. No container of other work was in state running at the start or the end
  of any invocation, nor in any of the 38 once-a-minute samples.
- **Load of the Mac.** Every invocation started with the 1-minute load average of macOS
  below 8, and it stayed below 8 in every sample of `1c-p16/` and `2c-p16/`. **In `4c-p16/`
  it was above 8 in 5 of 9 samples** (24.8 at 10:32:00, 14.8 and 11.2 in the two minutes
  after). A 4-core cell keeps all 8 vCPUs busy by itself, so part of that is the benchmark;
  the laptop was not otherwise known to be idle. The run-to-run spreads of that cell are
  1.9% to 3.6%.
- **The VM.** The preflight ran with `STRICT=1` and its default limits and gave no warning
  in any invocation, after waiting 0, 45 and 60 s for the VM's load average. The VM had 6.7
  to 7.1 GB available and swapped out nothing during the slot.
- **Power.** AC power; `caffeinate -s -i` ran for the slot; `pmset -g log` showed no sleep,
  wake, thermal or CPU limit event inside any invocation.
- **Client-bound cells.** memtier used 70% or more of its vCPUs in both tests of `4c-p16/`,
  for both builds (74% to 81%): that cell is client-bound. In `1c-p16/` and `2c-p16/` it
  used 22% to 58%.

## Commands

From the repository root, at the commit of `after`:

```sh
C="PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 PIPELINE=16 SHARDCOREDB_BASE_REF=84fa3634b3ae487997bad5677eb3f18212e096bf"
T="shardcoredb shardcoredb-base"
env $C SERVER_CPUS=0   CLIENT_CPUS=1-7 TARGETS="$T" TESTS="get set mixed mget16" RUN_ID=output-limit-1c-p16-0956 ./bench/run.sh
env $C SERVER_CPUS=0-1 CLIENT_CPUS=2-7 TARGETS="$T" TESTS="get set mixed mget16" RUN_ID=output-limit-2c-p16-1010 ./bench/run.sh
env $C SERVER_CPUS=0-3 CLIENT_CPUS=4-7 TARGETS="$T" TESTS="mget16 mset16" RUN_ID=output-limit-4c-p16-1025 ./bench/run.sh
```

The tables, and the harness's own comparison of the two builds:

```sh
python3 bench/baselines/2026-12-31-docker-desktop-output-limit/tables.py > bench/baselines/2026-12-31-docker-desktop-output-limit/tables.md
for d in bench/baselines/2026-12-31-docker-desktop-output-limit/*/; do python3 bench/compare.py "$d"; done
```

The images were built before the slot with `cargo build -j 4` in place of `cargo build` in
`bench/shardcoredb.Dockerfile` (other work shares the machine); the binaries are those in
the table above.

## Files

Each directory holds what `bench/run.sh` wrote: `results.csv` (one row per run, build and
step), `summary.md`, `env.txt`, `preflight.txt`, `threads.csv`, and with them
`conditions.txt` and `host-samples.tsv` (one line a minute: macOS load, containers of other
work running and paused, and the VM's load and available memory, which are missing in the
samples taken while no load generator was up). The per-step raw files are not committed.

## How a difference is read

Every figure is the median of the 3 runs with the lowest and the highest run. A build is
"ahead" in a cell only when every run of it is above every run of the other and the ratio
of the medians differs from 1 by more than the larger of the two run-to-run spreads
((highest - lowest) / median); every other cell is "overlap". `bench/compare.py` applies
the first condition only.

## Discarded and notes

- Nothing was discarded; every invocation started at its first try.
- One cell reads "after ahead": `set` at 1 core, ratio 1.011 with spreads of 0.8% and
  0.7%. With 1 core no result comes from another thread and the change adds a comparison
  per receive buffer; nothing in it makes `SET` faster. It is one cell of ten and is read
  as what three runs can do, not as a gain.
- `mget16` at 2 cores has spreads of 5.3% and 10.4% (one run of each build is low): that
  cell excludes only a large cost.
