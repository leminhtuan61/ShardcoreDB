# 2026-12-31-docker-desktop-plain-cost-repeat

Two before/after measurements of a plain ShardcoreDB server (one started without
`--peers`, so with no replication), taken again with 5 runs per build because the first
ones decided nothing. Builds of ShardcoreDB only, interleaved in every invocation, each run
on a fresh server.

- **The bound on spare batches (#97)**, pair (c) of
  [`2026-12-31-docker-desktop-plain-cost/`](../2026-12-31-docker-desktop-plain-cost/README.md).
  `before` is `9e2a975`, `after` is `ea5c8c3`, the merge of #97. The question is one cell of
  the first measurement: `get` with 4096-byte values at 4 cores and pipeline 16, ratio 0.796.
- **The hard output limit looked at after every reply (#104)**, the 4-core cell of
  [`2026-12-31-docker-desktop-output-limit/`](../2026-12-31-docker-desktop-output-limit/README.md).
  `before` is `84fa363`, `after` is `7bc82f0`, the merge of #104.

| Directories | Build | Target of `run.sh` | Commit | Binary, sha256 |
|---|---|---|---|---|
| `spare-*` | `before` | `shardcoredb-base` | `9e2a9758c819ca8677eee5003e739c4749b1624d` | `c65fdfba46a68b7d219301933f681e1eee1d252301bd337fdbc5dcae4edeaae2` |
| `spare-*` | `after` | `shardcoredb` | `ea5c8c3869ac007abd06e01106a35c2c64ed49fe` | `d287d32fb93527c01ff11e01efa9af9d7820d72cf8847352c1b07d70d7776217` |
| `limit-*` | `before` | `shardcoredb-base` | `84fa3634b3ae487997bad5677eb3f18212e096bf` | `c217455bf05462d64db07ae3771576f0b8dde9afc31dd46bb93effdad56294f4` |
| `limit-*` | `after` | `shardcoredb` | `7bc82f0e1352d57e1bf53b41fdef147e124ca841` | `514264f138516ba34ca03aa7e627a8cdda0d6d9b803c20b3d70f5f15d6e8dc24` |

All four binaries are, byte for byte, the ones of the first measurements. The commits and
hashes are in `env.txt` and `conditions.txt` of every invocation.

**These are laptop figures**: Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop 24.0.6 with a
Linux VM of 8 vCPUs and 7.7 GB (kernel 6.4.16-linuxkit), the load generator (memtier 2.6.2)
in the same VM on the vCPUs the server does not have. They say nothing about more than 4
cores or about real Linux hardware. The tables are in [`tables.md`](tables.md), the output
of [`tables.py`](tables.py); what they show is in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#two-of-these-measurements-repeated-2026-12-31).

## Invocations

150 connections, pipeline 16, 5 runs per build, 30 s per test, `PROFILE=hw STRICT=1`.

| Directory | Cell | Tests | Local time | macOS load (1 min): at start, lowest, mean, highest during; samples above 8 | Other containers, all paused |
|---|---|---|---|---|---|
| `spare-4c-p16/` | 4 cores, 250,000 keys, 4096-byte values | `get set mixed mget16 mset16` | 2026-12-31 13:45:23 to 14:13:59 | 3.0, 3.0, 8.8, 12.9; 24 of 30 | 1 (0.44 GiB) |
| `spare-4c-p16-v32/` | 4 cores, 1,000,000 keys, 32-byte values | `get set mixed mget16` | 2026-12-31 22:27:52 to 22:51:01 | 7.4, 7.3, 8.9, 10.1; 24 of 25 | 2 (2.45 GiB) |
| `limit-4c-p16/` | 4 cores, 1,000,000 keys, 32-byte values | `mget16 mset16` | 2026-12-31 22:51:09 to 23:05:48 | 7.8, 5.6, 8.2, 10.1; 10 of 16 | 2 (2.45 GiB) |
| `limit-4c-p16-single/` | the same | `get set` | 2026-12-31 23:47:18 to 2027-01-01 00:01:59 | 7.5, 5.9, 10.5, 14.4; 13 of 16 | 2 (1.04 GiB) |
| `spare-2c-p16-v32/` | 2 cores, 1,000,000 keys, 32-byte values | `get set mixed mget16` | 2027-01-01 00:03:08 to 00:27:07 | 7.2, 6.6, 10.6, 29.9; 18 of 25 | 2 (1.04 GiB) |
| `spare-2c-p16-v32-again/` | the same | the same | 2027-01-01 01:32:22 to 01:55:34 | 7.7, 6.2, 9.7, 14.4; 19 of 25 | 3 (1.17 GiB) |
| `spare-1c-p16/` | 1 core, 250,000 keys, 4096-byte values | the same | 2027-01-01 01:55:44 to 02:20:35 | 6.5, 3.8, 6.5, 8.6; 1 of 26 | 3 (1.17 GiB) |
| `spare-2c-p16/` | 2 cores, 250,000 keys, 4096-byte values | `get set mixed mget16 mset16` | 2027-01-01 02:37:02 to 03:12:53 | 7.7, 4.2, 8.8, 11.9; 28 of 38 | 4 (2.08 GiB) |
| `spare-2c-p16-again/` | the same | the same | 2027-01-01 04:08:55 to 04:39:26 | 7.7, 4.9, 8.5, 15.2; 15 of 32 | 4 (1.87 GiB) |

`conditions.txt` in each directory has the exact times, the macOS load average and swap, the
power source, `docker ps`, the paused containers with their memory, the free memory of the
VM, the `pmset -g log` check, a summary of the once-a-minute samples (`host-samples.tsv`)
and the sha256 of the server binaries in the images.

### The cells, and why

- `spare-4c-p16/` is the cell of the question, with `mixed` added to its tests.
- `spare-4c-p16-v32/` is the same cell with the value size and key count of the published
  throughput figures (32 bytes, 1,000,000 keys, as in
  [`2026-12-30-docker-desktop-combined/`](../2026-12-30-docker-desktop-combined/README.md)):
  does a loss exist only where values are large?
- `spare-2c-p16-v32-again/` and `spare-2c-p16-again/` are the 2-core cells a second time,
  because the spreads of the first were 12% to 31% and 15% to 113%. Both of each are
  published. The second `spare-2c-p16` had spreads of 17% to 83%; it was not run a third time.

## Conditions

- **vCPUs of the load generator.** At 4 cores memtier had 4 vCPUs (`CLIENT_CPUS=4-7`, 6
  threads), the same as in the first measurements: the VM has 8, the server uses the other
  4, and there are no more to give. At 2 cores it had 6 (`2-7`), at 1 core 7 (`1-7`).
- **The lock.** A lock directory shared by every benchmark run on the machine was held for
  every invocation, for at most one hour at a time.
- **Other containers.** Other work shares the VM; its containers were paused while the lock
  was held. No container of other work was in state running at the start or the end of any
  invocation. Two once-a-minute samples show a running container that is not one of the
  harness's named ones: `nifty_dirac`, 22:52:11 in `limit-4c-p16/`, and `dreamy_germain`,
  02:41:00 in `spare-2c-p16/`. The preflight was then waiting for the VM's load average, and
  while it waits it inspects the VM every 15 s with an unnamed `docker run --rm`, which
  Docker gives a name of this form; each was gone at the next sample. That they were the
  preflight's is likely, not shown. The first servers started after 22:53:04 and at
  02:43:14, so no measured step overlaps them, and the invocations count.
- **Load of the Mac.** Every invocation started with the 1-minute load average of macOS
  below 8. A 4-core cell keeps all 8 vCPUs busy by itself, so a load of about 8 is the
  benchmark; the laptop was not idle besides. `spare-2c-p16-v32/` was disturbed: the load
  was 17 to 30 from 00:09:55 to 00:12:47.
- **The VM.** The preflight ran with `STRICT=1` and its default limits and gave no warning,
  except in `spare-2c-p16/`: it refused the first try because the VM's load average was 1.08
  after 300 s (limit 1, `preflight-first-try.txt`), and the invocation ran with
  `PREFLIGHT_MAX_LOAD=3`. At the start and the end of an invocation the VM had 6.7 to 7.1 GB
  available, 6.1 to 6.4 GB in `spare-2c-p16/` and `spare-2c-p16-again/`. Those two swapped out
  100 and 35 pages, the others none.
- **Power.** AC power; `caffeinate -s -i` ran while the lock was held; `pmset -g log` showed
  no sleep, wake, thermal or CPU limit event inside any invocation.
- **Client-bound cells.** A cell is client-bound for a build when memtier used 70% or more
  of its vCPUs in at least one run. At 4 cores that is every test with 32-byte values, and
  `get` and `mixed` with 4096-byte values; `set` with 4096-byte values is just under it
  (highest run 69.9%). No test at 1 or 2 cores is client-bound.

## Commands

From a checkout of `ea5c8c3869ac007abd06e01106a35c2c64ed49fe`:

```sh
C="PROFILE=hw STRICT=1 RUNS=5 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 PIPELINE=16 SHARDCOREDB_BASE_REF=9e2a9758c819ca8677eee5003e739c4749b1624d"
T="shardcoredb shardcoredb-base"
L="VALUE_BYTES=4096 KEYS=250000"
S="VALUE_BYTES=32 KEYS=1000000"
env $C $L SERVER_CPUS=0-3 CLIENT_CPUS=4-7 TARGETS="$T" TESTS="get set mixed mget16 mset16" RUN_ID=repeat-spare-4c-p16 ./bench/run.sh
env $C $S SERVER_CPUS=0-3 CLIENT_CPUS=4-7 TARGETS="$T" TESTS="get set mixed mget16" RUN_ID=repeat-spare-4c-p16-v32 ./bench/run.sh
env $C $S SERVER_CPUS=0-1 CLIENT_CPUS=2-7 TARGETS="$T" TESTS="get set mixed mget16" RUN_ID=repeat-spare-2c-p16-v32 ./bench/run.sh
env $C $S SERVER_CPUS=0-1 CLIENT_CPUS=2-7 TARGETS="$T" TESTS="get set mixed mget16" RUN_ID=repeat-spare-2c-p16-v32-again ./bench/run.sh
env $C $L SERVER_CPUS=0-1 CLIENT_CPUS=2-7 TARGETS="$T" TESTS="get set mixed mget16 mset16" RUN_ID=repeat-spare-2c-p16 ./bench/run.sh
env $C $L SERVER_CPUS=0   CLIENT_CPUS=1-7 TARGETS="$T" TESTS="get set mixed mget16" RUN_ID=repeat-spare-1c-p16 ./bench/run.sh
```

From a checkout of `7bc82f0e1352d57e1bf53b41fdef147e124ca841`:

```sh
C="PROFILE=hw STRICT=1 RUNS=5 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 PIPELINE=16 SHARDCOREDB_BASE_REF=84fa3634b3ae487997bad5677eb3f18212e096bf"
T="shardcoredb shardcoredb-base"
env $C SERVER_CPUS=0-3 CLIENT_CPUS=4-7 TARGETS="$T" TESTS="mget16 mset16" RUN_ID=repeat-limit-4c-p16 ./bench/run.sh
env $C SERVER_CPUS=0-3 CLIENT_CPUS=4-7 TARGETS="$T" TESTS="get set" RUN_ID=repeat-limit-4c-p16-single ./bench/run.sh
```

The tables, and the harness's own comparison of the two builds:

```sh
python3 bench/baselines/2026-12-31-docker-desktop-plain-cost-repeat/tables.py > bench/baselines/2026-12-31-docker-desktop-plain-cost-repeat/tables.md
for d in bench/baselines/2026-12-31-docker-desktop-plain-cost-repeat/*/; do python3 bench/compare.py "$d"; done
```

The images were built before the invocations with `cargo build -j 4` in place of
`cargo build` in `bench/shardcoredb.Dockerfile` (other work shares the machine); the
binaries are those in the table above.

## Files

Each directory holds what `bench/run.sh` wrote: `results.csv` (one row per run, build and
step), `summary.md`, `env.txt`, `preflight.txt`, `threads.csv`, and with them
`conditions.txt` and `host-samples.tsv` (one line a minute: macOS load, containers of other
work running and paused, the three busiest processes of the Mac with applications named by
kind, and the VM's load and available memory, which are missing in the samples taken while
no load generator was up). The per-step raw files are not committed.

## How a difference is read

Every figure is the median of the 5 runs with the lowest and the highest run. A build is
"ahead" in a cell only when every run of it is above every run of the other and the ratio
of the medians differs from 1 by more than the larger of the two run-to-run spreads
((highest - lowest) / median); every other cell is "overlap". `bench/compare.py` applies
the first condition only.

## Discarded and notes

- No measured run was discarded. An earlier attempt at `limit-4c-p16/`, at 14:14, ended while
  its images were being built, because the network was gone, and measured nothing. Its three
  samples of the host had been written to the same `host-samples.tsv`; they were taken out,
  and the summary line in `conditions.txt` was computed again from the 16 that are left.
- A first try at `limit-4c-p16-single/`, at 23:20, was not started: a container of other work
  kept running for 10 minutes.
- In `spare-2c-p16-v32-again/` every `mget16` run of `after` is below every run of `before`
  (274,361 against 275,358 at the closest). The ratio is 0.971 and the larger spread 4.5%,
  so by the rule above it is "overlap"; `bench/compare.py` marks it as separate.
