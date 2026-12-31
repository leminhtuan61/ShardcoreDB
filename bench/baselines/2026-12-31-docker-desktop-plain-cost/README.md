# 2026-12-31-docker-desktop-plain-cost

What three recent changes cost a plain ShardcoreDB server: one started without `--peers`,
so with no replication. Builds of ShardcoreDB only, interleaved in every invocation, each
run on a fresh server.

- **Pair (a), the output-buffer check of replicated nodes (#91).** `before` is `e86c67d`,
  `after` is `1993490`, the merge of #91, which made replicated nodes check the
  output-buffer limit after each reply. On a plain server it adds a branch to the estimate
  of the reply queue and makes `drain_inboxes` generic over a constant.
- **Pair (b), replication compiled in.** `after` (`1993490`, default build) against
  `feature`: the same commit built with the cargo feature `replication` and started with
  the same flags.
- **Pair (c), the bound on spare batches (#97).** `before` is `9e2a975`, `after` is
  `ea5c8c3`, the merge of #97: the emptied cross-thread batches a thread keeps for reuse are
  bounded to 4 MiB per thread, besides the count of 64 there was. Default builds.

| Build | Target of `run.sh` | Commit | Binary, sha256 |
|---|---|---|---|
| (a) `before` | `shardcoredb-base` | `e86c67dc6eafa7c83d98deeb6c96a3a6e0147946` | `7036e4181b8bab39098d950126d88e069877b8215b317d3e7769ff4e91f2b136` |
| (a) `after`, (b) default | `shardcoredb` | `1993490024d2241070d9b28c09636785f77ac8ea` | `992e2e53b5d799555cb910b7d0470aa7dec58ec54d0c75de2245a20eb6f8c728` |
| (b) `feature` | `shardcoredb-features`, `SHARDCOREDB_FEATURES=replication` | `1993490024d2241070d9b28c09636785f77ac8ea` | `5f2bac0f907046a1e47d021216a686cf9ef5386a4c710cc498f6d79089907e3a` |
| (c) `before` | `shardcoredb-base` | `9e2a9758c819ca8677eee5003e739c4749b1624d` | `c65fdfba46a68b7d219301933f681e1eee1d252301bd337fdbc5dcae4edeaae2` |
| (c) `after` | `shardcoredb` | `ea5c8c3869ac007abd06e01106a35c2c64ed49fe` | `d287d32fb93527c01ff11e01efa9af9d7820d72cf8847352c1b07d70d7776217` |

The commits and hashes are in `env.txt` and `conditions.txt` of every invocation.

**These are laptop figures**: Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop 24.0.6 with a
Linux VM of 8 vCPUs and 7.7 GB (kernel 6.4.16-linuxkit), the load generator (memtier 2.6.2)
in the same VM on the vCPUs the server does not have. They say nothing about more than 4
cores or about real Linux hardware. The tables are in [`tables.md`](tables.md), the output
of [`tables.py`](tables.py); what they show is in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#a-plain-server-before-and-after-three-changes-2026-12-31).

## Invocations

150 connections, 3 runs per build, 30 s per test, `PROFILE=hw STRICT=1`.

| Directory | Pairs | Cell | Tests | Local time, 2026-12-31 | macOS load (1 min): at start, lowest, mean, highest during | Other containers, all paused |
|---|---|---|---|---|---|---|
| `1c-p16/` | (a), (b) | 1 core, pipeline 16, 1,000,000 keys, 32-byte values | `get set mixed mget16` | 06:15:11 to 06:37:28 | 5.9, 3.7, 5.0, 6.2 | 2 (1.12 GiB) |
| `2c-p16/` | (a), (b) | 2 cores, pipeline 16, the same | the same | 06:37:36 to 06:59:02 | 3.6, 4.9, 6.8, 9.4 | 2 (1.12 GiB) |
| `1c-p1/` | (a), (b) | 1 core, pipeline 1, the same | the same | 06:59:10 to 07:21:49 | 6.1, 4.2, 4.9, 6.0 | 2 (1.12 GiB) |
| `spare-4c-p16/` | (c) | 4 cores, pipeline 16, 250,000 keys, 4096-byte values | `get set mget16 mset16` | 08:10:11 to 08:26:19 | 6.4, 3.8, 8.7, 12.4 | 3, then 2 (1.67 GiB, then 0.60 GiB) |
| `spare-2c-p16/` | (c) | 2 cores, pipeline 16, the same | the same | 08:26:27 to 08:42:34 | 6.8, 2.6, 7.0, 22.7 | 2 (0.60 GiB) |
| `spare-4c-p64/` | (c) | 4 cores, pipeline 64, the same | the same | 08:42:42 to 08:58:25 | 4.5, 3.9, 7.8, 10.8 | 2 (0.60 GiB, 0.55 GiB at the end) |

`conditions.txt` in each directory has the exact times, the macOS load average and swap, the
power source, `docker ps`, the paused containers with their memory, the free memory of the
VM, the `pmset -g log` check, a summary of the once-a-minute samples (`host-samples.tsv`)
and the sha256 of the server binaries in the images.

### The cells of pair (c), and why

The bound can only matter where a thread hands batches of more than 64 KiB to another
thread, so the cells use the largest value the harness has been run with (4096 bytes, as in
[`2026-12-28-docker-desktop-values/`](../2026-12-28-docker-desktop-values/README.md), with
its 250,000 keys) and several server threads:

- pipeline 16: 16 `SET` of 4096 bytes are 64 KiB in one burst of a connection, and one
  `mset16` is 64 KiB in one command, `mget16` the same in one reply. `VALUE_BYTES` applies
  to `mget16` and `mset16` as it is; no new test was written.
- pipeline 64 at 4 cores: `run.sh` passes any depth to memtier and has no deepest one; 16
  was the deepest in earlier baselines, and 64 is four times that.
- 4 cores before 2 cores, because the slot was 60 minutes and more threads exchange more
  batches. 1 core was left out: one thread hands nothing to another.

## Conditions

- **The lock.** A lock directory shared by every benchmark run on the machine was held from
  06:15:00 to 07:21:57 (pairs (a) and (b)) and from 08:10:00 to 08:58:32 (pair (c)).
- **Other containers.** Other work shares the VM; its containers were paused while the
  lock was held. No container of other work was in state running at the start or the end of
  any invocation. One once-a-minute sample of 116 shows a running container that is not one
  of the harness's named ones: 08:11:18 in `spare-4c-p16/`, during the wait of the
  preflight and 44 s before the first server started. The preflight inspects the VM with an
  unnamed `docker run --rm` every 15 s while it waits, and the container was gone at the
  next sample; its image was not recorded, so that it was the preflight's is likely, not
  shown. No measured step overlaps it.
- **Load of the Mac.** Every invocation started with the 1-minute load average of macOS
  below 8. During pairs (a) and (b) it stayed between 3.7 and 9.4 (above 8 in 3 of the 22
  samples of `2c-p16/`, in none of the others). **During pair (c) the laptop was in use**:
  the load was above 8 in 11 of 16 samples of `spare-4c-p16/` (up to 12.4), in 3 of 16 of
  `spare-2c-p16/` (22.7 at 08:29:31, 12.5 a minute later) and in 8 of 16 of
  `spare-4c-p64/`. A 4-core cell keeps all 8 vCPUs busy by itself, so part of that is the
  benchmark, but the run-to-run spreads of pair (c) are 3% to 79%, against 0.6% to 2.9% at
  pipeline 16 in pairs (a) and (b).
- **The VM.** The preflight ran with `STRICT=1` and its default limits and gave no warning
  in any invocation, after waiting 30 to 90 s for the VM's load average. The VM had 6.8 to
  7.0 GB available and swapped out nothing during any invocation.
- **Power.** AC power; `caffeinate -s -i` ran for both slots; `pmset -g log` showed no
  sleep, wake, thermal or CPU limit event inside any invocation.
- **Client-bound cells.** memtier used 70% or more of its vCPUs in at least one run only in
  `spare-4c-p16/`: `get` (85%) and `set` (70%) of the `before` build. No cell of pairs (a)
  and (b) is client-bound (22% to 59%).

## Commands

Pairs (a) and (b), from a checkout whose `crates/`, `Cargo.toml` and `Cargo.lock` are those
of `1993490` and whose `bench/` is that of this branch (the `shardcoredb-features` target
was added for this measurement):

```sh
C="PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 SHARDCOREDB_BASE_REF=e86c67dc6eafa7c83d98deeb6c96a3a6e0147946 SHARDCOREDB_FEATURES=replication"
T="shardcoredb shardcoredb-base shardcoredb-features"
env $C SERVER_CPUS=0   CLIENT_CPUS=1-7 PIPELINE=16 TARGETS="$T" TESTS="get set mixed mget16" RUN_ID=night-limit-1c-p16-a1 ./bench/run.sh
env $C SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=16 TARGETS="$T" TESTS="get set mixed mget16" RUN_ID=night-limit-2c-p16-a1 ./bench/run.sh
env $C SERVER_CPUS=0   CLIENT_CPUS=1-7 PIPELINE=1  TARGETS="$T" TESTS="get set mixed mget16" RUN_ID=night-limit-1c-p1-a1 ./bench/run.sh
```

Pair (c), from the repository root at `ea5c8c3`:

```sh
C="PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 VALUE_BYTES=4096 KEYS=250000 SHARDCOREDB_BASE_REF=9e2a9758c819ca8677eee5003e739c4749b1624d"
T="shardcoredb shardcoredb-base"
env $C SERVER_CPUS=0-3 CLIENT_CPUS=4-7 PIPELINE=16 TARGETS="$T" TESTS="get set mget16 mset16" RUN_ID=night-spare-4c-p16-a1 ./bench/run.sh
env $C SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=16 TARGETS="$T" TESTS="get set mget16 mset16" RUN_ID=night-spare-2c-p16-a1 ./bench/run.sh
env $C SERVER_CPUS=0-3 CLIENT_CPUS=4-7 PIPELINE=64 TARGETS="$T" TESTS="get set mget16 mset16" RUN_ID=night-spare-4c-p64-a1 ./bench/run.sh
```

The tables, and the harness's own comparison of `shardcoredb` with each other build:

```sh
python3 bench/baselines/2026-12-31-docker-desktop-plain-cost/tables.py > bench/baselines/2026-12-31-docker-desktop-plain-cost/tables.md
for d in bench/baselines/2026-12-31-docker-desktop-plain-cost/*/; do python3 bench/compare.py "$d"; done
```

The images were built before the slots with `cargo build -j 4` in place of `cargo build` in
`bench/shardcoredb.Dockerfile` (other work shares the machine); the binaries are those in
the table above.

## Files

Each directory holds what `bench/run.sh` wrote: `results.csv` (one row per run, build and
step), `summary.md`, `env.txt`, `preflight.txt`, `hostinfo.txt`, `threads.csv`, and with them
`conditions.txt`, `host-samples.tsv` (one line a minute: macOS load, containers of other
work running and paused, the three busiest processes of the Mac with applications named by
kind, and the VM's load, available memory, free swap and swap counters) and
`info-memory.txt`. The per-step raw files are not committed.

## How a difference is read

Every figure is the median of the 3 runs with the lowest and the highest run. A build is
"ahead" in a cell only when every run of it is above every run of the other and the ratio
of the medians differs from 1 by more than the larger of the two run-to-run spreads
((highest - lowest) / median); every other cell is "overlap". `bench/compare.py` applies
the first condition only.

## Discarded and notes

- Nothing was discarded; every invocation started at its first try.
- Pair (c) has one cell that reads "before ahead" (`get`, 4 cores, pipeline 16, ratio 0.80).
  It is one cell of 12, in the invocation with the highest load of the Mac, with the
  `before` build client-bound in it, and the same test at pipeline 64 reads 1.05 the other
  way. It is not taken as a regression; see `docs/benchmarks.md`. It was not repeated.
