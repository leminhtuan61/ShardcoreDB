# 2026-12-28-docker-desktop-multikey-shards

Multi-key commands before and after the change that sends one operation per shard instead
of one per key, with `MSET` (new) and hash-tag variants, against Valkey 9.2.2 (one process,
`io-threads` 2 on 2 cores and 3 on 4 cores). Three servers interleaved in every invocation:

- `shardcoredb`: the branch with the change, built from the commit on the `source` line of
  `env.txt`.
- `shardcoredb-base`: `main` before the change (`SHARDCOREDB_BASE_REF`, see below). It has
  no `MSET`, so the harness skips its `mset<N>` rows (`summary.md` says so).
- `valkey-io2` or `valkey-io3`.

3 runs per server, 20 s per test after the warm-up; the `del<N>` steps end when their keys
are gone (`del16` after about 2 s, see the notes).

Measured on a laptop: Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop 24.0.6 with a Linux
VM of 8 vCPUs and 7.7 GB (kernel 6.4.16-linuxkit), the load generator (memtier 2.6.2) in the
same VM on the vCPUs the server does not have. These are laptop VM figures; they say nothing
about more than 4 cores or about real Linux hardware. The tables and what they show are in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#multi-key-commands-one-operation-per-shard-2026-12-28).

## Before every measurement

A lock directory shared by every benchmark run on the machine kept other runs off it for the
length of each invocation. `docker ps` showed no database container before it started; the
harness then ran one database server at a time (the containers of each invocation are listed
at its start and end in `env.txt`). `caffeinate -s -i` kept the Mac awake, and `pmset -g log`
showed no sleep, wake or thermal limit in the range of any invocation listed here. The
preflight ran with `STRICT=1` and gave no warning (`preflight.txt`). The Mac itself was not
idle: other applications kept its 1-minute load average between 4 and 10 and it was using 14
to 16 GB of swap. `conditions.txt` in each directory has the start and end time, the macOS load average
and swap, the power source and the containers before and after.

| Invocation | Local time | macOS load average (1 min) at start / end |
|---|---|---|
| `multikey-2c/` | 2026-12-28, 20:45:58 to 21:22:26 | 6.87 / 4.41 |
| `profile-2c/` | 2026-12-29, 00:13:33 to 00:16:05 | 4.90 / 9.08 |
| `multikey-4c/` | 2026-12-29, 04:26:59 to 04:58:00 | 10.02 / 6.86 |

The absolute figures of this evening are lower than those of the morning's
[multi-key round](../2026-12-28-docker-desktop-multikey/README.md) for every server (Valkey's
`mget16` at 2 cores: 128,550 here, 137,736 then). Compare servers within one invocation only.

## Files

Each invocation directory holds what `bench/run.sh` wrote: `results.csv` (one row per run,
server and step), `summary.md`, `env.txt` (kernel, Docker, image digests, parameters, the
source commit, the machine state), `preflight.txt` and `threads.csv` (CPU time and context
switches of every server thread per step), and a hand-written `conditions.txt`. The per-step
raw files are not committed.

`profile-2c/` holds two flat CPU profiles of the server during `mget16` at 2 cores, folded by
function: `mget16-base.txt` (`shardcoredb-base`) and `mget16-new.txt` (`shardcoredb`, the
same source as the measured runs). `KERNEL` is the share of samples outside the binary and
libc, `LIBC` that of libc.

## The base server

`shardcoredb-base` is `main` at `c56622c` everywhere: the 2-core invocation built it from
`main` when `main` was `c56622c`, the profile and the 4-core invocation named the commit. Its
binary has sha256 `a2641b4982883832bab9d453508e9e537ee2650eafd48ee87fce05a2e4f3a81a` in all
three (recorded in the 4-core `env.txt`; the image of the 2-core invocation was checked
against two builds of `c56622c` without any cache, which gave the same hash). `main` moved to
`9a944f8` during this work; `git diff c56622c 9a944f8 -- crates Cargo.toml Cargo.lock` is
empty, so the server is the same at both commits.

The `shardcoredb` source differs between invocations only outside `crates/`: `8ee5fb7`
(2 cores) and `427dc61` (profile and 4 cores) hold the same server code.

## Commands

From the repository root, in this order:

```sh
# 2026-12-28
T="del1 del4 del16 exists16 mget4 mget16 mset4 mset16 del16-tag mget16-tag mset16-tag"
PROFILE=hw STRICT=1 RUNS=3 DURATION=20 DEL_KEYS=2400000 THREADS=6 CLIENTS=25 FIXED_RATE=0 \
  SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 \
  TARGETS="shardcoredb shardcoredb-base valkey-io2" TESTS="$T" RUN_ID=multikey-2c ./bench/run.sh

# 2026-12-29. Profile, 2 cores: one run of 40 s per server; perf sampled the server for 20 s,
# from 10 s into its mget16 step.
PROFILE=hw STRICT=1 RUNS=1 DURATION=40 DEL_KEYS=1200000 THREADS=6 CLIENTS=25 FIXED_RATE=0 \
  SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 SHARDCOREDB_BASE_REF=c56622c \
  TARGETS="shardcoredb-base shardcoredb" TESTS="mget16 del16" RUN_ID=multikey-profile-2c ./bench/run.sh
#   meanwhile, with <server> the running server container:
docker run --rm --privileged --pid container:<server> scbench-tools:local \
  perf record -e cpu-clock -F 1999 -g -p <pid of shardcoredb> -- sleep 20
#   then `perf report --no-children --sort dso,symbol`, the addresses resolved with addr2line
#   against the server binary copied out of the container and summed by function.

# 2026-12-29, 4 cores
PROFILE=hw STRICT=1 RUNS=3 DURATION=20 DEL_KEYS=2400000 THREADS=6 CLIENTS=25 FIXED_RATE=0 \
  SERVER_CPUS=0-3 CLIENT_CPUS=4-7 PIPELINE=1 SHARDCOREDB_BASE_REF=c56622c \
  TARGETS="shardcoredb shardcoredb-base valkey-io3" TESTS="$T" RUN_ID=multikey-4c ./bench/run.sh

python3 bench/compare.py --threads bench/baselines/2026-12-28-docker-desktop-multikey-shards/multikey-*/
```

## Discarded and notes

- A second 2-core session (2026-12-29, 00:16 to 00:51, same command) was discarded. The
  Mac's lid was closed at 00:29:15 (`pmset`: DarkWake, "Clamshell Sleep"; on AC, with
  `caffeinate` held), during its runs 2 and 3. In four cells (`mget16`, `mset16` and
  `mset4` of `shardcoredb`, `exists16` of `shardcoredb-base`) the ShardcoreDB/Valkey ratio of
  those runs moved away from run 1 by more than the spread of the same ratio over the three
  runs of `multikey-2c/`. The 2-core session of 2026-12-28 is published instead. The profile,
  taken before the lid was closed, is kept.
- `del16` and `del16-tag` delete 2,400,000 keys, 16 per command, each key once: about 2 s per
  run. Their server CPU is averaged over a step that short and stays below one core; treat
  these rows as rough.
- The `-tag` variants give every key of a command the same hash tag (`{t}`, `{d}`, `{m}`), so
  every command runs whole on one shard. On `shardcoredb-base`, which has no hash tags, the
  same keys are spread over the shards as before.
