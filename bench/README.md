# Benchmark harness

A reproducible benchmark harness for Redis-compatible servers. One command runs every target
and prints the comparison table:

```sh
make baseline          # = ./bench/run.sh, RUNS=2 by default
```

Requirements: `docker` (with compose v2) and `python3`. Nothing else is installed on the host:
memtier and every server run in containers at pinned versions. OverkillDB is built from this
checkout and kevy from crates.io, each in its own image, the first time they are needed. Results go to
`bench/results/<run-id>/`:

| File | Content |
|---|---|
| `results.csv` | one row per (run, target, test): ops/s, p50/p99/p99.9, RSS, server CPU, client CPU |
| `summary.md` | the table printed on screen (median over runs + run-to-run spread + warnings + tests that were skipped) |
| `env.txt` | kernel, Docker, CPU count, THP, image digests, workload parameters, source commit, and the load average and per-container CPU of the machine at the start and the end |
| `run<N>/<target>/<test>/` | raw: `memtier.json`, `memtier.log`, `/proc` snapshots of the server, client CPU time |
| `run<N>/<target>/info_end.txt`, `server.log` | full `INFO` and server log at the end of the target |
| `run<N>/<target>/<test>.skipped` | the server's error reply, when a test was skipped because the server does not implement its command |

`bench/results/` is scratch space and is git-ignored. Results that are quoted anywhere are
copied to [`baselines/`](baselines/) (`results.csv`, `summary.md`, `env.txt`) and committed.
To combine several invocations into one table: `python3 bench/report.py <dir> <dir>...`.

## What is measured

For every run and every target (only **one** server is up at a time, always in a fresh
container):

1. Start the server pinned to its cpuset.
2. **load**: `SET` every one of `KEYS` keys, with a TTL. Verify `DBSIZE == KEYS` (a server
   without `DBSIZE` is not verified here; a partial load shows up as misses in `get`).
3. Warm up for 5 s (not recorded).
4. Run each test for `DURATION` seconds:

   | Test | Command | Keys |
   |---|---|---|
   | `get` | `GET key` | the loaded keys |
   | `set` | `SET key value EX 3600` | the loaded keys |
   | `mixed` | `set` and `get`, 1:10 | the loaded keys |
   | `incr` | `INCR key` | `INCR_KEYS` (1,000) counters of its own: a small, hot key set, as in rate limiting |
   | `setnx` | `SET key value NX PX 60000` | `SETNX_KEYS` (10,000,000) keys of its own, each connection writing new keys, as with idempotency keys |

5. Before and after each step read the server's `/proc/<pid>/status` and `stat`: RSS, peak RSS
   and CPU time consumed.

Notes on the tests:

- Every write is sent as `SET key value EX seconds` with a fixed TTL, through memtier's
  `--command`. memtier's own `--expiry-range` sends `SETEX`, which not every target
  implements. The committed baseline of 2026-12-20 was taken with `SETEX` and a TTL drawn
  from 3600–7200 s.
- Before `incr` and `setnx` the harness sends the command once. If the server answers with an
  error the test is skipped for that target and the summary says so; memtier would otherwise
  report the rate of error replies as throughput.
- `setnx` uses key pattern `P`: each connection walks its own slice of the `SETNX_KEYS`
  range, so every command creates a key until a connection has used up its slice
  (`SETNX_KEYS` / connections keys, 66,666 by default) and starts again; from then on its
  commands find the key already there. At pipeline 1 a 30 s test stays inside the slices.
  At higher pipeline depths it does not, and the share of repeats then depends on how many
  commands the server completed. The test adds up to `SETNX_KEYS` keys to the server; it
  runs last, and RSS in its row includes them. Nothing expires during the test, so this is
  not a steady state with keys expiring at the rate they are created.
- Random keys are less random than they look: with `--command` and key pattern `R`, every
  memtier connection draws the same key sequence (`--randomize` does not change that). This
  was seen with `setnx` when it still used `R`: only about one command in 150, the number of
  connections, created a key. `get`, `set`, `mixed` and `incr` still use `R`, so in those
  tests the connections ask for the same keys at nearly the same time, which is kinder to
  CPU caches than independent clients would be. It is the same for every target.
- `mixed`, `set`, `incr` and `setnx` use memtier's arbitrary commands, for which it reports no
  hits and misses; only `get` has a miss count.

Identical for every target: **16B** keys (a 4-byte prefix + 12 digits), **32B** values, the same number
of connections, the same pipeline depth, the same client. memtier runs in its own container
pinned to `CLIENT_CPUS`, which never overlaps the server's cpuset.

The `client CPU` column is the CPU memtier used divided by the cores it was given. At 85% or
more `summary.md` prints a warning: the client is then the bottleneck and the row measures
memtier, not the server.

`results.csv` has no mean latency column on purpose. In about 1 run in 8 (32 of the 271
rows in the committed CSVs under `baselines/`, load steps included) memtier 2.6.2 records a latency sample pinned at its histogram ceiling,
603,979.775 ms — longer than the whole 30 s test, so it cannot be a real response time. That
one sample inflates memtier's reported average to as much as 645 ms while p50/p99/p99.9 are
unaffected. The CSV carries `max_ms` instead and `summary.md` warns when a run hits the
ceiling. Whether this is a memtier bug or a clock artifact of the Docker Desktop VM is
**unknown**; it needs a run on bare-metal Linux to tell.

### Targets and their thread configuration

All servers run with persistence off (no RDB, no AOF) and bound to loopback. The reason for
every flag is in [`docker-compose.yml`](docker-compose.yml). Defaults for an 8-CPU docker host:

| Target | Image | Server cpuset | Thread setting | Why it is there |
|---|---|---|---|---|
| `overkilldb` | built from this checkout ([`overkilldb.Dockerfile`](overkilldb.Dockerfile), release profile) | `0-1` (2 cores) | `--threads 2` (= cores), `--exact-queue-size` | the server in this repository |
| `redis-1t` | `redis:8.12.2` | `0` (1 core) | `io-threads 1` (Redis default) | stock single-threaded Redis; the single-core reference |
| `redis` | `redis:8.12.2` | `0-1` (2 cores) | `io-threads 3` (cores + 1) | Redis tuned for the same core budget as the others |
| `valkey` | `valkey/valkey:9.2.2` | `0-1` (2 cores) | `io-threads 2` (= cores) | Valkey with its I/O threads enabled |
| `dragonfly` | `dragonflydb/dragonfly:v2.2.1` | `0-1` (2 cores) | `--proactor_threads=2` (= cores) | one shard thread per core |
| `kevy` | [kevy](https://crates.io/crates/kevy) 6.0.0, built from crates.io ([`kevy.Dockerfile`](kevy.Dockerfile), default features, `--locked`) | `0-1` (2 cores) | `--threads 2` (= cores), `--no-aof` | another thread-per-core, shared-nothing server on io_uring |
| client | `redislabs/memtier_benchmark:2.6.2` | `2-7` (6 cores) | 6 threads × 25 connections = 150 | |

In general: the server gets the first quarter of the CPUs docker reports, memtier the rest,
and `redis-1t` the first server core only.

All server containers run with `seccomp=unconfined`, because recent Docker releases block the
io_uring system calls in the default profile. OverkillDB, Dragonfly and kevy use io_uring;
kevy's log line `reactor = io_uring` and Dragonfly's `IORing` line in `server.log` confirm it
for a run.

OverkillDB does not implement `DBSIZE` or `INFO`: its key count after the load is not
verified, and `info_end.txt` holds an error reply.

### Knobs (environment variables)

| Variable | Default | Meaning |
|---|---|---|
| `TARGETS` | `overkilldb redis-1t redis valkey dragonfly kevy` | which targets to run |
| `RUNS` | `2` | full repetitions; ≥ 2 is needed for a spread |
| `TESTS` | `get set mixed incr setnx` | `none` = load only |
| `TTL_SECONDS` | `3600` | TTL of every key written by the load, `set` and `mixed` |
| `INCR_KEYS` | `1000` | number of counters `incr` spreads over |
| `SETNX_KEYS` / `SETNX_PX` | `10000000` / `60000` | key range `setnx` writes into / its TTL in ms |
| `DURATION` / `WARMUP` | `30` / `5` | seconds |
| `KEYS` | `1000000` | keyspace size |
| `CLIENTS` / `THREADS` | `25` / number of client cores | connections per thread / memtier threads |
| `PIPELINE` | `1` | |
| `SERVER_CPUS` / `CLIENT_CPUS` | first quarter / the rest | cpusets, e.g. `0-1` and `2-7` |
| `REDIS_IO_THREADS` / `VALKEY_IO_THREADS` / `DRAGONFLY_THREADS` | cores + 1 / cores / cores | see "Tuning the incumbents" |
| `OVERKILLDB_THREADS` / `KEVY_THREADS` | cores / cores | one shard thread per core |

To add a target: add a service to `docker-compose.yml` (with a `build:` section if there is
no published image), one line each to `port_of` and `threads_of` in `run.sh`, one to `cpus_of`
if it does not use the full server cpuset, and its process name to `server_snapshot`.

With two server cores and six client cores, a server that answers more than about 350K
requests per second at pipeline 1 pushes memtier towards the 85% warning threshold. Such a
row is a lower bound for the server; a higher `PIPELINE` moves the limit back to the server.

## Local baseline, 2026-12-20

Environment: MacBook, Apple M1 Pro, macOS (Darwin 23.5), Docker Desktop 24.0.6. Everything
runs inside its Linux VM: kernel 6.4.16-linuxkit, 8 vCPUs, 7.7 GB, THP `madvise`, client and
server on the same VM over loopback. Mean of 4 runs (`baseline-c` + `baseline-d`, 2 runs
each); 1M keys, 150 connections, pipeline 1, 30 s per test. Source:
[`baselines/2026-12-20-m1pro-docker-desktop/combined-c-d.md`](baselines/2026-12-20-m1pro-docker-desktop/combined-c-d.md).

"range" is (max − min) / mean over the 4 runs.

`get`:

| target | cpus | threads | ops/s | ops/s per core | ops/s range | p50 ms | p99 ms | p99.9 ms | p99.9 range | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| redis-1t | 0 | 1 | 142,454 | 142,454 | 3.5% | 1.005 | 2.089 | 5.335 | 84.6% | 136 | 0.98 | 30% |
| redis | 0-1 | 3 | 239,493 | 119,747 | 5.5% | 0.571 | 1.499 | 4.055 | 39.5% | 137 | 1.93 | 51% |
| valkey | 0-1 | 2 | 147,280 | 73,640 | 2.6% | 0.981 | 1.829 | 5.663 | 48.6% | 129 | 1.98 | 28% |
| dragonfly | 0-1 | 2 | 232,748 | 116,374 | 10.0% | 0.601 | 1.735 | 5.395 | 87.5% | 140 | 1.92 | 53% |

`set` (with TTL):

| target | cpus | threads | ops/s | ops/s per core | ops/s range | p50 ms | p99 ms | p99.9 ms | p99.9 range | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| redis-1t | 0 | 1 | 131,203 | 131,203 | 7.7% | 1.067 | 2.423 | 9.647 | 125.7% | 136 | 0.98 | 28% |
| redis | 0-1 | 3 | 205,570 | 102,785 | 9.0% | 0.633 | 1.927 | 6.931 | 99.5% | 137 | 1.92 | 46% |
| valkey | 0-1 | 2 | 146,206 | 73,103 | 4.4% | 0.993 | 1.849 | 5.479 | 49.6% | 129 | 1.98 | 28% |
| dragonfly | 0-1 | 2 | 214,175 | 107,087 | 4.6% | 0.643 | 2.009 | 6.967 | 42.3% | 140 | 1.92 | 50% |

`mixed` (SET:GET 1:10):

| target | cpus | threads | ops/s | ops/s per core | ops/s range | p50 ms | p99 ms | p99.9 ms | p99.9 range | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| redis-1t | 0 | 1 | 140,316 | 140,316 | 8.9% | 1.009 | 2.243 | 6.539 | 127.5% | 136 | 0.98 | 29% |
| redis | 0-1 | 3 | 229,740 | 114,870 | 5.5% | 0.583 | 1.693 | 5.759 | 49.5% | 137 | 1.92 | 50% |
| valkey | 0-1 | 2 | 146,644 | 73,322 | 4.6% | 0.979 | 2.027 | 5.871 | 69.8% | 129 | 1.96 | 28% |
| dragonfly | 0-1 | 2 | 222,093 | 111,047 | 14.4% | 0.621 | 2.005 | 7.095 | 120.0% | 140 | 1.92 | 49% |

The client stayed at 28–53% CPU in every row, so memtier was not the bottleneck.

### How noisy this is

These are **not reference numbers**. Counting all four invocations of the same configuration
(`baseline-a` to `-d`: 8 runs per target, 4 for `redis-1t`, which was added later):

| Metric | (max − min) / mean across runs, per target and test |
|---|---|
| ops/s | 3.5% – 18.8% |
| p50 | 1.6% – 6.6% |
| p99 | 8% – 153% |
| p99.9 | 53% – 263% |

- Throughput is repeatable to roughly ±10% (worst case seen: one Valkey run 15% below the
  rest). p50 is repeatable. p99 and p99.9 are not: at these percentiles a 30 s run in a
  laptop VM is dominated by scheduling hiccups of the VM and host.
- **Redis versus Dragonfly cannot be ranked from this data.** Their order flipped between
  runs: on `get` Redis was ahead in 6 of 8 runs, on `set` Dragonfly in 7 of 8, on `mixed` Redis
  in 5 of 8, and their run ranges overlap in every test.
- Why it is noisy: the VM's vCPUs are host threads that macOS schedules across 6 performance
  and 2 efficiency cores, so "pinned to cpu 0-1" is only pinning inside the VM; client and
  server share one machine, one kernel and the loopback path; and other macOS processes
  compete for the same cores.

A proposed, not yet adopted, definition of when a set of runs counts as "stable":

- **Local runs**: with at least 4 runs per target and test, every run's ops/s is within ±10%
  of the median, and every p50 within ±5%. p99 and p99.9 are recorded but not gated locally.
  Two targets count as different locally only if their ops/s run ranges do not overlap.
  Against this rule `baseline-c` + `baseline-d` pass; `baseline-a` + `baseline-b` fail, on
  Valkey only (one run 15% low on `get`, another 15% low on `set`).
- **Dedicated Linux hardware**: ops/s within ±3% and p99.9 within ±15% of the
  median over at least 5 runs — thresholds to be confirmed once there is data from such a
  machine.

## Memory per key

Method: RSS of the server process after `load` minus its RSS when empty, divided by `KEYS`.
Every key is 16B, every value 32B, every key has a TTL. Single run per key count, except 1M
(8 runs, spread ≤ 0.7%).

| KEYS | Redis (io-threads 3) | Valkey (io-threads 2) | Dragonfly (2 threads) |
|---|---|---|---|
| 1,000,000 | 118 | 124 | 132 |
| 4,000,000 | 117 | 124 | 132 |
| 9,000,000 | 145 | 116 | 124 |
| 16,000,000 | 117 | 124 | 131 |

Bytes per key. Sources: `baseline-c`/`-d` for 1M, `experiments/mem-*` for the rest.

- Fixed per-thread or start-up costs do not explain the numbers: the figure is the same
  (within 1 B/key) at 1M, 4M and 16M keys.
- It does depend on the key count: 1M, 4M and 16M each sit just below a power of two, 9M sits
  just above one, and there Redis needs 145 B/key while Valkey and Dragonfly need less. That
  is what tables that grow in power-of-two steps would do, but the growth policy of each
  server was not inspected, so take it as an observation. Honest ranges from these four
  points: **Redis 117–145, Valkey 116–124, Dragonfly 124–132 B/key**.
- Limits of the method: RSS includes allocator slack and anything the server preallocates; it
  is a point-in-time value right after a sequential load, with no deletes, overwrites or
  expirations to fragment the heap; Dragonfly ran with 2 threads only; the Redis image loads
  its bundled modules (bloom, search, timeseries, JSON), which raises its empty RSS (~24 MB
  against ~13–14 MB) but is subtracted out. The servers' own accounting at 16M keys
  (`used_memory` / keys: Redis 116, Valkey 124, Dragonfly 131) agrees with the RSS figure.

## Tuning the incumbents

Principle: tune the incumbents so the comparison is fair. Two defaults come
from measurements on this machine. Each configuration below was run **once** for 10–15 s,
which is enough to see a 2× difference and not enough to separate a few percent.

**Server/client core split.** memtier burns more CPU per request than the servers. With an
even 4+4 split on 8 vCPUs the client sat at 56–81% CPU and all three targets landed between
240K and 270K ops/s on `mixed`: the client was being measured (`experiments/smoke`, 5 s
tests). With 2+6 the client drops to about 30–50% and the targets separate
(`experiments/exp-split-2-6`). The default is therefore a quarter of the cores for the server.

**I/O thread count** (2 server cores, `mixed`, `experiments/exp-iot-1` to `-4`):

| io-threads | Redis 8.12.2: ops/s, busy cores | Valkey 9.2.2: ops/s, busy cores |
|---|---|---|
| 1 | 137K, 0.88 | 143K, 0.98 |
| 2 | 125K, 1.11 | 151K, 1.97 |
| 3 | **248K, 1.95** | 75K, 2.00 |
| 4 | 230K, 1.92 | – |

Redis with `io-threads` equal to the core count barely uses a second core; it takes cores + 1
to fill them. Valkey is the opposite: one thread more than the cores halves its throughput.
Dragonfly gets `proactor_threads` equal to the cores. This was found on 2 cores in a VM and
**must be swept again on the real benchmark machine**
(`REDIS_IO_THREADS=… TARGETS=redis RUNS=1 ./bench/run.sh`).

### Why Valkey is ~40% below Redis here

Valkey 9.2.2 with `io-threads 2` on 2 cores does about 147K ops/s against about 239K for
Redis 8.12.2 with `io-threads 3` on the same 2 cores. What was established:

- It is not the base engine or the version: single-threaded on one core the two are level
  (Valkey `io-threads 1` 143K, Redis `io-threads 1` 137–142K).
- It is not the client: memtier is at 28% CPU on the Valkey rows.
- Valkey's I/O thread is running: `INFO` after a run shows `io_threads_active:1` and all
  reads and writes going through it (`io_threaded_reads_processed` 3.50M of 3.53M commands;
  `experiments/exp-vk-2c-iot2/valkey-info_end.txt`), and the server burns 1.98 cores.
- That first I/O thread buys no throughput: `io-threads 2` gives 143–151K, the same as
  `io-threads 1`, and it stays at 144K even when Valkey is given a third, idle core
  (`experiments/exp-vk-3c-iot2`). So it is not core starvation either.
- With a second I/O thread on three cores it does scale: `io-threads 3` on 3 cores gives 226K
  (`experiments/exp-3c`; Redis 266K and Dragonfly 293K in the same run, with the client at
  62–74% CPU and so possibly holding those two back).
- On a 2-core budget, more threads are not an option: `io-threads 3` on 2 cores drops to 75K.

So on 2 cores no better Valkey setting was found, and the row is the best configuration
tried, not a tuning mistake that was identified. **Why** the first I/O thread adds nothing
was not determined, and whether the Docker Desktop VM plays a part (Valkey's threads keep
both vCPUs at 100% even when idle-waiting, which a hypervisor may penalise) could not be
tested here. Treat "Valkey is 40% slower than Redis" as unconfirmed: it is specific to a
2-core server in this VM, and the gap narrows to about 15% at 3 cores.

## Not done yet

- **Redis Cluster with N shards** — how Redis uses several cores for command execution. With
  one instance, execution stays single-threaded, so the `redis` row gets less fair as cores
  are added.
- **Client and server on separate machines** — `run.sh` assumes one docker host.
- **A run on bare-metal Linux.** The harness uses nothing macOS-specific (docker, cgroup
  cpusets, `/proc`), but it has only ever been run on Docker Desktop. On a host with SMT, set
  `SERVER_CPUS`/`CLIENT_CPUS` by hand so the two do not share physical cores.
- A committed comparison that includes OverkillDB and kevy. The tables in this file cover
  Redis, Valkey and Dragonfly only. A preliminary run of OverkillDB, Valkey and Dragonfly on 2
  cores is in [`baselines/2026-12-21-docker-desktop-2c/`](baselines/2026-12-21-docker-desktop-2c/)
  and summarised in the [top-level README](../README.md#preliminary-results-2026-12-21).
- A steady-state `setnx` test, long enough for keys to expire at the rate they are created.

## Developing the io_uring server from macOS

Checked on this machine:

- The Docker Desktop VM runs kernel **6.4.16-linuxkit**, which satisfies the server's requirement of kernel ≥
  6.0 (multishot accept and provided buffer rings arrived in 5.19, multishot recv in 6.0).
- io_uring works inside containers here: Dragonfly's log shows it creating its rings
  (`IORing with 1024 entries`) rather than falling back to epoll.
- This depends on the Docker version. This machine has Docker 24.0.6; newer Docker releases
  block the io_uring syscalls in the default seccomp profile, so after an upgrade containers
  will need `--security-opt seccomp=unconfined` (not verified here, since it is not the
  installed version).

Options:

1. **Linux container on Docker Desktop** (recommended for day-to-day work): build and test
   inside a container with the repository bind-mounted and `target/` on a named volume.
   Good for correctness, protocol tests, fuzzing and differential testing against Redis.
   Performance numbers have the noise described above.
2. **A separate Linux VM** (Lima, UTM, OrbStack): a choice of newer kernels, same noise.
3. **A real Linux machine**, owned or rented by the hour (for example an AWS Graviton instance): the only
   place where performance can be judged.

Recommendation: option 1 for development, plus CI on `ubuntu-24.04` runners; option 3 for
anything that is a performance number. Multi-core scaling in particular cannot be judged on
vCPUs that float across performance and efficiency cores, and a single-core comparison
against single-threaded Redis can be judged locally only if the margin is clearly more than
the ±10% noise.
