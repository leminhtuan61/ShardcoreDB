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
| `run<N>/<target>/<test>/` | raw: `memtier.json`, `memtier.log`, `/proc` snapshots of the server, client CPU time, and the server's `INFO memory` before and after the step (`info_memory.before`, `info_memory.after`) |
| `run<N>/<target>/info_end.txt`, `server.log` | full `INFO` and server log at the end of the target |
| `run<N>/<target>/<test>.skipped` | the server's error reply, when a test was skipped because the server does not implement its command |

`bench/results/` is scratch space and is git-ignored. Results that are quoted anywhere are
copied to [`baselines/`](baselines/) (`results.csv`, `summary.md`, `env.txt`) and committed.
To combine several invocations into one table: `python3 bench/report.py <dir> <dir>...`.

A second script, `memory.sh`, measures memory instead of throughput: bytes per key over a
matrix of value sizes, and what is held after most keys are deleted. See
[Memory suite](#memory-suite).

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
   | `overwrite` (not in the default `TESTS`) | `SET key value EX 3600`, the value size changing from one write of a key to the next | the loaded keys |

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
- `overwrite` replaces the values of the loaded keys by values of other sizes, over and over.
  The sizes come from `OVERWRITE_SIZES`, a memtier `--data-size-list`; the default is the
  mixed cell of the [memory suite](#static-matrix): 20 to 430 bytes, mean 112.5, a cycle of
  20 values, none of them `VALUE_BYTES` long. It uses key pattern `P`: each connection walks
  its own slice of the loaded keys (`KEYS` / connections, 6,666 by default) again and
  again, and because the slice is not a multiple of the cycle, a key meets another position
  of the cycle on each pass. With the defaults the cycle moves on by 6 or 7 positions per
  pass and no size takes up more than 4 positions in a row, so every rewrite of a key
  changes its size; the harness refuses to run the test when the slice is a multiple of the
  cycle. A
  server that reuses the memory of a value only when the new one has the same size has to
  allocate on nearly every write of this test; for OverkillDB every such write appends to the log and leaves
  the old entry behind, which is the work of its cleaner. `INFO memory` before and after the
  step shows what the server held (`log_live_bytes`, `log_dead_bytes` and `log_segments`
  for OverkillDB). The test leaves the loaded keys with values of other sizes: run it in
  an invocation of its own (`TESTS=overwrite`) or after `get`, `set` and `mixed`.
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

### Knobs (environment variables)

| Variable | Default | Meaning |
|---|---|---|
| `TARGETS` | `overkilldb redis-1t redis valkey dragonfly kevy` | which targets to run |
| `RUNS` | `2` | full repetitions; ≥ 2 is needed for a spread |
| `TESTS` | `get set mixed incr setnx` | `none` = load only; `overwrite` is available and not in the default |
| `TTL_SECONDS` | `3600` | TTL of every key written by the load, `set` and `mixed` |
| `INCR_KEYS` | `1000` | number of counters `incr` spreads over |
| `SETNX_KEYS` / `SETNX_PX` | `10000000` / `60000` | key range `setnx` writes into / its TTL in ms |
| `OVERWRITE_SIZES` | `20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1` | value sizes of `overwrite`, as a memtier `--data-size-list` |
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

These figures predate the [memory suite](#memory-suite) and were taken with `run.sh`.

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

## Memory suite

`memory.sh` answers one question for every target: how many bytes of server memory does one
key-value pair cost, for a given key count and value size, and how much of that memory comes
back when keys go away.

```sh
./bench/memory.sh      # overkilldb, valkey and dragonfly; every cell twice
```

It uses the same containers, images, core pinning and thread settings as `run.sh`, starts one
server at a time, and writes to `bench/results/<run-id>/`: `results.csv` (one row per cell,
target, repeat and phase, with every figure defined below), `summary.md` (medians over the
repeats, printed at the end), `env.txt` and the raw files under `mem/`. `summary.md` names
the value content and the baseline at its top, then gives one short table of memory
efficiency, cells as rows and targets as columns, and after it the detailed tables. With the default settings a full run takes about an hour.
`TARGETS` selects the servers; any target of `docker-compose.yml` can be named.

### Definitions

| Term | Definition |
|---|---|
| bytes per key (RSS) | (RSS of the server after the load − RSS of the same server when empty) / number of keys |
| bytes per key (`used_memory`) | the same difference of the `used_memory` field of `INFO memory`: the server's own accounting |
| payload | key bytes + value bytes of one pair (the mean, in the mixed cell) |
| overhead per key | bytes per key (RSS) − payload |
| ratio to payload | bytes per key (RSS) / payload |
| payload stored (MB) | keys × (key bytes + value bytes). In the mixed cell the value bytes are the exact total of the values that were sent, not keys × the mean |
| memory used (MB) | the difference behind bytes per key, not divided by the keys: once by RSS and once by `used_memory` |
| memory efficiency (%) | payload stored / memory used: the share of the server's memory that is the user's data. A value above 100% means the server stores the values in less than their size, which it can only do when the test data is compressible |
| overhead (%) | (memory used − payload stored) / payload stored |
| relative cost (%) | memory used by this target / memory used by the baseline target in the same cell − 1, by RSS. Negative = less memory than the baseline |
| payload deleted (%) | churn: the share of the loaded payload that the delete step removed |
| memory returned (%) | churn: (memory used after the load − memory used when RSS has settled after the delete) / memory used after the load. Read next to payload deleted: 90% of the data gone against x% of the memory returned. Negative = memory grew |

MB is 2^20 bytes. Efficiency and overhead are given by RSS and by `used_memory`; relative
cost only by RSS, because `used_memory` is not the same quantity in two servers (see the
limits below).

The baseline of the relative cost is the first target in `TARGETS`, or the one named in
`BASELINE`. `memory.sh` records it with the results and `summary.md` prints which one was
used. `BASELINE=<target> python3 bench/report.py <dir>` writes the report again against
another target without a new run.

RSS is `VmRSS` in `/proc/<pid>/status` of the server process, read inside its container, as
in `run.sh`. "Empty" is read right after the server answers its first `PING`.

### The load

Every load is the same for every target: memtier with 4 threads × 25 connections = 100
connections, pipeline 1, key pattern `P`, so that every connection writes its own slice of
the key range and **every key is written exactly once**. The key count has to be a multiple
of the connection count. Keys are 16 bytes (`key:` + 12 digits). With a TTL the command is `SET key value EX 3600`, without it `SET key value`.
After every load `DBSIZE` must equal the number of keys, or the cell fails.

### Value content

`VALUE_CONTENT` chooses what the values are made of:

| `VALUE_CONTENT` | Values | What it shows |
|---|---|---|
| `random` (default) | random bytes (memtier `--random-data`) | the cost of data that cannot be stored in less than its size |
| `repeat` | the byte `x` repeated, as in `run.sh` | the cost of data that compresses as well as data can |

Random bytes are the default because the efficiency figure should not depend on a server
finding redundancy that the suite itself put there: a server that packs or compresses values
stores a repeated byte in a fraction of its size, and its figure then says little about real
payloads. Real payloads lie between the two: text and JSON pack to some degree, while
compressed, encrypted or binary data does not. A server that stores values as they are gives
the same figure for both, so the difference between a `random` run and a `repeat` run is the
saving a server takes from compressible values, and `repeat` is its upper end. The choice is
a column of `results.csv` and of every table in `summary.md`, and results of both can be
combined in one report. Results that do not record the choice were taken with `repeat`.

The churn part follows the same choice: its first load and its reload use the chosen
content, and the reference server receives the surviving values byte for byte.

### Static matrix

For each target and cell: start a fresh server, record it empty, load, check `DBSIZE`, record
RSS and `INFO memory`, stop the server.

| Dimension | Values |
|---|---|
| Key count (`KEY_COUNTS`) | 1,000,000 and 4,000,000 |
| Fixed value size, every key with a TTL | 8, 32, 64, 128, 256 and 1024 bytes |
| Mixed value sizes | with a TTL and without |
| No TTL | the 32-byte cell and the mixed cell |

The mixed cell is memtier's `--data-size-list=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1`:

| Value bytes | 20 | 45 | 70 | 110 | 150 | 210 | 300 | 430 |
|---|---|---|---|---|---|---|---|---|
| Share of the keys | 20% | 20% | 15% | 15% | 10% | 10% | 5% | 5% |

The mean value is 112.5 bytes and the mean payload 128.5 bytes. memtier walks the list in a
fixed cycle on every connection (four keys of 20 bytes, four of 45, three of 70 and so on),
so the shares are exact and the sizes are interleaved in every part of the key range. None
of the sizes is a multiple of 8 or a size class of a common allocator, so the cell is not
laid out in favour of any server's classes. In OverkillDB's slab every one of these items
falls between two classes: 52 to 462 bytes with a deadline and 44 to 454 without, against
classes of 48, 56, 80, 96, 112, 160, 192, 256, 384 and 512 bytes.

Two key counts are there to separate the cost per key from fixed costs (see the limits
below). 4,000,000 is the larger default because the Docker Desktop VM this was developed in
has 7.7 GB: at 8,000,000 keys the 1024-byte cell needs more than 8 GB for the payload alone.

### Pipeline depth of the load

The suite loads at pipeline 1 (`PIPELINE`). A server holds larger request and reply buffers
while a deeply pipelined load runs, and whatever of that stays resident afterwards is counted
by the RSS delta as if it were the cost of keys. To show how much this matters, the
`pipeline` part loads one cell (1,000,000 keys, 32-byte values, TTL) at pipeline 1 and again
at pipeline 16 (`PIPELINE_CHECK`) and reports both.

### Churn

On the 32-byte and the mixed cell, both with a TTL, at 1,000,000 keys:

1. **Load**, as in the static matrix.
2. **Delete a random 90% of the keys.** [`keystream.py`](keystream.py) gives every key a
   number from Python's `random.Random(seed)` and deletes the 900,000 keys with the smallest
   numbers, in that order. The stream of `DEL key` commands is generated once per
   invocation and sent unchanged to every target, over one connection, 16 commands at a
   time: a batch goes out only when the replies to the previous one are in. (Sending the
   whole stream at once makes a server queue megabytes of requests and replies; that memory
   showed up in RSS and stayed.) Every `DEL` must answer `1` and `DBSIZE` must equal the
   100,000 survivors.
3. **Wait for memory to settle.** RSS is sampled about once a second until it has moved by
   at most 1% over 10 s, for at most 180 s. Then RSS, `INFO memory` and `DBSIZE` are
   recorded. `settle s` in the table is the time at which the quiet 10 s began; a wait that
   ran into the limit is listed under warnings.
4. **Load 900,000 new keys with 100-byte values**, back to the original count, and record
   again. This shows whether memory freed by the delete is used again by items of another
   size.
5. **Reference: the survivors alone.** The surviving keys are read back with `GET`, and a
   fresh server is loaded with exactly these keys and values (same TTL setting, one
   connection, 16 commands at a time). Its RSS delta is what the survivors cost without a
   history.

The summary reports the memory held after step 3 as a multiple of the reference ("held /
fresh"): 1.0 means the server gave back everything the deleted keys had used. A second table
gives the same steps in percent: payload deleted next to memory returned, the memory
efficiency after each step, and the cost relative to the baseline after the delete and after
the reload. The memory after the reload is not compared with a fresh server that holds the
same keys, because no step measures such a server.

Every server runs with its default memory settings. Where a server has an opt-in feature
that reclaims memory, a second row named `<target>+<feature>` is measured with it on, next to
the default row and never instead of it (`RECLAIM_ROWS=0` leaves these rows out):

| Row | What is switched on |
|---|---|
| `valkey+activedefrag` | `CONFIG SET activedefrag yes` right after start; every other defragmentation setting at its default |
| `dragonfly+defragment` | `MEMORY DEFRAGMENT` sent once after the delete step, before the wait |

### Limits of the RSS delta

- **Allocator slack.** RSS counts resident pages, not bytes in use. Memory an allocator has
  freed but keeps, and the unused part of every partly filled page or slab, is counted.
- **Preallocation per thread and per connection.** Whatever first becomes resident during
  the load is counted as key cost: receive and reply buffers, per-thread caches of the
  allocator, the tables of 100 connections. It is a fixed amount and does not grow with the
  key count, so it weighs most in the smallest cells: 10 MB is 10 bytes per key at 1,000,000
  keys and 2.5 at 4,000,000. Compare the two key counts, and compare with `used_memory`,
  which does not include it.
- **The churn reference is loaded over one connection**, the measured server over 100. The
  fixed amounts of the previous point are therefore larger in the numerator of "held / fresh"
  than in its denominator.
- **Page cache and kernel memory are excluded.** RSS covers the process's own resident
  pages. Socket buffers, page tables and file pages the kernel holds for the server are not
  in it; persistence is off for every target, so no data file is involved.
- **`used_memory` is each server's own definition** and is not comparable between servers:
  one counts the bytes its allocator handed out, another the pages its engine has reserved.
  It is reported to be compared with the same server's RSS.
- **The values are random bytes by default**, which no server can pack or compress. A
  server that does so needs less memory for real payloads than the default run shows, and at
  most as little as a `VALUE_CONTENT=repeat` run shows.
- **It is a point in time.** The static figures are taken right after a sequential load with
  no overwrites, deletes or expirations; only the churn part has a history.
- **Swapped-out pages are not resident.** If the docker host swaps, RSS understates. Before
  each cell the suite reads `MemAvailable` of the docker host and skips the cell unless
  `HEADROOM_MB` (1024) is left after the cell's estimated need, 1.3 × payload + 100 bytes
  per key. A skipped or failed cell is listed at the top of `summary.md`, and the free memory
  and the other running containers before every cell are in `env.txt`. On Docker Desktop the
  memory of the VM is not reserved on the host: a cell that fits in the VM can still push
  the host into swapping, and the load then slows down by orders of magnitude. On such a
  machine raise `HEADROOM_MB` so that the largest cells are skipped, or leave them out with
  `CELLS` and `KEY_COUNTS`.

Each cell is repeated (`REPS`, default 2) in a fresh server. Memory should repeat within
about 1%; `summary.md` lists every cell whose repeats differ by more.

### Knobs

| Variable | Default | Meaning |
|---|---|---|
| `TARGETS` | `overkilldb valkey dragonfly` | which targets to run |
| `PARTS` | `static pipeline churn` | which parts to run |
| `REPS` | `2` | repeats of every cell |
| `KEY_COUNTS` | `1000000 4000000` | key counts of the static matrix |
| `CELLS` | `8:ttl 32:ttl 64:ttl 128:ttl 256:ttl 1024:ttl 32:nottl mixed:ttl mixed:nottl` | static cells, as value size (or `mixed`) and `ttl` or `nottl` |
| `MIXED_SIZES` | `20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1` | the mixed cell, as a memtier `--data-size-list` |
| `LOAD_THREADS` / `LOAD_CLIENTS` / `PIPELINE` | `4` / `25` / `1` | the load: memtier threads, connections per thread, pipeline depth |
| `PIPELINE_CHECK` | `16` | second pipeline depth of the `pipeline` part |
| `CHURN_CELLS` / `CHURN_KEYS` | `32:ttl mixed:ttl` / `1000000` | cells and key count of the churn part |
| `CHURN_DELETE_PCT` / `CHURN_SEED` | `90` / `1` | share of the keys deleted, and the seed of the choice |
| `CHURN_RELOAD_VALUE_BYTES` | `100` | value size of the keys loaded after the delete |
| `RECLAIM_ROWS` | `1` | `0` = default rows only |
| `SETTLE_WINDOW` / `SETTLE_PCT` / `SETTLE_MAX` | `10` / `1` / `180` | the settling rule: seconds, percent, seconds |
| `HEADROOM_MB` | `1024` | memory that must stay free on the docker host |
| `TTL_SECONDS` | `3600` | TTL of every key in a cell with TTL |
| `VALUE_CONTENT` | `random` | what the values are made of: `random` bytes or one byte `repeat`ed |
| `BASELINE` | first of `TARGETS` | the target the relative cost is measured against |

The cpuset and thread variables of `run.sh` apply here too. Several invocations are combined
with `python3 bench/report.py <dir> <dir>...`, for example one per part:

```sh
for part in pipeline static churn; do
  PARTS=$part RUN_ID=mem-$part ./bench/memory.sh
done
python3 bench/report.py bench/results/mem-pipeline bench/results/mem-static bench/results/mem-churn
```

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
  cores is in [`baselines/2026-12-22-docker-desktop-2c/`](baselines/2026-12-22-docker-desktop-2c/)
  and summarised in the [top-level README](../README.md#preliminary-results-2026-12-22); an
  earlier one, on the previous storage engine, is in
  [`baselines/2026-12-21-docker-desktop-2c/`](baselines/2026-12-21-docker-desktop-2c/).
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
