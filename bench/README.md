# Benchmark harness

A reproducible benchmark harness for Redis-compatible servers. One command runs every target
and prints the comparison table:

```sh
make baseline          # = ./bench/run.sh, RUNS=2 by default
```

Requirements: `docker` (with compose v2) and `python3`. Nothing else is installed on the host:
memtier and every server run in containers at pinned versions. ShardcoreDB is built from this
checkout and kevy from crates.io, each in its own image, the first time they are needed. Results go to
`bench/results/<run-id>/`:

| File | Content |
|---|---|
| `results.csv` | one row per (run, target, test): ops/s, p50/p99/p99.9, RSS, server CPU, client CPU, context switches and perf counters; one more row per [fixed-rate step](#latency-at-a-fixed-rate) |
| `summary.md` | the table printed on screen (median over runs + run-to-run spread + warnings + tests that were skipped) |
| `threads.csv` | one row per server thread and step: user and system CPU time, voluntary and involuntary context switches (see [Diagnostics](#diagnostics)) |
| `env.txt` | kernel, Docker, CPU count, THP, image digests, workload parameters, source commit, the load average and per-container CPU of the machine at the start and the end, and the preflight report |
| `preflight.txt`, `preflight/` | the state of the host(s) before the run and the warnings it gave (see [Preflight](#preflight)) |
| `run<N>/<target>/<test>/` | raw: `memtier.json`, `memtier.log`, `/proc` snapshots of the server and its threads, client CPU time, `perf.txt` when perf ran, and the server's `INFO memory` before and after the step (`info_memory.before`, `info_memory.after`) |
| `run<N>/<target>/<test>@<percent>/` | the same for a step at a fixed rate |
| `run<N>/<target>/info_end.txt`, `server.log` | full `INFO` and server log at the end of the target |
| `run<N>/<target>/<test>.skipped` | the server's error reply, when a test was skipped because the server does not implement its command |

`bench/results/` is scratch space and is git-ignored. Results that are quoted anywhere are
copied to [`baselines/`](baselines/) (`results.csv`, `summary.md`, `env.txt`) and committed.
To combine several invocations into one table: `python3 bench/report.py <dir> <dir>...`.

A second script, `memory.sh`, measures memory instead of throughput: bytes per key over a
matrix of value sizes, and what is held after most keys are deleted. See
[Memory suite](#memory-suite). A third, `sweep.sh`, runs `run.sh` once per server core count
and prints one table; see [Core sweep](#core-sweep).

By default everything runs on one docker host. For a measurement on real machines, with the
load generator on a second host, see [Running on real hardware](#running-on-real-hardware).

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
   | `overwrite` (not in the default `TESTS`) | `SET key value EX 3600`, the value size changing from one write of a key to the next | the loaded keys, each connection walking its own slice in order |
   | `overwrite-random` (not in the default `TESTS`) | the same command and sizes | the loaded keys in random order |
   | `get-zipf`, `set-zipf`, `mixed-zipf` (not in the default `TESTS`) | as `get`, `set` and `mixed` | a second key set, `KEYS` keys, drawn from a Zipf distribution |
| `hotkey` (not in the default `TESTS`) | a fixed total rate, of which a share goes to one key, from a client of its own; see [Latency with a hot key](#latency-with-a-hot-key) | the loaded keys |
| `snapshot` (not in the default `TESTS`) | as `mixed`, with one `BGSAVE` in the middle; see [Snapshot under load](#snapshot-under-load) | the loaded keys |
| `get-zipf-e<X>`, `set-zipf-e<X>`, `mixed-zipf-e<X>` (not in the default `TESTS`) | as the `*-zipf` tests, with exponent X | the Zipf key set |
| `get-hot`, `set-hot`, `mixed-hot` (not in the default `TESTS`) | as `get`, `set` and `mixed` | `HOT_KEYS` keys of their own (1 by default), loaded before the first of them |
| `mget<N>-set` (not in the default `TESTS`) | `MGET` of N keys and `SET` of one key, 1 : 1 | the loaded keys |
| `mget<N>-set-hot`, `mset<N>-hot` (not in the default `TESTS`) | as `mget<N>-set` and `mset<N>` | the `HOT_KEYS` keys of the `*-hot` tests, so that commands of several keys meet on few keys; set `HOT_KEYS` to more than N |
| `mget<N>`, `exists<N>` (not in the default `TESTS`) | `MGET` / `EXISTS` of N keys | the loaded keys, every key of a command drawn on its own |
| `del<N>` (not in the default `TESTS`) | `DEL` of N keys | `DEL_KEYS` keys of their own, loaded before the test; each deleted exactly once |
| `mset<N>` (not in the default `TESTS`) | `MSET` of N keys and values | a key set of its own (`mst:`), `KEYS` keys wide, filled as it goes |
| `mget<N>-tag`, `exists<N>-tag`, `del<N>-tag`, `mset<N>-tag` (not in the default `TESTS`) | as without `-tag` | key sets whose keys all share one hash tag (`{t}:`, `{d}:`, `{m}:`); `mget` and `exists` read `TAG_KEYS` keys loaded before the first of them |
| `get-churn` (not in the default `TESTS`) | as `get`, every connection closed and opened again after `CHURN_REQUESTS` requests | the loaded keys |
| `expiry`, `longrun` (not in the default `TESTS`) | see [Expiry and long runs](#expiry-and-long-runs) | |

5. Before and after each step read the server's `/proc/<pid>/status` and `stat`: RSS, peak RSS
   and CPU time consumed, and the same per thread with its context switches.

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
  allocate on nearly every write of this test; for ShardcoreDB every such write appends to the log and leaves
  the old entry behind, which is the work of its cleaner. `INFO memory` before and after the
  step shows what the server held (`log_live_bytes`, `log_dead_bytes` and `log_segments`
  for ShardcoreDB). The test leaves the loaded keys with values of other sizes: run it in
  an invocation of its own (`TESTS=overwrite`) or after `get`, `set` and `mixed`.
- `overwrite-random` sends the same command with the same sizes, but picks the key at random
  (key pattern `R`), every connection with a random sequence of its own
  (`--distinct-client-seed`). `overwrite` rewrites the keys in the order in which the load
  wrote them. A server that stores values in order of arrival, as ShardcoreDB's log does, then
  sees whole stretches of old values die one after the other, and a log segment that is
  entirely dead can be dropped without copying anything. With random keys the next value to
  die is anywhere, so the dead bytes are spread evenly over everything written before and
  every segment that is cleaned still holds live values. The sizes still come from the cycle
  of `OVERWRITE_SIZES`, each connection walking it on its own; as the key is random, a
  rewrite meets a value of the same size as often as two draws from the list agree, about one
  time in seven with the default list. Checked with `MONITOR` on Valkey while the harness
  ran the test on 1,000 keys with 4 connections (about 61,000 writes): no two connections
  sent the same key sequence; the next key was the previous one plus 1 in 0.1% of the writes
  (99.6% for `overwrite`); every key was written, between 36 and 88 times (61 or 62 times for
  `overwrite`); and 15% of the rewrites replaced a value by one of the same size (0% for
  `overwrite`, and 85% when the connections share one sequence, which is why the seed
  matters here).
- The `*-zipf` tests use memtier's Zipf key pattern (`Z`, exponent `ZIPF_EXP`, default 1).
  memtier draws the key *number* n with a weight of 1 / n^exponent, so the distribution is
  only skewed when the key numbers start at 1. On the key range of the other tests, which
  starts at 100000000000 so that every key is 16 bytes long, `Z` is as good as uniform
  (checked with `MONITOR`: on 1,000 keys from 1 the hottest key took 13.4% of the requests
  and the ten hottest 39%, as a Zipf distribution with exponent 1 should; on 1,000 keys from
  1000 or from 100000000000 the hottest took 0.2%). The Zipf tests therefore have a key set
  of their own: `zipf:key:` + a number from 1 to `KEYS`, unpadded, so these keys are 10 to
  16 bytes long at the default `KEYS` and the hottest ones are the shortest. It is loaded
  before the first Zipf test of a server (step `load-zipf`, checked with `DBSIZE`) and stays
  there: RSS in the rows of every later test includes it. Every connection draws a sequence
  of its own. The hot keys are the same ones for every target; how they fall on the shards
  of a server is up to its hash function.
- Random keys are less random than they look: with key pattern `R`, every memtier
  connection draws the same key sequence, with `--command` and with `--ratio` alike
  (`--randomize` does not change that). This
  was seen with `setnx` when it still used `R`: only about one command in 150, the number of
  connections, created a key. `get`, `set`, `mixed` and `incr` use `R`, so in those
  tests the connections ask for the same keys at nearly the same time, which is kinder to
  CPU caches than independent clients would be. It is the same for every target.
  `DISTINCT_CLIENT_SEED=1` passes `--distinct-client-seed` to these tests as well, which
  gives every connection a sequence of its own; the default stays as it was so that results
  remain comparable with the committed ones, and the [`hw` profile](#running-on-real-hardware)
  turns it on.
- `mixed`, `set`, `incr` and `setnx` use memtier's arbitrary commands, for which it reports no
  hits and misses; only `get` has a miss count.

Identical for every target: **16B** keys (a 4-byte prefix + 12 digits), **32B** values, the same number
of connections, the same pipeline depth, the same client. memtier runs in its own container
pinned to `CLIENT_CPUS`, which never overlaps the server's cpuset.

The `client CPU` column is the CPU memtier used divided by the cores it was given. At 70% or
more `summary.md` prints a warning and a [sweep table](#core-sweep) marks the row: such a row
measures memtier, not the server. The figure is an average over the memtier threads, so at
70% some of them are already saturated, requests wait inside the client and a faster server
would not show. (`CLIENT_BUSY_PCT` changes the mark when a report is written; it was 85 until
the two-host mode was added, and summaries written before that warn from 85% on.)

`results.csv` has no mean latency column on purpose. In about 1 run in 8 (32 of the 271
rows in the committed CSVs under `baselines/`, load steps included) memtier 2.6.2 records a latency sample pinned at its histogram ceiling,
603,979.775 ms — longer than the whole 30 s test, so it cannot be a real response time. That
one sample inflates memtier's reported average to as much as 645 ms while p50/p99/p99.9 are
unaffected. The CSV carries `max_ms` instead and `summary.md` warns when a run hits the
ceiling. Whether this is a memtier bug or a clock artifact of the Docker Desktop VM is
**unknown**; it needs a run on bare-metal Linux to tell.

### Targets and their thread configuration

All servers run with persistence off (no RDB, no AOF; the [`snapshot` test](#snapshot-under-load) gives them a snapshot directory and sends one `BGSAVE`) and bound to loopback. The reason for
every flag is in [`docker-compose.yml`](docker-compose.yml). Defaults for an 8-CPU docker host:

| Target | Image | Server cpuset | Thread setting | Why it is there |
|---|---|---|---|---|
| `shardcoredb` | built from this checkout ([`shardcoredb.Dockerfile`](shardcoredb.Dockerfile), release profile) | `0-1` (2 cores) | `--threads 2` (= cores), `--exact-queue-size` | the server in this repository |
| `shardcoredb-base` (not in the default `TARGETS`) | built from the commit `SHARDCOREDB_BASE_REF` (default `main`) with the same Dockerfile ([`base_source.sh`](base_source.sh) extracts its committed crates into `bench/results/base-src/<commit>`, and the build gets a cargo target cache of that commit's own) | `0-1` (2 cores) | as `shardcoredb` | a change measured before and after in one invocation: `TARGETS="shardcoredb shardcoredb-base valkey-io2"` runs both builds, interleaved, with the same flags and port; `env.txt` names the commit |
| `shardcoredb-base2`, `shardcoredb-base3` (not in the default `TARGETS`) | built like `shardcoredb-base`, from the commits `SHARDCOREDB_BASE2_REF` and `SHARDCOREDB_BASE3_REF` (required, no default) | `0-1` (2 cores) | as `shardcoredb` | more than two builds in one invocation, interleaved: a change next to the commit before it and to another way of making it; `env.txt` names each commit |
| `shardcoredb-features` (not in the default `TARGETS`) | built from this checkout with the cargo features `SHARDCOREDB_FEATURES` (required), in a cargo target directory of its own | `0-1` (2 cores) | as `shardcoredb` | what compiling a feature in costs a server that does not use it: `SHARDCOREDB_FEATURES=replication TARGETS="shardcoredb shardcoredb-features"` runs the default build and the one with replication compiled in, both started without `--peers`; `env.txt` names the features and both binaries |
| `shardcoredb-split` (not in the default `TARGETS`) | built from this checkout, the same build as `shardcoredb` | `0-1` (2 cores) | as `shardcoredb`, and `--multi-key split` | what running `MGET`, `MSET`, `DEL`, `EXISTS` and `MSETNX` as one step on all shards costs: `TARGETS="shardcoredb-base shardcoredb-split shardcoredb"` measures the commit before a change, and both values of the option, in one invocation |
| `redis-1t` | `redis:8.12.2` | `0` (1 core) | `io-threads 1` (Redis default) | stock single-threaded Redis; the single-core reference |
| `redis` | `redis:8.12.2` | `0-1` (2 cores) | `io-threads 3` (cores + 1) | Redis tuned for the same core budget as the others |
| `valkey` | `valkey/valkey:9.2.2` | `0-1` (2 cores) | `io-threads 2` (= cores) | Valkey with its I/O threads enabled |
| `valkey-io<N>` | the same | `0-1` (2 cores) | `io-threads N` | the `valkey` target with another `io-threads` value; made by `VALKEY_IO_SWEEP`, see [Core sweep](#core-sweep) |
| `valkey-cluster` (not in the default `TARGETS`) | the same, with a start script ([`valkey-cluster.Dockerfile`](valkey-cluster.Dockerfile), [`valkey-cluster.sh`](valkey-cluster.sh)) | `0-1` (2 cores) | one `valkey-server` per core, `io-threads 1`, each pinned to its core | Valkey as it is deployed on a machine with many cores, see [Valkey as a cluster](#valkey-as-a-cluster) |
| `dragonfly` | `dragonflydb/dragonfly:v2.2.1` | `0-1` (2 cores) | `--proactor_threads=2` (= cores) | one shard thread per core |
| `kevy` | [kevy](https://crates.io/crates/kevy) 6.0.0, built from crates.io ([`kevy.Dockerfile`](kevy.Dockerfile), default features, `--locked`) | `0-1` (2 cores) | `--threads 2` (= cores), `--no-aof` | another thread-per-core, shared-nothing server on io_uring |
| client | `redislabs/memtier_benchmark:2.6.2` | `2-7` (6 cores) | 6 threads × 25 connections = 150 | |

In general: the server gets the first quarter of the CPUs docker reports, memtier the rest,
and `redis-1t` the first server core only. In [two-host mode](#running-on-real-hardware)
each side gets every CPU of its own host unless `SERVER_CPUS` or `CLIENT_CPUS` say otherwise.

All server containers run with `seccomp=unconfined`, because recent Docker releases block the
io_uring system calls in the default profile. ShardcoreDB, Dragonfly and kevy use io_uring;
kevy's log line `reactor = io_uring` and Dragonfly's `IORing` line in `server.log` confirm it
for a run.

### Knobs (environment variables)

| Variable | Default | Meaning |
|---|---|---|
| `TARGETS` | `shardcoredb redis-1t redis valkey dragonfly kevy` | which targets to run |
| `RUNS` | `2` | full repetitions; ≥ 2 is needed for a spread |
| `PROFILE` | none | `hw` = the defaults for a run on real hardware, see [Running on real hardware](#running-on-real-hardware) |
| `TESTS` | `get set mixed incr setnx` | `none` = load only; `overwrite`, `overwrite-random`, `get-zipf`, `set-zipf`, `mixed-zipf`, `snapshot`, `hotkey` and the tests of [Other workloads](#other-workloads) are available and not in the default |
| `HOT_KEYS` | `1` | keys of the `*-hot` tests |
| `DEL_KEYS` | `4800000` | keys loaded for each `del<N>` test, rounded down to a multiple of N x connections |
| `CHURN_REQUESTS` | `4` | requests per connection of `get-churn` before it is closed and opened again |
| `VALKEY_MAXCLIENTS` | `10000` | Valkey's `maxclients` (its default); raise it for more connections than that |
| `TTL_SECONDS` | `3600` | TTL of every key written by the load, `set` and `mixed` |
| `INCR_KEYS` | `1000` | number of counters `incr` spreads over |
| `SETNX_KEYS` / `SETNX_PX` | `10000000` / `60000` | key range `setnx` writes into / its TTL in ms |
| `OVERWRITE_SIZES` | `20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1` | value sizes of `overwrite` and `overwrite-random`, as a memtier `--data-size-list` |
| `ZIPF_EXP` | `1` | exponent of the Zipf distribution of the `*-zipf` tests |
| `DISTINCT_CLIENT_SEED` | `0` | `1` = every connection draws a random key sequence of its own in every test |
| `FIXED_RATE` | `0` | `1` = after each test in `RATE_TESTS`, measure latency at fixed fractions of its peak |
| `RATE_FRACTIONS` / `RATE_TESTS` | `50 80` / `get set mixed` | the fractions, in percent of the peak / the tests that get them |
| `RATE_PEAKS` | empty | the peak per test the fractions are taken of, as `get=150000 set=140000`, instead of each run's own; see [Latency at a fixed rate](#latency-at-a-fixed-rate) |
| `CLOSED_LOOP` | `1` | `0` = run only the fixed-rate steps of each test (needs `FIXED_RATE=1` and a peak in `RATE_PEAKS` for every test) |
| `VALKEY_IO_SWEEP` | empty | `io-threads` values to measure Valkey with, or `auto`; empty = `VALKEY_IO_THREADS` only |
| `PERF` / `PERF_EVENTS` | `auto` / `cycles,instructions,cache-misses,dTLB-load-misses,context-switches` | perf counters: `auto` = when perf is usable and the host has hardware counters, `1` = required, `0` = off / the events |
| `SERVER_SSH` / `SERVER_ADDR` | empty / `127.0.0.1` | two-host mode: SSH destination of the server host / its address as the client reaches it |
| `STRICT` | `0` | `1` = a preflight warning ends the invocation |
| `PREFLIGHT_CLEAN` / `PREFLIGHT_MAX_LOAD` | `1` / `1` | `0` = list the harness's own leftover containers without removing them / 1-minute load average above which the preflight warns |
| `PREFLIGHT_WAIT` | `0` (`300` with `PROFILE=hw` and in a sweep) | seconds the preflight waits, at most, for the load average to come down to that value |
| `DURATION` / `WARMUP` | `30` / `5` | seconds |
| `KEYS` | `1000000` | keyspace size |
| `CLIENTS` / `THREADS` | `25` / number of client cores | connections per thread / memtier threads |
| `PIPELINE` | `1` | |
| `SERVER_CPUS` / `CLIENT_CPUS` | first quarter / the rest | cpusets, e.g. `0-1` and `2-7` |
| `REDIS_IO_THREADS` / `VALKEY_IO_THREADS` / `DRAGONFLY_THREADS` | cores + 1 / cores / cores | see "Tuning the incumbents" |
| `SHARDCOREDB_THREADS` / `KEVY_THREADS` | cores / cores | one shard thread per core |
| `SHARDCOREDB_BASE_REF` | `main` | the git commit the `shardcoredb-base` target is built from |
| `SHARDCOREDB_BASE2_REF`, `SHARDCOREDB_BASE3_REF` | none | the git commits the `shardcoredb-base2` and `shardcoredb-base3` targets are built from |
| `SHARDCOREDB_FEATURES` | none | the cargo features the `shardcoredb-features` target is built with, comma separated |

To add a target: add a service to `docker-compose.yml` (with a `build:` section if there is
no published image), one line each to `port_of` and `threads_of` in `run.sh`, one to `cpus_of`
if it does not use the full server cpuset, and its process name to `server_snapshot` and
`perf_start`.

With two server cores and six client cores, a server that answers more than about 350K
requests per second at pipeline 1 pushes memtier to about 85% of its CPUs, well past the
mark. Such a row is a lower bound for the server; a higher `PIPELINE` or more client cores
move the limit back to the server.

### Valkey as a cluster

One Valkey process executes commands on one thread; `io-threads` adds threads for socket
reads and writes only. On a machine with many cores Valkey is deployed as a cluster, one
process per core, and that is what a multi-threaded server has to be compared with there.
The `valkey-cluster` target is that deployment on the server cpuset:

- one `valkey-server` per CPU of `SERVER_CPUS`, each pinned to its CPU with `taskset`, all in
  one container, on ports 7400, 7401, ...; `io-threads 1`, persistence off, no replicas;
- the 16384 slots split evenly between the nodes. The start script assigns them itself
  (`CLUSTER ADDSLOTSRANGE`, `CLUSTER MEET`), because `valkey-cli --cluster create` refuses
  fewer than three nodes and the target has to work on one or two cores too;
- memtier runs with `--cluster-mode`: it reads the slot map and sends every key to the node
  that owns it. Every memtier client then holds one connection to every node, so the target
  is driven over `THREADS` x `CLIENTS` x nodes connections, not `THREADS` x `CLIENTS`; the
  `conns` column of `results.csv` has the real number.

RSS, CPU time and the per-thread figures are summed over the processes; `DBSIZE` is the sum
over the nodes; the `INFO` files hold one section per node. The server has to answer the
cluster commands for this to work, so the mode is used for this target only.

## Latency at a fixed rate

The tests above are closed-loop: every connection sends its next request when the reply to
the last one is in, as fast as the server allows. That gives the peak throughput, and its
latency is the latency of a saturated server, which mostly reflects how many connections
are waiting. To see what a request costs when the server is not saturated, `FIXED_RATE=1`
adds steps at a fixed rate:

1. the closed-loop step of a test runs as always and gives the peak of this run;
2. for every value in `RATE_FRACTIONS` (default 50 and 80 percent) the same test runs again
   for `DURATION` seconds at that share of the peak, and p50, p99 and p99.9 are reported in
   a table of their own, "latency at a fixed rate".

The rate is set with memtier's `--rate-limiting`. What memtier 2.6.2 offers there, from its
help text and from watching it with `MONITOR`:

- The limit is **per connection** and a whole number of requests per second. The harness
  divides the target by the number of connections and rounds, so the real target is a
  multiple of the connection count (at least one request per second and connection); the
  table shows it next to the rate that was reached. In cluster mode the limit applies to
  every connection to every node.
- With `PIPELINE` above 1 the limit still counts requests; a connection then sends them in
  bursts of the pipeline depth.
- memtier does not report whether the rate was reached. The summary does: it shows the
  rate that was reached, also as a share of the peak ("share reached"), and a step that ends
  more than 5% below its target is marked "not held" and listed under warnings. Its
  latencies are those of a server that could not keep up, not those of the rate. In 20
  steps of 5 s against one Valkey process the rate reached was 96 to 100% of the target.
- **In cluster mode memtier stays below the rate it is asked for.** In 20 steps of 5 s
  against a two-node Valkey cluster it reached 84 to 93% of the target, with the nodes far
  from busy; the one step that was run against a one-node cluster reached 98%. Why was not
  looked into (the limit is per connection, and which connection a request needs depends on
  its key), and neither was how it develops with more nodes. For a
  cluster the "not held" mark therefore starts at 20% below the target, and the latencies
  of such a row belong to the share that was reached, not to the nominal 50 or 80%.
- Latency is measured from the moment memtier sends a request, not from the moment the
  request was due. When the server falls behind, the requests that are sent late do not
  carry their waiting time, so high percentiles of a step that did not hold its rate are too
  low (coordinated omission). At rates the server holds this does not arise.

The peak is taken from the same run and target, so a server is measured at shares of its own
peak: the rows of two servers at "50%" are at different absolute rates. To compare servers at
the same rates, give the peaks: `RATE_PEAKS="get=150000 set=140000"` takes the fractions of
those values for every target and run (for example of the median peak of the slowest target,
measured before), and `CLOSED_LOOP=0` leaves out the closed-loop step, so that an invocation
measures only the fixed-rate steps. Every row records where its peak came from
(`peak_source` in `results.csv`: `run` or `given`), and "share reached" is then a share of the
given peak. `RATE_TESTS` names
the tests that get these steps (default `get set mixed`). `setnx` is left out on purpose:
every step starts memtier again, which starts every connection at the beginning of its key
slice, so the second step would find the keys of the first already there.

## Core sweep

```sh
CORES="1 2 4 8 16" ./bench/sweep.sh
```

runs `run.sh` once for every server core count in `CORES` and then prints one table per
test: for every core count and target the ops/s, the server's CPU use in cores, the requests
it served per second of CPU time it spent ("ops per server-CPU-second" = ops/s divided by
server CPU), and the client's CPU use. A row in which the client used 70% or more of its
CPUs is marked **client-bound**: it measures the client.

For a count of n the servers are pinned to the first n CPUs of `SERVER_CPU_LIST` (default
`0` to the largest count minus one) and configured for n cores: ShardcoreDB with n threads,
Dragonfly with `--proactor_threads=n`, Valkey as a cluster of n processes, and Valkey as one
process with every `io-threads` value of the sweep below. Thread settings left in the
environment (`VALKEY_IO_THREADS` and the like) are ignored, so that every count gets its
own. The client keeps the same CPUs at every count: on one host those after the largest
server set unless `CLIENT_CPUS` is given, in two-host mode its whole host.

Every count is an invocation of `run.sh` of its own, with its own preflight, `env.txt` and
`summary.md`, in `bench/results/<sweep-id>/cores-<n>/`; `sweep.md` and `sweep.csv` are written
next to these directories. Every knob of `run.sh` applies. To write the table again from
the raw files: `python3 bench/report.py --sweep bench/results/<sweep-id>`.

**Valkey's `io-threads`.** The best value depends on the core count and on the machine, so
it is measured instead of assumed: `VALKEY_IO_SWEEP` replaces the `valkey` target by one
target per value, `valkey-io<N>`, which are measured like any other target in every run.
`sweep.sh` sets it to `auto`: 1 (no I/O threads), half and three quarters of the cores, and
one below, at and above the core count (the value counts the main thread). A list such as
`VALKEY_IO_SWEEP="2 4 6"` is used as it is at every count; the empty string measures only
`io-threads` = cores. Every value is recorded in `results.csv` and in the last table of
`sweep.md`; the `valkey` row of a test's table is the value with the highest median ops/s
at that core count and test, named in the row. The best value is chosen per test, after the
fact, from the same runs: with few runs that favours Valkey slightly, by the noise between
its settings.

On a host with SMT, `SERVER_CPU_LIST` should name one CPU per physical core (for example
`0-15` on a machine where CPU n and n+16 share a core), so that n means n cores. The
preflight report says how many physical cores a cpuset covers.

## Diagnostics

Written with every run, next to `results.csv`:

- **Per server thread** (`threads.csv`): user and system CPU time, voluntary and involuntary
  context switches over each step, the CPU the thread last ran on and its name. They come
  from `/proc/<pid>/task/<tid>/stat` and `status` inside the server's container, read in the
  same moment as the RSS and CPU snapshot before and after the step. A thread that was
  created during a step is counted from zero; one that ended during it is missing.
  `results.csv` carries the sums over the threads (`server_user_cores`, `server_sys_cores`,
  `ctx_voluntary_sec`, `ctx_involuntary_sec`), and `summary.md` shows them in "server threads
  and counters". An involuntary switch means the kernel took the CPU away from a thread that
  wanted to go on: for a server with one thread per pinned core it should be rare, and when
  it is not, something else runs on that core.
- **perf counters** (`perf.txt` in the step's directory, and the `perf_*` columns): cycles,
  instructions, cache misses, dTLB load misses and context switches of the server's
  processes, from `perf stat`. The summary gives instructions per cycle and the counts per
  request. perf runs in the tools container ([`tools.Dockerfile`](tools.Dockerfile)), in the
  PID namespace of the server container and with `--privileged`; it starts just before a
  step and is stopped just after it, so it counts slightly longer than the step lasts, and a
  server that polls when idle collects cycles in that margin.

  Whether perf can be used is tried once per invocation and written to `env.txt` (`perf:`).
  With `PERF=auto` (the default) a host where it cannot be used (no access to performance
  counters, the image cannot be built) gives a note and no counters. So does a host without
  hardware counters, as inside most virtual machines: perf could only count context
  switches there, which `/proc` gives as well, so it is left off and the run is the same as
  without it. `PERF=1` makes an unusable perf an error and runs it with whatever events the
  host has (the missing ones are named in `env.txt` and stay empty in the CSV); `PERF=0`
  turns it off.
  Counting is cheap but not free: the kernel saves and restores the counters on every
  context switch of a server thread. `PERF=0` gives a run without that.

## Preflight

Every invocation of `run.sh`, `memory.sh` and (through `run.sh`) `sweep.sh` starts with
[`preflight.sh`](preflight.sh), which looks at the docker host, or at both hosts in two-host
mode, and writes what it finds to `preflight.txt`, to `env.txt` and to the terminal:

| Check | Warning when |
|---|---|
| containers | any container that is not part of this harness is running. It is listed and never touched. The only containers the preflight removes are leftovers of the harness itself, matched by exact name: the `container_name` values in [`docker-compose.yml`](docker-compose.yml) and `scbench-perf`. The report names each one it removed (`PREFLIGHT_CLEAN=0` lists them instead, with a warning). A container with any other name is someone else's, also when the name starts with `scbench-` or with the project's `scdb-` prefix |
| load average | the 1-minute value is above `PREFLIGHT_MAX_LOAD` (1), after waiting up to `PREFLIGHT_WAIT` seconds for it to come down. The wait is for runs that follow each other, as in a sweep: the run before leaves a load average behind that takes a few minutes to decay |
| swap | the host pages in or out of swap during a 2 s sample. Swap that is merely in use is recorded without a warning: every server starts after the preflight in a fresh container, so none of its memory is in there, and a VM that once ran short of memory (Docker Desktop) keeps such pages for a long time. Where the sample cannot be taken, any swap in use is a warning |
| CPU frequency governor | it is not `performance` on every CPU (no warning where the host has no cpufreq, as in a virtual machine; the report says so) |
| SMT | a cpuset holds two hardware threads of one core, or client and server sets share a core through such siblings |
| NUMA | the server cpuset spans more than one node |
| cpusets | client and server sets overlap on one host, or name a CPU that is not online |
| network interface (two-host mode) | the interface between the hosts cannot be found, reports no speed, or is slower than 10 Gb/s |

Kernel version, CPU model, memory, THP, turbo and isolated CPUs are recorded without a
check. The host is inspected from inside a container of the tools image with host
networking ([`hostinfo.sh`](hostinfo.sh)); `/proc` and `/sys` there are those of the host.

A warning does not stop the run: it is recorded with the results, so that whoever reads a
table later can see what the machine was like. `STRICT=1` makes any warning fatal, which is
the setting for a run that is meant to be published. `preflight.sh <dir>` can be run on its
own, with `SERVER_CPUS` and `CLIENT_CPUS` set, to look at a machine before deciding on the
cpusets.

## Running on real hardware

Everything above also works on one Linux machine. A comparison that is meant to be quoted
needs more than that: a client that is not the limit, cores that are really separate, and
no hypervisor in between. This is the setup the harness supports for it.

### Two hosts

```
 client host                               server host
 run.sh, report.py                         docker
 docker: memtier (host network)   ---->    docker: one server at a time (host network)
           |                 the network           ^
           +---- docker over SSH (start, stop, /proc, perf, logs) ----+
```

- The harness runs on the **client host**. memtier runs there in a container with host
  networking, pinned to `CLIENT_CPUS` (default: every CPU of that host).
- The servers run on the **server host**, each in a container with host networking, pinned
  to `SERVER_CPUS` (default: every CPU of that host), bound to `SERVER_ADDR`. There is no
  docker bridge, NAT or port mapping between memtier and a server: the path is the two
  network stacks and the link.
- The harness controls the server host with the docker client over SSH
  (`DOCKER_HOST=ssh://$SERVER_SSH`): starting and stopping servers, reading `/proc` inside
  the server container, running perf and fetching logs all go that way. `INFO` and `DBSIZE`
  are asked over the network, from the client container. Images are pulled or built on the
  host they run on; the ShardcoreDB image is built on the server host from the checkout on
  the client host, which is sent as build context.
- Nothing is installed on the server host except docker, and nothing of this repository
  has to be copied there.

Requirements:

- docker with compose v2 and `python3` on the client host, docker on the server host;
- an SSH login from the client host to the server host that needs no password prompt and
  whose user may use docker (`ssh <SERVER_SSH> docker info` must work);
- an address of the server host that the client host reaches over the link to be measured
  (`SERVER_ADDR`), ports 7379 to 7384 and 7400 upwards open between the two;
- Linux 6.0 or later on the server host (ShardcoreDB's io_uring features).

The servers listen on `SERVER_ADDR` without a password. Use a private network between the
two hosts, and nothing else on it.

Many short docker commands go over SSH. Connection sharing makes them faster, in
`~/.ssh/config` on the client host:

```
Host <server host>
  ControlMaster auto
  ControlPath ~/.ssh/control-%C
  ControlPersist 10m
```

The timestamps of the server's CPU snapshots are taken on the server host itself, so the
time a command takes to get there does not enter the CPU figures; it only widens the window
a little around each step.

### Pinning

- **Cores, not hardware threads.** With SMT on, two CPU numbers can be one core. Give the
  server one CPU per physical core (`SERVER_CPUS`, or `SERVER_CPU_LIST` for a sweep) and
  leave the siblings idle, or turn SMT off. `lscpu -e` shows the layout; the preflight
  report counts the physical cores behind every cpuset and warns when a set holds siblings.
- **One NUMA node for the server.** A server whose threads sit on one node and whose memory
  on another measures the interconnect. The preflight warns when the server cpuset spans
  nodes. Prefer the node the network card is attached to
  (`cat /sys/class/net/<nic>/device/numa_node`).
- **Interrupts.** The network card's interrupts and the kernel's network processing need
  CPU too. If they land on the server's cores they take time from the server and show up as
  involuntary context switches and system time in `threads.csv`; if they land elsewhere, the
  server uses more of the machine than its cpuset says. Decide which it is, keep it the same
  for every target, and write it down with the results. The harness does not change IRQ
  affinity.
- **The client must not be the limit.** Give memtier a whole machine with at least as many
  cores as the largest server set, and more if rows come out client-bound. memtier needs
  more CPU per request than the servers do.
- **Frequency.** Set the governor to `performance` on both hosts (`cpupower frequency-set -g
  performance`) and note whether turbo is on; the preflight records both.
- On a single machine the same rules apply with one addition: client and server cpusets
  must not overlap and must not share cores through SMT siblings.

### The `hw` profile

`PROFILE=hw` sets the defaults for a measurement that is meant to be quoted. Each of them
can still be overridden:

| Setting | Value | Why |
|---|---|---|
| `RUNS` / `DURATION` / `WARMUP` | `5` / `60` / `10` | five runs of 60 s per test, for a median and a spread at p99.9 |
| `TARGETS` | `shardcoredb valkey valkey-cluster dragonfly` | the servers of the comparison, Valkey in both of its deployments |
| `TESTS` | `get set mixed get-zipf mixed-zipf incr overwrite-random setnx` | uniform and skewed keys, counters, overwrites in random order, new keys |
| `FIXED_RATE` | `1` | latency at 50% and 80% of the peak |
| `DISTINCT_CLIENT_SEED` | `1` | independent clients: every connection has a key sequence of its own |

The servers are interleaved inside every run: run 1 measures every target in turn, each in a
fresh server, then run 2 does, and so on. Whatever drifts over the hours of a session
(temperature, a neighbour on the network, a background job) then falls on all targets alike
and shows as run-to-run spread, instead of favouring the target that happened to be measured
in a quiet hour. A full invocation takes long: every test costs `DURATION` once, plus once
per fixed-rate step, for every target and run, and a sweep repeats that for every core
count and every `io-threads` value. Reduce `TESTS`, `RATE_TESTS` or `CORES` rather than
`RUNS` or `DURATION`.

### Commands

On the client host, with `bench@server` standing for the SSH destination and `10.0.0.2` for
the server's address on the private link:

```sh
export SERVER_SSH=bench@server SERVER_ADDR=10.0.0.2

# 1. Look at both machines first. Nothing is measured.
SERVER_CPUS=0-15 CLIENT_CPUS=0-31 ./bench/preflight.sh /tmp/preflight

# 2. A short pass over everything, to see that it runs and that the client keeps up.
PROFILE=hw RUNS=1 DURATION=10 SERVER_CPUS=0-3 RUN_ID=trial ./bench/run.sh

# 3. The measurement at one core count.
PROFILE=hw STRICT=1 SERVER_CPUS=0-7 RUN_ID=hw-8c ./bench/run.sh

# 4. The core sweep.
PROFILE=hw STRICT=1 CORES="1 2 4 8 16" SERVER_CPU_LIST=0-15 SWEEP_ID=hw-sweep ./bench/sweep.sh
```

The same commands without `SERVER_SSH` and `SERVER_ADDR`, and with `CLIENT_CPUS` set, run on
one machine.

### Before trusting a row

- **Preflight**: no warning in `preflight.txt`, or every warning understood and written down
  with the result.
- **Client CPU** below 70%, and no "client-bound" mark. Otherwise the row is a lower bound:
  add client cores or raise `PIPELINE`, and measure again.
- **Server CPU** close to the number of cores the server was given. A server that leaves
  cores idle at its peak is limited by something else: the client, the network, or its own
  configuration. Look at `threads.csv` to see which threads were busy.
- **The link**: `ops/s` x bytes per request and reply well below the speed of the interface
  that the preflight reports.
- **Spread**: the ops/s of the runs within a few percent of each other (the "spread"
  columns). Two targets differ only if their ranges over the runs do not overlap.
- **Fixed-rate rows**: not marked "not held".
- **Involuntary context switches** of the server's threads near zero. If they are not,
  something shares the server's cores.
- **`get` misses**: none (the summary warns), and no test skipped for a target that is in
  the comparison.
- **`max_ms`**: a latency sample at 603,979.775 ms is an artifact of memtier's histogram
  (see above); percentiles are not affected, a mean would be.
- **The same conditions for every target**: same cpusets, same client, same link, same
  day; `env.txt` of every invocation records them, with the image digests and the commit of
  the source.

### What has been tried

The two-host mode was developed without two machines. What was exercised: the whole harness
on one docker host, and the two-host code path against one docker daemon that was reached
over SSH and bound to a non-loopback address. What has not been exercised: two separate
hosts, a real network link, perf with hardware counters, SMT and NUMA layouts other than
those of the test fixtures in [`tests/`](tests/). Expect to adjust details on the first run
on real machines.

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
./bench/memory.sh      # shardcoredb, valkey and dragonfly; every cell twice
```

It uses the same containers, images, core pinning and thread settings as `run.sh`, starts one
server at a time on one docker host (it has no two-host mode), runs the same
[preflight](#preflight), and writes to `bench/results/<run-id>/`: `results.csv` (one row per cell,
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
laid out in favour of any server's classes. In ShardcoreDB's slab every one of these items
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
| `TARGETS` | `shardcoredb valkey dragonfly` | which targets to run |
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
(`REDIS_IO_THREADS=… TARGETS=redis RUNS=1 ./bench/run.sh`). For Valkey the
[core sweep](#core-sweep) does that at every core count (`VALKEY_IO_SWEEP`).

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

## Snapshot under load

`TESTS=snapshot` measures what one snapshot costs a server that is under load. It is the
`mixed` load (1 `SET` : 10 `GET`, closed loop; `SNAPSHOT_LOAD` names another) for `SNAPSHOT_BEFORE + SNAPSHOT_WINDOW +
SNAPSHOT_AFTER + 5` seconds, with one `BGSAVE` sent `SNAPSHOT_BEFORE` seconds in. Only
`shardcoredb` and `valkey` (or `valkey-io<N>`) can run it. The published round:

```sh
PROFILE=hw STRICT=1 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 \
  RUNS=3 KEYS=10000000 TARGETS="shardcoredb valkey-io2" TESTS=snapshot ./bench/run.sh
python3 bench/snapshot_report.py bench/results/<run-id>
```

What changes for this test:

- **The servers get a snapshot directory**, through
  [`docker-compose.snapshot.yml`](docker-compose.snapshot.yml), which run.sh adds to the
  compose file when `snapshot` is in `TESTS`: `--snapshot-dir /snapshots` for ShardcoreDB,
  `--dir /snapshots` for Valkey (still with `--save ""`, so nothing but the one `BGSAVE`
  saves). `/snapshots` is in the container's writable layer, on the docker host's own disk;
  on Docker Desktop that is the disk image of the Linux VM (overlay2 on ext4), not a bind
  mount from macOS. It goes away with the container, so no server starts with a snapshot
  to load.
- **A sampler** (`scbench-sampler`, from the tools image) runs beside the server for the
  length of the step, in the server container's PID namespace and the host's cgroup
  namespace, pinned to the client's CPUs. Every `SNAPSHOT_SAMPLE_MS` (200) it records the
  sum of `VmRSS` and `RssAnon` of the server processes (with Valkey's forked child once it
  exists), the container's cgroup `anon`, `file` and `memory.current`, and
  `rdb_bgsave_in_progress` from `INFO persistence`.
- **`BGSAVE` is sent from the client container**, which records the time it went out and
  the time of the reply on the docker host's clock, the clock that memtier's per-second
  figures and the sampler use too.
- After the load, the step checks that the snapshot has ended and succeeded (otherwise the
  invocation stops: raise `SNAPSHOT_WINDOW`), and lists the files in `/snapshots`.

[`snapshot_report.py`](snapshot_report.py) lines up memtier's per-second counts and
percentiles (`Time-Serie` in `memtier.json`) with the samples. The snapshot starts when
`BGSAVE` is sent and ends at the first sample after the reply that finds none in progress,
so its duration is known to one sample interval. It compares three windows: the 30 whole
seconds before `BGSAVE`, every second that overlaps the snapshot, and the 30 whole seconds
after it. It writes `snapshot.csv` (one row per second) and `snapshot-summary.csv` (one row
per run and target) and prints the tables.

One table gives **the longest time a client got nothing**: the highest latency of a single
request that memtier saw in the seconds of the snapshot and the one after it, beside the same
figure for the seconds before. At pipeline 1 a connection waits for its reply before it sends
again, so for as long as that request took, its client got no reply at all; with more than one
request in flight the figure is only an upper limit. For ShardcoreDB the table also shows how
often writes were held back while the snapshot ran (`INFO persistence`).

Limits of the method:

- **memtier reports whole seconds.** A snapshot shorter than a second shares its seconds
  with ordinary load, so the drop in those seconds is the average over the second, not
  the drop while the snapshot ran; the report also gives the worst single second.
- **Two memory figures, for a reason.** After `fork`, Valkey's parent and child share their
  pages until one of them writes; the sum of `VmRSS` counts a shared page twice, the
  cgroup's `anon` once, and the copies made by copy-on-write are counted by both. `anon`
  is the memory the machine had to find. Page cache of the snapshot file is in `file`,
  not in either figure.
- The `snapshot` step also appears in `results.csv` and `summary.md` as a test of its own,
  with figures over the whole load; those include the seconds before and after the snapshot.

| Variable | Default | Meaning |
|---|---|---|
| `SNAPSHOT_BEFORE` / `SNAPSHOT_AFTER` | `35` / `35` | seconds of load before `BGSAVE` / after the longest snapshot allowed; the report uses 30 of each |
| `SNAPSHOT_WINDOW` | `60` | seconds the snapshot may take |
| `SNAPSHOT_SAMPLE_MS` | `200` | interval of the sampler |
| `SNAPSHOT_LOAD` | `mixed` | the load: `mixed`, `set` or `get` |

## Latency with a hot key

`TESTS=hotkey` measures what one very busy key does to the latency of the others: a fixed
total rate, of which `HOTKEY_SHARES` percent go to one key, and the latency of the requests
for that key and for all other keys apart.

memtier cannot do this. It can count two kinds of command apart
(`--command-stats-breakdown=line`), but it does not know on which shard a key is or which
thread serves a connection, every connection carries both kinds, and it measures from the
moment a request is sent, which hides the time a request waited because the connection was
still busy. So this test has a client of its own, `hotkey-load` in
[`crates/loadgen`](../crates/loadgen), in an image of its own
([`hotkey.Dockerfile`](hotkey.Dockerfile)). It uses memtier for nothing but the load of the keys.

**The groups.** For ShardcoreDB there are four:

1. requests for the hot key;
2. requests for other keys of the shard that owns it;
3. requests for keys of other shards, on connections of other threads than that shard's;
4. requests for keys of other shards, on connections of the thread that owns the hot key.

Every connection carries one group only, so that no request of one group waits behind one of
another group on its own connection. The rate is divided over the connections of the groups so that
every thread gets the same number of connections, and every key but the hot one the same
rate. A server that does not say where its keys are (Valkey) has two groups: the hot key, and
all others. For ShardcoreDB the groups 2 to 4 are also given together as "all other keys": this
figure and that of the hot key are the two that can be compared between the servers.

**Where the groups come from.** ShardcoreDB says both things itself: `DEBUG SHARD <key>` is
the shard of a key, and `DEBUG CORE` is the thread that serves the connection it is sent on.
The client cannot choose that thread, the kernel does. So it opens connections, asks each one
with `DEBUG CORE`, keeps those it needs and closes the rest, until every thread has the
planned number; `connections_opened` in `hotkey.json` says how many that took. A connection
stays on its thread for as long as it is open.

**The load.** Open loop: requests are due at random times (a Poisson process per connection,
fixed by `--seed`) and are sent when they are due, also when earlier replies are still
outstanding. Latency counts **from the moment a request was due** to its reply. What part of
that is the client's own delay is reported as "sent late"; where it is not small against the
latency, the figure is an upper limit. A step whose rate was not reached is marked **not held**. Other
keys are always read. The hot key is read (`GET`) or written (`SET ... EX`), one step each.
The client runs in the server container's process namespace and reads the processor time of
every server thread, so the table also says how busy the busiest one was.

```sh
PROFILE=hw STRICT=1 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 \
  RUNS=3 TARGETS="shardcoredb valkey-io2" TESTS=hotkey HOTKEY_RATES="100000" ./bench/run.sh
python3 bench/hotkey_report.py bench/results/<run-id>
```

| Variable | Default | Meaning |
|---|---|---|
| `HOTKEY_RATES` | none, required | total requests per second, one or more values |
| `HOTKEY_SHARES` | `0 25 50 75 90` | percent of the requests that go to the hot key |
| `HOTKEY_MODES` | `read write` | what is done with the hot key |
| `HOTKEY_SECONDS` / `HOTKEY_WARMUP` | `15` / `2` | measured seconds per step, and seconds of the same load before them |
| `HOTKEY_THREADS` | `4` | threads of the client |

Limits: the client shares the VM with the server like memtier does; a percentile of a step
holds for this rate only; and `DEBUG` is a command for tests, so nothing here can be asked of
a server that has it switched off.

## Other workloads

These tests are not in the default `TESTS`; each is named in `TESTS` like any other.

**Skewed keys.** `get-zipf-e<X>`, `set-zipf-e<X>` and `mixed-zipf-e<X>` are the `*-zipf`
tests with exponent X, so one invocation can measure several levels of skew. On the
1,000,000 keys of the Zipf key set the hottest key takes about 7% of the requests at
exponent 0.99, 18% at 1.2 and 38% at 1.5 (1 / the sum of n^-X over the keys). `get-hot`,
`set-hot` and `mixed-hot` send every request to one key (`HOT_KEYS`, default 1), which is
stored on one shard of a server that has shards. Every connection draws a sequence of its
own in the Zipf tests; with one hot key there is nothing to draw. `threads.csv` gives the
CPU time of every server thread per step, which shows how the work was spread over the
threads: `python3 bench/compare.py --threads <dir>` prints it as a table. ShardcoreDB's
thread `shardcoredb-<i>` owns shard i; `DEBUG SHARD <key>` names the shard of a key.

**Larger values.** `VALUE_BYTES` sets the value size of the load and of every test that
does not choose its own. `python3 bench/compare.py --memory <dir>` prints the RSS after the
load and (RSS after the load - RSS when empty) / keys. ShardcoreDB stores an item of more
than 4096 bytes, header and key included, outside its log ([configuration](../docs/configuration.md#memory-limit)),
so a value of 4096 bytes takes that path and one of 3584 bytes does not.

**Multi-key commands.** `mget<N>` and `exists<N>` send `MGET` / `EXISTS` with N keys,
each one drawn at random from the loaded keys on its own (memtier fills every `__key__` of
a command with a key of its own; checked with `MONITOR`). On a server with shards nearly
every such command needs keys of other shards. `del<N>` first loads `DEL_KEYS` keys of its
own (`del:` and 12 digits), then sends `DEL` with N keys per command, every connection
walking its own slice of them in order, so that every key is deleted exactly once; the
test ends when all are gone, and DBSIZE must then be back where it was before the load.
Its rows are short (seconds, not `DURATION`). `mset<N>` sends `MSET` with N random keys of
a key set of its own (`mst:`), which it fills as it goes; its keys have no TTL. The `-tag`
variants use key prefixes with a hash tag (`{t}:`, `{d}:`, `{m}:`, 4 bytes like the
others), so every key of a variant has the same tag: a server that follows the Redis
Cluster hash-tag rule keeps them all on one shard, and no command needs another shard. That
is the best case for a multi-key command and the worst for balance, since that one shard
gets all the work; memtier cannot give each command a tag of its own. `compare.py` prints
keys per second (ops/s x N) next to the commands per second.

**Many connections.** `CLIENTS` x `THREADS` connections. Valkey refuses connections above
its `maxclients` (10,000 by default), so `VALKEY_MAXCLIENTS` must be raised for 10,000
connections and more; every container has a limit of 65,535 open files. The load step
spreads the keys over all connections. `get-churn` closes every connection after
`CHURN_REQUESTS` requests and opens a new one (memtier `--reconnect-interval`); its
ops/s are requests, and every `CHURN_REQUESTS` of them cost a connection set up and torn
down.

### Expiry and long runs

`expiry` measures a server under load while many keys expire at the same instant:

1. `EXPIRY_KEYS` keys of a key set of their own (`exp:` and 12 digits) are loaded with
   `SET key value EXAT <deadline>`, one deadline for all of them, `EXPIRY_LEAD` seconds
   after the start of their load (on the docker host's clock, which the servers use).
2. From the end of that load until `EXPIRY_AFTER` seconds after the deadline, the `mixed`
   load runs on the main key set, with a sampler beside the server, as in the
   [snapshot test](#snapshot-under-load), that records RSS, DBSIZE, `used_memory` and
   `log_dead_bytes` every `EXPIRY_SAMPLE_MS`.

`longrun` is a closed-loop load of `LONGRUN_SECONDS` on the main key set: `SET` with a TTL
of `LONGRUN_SHORT_TTL` seconds, `SET` with `TTL_SECONDS`, and `GET`, 1:1:2, keys at random
(every connection a sequence of its own), value sizes from `OVERWRITE_SIZES`, so values
are replaced by values of other sizes and half of the writes expire soon. The sampler
records the same figures every `LONGRUN_SAMPLE_MS`.

[`timeline_report.py`](timeline_report.py) lines memtier's per-second figures up with the
samples. For `expiry` it compares the 30 s before the deadline, the seconds from the
deadline until DBSIZE is back at its count before the expiring keys were loaded (how long
the server took to remove them; DBSIZE counts keys that have expired and not yet been
removed, on both servers), and the 30 s after that. For `longrun` it prints one row per
bucket of `--bucket` seconds (600 by default): ops/s, the median and highest per-second
p99, RSS, DBSIZE, `used_memory` and dead bytes.

| Variable | Default | Meaning |
|---|---|---|
| `EXPIRY_KEYS` | `5000000` | keys that expire together |
| `EXPIRY_LEAD` / `EXPIRY_AFTER` | `120` / `90` | seconds from the start of their load to the deadline (the load must leave at least 35) / seconds of load after the deadline |
| `EXPIRY_SAMPLE_MS` | `200` | interval of the sampler |
| `LONGRUN_SECONDS` | `7200` | length of the long run |
| `LONGRUN_SHORT_TTL` | `5` | TTL of half of its writes, in seconds |
| `LONGRUN_SAMPLE_MS` | `1000` | interval of the sampler |

### Restart time

[`restart.sh`](restart.sh) measures how long a server takes from the start of its process
until it serves a data set that it loads from a snapshot:

```sh
RUNS=3 KEYS=10000000 ./bench/restart.sh
```

For ShardcoreDB and Valkey (`TARGETS`) it loads `KEYS` keys into a server whose snapshot
directory is a docker volume of its own, sends `SAVE`, records the files and stops the
server. Then, `RUNS` times with the servers interleaved, and once per page cache state in
`CACHE` (`cold`: the docker host's page cache is dropped first; `warm`: it is not), a
fresh container starts the server on that volume. Its first command prints the time and
then execs the server; a poller in the client container connects and sends `PING` every
`POLL_MS` (5) until the answer is `+PONG` (Valkey answers `-LOADING` while it loads).
Restart time is the time of that answer minus the printed time; DBSIZE must then be
`KEYS`. Both servers run with the flags of `docker-compose.yml` and a snapshot directory;
the load is the one of `run.sh`, with a TTL of one day so that nothing expires between
the load and the last restart. It writes `restart.csv`, `summary.md` (median [min..max]
per server and cache state, the snapshot's size and how long `SAVE` took), `env.txt` and,
per restart, the server's log and `INFO`.

## The server as a cache

`cache.sh` measures a data set larger than `--max-memory`: reads drawn from a Zipf
distribution, every miss followed by a `SET` of the key. memtier does not write what it
missed, so the load comes from a program of this repository,
`crates/shardcoredb/examples/cache_load.rs`. The script compares `noeviction` with a data
set that fits against a policy that evicts with one that does not. Every key is written once
before the warm-up, so the server that evicts is full from the start:

```sh
docker/dev/run.sh bench/cache.sh                      # RUNS=3, 256 MiB, two server threads
TTL=3600 POLICIES="allkeys-clock volatile-clock" bench/cache.sh   # on Linux; knobs are environment variables
```

It prints the hit ratio, the throughput, p50, p99 and p99.9 of the reads and of the writes,
and the `INFO` fields about memory and eviction. The loop is closed and the script runs none
of the checks of `run.sh`, so the state of the machine has to be seen to separately.
`volatile-clock` needs keys with a time to live (`TTL`); without it the writes are refused
once the server is full. No results are committed yet.

## Replicated nodes

Two compose overrides run the `shardcoredb` target with the cargo feature `replication`,
with its data directory on a tmpfs by default (a sync costs no device time there, so
`always` against `never` says nothing about the price of durability):

```sh
# One replicated node.
COMPOSE_OVERRIDE=bench/docker-compose.replicated.yml TARGETS=shardcoredb ./bench/run.sh
# Three nodes, one container each; memtier is pointed at the node that leads.
COMPOSE_OVERRIDE=bench/docker-compose.cluster.yml SHARDCOREDB_NODES=3 \
  TARGETS=shardcoredb ./bench/run.sh
# The time a client goes without an accepted write when the leader's container is stopped.
RUNS=3 HOW=stop ./bench/failover.sh
```

| Knob | Default | Meaning |
|---|---|---|
| `SHARDCOREDB_WAL_SYNC` | `always` | `--wal-sync` of every node |
| `SHARDCOREDB_RAFT_SNAPSHOT_BYTES` | `67108864` | `--raft-snapshot-bytes`: the log size at which a shard snapshots and cuts its log. With a value no run reaches there is no snapshot during a measurement, and logs and memory grow with the writes |
| `SHARDCOREDB_NODES` | `1` | `3` with `docker-compose.cluster.yml`: start nodes 2 and 3 as well |
| `SHARDCOREDB_NODE2_CPUS`, `SHARDCOREDB_NODE3_CPUS` | `SERVER_CPUS` | cpusets of nodes 2 and 3; node 1 runs on `SERVER_CPUS`. By default the three nodes share the cores a single server has alone |
| `SHARDCOREDB_DATA_TMPFS` | `3g` | size of each node's data directory (cluster override only) |
| `SHARDCOREDB_DATA_DIR` | `/data` | `--data-dir` of every node. `/data` is the tmpfs; any other path is in the writable layer of the container, on the file system of the docker host (in Docker Desktop a virtual disk of the VM), where a sync costs what that disk and the hypervisor make of it |

With three nodes `run.sh` waits until one node leads and serves every shard with both
other nodes connected (`INFO replication`), and runs every step against that node: the
`cpus`, RSS and server CPU of a row are the leader's. Each step also records
`info_replication.before` / `.after`, `info_persistence.after` and the CPU time of the
three containers (`nodes_cpu.before` / `.after`, from their cgroups), and the invocation
ends with an error if the node did not lead every shard, in the same terms, from the start
of a step to its end: a node that lost its shards answers `-READONLY`, and memtier would
report the rate of those answers. A leader that stays but cannot reach the other nodes for
a moment answers `-TRYAGAIN` meanwhile; the number of error replies of a step is in
`error_replies`, with a warning in the log when it is not 0. `leader.txt` names the leader's service and
`server.<service>.log` holds the log of each node.

[`failover.sh`](failover.sh) starts the same three nodes, runs the `set` load against the
leader and, next to it, a probe that sends one `SET` at a time and moves to the next node
on anything but `+OK`. `LOAD_BEFORE` seconds in it takes the leader away (`HOW`: `stop`,
`kill` or `pause` of its container, or `remove`: `MEMBER REMOVE` of the leader, sent to it
and then to the other nodes until one answers `+OK`); the failover time of a run is the gap
between two accepted writes of the probe that ends with the first one another node
accepts (for `stop`, `kill` and `pause` that is the longest gap of the run, which older
figures give). It writes `failover.csv` and `summary.md`, with the median and the worst run.

[`node-start.sh`](node-start.sh) measures how long a node of three takes from the start of
its process until `INFO replication` says `ready:1`: stopped with a log that is nearly
full (no snapshot to read, the whole log to execute again), with the page cache of the
docker host dropped and not, and so far behind that it is sent a snapshot for every shard.
Its three nodes keep their data in docker volumes, so there is no tmpfs variant. It writes
`start.csv` and `summary.md`.

### The replicated measurements of a commit

[`verify.sh`](verify.sh) runs these on the commit that is checked out, one command each,
into `bench/results/verify-<commit>/` (`RUN_ID` names another directory):

```sh
./bench/verify.sh throughput   # plain server, one replicated node, three nodes
./bench/verify.sh failover     # the leader killed, frozen and removed, 20 times each
./bench/verify.sh start        # node-start.sh
./bench/verify.sh tables       # tables.md of what is there
./bench/verify.sh all          # the three, then the tables
```

`throughput` is `get`, `set` and `mixed` at pipeline 1 and 16, with 1 and 2 threads per
node, `--wal-sync always`, the data directories on tmpfs and in the writable layer of the
containers, three repeats, each a `run.sh` invocation with fresh servers; the three
configurations take turns and the order changes with the repeat. An invocation that fails
is run again up to `ATTEMPTS` times, and one that is there is skipped, so an interrupted
set goes on where it stopped. With one thread per node the nodes run on cores 0, 1 and 2
and the load generator on 4-7; with two threads the nodes have 0-1, 2-3 and 4-5 and the
load generator is left with 6-7 (`CPUS_1T`, `CPUS_2T` for a machine with more cores).

[`verify_tables.py`](verify_tables.py) prints every figure as the median of the repeats
with the least and the greatest, the ratios against the plain server and the single node
with the word `ahead` or `behind` only where no repeat of the one reaches a repeat of the
other, and marks a cell **client-bound** when the load generator used 70% or more of its
cores in a repeat.

## The measurement of a release

[`release.py`](release.py) makes every figure that is measured again for a release, with one
command that needs nobody to look at it:

```sh
python3 bench/release.py --plan      # the cells and the estimated time of every part
python3 bench/release.py --dry-run   # every part once, a few seconds per cell: does it work here?
python3 bench/release.py             # the measurement of the commit that is checked out
python3 bench/release.py --report    # only the tables again
```

It calls [`run.sh`](run.sh) and [`memory.sh`](memory.sh), so a cell of it is an ordinary run
of this harness, under the conditions of the published ones: 150 connections, 1,000,000 keys
of 16 bytes with values of 32 bytes and a TTL, the server on CPUs `0`, `0-1` or `0-3` and the
load generator on the others.

| Part | What | Cells | Minutes |
|---|---|---:|---:|
| `build` | Builds | 2 | 11 |
| `before-after` | e782384 against this commit, atomic and split | 12 | 70 |
| `headline` | Against Valkey, and memory per key | 12 | 51 |
| `hotkey-50` | Latency with a hot key at 50% of the peak | 6 | 40 |
| `snapshot` | A snapshot under load | 6 | 26 |
| `hotkey-80` | Latency with a hot key at 80% of the peak | 6 | 40 |
| | together, without waiting | 44 | 238 |

**Before and after** takes commit `e782384`, the last one whose commands over several keys are not
atomic across shards, this commit, and this commit with `--multi-key split`: `get`, `set`,
`mixed`, `mget16` and `mset16` on 2 and 4 cores without pipelining, `get` and `set` on 2 cores
at pipeline 16; 4 passes of 20 s, and each pass begins with another build. **Against Valkey**
is `get`, `set` and `mixed` on 1, 2 and 4 cores, 3 runs of 30 s, Valkey as one process with
the `io-threads` that were fastest at that core count, and the memory per key of ShardcoreDB,
Valkey and Dragonfly at five value sizes. **Latency with a hot key** is the test
[above](#latency-with-a-hot-key) on 2 and 4 cores at 50% and at 80% of the lowest median of
`get` and `set` of both servers in the part before, for 0, 25, 50, 75 and 90% of the requests
on one key. **A snapshot under load** is the [snapshot test](#snapshot-under-load) with
10,000,000 keys on 2 cores, with the `mixed` and with the `set` load, for ShardcoreDB only.

**What it enforces.** Each part takes the lock `/tmp/scdb-bench.lock` (a directory; the file
`owner` in it says who has it), waits for it if somebody else does, and gives it back at the
end. A part starts only with a 1-minute load average of the host below 8; a part and each of
its cells only on AC power with the lid open, with 5 GB free on the disk of the docker host,
and while no container runs that is not the harness's. Containers of other work are listed
and never stopped. They can be paused by whoever they belong to, which is recorded too. It
waits up to 45 minutes for these conditions (`--wait`) and then leaves the part out.
During a cell it looks again every minute, and a cell in which a condition broke is not a
result. Neither is one in which `pmset -g log` shows that the Mac slept, or in which the
commit, the files of `crates/` or `bench/`, or the sha256 of a server's binary is another
than before. `caffeinate` runs throughout. A dry run only records all this, and it does not
take the lock: it can run beside other work, as its figures mean nothing. It does not start,
and it ends the cell that runs, while somebody else has the lock.

**A machine that is slow for no visible reason** is only named. `run.sh` warms every server up
before its tests, and the rate of each warm-up is printed and recorded for every cell. If
ShardcoreDB stays under 300,000 requests/s there on 2 cores, the output and `summary.md` have a
warning, and the cell counts all the same. The threshold is for the laptop of the published
figures, where the rate is usually 345,000 to 370,000.

**When something fails.** A cell that fails is tried once more; its first attempt stays beside it
as `<cell>.failed1`. Then the next cell runs. The end of the output, `summary.md` and
the exit status (1) say what is missing. **The same command again** runs only what is missing.
The same is true after it was interrupted. No cell starts that would end later than 5 hours
after the start (`--max-hours`), and `--parts` runs only the parts named.

**Results** are in `bench/results/release-<commit>/`: `<part>/<cell>/` with everything
`run.sh` writes, `log.txt` and `cell.json` (the state of the machine, the commit, the
binaries); `summary.md` with every table; and `publish/`, the part of it that can be
committed. There the names of other containers, of the user and of the host are left out, and
the script says so if an email address or a home path is still in it.

**What it cannot measure.** Nothing about more than 4 cores or about a network: server and
load generator share one laptop VM, and on 4 cores memtier is the limit in most cells (marked
†), so a change of the server can be hidden there. With three or four runs per cell only a
difference larger than the spread of the runs is reported; "overlap" does not mean "equal".
The hot-key groups 2 to 4 exist for ShardcoreDB only. The "longest time a client got nothing"
is memtier's highest latency of a request, not a measurement inside the server. The tables of
[`docs/benchmarks.md`](../docs/benchmarks.md) that are not named here are not measured again;
they hold for the date and the commit they name.

## Storage microbenchmarks

The storage crate has [criterion](https://crates.io/crates/criterion) benchmarks of one
shard's store, behind the feature `bench` so that `cargo test` never compiles criterion:

```sh
cargo bench -p shardcoredb-storage --features bench --bench store           # macOS or Linux
docker/dev/run.sh cargo bench -p shardcoredb-storage --features bench --bench store   # the Linux VM
python3 bench/criterion_table.py target/criterion                            # median and spread
```

The store is loaded with `SCDB_BENCH_KEYS` keys (default 10,000,000) of the harness's shape
(16-byte keys, 32-byte values, each with a deadline), and then measured with `get_hit`,
`get_miss`, `set_same_size` and `insert`; [`benches/store.rs`](../crates/storage/benches/store.rs)
says what one iteration of each is. Before the measurements it prints the time of the load
and the bytes per key, from the engine's own accounting and from the process RSS.
`criterion_table.py` prints criterion's median with its 95% confidence interval, the median
absolute deviation of the samples and the mean, from `estimates.json`.

## Not done yet

- **Redis Cluster with N shards** — how Redis uses several cores for command execution. With
  one instance, execution stays single-threaded, so the `redis` row gets less fair as cores
  are added. Valkey has such a target (`valkey-cluster`); Redis does not.
- **A run on real hardware.** The harness can drive a server on a second machine (see
  [Running on real hardware](#running-on-real-hardware)), but it has only ever been run on
  Docker Desktop, and the two-host mode only against one machine. Every figure in this
  repository so far comes from a laptop VM.
- **More than one client machine.** One memtier host drives the server; if it turns out to
  be the limit at high core counts, the harness has no way to add a second one.
- A committed comparison that includes kevy. The tables in this file cover Redis, Valkey
  and Dragonfly only. ShardcoreDB against Valkey on 1, 2 and 4 cores is in
  [`baselines/2026-12-23-docker-desktop-1c/`](baselines/2026-12-23-docker-desktop-1c/), `-2c/`
  and `-4c/`, and summarised in [docs/benchmarks.md](../docs/benchmarks.md#local-results-2026-12-23);
  earlier runs with Dragonfly on 2 cores are in
  [`baselines/2026-12-22-docker-desktop-2c/`](baselines/2026-12-22-docker-desktop-2c/) and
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
