# Benchmarks

[`bench/`](../bench/README.md) contains a reproducible benchmark harness for Redis-compatible
servers. One command runs every target with the same payload, connection count and core
pinning, and prints a table with throughput, latency percentiles and memory:

```sh
make baseline
```

Published results, with the raw CSV behind every number, are in
[`bench/baselines/`](../bench/baselines/).

Three sets of results are published. All come from one laptop, not from real Linux hardware:

| Results | Section |
|---|---|
| Throughput and latency against Valkey on 1, 2 and 4 server cores | [Local results, 2026-12-23](#local-results-2026-12-23) |
| Storage microbenchmarks at 10,000,000 keys, and the cost of a snapshot under load against Valkey's `BGSAVE` | [Storage microbenchmarks and snapshot cost, 2026-12-24](#storage-microbenchmarks-and-snapshot-cost-2026-12-24) |
| Memory per key and after deletes, against Valkey and Dragonfly | [Memory](#memory) |

Earlier throughput runs (2026-12-20 to 2026-12-22, on 2 cores, with an older harness and an
older build of the server) are replaced by the results below. Their files stay in
[`bench/baselines/`](../bench/baselines/README.md).

## Local results, 2026-12-23

**What this is:** ShardcoreDB against Valkey 9.2.2 on 1, 2 and 4 server cores, measured with
the harness's `hw` profile inside the Docker Desktop Linux VM on an Apple M1 Pro laptop.
**These are laptop VM figures.** The load generator runs in the same VM as the server, on
the vCPUs the server does not have, so with more server cores it has fewer vCPUs of its own,
and at 4 server cores it is the limit in most cells. **Nothing here says anything about more
than 4 cores**, and nothing here is a result on real Linux hardware.

Valkey runs as one process with I/O threads, at the `io-threads` value that was fastest at
that core count in a screening run (below): 1 on 1 core, 2 on 2 cores, 3 on 4 cores. A Valkey
cluster was not part of this comparison.

ShardcoreDB runs one thread per core (`--threads` = cores).

### Setup

| | |
|---|---|
| Machine | MacBook Pro, Apple M1 Pro (6 performance and 2 efficiency cores), 16 GB, macOS 14.5 |
| VM | Docker Desktop 24.0.6, Linux 6.4.16-linuxkit (aarch64), 8 vCPUs, 7.7 GB; no hardware performance counters |
| Server | vCPUs `0` to `n-1` for `n` cores; persistence off; one server at a time |
| Load generator | memtier 2.6.2 on the other vCPUs (7, 6 and 4 of them for 1, 2 and 4 server cores), 6 threads × 25 connections = 150 connections at every core count; loopback |
| Keys | 1,000,000 loaded before the tests, 16 bytes; values 32 bytes; every key with a TTL (`SET key value EX 3600`) |
| Tests | `get`, `set`, `mixed` (1 `set` : 10 `get`), `overwrite-random` (`SET` of the loaded keys in random order with values of 20 to 430 bytes, another size on every write of a key), every connection with a random key sequence of its own |
| Runs | 5 runs of 60 s per test after a 10 s warm-up, targets interleaved: run 1 measures every target in turn, each in a fresh server with its own load, then run 2, and so on |
| Preflight | `STRICT=1`: an invocation stops on any warning (another container running, the VM paging, a 1-minute load average above 1 after waiting up to 300 s, overlapping cpusets). No invocation that is published here had a warning |
| Version | ShardcoreDB `main` at `6a1ebfd` (release build of [`bench/shardcoredb.Dockerfile`](../bench/shardcoredb.Dockerfile)); Valkey 9.2.2 (`valkey/valkey:9.2.2`) |

Every figure is the **median of the 5 runs, with the lowest and the highest run in
brackets**. Two servers are ranked only where their runs do not overlap. A row marked **†
is client-bound**: memtier used 70% or more of its vCPUs in at least one run. Such a row is a
lower bound for that server and says little about it; where both rows of a comparison are
client-bound, the order is the order in which memtier gets requests through to each server,
not a ranking of the servers.

### Throughput

Closed loop: every connection sends its next request when the reply to the last one is in.
`†` = client-bound; "ranked" names the faster server where the runs do not overlap.

**Pipeline 1**, ops/s:

| cores | test | `shardcoredb` | `valkey` | `shardcoredb` / `valkey` | ranked |
|---:|---|---:|---:|---:|---|
| 1 | get | 177,686 [169,110..178,642] | 133,446 [122,182..135,579] | 1.33 | `shardcoredb` |
| 1 | set | 177,619 [170,229..178,874] | 123,996 [112,571..124,948] | 1.43 | `shardcoredb` |
| 1 | mixed | 179,509 [174,428..180,454] | 130,767 [123,470..138,036] | 1.37 | `shardcoredb` |
| 1 | overwrite-random | 150,747 [148,367..162,416] | 116,710 [115,163..124,901] | 1.29 | `shardcoredb` |
| 2 | get | 336,846 [328,351..341,576] † | 152,941 [150,999..155,378] | 2.20 | `shardcoredb` (one †) |
| 2 | set | 331,150 [301,886..340,296] † | 150,162 [149,828..152,784] | 2.21 | `shardcoredb` (one †) |
| 2 | mixed | 313,972 [312,493..320,463] † | 146,977 [145,200..147,823] | 2.14 | `shardcoredb` (one †) |
| 2 | overwrite-random | 287,995 [279,690..291,610] | 138,336 [137,964..139,606] | 2.08 | `shardcoredb` |
| 4 | get | 314,761 [312,610..352,005] † | 276,617 [255,194..278,979] † | 1.14 | `shardcoredb` (both †) |
| 4 | set | 333,219 [313,481..344,557] † | 268,165 [245,720..275,475] † | 1.24 | `shardcoredb` (both †) |
| 4 | mixed | 334,238 [330,948..335,364] † | 262,500 [258,304..273,955] † | 1.27 | `shardcoredb` (both †) |
| 4 | overwrite-random | 323,940 [318,354..329,695] † | 248,413 [244,868..255,254] † | 1.30 | `shardcoredb` (both †) |

**Pipeline 16**, ops/s:

| cores | test | `shardcoredb` | `valkey` | `shardcoredb` / `valkey` | ranked |
|---:|---|---:|---:|---:|---|
| 2 | get | 1,912,449 [1,848,873..1,929,982] | 1,744,068 [1,721,502..1,758,326] | 1.10 | `shardcoredb` |
| 2 | set | 1,798,274 [1,571,555..1,823,627] | 1,287,933 [1,244,004..1,298,703] | 1.40 | `shardcoredb` |
| 4 | get | 2,375,458 [2,234,564..2,481,620] † | 2,347,888 [2,197,679..2,503,953] † | 1.01 | no (runs overlap) |
| 4 | set | 2,178,304 [2,050,572..2,229,830] † | 1,223,767 [1,193,584..1,237,505] | 1.78 | `shardcoredb` (one †) |

- **1 core: ShardcoreDB is ahead in all four tests, 1.29 to 1.43 times, and these are the
  cleanest rows of the round.** Both servers keep their core busy (0.98 cores), memtier uses
  at most 28% of its 7 vCPUs, and the runs do not overlap.
- **2 cores, pipeline 1: ShardcoreDB is ahead by 2.08 to 2.21 times**, with no overlap. One
  Valkey process executes commands on one thread; its second core runs an I/O thread. Three of
  the four ShardcoreDB rows are client-bound (memtier at 74 to 76% of its 6 vCPUs), so the
  ShardcoreDB figures there are lower bounds: the order holds, the ratio may be larger.
- **2 cores, pipeline 16: ShardcoreDB is ahead by 1.10 (`get`) and 1.40 (`set`)**, no overlap,
  no row client-bound. ShardcoreDB used 1.68 to 1.70 of its 2 cores there, Valkey 1.99: neither
  memtier nor ShardcoreDB's CPU was the limit of that row, and what was has not been looked
  into.
- **4 cores, pipeline 1: no server conclusion.** Every row of both servers is client-bound
  (memtier at 74 to 93% of its 4 vCPUs). The medians differ by 1.14 to 1.30 and the runs do
  not overlap, but that is the order in which memtier gets requests through, not a ranking.
  ShardcoreDB at 4 cores is no faster than at 2 cores here for the same reason.
- **4 cores, pipeline 16:** `get` cannot be ranked (1.01, runs overlap, both client-bound).
  In `set` Valkey was the limit (2.97 cores busy, memtier at 45%) and ShardcoreDB, itself
  client-bound, was 1.78 times faster: the one 4-core cell with a ranking.
- From `set` to `overwrite-random`, which replaces values with ones of other sizes, ShardcoreDB
  lost 15% at 1 core (Valkey 6%); at 2 and 4 cores the client limit hides the difference.

**Closed-loop latency** (ms, median of 5 runs), RSS and CPU:

| pipeline | cores | test | server | p50 | p99 | p99.9 | RSS MB | server CPU (cores) | client CPU, median (max) |
|---:|---:|---|---|---:|---:|---:|---:|---:|---:|
| 1 | 1 | get | `shardcoredb` | 0.815 | 1.799 | 4.159 | 80 | 0.98 | 27% (28%) |
| 1 | 1 | get | `valkey` (1) | 1.063 | 2.319 | 4.671 | 128 | 0.98 | 22% (25%) |
| 1 | 1 | set | `shardcoredb` | 0.799 | 1.895 | 4.639 | 80 | 0.98 | 27% (28%) |
| 1 | 1 | set | `valkey` (1) | 1.127 | 2.575 | 6.143 | 128 | 0.98 | 21% (22%) |
| 1 | 1 | mixed | `shardcoredb` | 0.791 | 1.823 | 4.351 | 80 | 0.98 | 27% (28%) |
| 1 | 1 | mixed | `valkey` (1) | 1.063 | 2.303 | 4.639 | 128 | 0.98 | 23% (24%) |
| 1 | 1 | overwrite-random | `shardcoredb` | 0.903 | 2.023 | 10.303 | 193 | 0.99 | 25% (26%) |
| 1 | 1 | overwrite-random | `valkey` (1) | 1.159 | 2.559 | 6.239 | 282 | 0.98 | 20% (22%) |
| 1 | 2 | get | `shardcoredb` | 0.431 | 0.991 | 2.175 | 85 | 1.96 | 74% (76%) † |
| 1 | 2 | get | `valkey` (2) | 0.959 | 1.271 | 3.487 | 129 | 1.99 | 26% (27%) |
| 1 | 2 | set | `shardcoredb` | 0.439 | 1.031 | 2.207 | 85 | 1.96 | 74% (75%) † |
| 1 | 2 | set | `valkey` (2) | 0.983 | 1.319 | 3.519 | 129 | 1.99 | 27% (27%) |
| 1 | 2 | mixed | `shardcoredb` | 0.463 | 1.007 | 1.543 | 85 | 1.98 | 74% (74%) † |
| 1 | 2 | mixed | `valkey` (2) | 1.007 | 1.295 | 2.479 | 129 | 1.99 | 27% (27%) |
| 1 | 2 | overwrite-random | `shardcoredb` | 0.503 | 1.159 | 1.935 | 200 | 1.97 | 68% (69%) |
| 1 | 2 | overwrite-random | `valkey` (2) | 1.071 | 1.447 | 3.391 | 287 | 1.99 | 25% (26%) |
| 1 | 4 | get | `shardcoredb` | 0.375 | 1.903 | 4.511 | 94 | 3.08 | 88% (93%) † |
| 1 | 4 | get | `valkey` (3) | 0.519 | 1.431 | 4.543 | 129 | 2.98 | 77% (78%) † |
| 1 | 4 | set | `shardcoredb` | 0.359 | 1.663 | 3.567 | 94 | 3.10 | 92% (93%) † |
| 1 | 4 | set | `valkey` (3) | 0.527 | 1.431 | 5.951 | 129 | 2.98 | 77% (77%) † |
| 1 | 4 | mixed | `shardcoredb` | 0.359 | 1.687 | 3.295 | 94 | 3.31 | 93% (93%) † |
| 1 | 4 | mixed | `valkey` (3) | 0.559 | 1.007 | 4.159 | 129 | 2.99 | 75% (76%) † |
| 1 | 4 | overwrite-random | `shardcoredb` | 0.399 | 1.575 | 2.959 | 213 | 3.44 | 92% (93%) † |
| 1 | 4 | overwrite-random | `valkey` (3) | 0.591 | 1.119 | 4.319 | 218 | 2.99 | 73% (74%) † |
| 16 | 2 | get | `shardcoredb` | 1.183 | 2.351 | 5.727 | 97 | 1.70 | 38% (40%) |
| 16 | 2 | get | `valkey` (2) | 1.343 | 2.007 | 6.495 | 129 | 1.99 | 33% (35%) |
| 16 | 2 | set | `shardcoredb` | 1.263 | 2.447 | 4.383 | 98 | 1.68 | 40% (40%) |
| 16 | 2 | set | `valkey` (2) | 1.839 | 2.655 | 6.975 | 129 | 1.99 | 26% (27%) |
| 16 | 4 | get | `shardcoredb` | 0.903 | 2.815 | 7.775 | 100 | 2.85 | 72% (73%) † |
| 16 | 4 | get | `valkey` (3) | 0.871 | 4.095 | 9.663 | 130 | 2.94 | 75% (77%) † |
| 16 | 4 | set | `shardcoredb` | 1.007 | 2.959 | 7.007 | 100 | 2.76 | 73% (74%) † |
| 16 | 4 | set | `valkey` (3) | 1.839 | 4.575 | 9.855 | 130 | 2.97 | 44% (45%) |

Closed-loop latency is the latency of a saturated server and grows with its throughput, so
it does not compare servers at the same load; the fixed-rate results below do. Valkey has the
lower p99 in several rows where ShardcoreDB serves more requests (2 cores pipeline 16 `get`,
every 4-core row at pipeline 1).

### Latency at a fixed rate

`get` at pipeline 1, with every connection held to a fixed rate (memtier `--rate-limiting`): 50%
and 80% of the slower server's closed-loop peak from the throughput table (2 cores: Valkey with 2
io-threads, 152,941 ops/s; 4 cores: Valkey with 3 io-threads, 276,617 ops/s), the same target for
both servers. Both servers held the rate to within 1.5%. Latency in ms; median over five
60-second runs, with the lowest and highest run in brackets.

**Latency at a fixed rate**, `get`, pipeline 1:

| cores | rate | server | target ops/s | reached ops/s | p50 ms | p99 ms | p99.9 ms | server CPU (cores) |
|---:|---:|---|---:|---:|---:|---:|---:|---:|
| 2 | 50% | `shardcoredb` | 76,500 | 75,882 [75,809..75,886] | 0.247 [0.231..0.263] | 0.687 [0.599..0.711] | 1.183 [1.095..2.367] | 0.77 |
| 2 | 50% | `valkey` (2) | 76,500 | 75,807 [75,527..75,850] | 0.295 [0.239..0.471] | 0.911 [0.663..1.167] | 1.911 [1.303..2.655] | 1.47 |
| 2 | 80% | `shardcoredb` | 122,400 | 122,325 [121,793..122,386] | 0.207 [0.199..0.287] | 0.647 [0.479..0.967] | 1.423 [0.919..2.015] | 0.92 |
| 2 | 80% | `valkey` (2) | 122,400 | 122,200 [122,080..122,353] | 0.295 [0.279..0.391] | 0.935 [0.887..1.031] | 1.663 [1.287..2.023] | 1.75 |
| 4 | 50% | `shardcoredb` | 138,300 | 136,671 [136,624..136,774] | 0.223 [0.199..0.231] | 0.567 [0.495..0.727] | 1.759 [1.343..1.855] | 1.90 |
| 4 | 50% | `valkey` (3) | 138,300 | 136,260 [135,940..136,421] | 0.231 [0.215..0.327] | 0.831 [0.687..0.951] | 2.527 [1.623..3.359] | 2.56 |
| 4 | 80% | `shardcoredb` | 221,250 | 219,293 [219,119..219,998] | 0.223 [0.215..0.239] | 0.791 [0.671..0.847] | 2.319 [1.911..3.039] | 2.60 |
| 4 | 80% | `valkey` (3) | 221,250 | 219,880 [219,340..219,974] | 0.223 [0.215..0.247] | 0.695 [0.615..0.759] | 1.951 [1.519..2.303] | 2.91 |

ShardcoreDB has the lower median p99 in three of the four cells and Valkey in the 4-core 80% cell,
but the runs of the two servers overlap at p99 and p99.9 in every cell, so these runs do not rank
the servers by latency at equal load. What differs clearly is the CPU the server used for the same
rate: about half of Valkey's at 2 cores, and 74% to 89% of it at 4 cores. Latency on 1 core was not
measured.

### Memory

RSS of the server after each step, from `/proc`; the full `INFO memory` before and after every
step is in the baseline directories (`info-memory.txt`).

**Memory**, MB, median of the runs:

| cores | server | RSS after load | after `get`/`set`/`mixed` | after `overwrite-random` |
|---:|---|---:|---:|---:|
| 1 | `shardcoredb` | 80 | 80 | 193 |
| 1 | `valkey` (1) | 130 | 128 | 282 |
| 2 | `shardcoredb` | 85 | 85 | 200 |
| 2 | `valkey` (2) | 131 | 129 | 287 |
| 4 | `shardcoredb` | 94 | 94 | 213 |
| 4 | `valkey` (3) | 131 | 129 | 218 |

After `overwrite-random` (values of 20 to 430 bytes in place of 32), `used_memory` was close
between the two servers (median 184 to 190 MiB for ShardcoreDB, 193 to 194 MiB for Valkey); in
ShardcoreDB 137 MiB of it were live items and 34 MiB items replaced and not yet collected by
the log cleaner. With `used_memory` this close, the difference in RSS at 1 and 2 cores is most
likely memory that Valkey's allocator kept after it was freed; this was not investigated. These
figures come from the throughput runs, not from [the memory suite](#memory).


### Valkey `io-threads`

Before the main runs, Valkey was measured with several `io-threads` values (2 runs of 20 s,
`get` and `set`, pipeline 1 and 16; ops/s, median [min..max]), and the fastest was used. On 1
core `io-threads 1` was used without screening (see below):

| cores | `io-threads` | `get`, pipeline 1 | `set`, pipeline 1 | `get`, pipeline 16 | `set`, pipeline 16 |
|---:|---:|---:|---:|---:|---:|
| 2 | 1 | 120,530 [113,575..127,484] | 121,226 [117,232..125,220] | 1,176,239 [1,161,368..1,191,111] | 736,761 [735,988..737,533] |
| 2 | 2 (used) | 140,182 [139,570..140,795] | 135,819 [123,531..148,106] | 1,554,069 [1,488,458..1,619,680] | 1,125,296 [1,037,843..1,212,749] |
| 4 | 2 | 145,617 [144,635..146,599] | 138,886 [135,835..141,936] | 1,678,884 [1,672,323..1,685,446] | 1,244,640 [1,239,261..1,250,018] |
| 4 | 3 (used) | 233,800 [220,068..247,531] | 221,958 [218,188..225,728] | 2,481,121 [2,480,758..2,481,484] | 1,213,911 [1,187,278..1,240,544] |
| 4 | 4 | 211,013 [180,666..241,360] | 212,664 [200,221..225,108] | 2,010,045 [1,974,698..2,045,392] | 1,063,406 [1,046,990..1,079,822] |

The value counts the main thread. Above the core count Valkey's I/O threads busy-poll on
too few cores: `io-threads 2` on 1 core reached 2.8K ops/s and `io-threads 3` on 2 cores about
half of `io-threads 2` in the trial runs, so those were not screened again. At 4 cores
`io-threads 3` and 4 overlap at pipeline 1 and 3 is ahead at pipeline 16 `get`; at pipeline
16 `set`, 2 and 3 overlap.

### What these results do not show

- **Anything about more than 4 cores**, or about real hardware: the VM's vCPUs are threads
  that macOS schedules over 6 performance and 2 efficiency cores, server and load generator
  share one kernel and the loopback path, and the VM has no performance counters.
- **How the servers compare at 4 cores, pipeline 1.** Every row there is client-bound: 4
  vCPUs of memtier cannot load 4 server cores at one request in flight per connection. The
  only 4-core cell with a clear ranking is `set` at pipeline 16 against `valkey`, where
  Valkey was the limit (memtier at 45%) and ShardcoreDB, client-bound, was still 1.78 times
  faster.
- **A product comparison.** ShardcoreDB implements strings, expiry and counters only; Valkey
  is a complete product with more data types and features.
- **`1` core at pipeline 16, and latency at a fixed rate on 1 core**, were not measured in
  this round, to stay within the time of one session.

### Reproducing these results

The exact command of every invocation, in the order they were run, is in the README of each
directory: [`1c`](../bench/baselines/2026-12-23-docker-desktop-1c/README.md),
[`2c`](../bench/baselines/2026-12-23-docker-desktop-2c/README.md),
[`4c`](../bench/baselines/2026-12-23-docker-desktop-4c/README.md). For example, the
throughput at 2 cores and pipeline 1:

```sh
PROFILE=hw STRICT=1 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 \
  TARGETS="shardcoredb valkey-io2" TESTS="get set" ./bench/run.sh
```

and the latency at a fixed rate, at the `get` peak of the slower of the two
(`valkey-io2`, 152,941 ops/s):

```sh
PROFILE=hw STRICT=1 THREADS=6 CLIENTS=25 FIXED_RATE=1 CLOSED_LOOP=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 \
  TARGETS="shardcoredb valkey-io2" TESTS=get RATE_TESTS=get RATE_PEAKS=get=152941 \
  ./bench/run.sh
```

`run.sh` builds ShardcoreDB from the checkout it is run in. Every table of this section is
computed again from the committed files by

```sh
python3 bench/baselines/2026-12-23-docker-desktop-2c/tables.py
```

How the harness measures: [`bench/README.md`](../bench/README.md).

## Storage microbenchmarks and snapshot cost, 2026-12-24

**What this is:** the cost of one shard's store at 10,000,000 keys, measured with criterion,
and the cost of one snapshot taken under load, for ShardcoreDB and for Valkey 9.2.2 (`BGSAVE`,
which forks). **These are laptop figures**: the microbenchmarks ran inside the Docker Desktop
Linux VM and natively on macOS on the same Apple M1 Pro laptop as the
[2026-12-23 results](#local-results-2026-12-23), and the snapshot test ran in the VM with the
load generator in the same VM. Nothing here is a result on real Linux hardware or on more
than 2 server cores. Raw data and the exact commands are in
[`bench/baselines/2026-12-24-docker-desktop-snapshot/`](../bench/baselines/2026-12-24-docker-desktop-snapshot/README.md).

### Storage microbenchmarks

One shard's [`Engine`](../crates/storage/src/engine.rs), loaded with 10,000,000 keys of 16
bytes with 32-byte values and a deadline on every key (the shape the harness uses), then
measured with [criterion](../bench/README.md#storage-microbenchmarks): 100 samples of 10 s per
benchmark after 3 s of warm-up, 3 runs on each system, the two systems interleaved. One
iteration is one operation on a key drawn at random from a pool of 2^20 keys made in
advance:

| Benchmark | One iteration |
|---|---|
| `get_hit` | `get` of a key that is there |
| `get_miss` | `get` of a key that is not there |
| `set_same_size` | `set` of a key that is there, with another 32-byte value (written in place) |
| `insert` | `set` of a new key; the inserted keys are deleted again between batches, outside the timed part, so the store stays at 10,000,000 keys |

| | Linux VM | macOS |
|---|---|---|
| Where | the `shardcoredb-dev` image in the Docker Desktop VM (Linux 6.4.16-linuxkit, aarch64, 4 KiB pages, transparent huge pages `madvise`), pinned to one vCPU | natively, macOS 14.5 on the M1 Pro (16 KiB pages), not pinned |
| Build | Rust 1.100.1, `cargo bench` (release profile: fat LTO, one codegen unit), glibc's allocator | Rust 1.100.0, the same profile, the macOS allocator |

Time per operation, ns. Per run: criterion's median with its 95% confidence interval and the
median absolute deviation (MAD) of the 100 samples. Then the median of the three medians,
with the lowest and highest in brackets:

| benchmark | Linux VM, run 1 | run 2 | run 3 | **Linux VM** | macOS, run 1 | run 2 | run 3 | **macOS** |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `get_hit` | 341.8 [333.4..357.6], MAD 38.0 | 320.2 [318.7..323.5], MAD 11.2 | 319.1 [316.5..320.5], MAD 8.4 | **320.2** [319.1..341.8] | 215.0 [211.8..218.5], MAD 9.5 | 216.7 [215.9..217.8], MAD 4.1 | 221.7 [217.8..226.0], MAD 17.4 | **216.7** [215.0..221.7] |
| `get_miss` | 81.4 [80.1..82.0], MAD 5.2 | 89.4 [87.4..90.9], MAD 6.4 | 85.1 [83.9..87.3], MAD 6.1 | **85.1** [81.4..89.4] | 63.0 [59.0..66.2], MAD 15.7 | 63.6 [63.3..64.3], MAD 2.6 | 65.7 [64.6..67.2], MAD 4.1 | **63.6** [63.0..65.7] |
| `set_same_size` | 505.9 [467.4..543.6], MAD 135.6 | 416.8 [413.8..425.8], MAD 23.7 | 425.6 [419.1..440.7], MAD 40.8 | **425.6** [416.8..505.9] | 280.6 [275.5..286.4], MAD 21.4 | 280.9 [279.5..283.2], MAD 7.0 | 285.7 [284.0..287.7], MAD 9.0 | **280.9** [280.6..285.7] |
| `insert` | 205.7 [203.0..209.2], MAD 17.8 | 216.6 [214.6..217.7], MAD 7.2 | 222.0 [220.0..226.6], MAD 10.6 | **216.6** [205.7..222.0] | 158.2 [149.3..177.8], MAD 41.5 | 140.5 [139.4..141.9], MAD 4.4 | 142.6 [140.6..145.2], MAD 11.1 | **142.6** [140.5..158.2] |

Memory per key after the load of 10,000,000 keys:

| | Linux VM | macOS |
|---|---:|---:|
| engine accounting ([`Engine::memory_usage`](../crates/storage/src/engine.rs)) | 75.02 B (log 64.07, index 10.94), every run | the same |
| process RSS after the load minus before, / keys | 77.16 to 77.18 B | 66.0 to 67.3 B (not usable, see below) |
| time of the load from an empty store | 3.71 to 4.69 s (371 to 469 ns per key) | 2.39 to 2.50 s |

Against the targets:

- **Lookup under 100 ns: missed**, on both systems, by a wide margin. A lookup of a key that is
  there took a median of 320 ns in the VM and 217 ns on macOS, 3.2 and 2.2 times the target.
  A miss, which reads the index but not the item, took 85 and 64 ns. The difference between
  the two is the read of the item itself from a random place in 640 MB of log, a second
  dependent miss in the caches and the TLB. Why the VM is about 100 ns slower than macOS per
  lookup was not investigated; 4 KiB pages under the VM's nested paging, against 16 KiB pages
  natively, are a likely part of it. The store was not changed to meet the target.
- **At most 80 bytes per key: met.** 75.02 bytes by the engine's own accounting on both
  systems, and 77.2 bytes of process RSS in the VM, where the allocator's own overhead is
  included.
- `set_same_size` (an overwrite in place) is slower than `get_hit` by 105 ns in the VM and
  64 ns on macOS; `insert` is faster than `get_hit` because it appends to the head of the log,
  which is in the cache, instead of reading an item somewhere in it.

What could not be measured well:

- **RSS on macOS.** During these runs the Mac was using 12.5 GB of swap with compressed
  memory, so part of a freshly written process can be compressed or paged out at once; RSS
  then reads below the memory the process holds (66 to 67 bytes per key against 75 in the
  engine's own accounting). The macOS RSS figure is given for completeness and not used.
- **A quiet machine.** The macOS load average was between 5 and 11 during the runs (a browser
  used most of one core all along), and the VM's vCPUs share the same cores. Run 1 in the VM
  has a much wider spread than runs 2 and 3 (MAD 38 against 8 to 11 ns for `get_hit`), which
  is the kind of difference that comes from other work on the machine.
- `insert` measures inserts into a store whose index has already grown to hold the keys of
  earlier batches (the keys are deleted between batches; the index does not shrink), so it
  includes no index growth. The load time above includes all of it.

### The cost of a snapshot under load

10,000,000 keys are loaded (16-byte keys, 32-byte values, every key with a TTL), then the
`mixed` load runs (1 `SET` : 10 `GET`, closed loop, pipeline 1, 150 connections, every
connection with a random key sequence of its own) for 135 s, with one `BGSAVE` 35 s in. The
[`snapshot` test of the harness](../bench/README.md#snapshot-under-load) records memtier's
throughput and latency percentiles per second, and samples the server's memory every 200 ms.
The snapshot is compared over three windows: the 30 seconds before `BGSAVE`, the seconds
during which the snapshot ran, and the 30 seconds after it ended.

| | |
|---|---|
| Machine | as for the [2026-12-23 results](#setup): MacBook Pro, Apple M1 Pro, 16 GB, Docker Desktop VM with 8 vCPUs and 7.7 GB |
| Server | vCPUs `0-1`. ShardcoreDB with `--threads 2`; Valkey with `io-threads 2`, the fastest value at 2 cores in the [screening](#valkey-io-threads), as one process |
| Load generator | memtier 2.6.2 on vCPUs `2-7`, 6 threads × 25 connections, loopback; the sampler on the same vCPUs |
| Snapshot files | `/snapshots` in the server container's writable layer: overlay2 on the ext4 disk of the Docker Desktop VM, whose disk image is a file on the Mac's internal SSD. Not a bind mount from macOS. ShardcoreDB writes one file per thread and a manifest and syncs them; Valkey writes `dump.rdb` with its defaults (`rdbcompression yes`, incremental fsync) |
| Values | memtier's default values (not random bytes), which Valkey's RDB compresses; ShardcoreDB's files are not compressed |
| Runs | 3 per server, interleaved: run 1 measures ShardcoreDB, then Valkey, each in a fresh container with its own load, then run 2, and so on. Valkey's run 3 is discarded: the laptop lid was closed during the last seconds of its load. It was repeated in an invocation of its own (`RUNS=1 TARGETS=valkey-io2`), with the lid open, and that run is Valkey's third |
| Preflight | `STRICT=1`, as in the 2026-12-23 round: no warning |
| Version | ShardcoreDB at the commit of this round (`3b92edf`, the storage engine and server of `main` at `3d1f7a3`); Valkey 9.2.2 |

Median of the runs, with the lowest and highest run in brackets. "Change" compares the
snapshot's seconds with the 30 s before it; memory compares the highest sample while the
snapshot ran with the median of the 30 s before it:

| server | runs | snapshot, s | size, MB | ops/s before | ops change during | worst second | requests lost | p99 ms before | highest p99 during, ms | p99 ms after | RSS change | anon change |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `shardcoredb` | 3 | 2.0 [2.0..3.7] | 650 | 258,464 [243,248..297,157] | −52.7% [−79.0..−47.7] | −88.3% [−93.8..−85.9] | 469,528 [348,304..817,122] | 1.72 [1.09..2.08] | 21.1 [18.8..38.1] | 1.49 [1.23..2.25] | +0.7% [+0.7..+0.7] | +0.7% [+0.7..+0.7] |
| `valkey-io2` | 3 | 10.6 [10.4..27.1] | 390 | 135,154 [116,204..142,785] | −53.6% [−63.8..−51.2] | −62.5% [−89.1..−62.3] | 804,863 [797,118..2,149,596] | 2.21 [1.59..3.17] | 18.2 [17.2..173.1] | 2.71 [1.53..3.46] | +99.5% [+99.5..+99.5] | +39.8% [+38.7..+50.0] |

"RSS change" for Valkey sums parent and child, so it counts shared pages twice; "anon
change" is the cgroup's anonymous memory, which does not. "Requests lost" is the rate of the
30 s before times the snapshot's seconds, minus the requests answered in them.

Against the targets for ShardcoreDB:

- **Throughput drop under 10% while the snapshot runs: missed.** Over the seconds of the
  snapshot ShardcoreDB answered 53% fewer requests than before it (48% to 79% across runs),
  and in the worst single second 88% fewer (86% to 94%). The snapshot is short, about 2 s,
  but in its first one or two seconds the server nearly stops: `INFO` counted 89 to 458
  waits for the disk (`snapshot_backpressure_waits`), the case described in
  [Limitations](limitations.md): a thread whose snapshot buffer is full waits for the disk and
  serves nothing meanwhile. Throughput is back to its earlier rate within a second of the end.
- **RSS increase under 5% while the snapshot runs: met.** The highest RSS during the snapshot
  was 0.7% above the RSS before it in every run (about 5 MB on 749 MB), and the cgroup's
  anonymous memory the same.

Where ShardcoreDB loses:

- **The deepest stall.** In the worst second ShardcoreDB answered 12% of its earlier rate,
  Valkey 38% (11% to 38%). ShardcoreDB's highest per-second p99 during the snapshot was 21 ms
  (19 to 38 ms), Valkey's 18 ms (17 to 173 ms).
- **Size on disk.** ShardcoreDB's snapshot of 10,000,000 keys took 650 MB, Valkey's RDB 390 MB.
  The RDB format compresses values, and memtier's values compress well; with random values
  the difference would be smaller. ShardcoreDB does not compress its snapshot.

Where it does not:

- **Duration and requests lost.** ShardcoreDB's snapshot took 2.0 s (2.0 to 3.7), Valkey's
  10.6 s (10.4 to 27.1). Summed over the snapshot, ShardcoreDB answered about 470,000 fewer
  requests than at its earlier rate, Valkey about 800,000 (0.8 to 2.1 million); Valkey's child process runs on the same two vCPUs as
  Valkey's busy-polling I/O threads for the whole save.
- **Memory.** Valkey's fork needed 39 to 63 ms (`latest_fork_usec`), and while the child was
  writing, copy-on-write made the container hold 40% more anonymous memory (39% to 50%; Valkey
  reported 418 to 543 MB of copy-on-write). The sum of the RSS of parent and child was 99.5%
  above the parent's RSS before, but that figure counts the pages they share twice.

What could not be measured well on this machine:

- **The disk.** The snapshot files go to the disk image of a laptop VM, through Docker
  Desktop's virtualisation to an SSD that macOS also uses. How fast ShardcoreDB's threads get
  their buffers onto disk decides how long they wait, so the length and depth of its stall
  are a property of this disk as much as of the server; nothing here says what a server's
  NVMe drive would give.
- **Less than a second.** memtier reports whole seconds. A 2-second snapshot spans 3 of them,
  and the first and last also hold ordinary load, so "change during" understates the stall
  and the worst second is the better figure for ShardcoreDB.
- **Run-to-run variation is large.** Valkey's save took 10.4 s, 10.6 s and 27.1 s; ShardcoreDB's first run
  waited 458 times for the disk and the other two 89 and 119 times. The Mac was at a load
  average of 5 to 9 from other applications and was using swap during the round. Three runs
  per server are enough to name the order of the effects, not to give them tight bounds.

Second by second in run 2, from 3 s before the second in which `BGSAVE` was sent to 3 s after the one in which the snapshot ended: requests answered, the p99 of the second in ms, and the highest RSS and cgroup anonymous memory sampled in the second, in MB. `*` marks a second with a sample that found the snapshot in progress:

| second | `shardcoredb` ops | p99 | RSS | anon | `valkey-io2` ops | p99 | RSS | anon |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| -3 | 208,911 | 3.3 | 750 | 748 | 145,755 | 2.1 | 1,089 | 1,080 |
| -2 | 206,782 | 3.8 | 750 | 748 | 151,191 | 1.5 | 1,089 | 1,080 |
| -1 | 232,829 | 2.4 | 750 | 748 | 143,967 | 1.7 | 1,089 | 1,080 |
| +0 | 34,226\* | 21.1 | 755 | 753 | 71,536\* | 14.4 | 2,174 | 1,136 |
| +1 | 90,258\* | 17.3 | 755 | 753 | 53,481\* | 18.2 | 2,174 | 1,194 |
| +2 | 256,956 | 1.9 | 750 | 748 | 59,465\* | 15.1 | 2,174 | 1,240 |
| +3 | 157,151 | 5.4 | 750 | 748 | 67,320\* | 14.3 | 2,174 | 1,295 |
| +4 | 202,773 | 3.0 | 750 | 748 | 66,128\* | 14.7 | 2,174 | 1,335 |
| +5 | 275,040 | 1.7 | 750 | 748 | 70,653\* | 14.3 | 2,174 | 1,382 |
| +6 |  | | |  | 70,899\* | 14.1 | 2,174 | 1,416 |
| +7 |  | | |  | 57,979\* | 15.2 | 2,174 | 1,445 |
| +8 |  | | |  | 62,518\* | 14.6 | 2,174 | 1,476 |
| +9 |  | | |  | 71,501\* | 14.1 | 2,174 | 1,504 |
| +10 |  | | |  | 114,290\* | 13.8 | 2,174 | 1,510 |
| +11 |  | | |  | 144,750 | 1.2 | 1,090 | 1,081 |
| +12 |  | | |  | 119,086 | 4.8 | 1,090 | 1,081 |
| +13 |  | | |  | 129,671 | 2.2 | 1,090 | 1,081 |

### Reproducing the storage and snapshot results

```sh
# The snapshot round (3 runs per server, interleaved), then its tables.
PROFILE=hw STRICT=1 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 \
  RUNS=3 KEYS=10000000 TARGETS="shardcoredb valkey-io2" TESTS=snapshot ./bench/run.sh
python3 bench/snapshot_report.py bench/results/<run-id>

# The storage microbenchmarks, in the Linux VM and on macOS.
docker/dev/run.sh cargo bench -p shardcoredb-storage --features bench --bench store
cargo bench -p shardcoredb-storage --features bench --bench store
python3 bench/criterion_table.py target/criterion
```

The exact commands of this round, with the CPU pinning of the microbenchmarks, are in the
[README of its directory](../bench/baselines/2026-12-24-docker-desktop-snapshot/README.md).

## Memory

**What this is:** one run of the memory suite ([`bench/memory.sh`](../bench/README.md#memory-suite))
on 2026-12-21, on the current, log-structured storage engine and, with the same suite on
the same machine, on Valkey 9.2.2 and Dragonfly v2.2.1. It answers two questions: how many
bytes of server memory one key-value pair costs, and how much of that memory comes back
when keys are deleted. The raw files behind every number, and the commands that compute the
tables from them, are in
[`bench/baselines/2026-12-21-memory-docker-desktop-2c/`](../bench/baselines/2026-12-21-memory-docker-desktop-2c/).

Read the tables with these limits:

- **It is Docker Desktop on macOS, a virtual machine, not bare-metal Linux** (Apple M1 Pro
  laptop, Docker Desktop 24.0.6, kernel 6.4.16-linuxkit, 8 vCPUs, 7.7 GB). Each server had
  2 cores of the VM.
- **The host was under desktop load and was using swap.** Its 1-minute load average was
  about 4 to 5 before the run and 7 to 10 during it. These are memory figures. The load
  rates recorded with them say nothing about throughput, and **no conclusion about the
  speed of any server, or of the log-structured engine, follows from this run.**
- **Only 1,000,000 and 4,000,000 keys were measured.** The 4,000,000 × 1024 B cell was not
  measured for any server: it does not fit this host, and the suite skipped it.
- **ShardcoreDB is not the lowest at 100,000 keys.** In every cell of the tables at 1,000,000
  and 4,000,000 keys it used the least memory of the three, but in the one place where the
  suite loads 100,000 keys it used more than both other servers; the figures are under
  [100,000 keys](#100000-keys).
- **The values are random bytes.** With values of one repeated byte the ranking is not the
  same for large values; see [Value content](#value-content).
- **This is not a like-for-like product comparison.** ShardcoreDB implements strings, expiry
  and counters only. Valkey and Dragonfly are complete products with more data types and
  more features, and part of what they spend per key serves machinery ShardcoreDB does not
  have.
- **Two repeats per cell**, on one machine.

### Method

| | |
|---|---|
| Keys | 16 bytes (`key:` and 12 digits) |
| Values | 8, 32, 64, 128, 256 or 1024 bytes, or mixed sizes: 20, 45, 70, 110, 150, 210, 300 and 430 bytes in shares of 20, 20, 15, 15, 10, 10, 5 and 5%, mean 112.5 bytes |
| Value content | random bytes (`VALUE_CONTENT=random`, the default of the suite) |
| TTL | `SET key value EX 3600`; the 32-byte and the mixed cell also without a TTL, as `SET key value` |
| Key counts | 1,000,000 and 4,000,000 |
| Load | memtier 2.6.2, 100 connections, pipeline 1, every key written exactly once; `DBSIZE` must equal the key count afterwards |
| Repeats | 2 per cell, each in a fresh server; every figure is the median of the two |
| Cores | server on cores 0–1 of the VM, memtier on cores 2–7 |

Definitions:

- **Memory** of a server is its resident set size (`VmRSS` in `/proc/<pid>/status`, read
  inside the container) after the load, minus the same reading when the server was empty.
- **Bytes per key** is that memory divided by the number of keys.
- **Payload** is the key bytes plus the value bytes of every pair stored.
- **Memory efficiency** is payload / memory: the share of the server's memory that is the
  user's data.
- **MiB** is 2^20 bytes. The report files in the baseline directory write "MB" for the same
  unit.
- `used_memory` is the figure a server reports about itself in `INFO memory`. Each server
  defines it in its own way, so it is compared only with the same server's RSS.

Random bytes were chosen because no server can store them in less than their size. A
server that packs or compresses values stores a repeated byte in a fraction of its size,
and its figure then depends on redundancy the test itself put there.

| Server | Version | Command line |
|---|---|---|
| `shardcoredb` | commit `09ef185c`, release build; `main` has the same `crates/` since merge `ef1ab153` | `shardcoredb --threads 2 --exact-queue-size` |
| `valkey` | 9.2.2 | `valkey-server --save "" --appendonly no --io-threads 2 --latency-tracking no` |
| `dragonfly` | v2.2.1 | `dragonfly --proactor_threads=2 --dbfilename= --version_check=false` |

Every server ran with persistence off and with its default memory settings. The only
exceptions are the two rows marked "opt-in" in the churn tables. The image digests are in
`env.txt` of the baseline directory.

### Bytes per key and memory efficiency

Bytes per key by RSS, and payload / memory by RSS:

| keys | value B | TTL | ShardcoreDB B/key | Valkey B/key | Dragonfly B/key | ShardcoreDB efficiency | Valkey efficiency | Dragonfly efficiency |
|---|---|---|---:|---:|---:|---:|---:|---:|
| 1,000,000 | 8 | yes | 62.8 | 92.1 | 99.9 | 38.2% | 26.1% | 24.0% |
| 1,000,000 | 32 | yes | 87.4 | 123.7 | 132.0 | 54.9% | 38.8% | 36.4% |
| 1,000,000 | 32 | no | 78.9 | 83.4 | 100.0 | 60.8% | 57.5% | 48.0% |
| 1,000,000 | 64 | yes | 119.1 | 155.7 | 164.2 | 67.2% | 51.4% | 48.7% |
| 1,000,000 | 128 | yes | 183.2 | 252.2 | 228.5 | 78.6% | 57.1% | 63.0% |
| 1,000,000 | 256 | yes | 311.8 | 412.9 | 357.4 | 87.2% | 65.9% | 76.1% |
| 1,000,000 | 1024 | yes | 1,082.3 | 1,376.4 | 1,125.9 | 96.1% | 75.6% | 92.4% |
| 1,000,000 | mixed | yes | 168.4 | 210.1 | 217.2 | 76.3% | 61.2% | 59.2% |
| 1,000,000 | mixed | no | 160.3 | 180.2 | 185.1 | 80.2% | 71.3% | 69.4% |
| 4,000,000 | 8 | yes | 55.8 | 91.8 | 99.5 | 43.0% | 26.1% | 24.1% |
| 4,000,000 | 32 | yes | 80.0 | 123.9 | 131.6 | 60.0% | 38.8% | 36.5% |
| 4,000,000 | 32 | no | 71.8 | 82.7 | 99.5 | 66.9% | 58.0% | 48.3% |
| 4,000,000 | 64 | yes | 111.8 | 155.9 | 163.8 | 71.5% | 51.3% | 48.9% |
| 4,000,000 | 128 | yes | 175.9 | 252.4 | 227.9 | 81.9% | 57.0% | 63.2% |
| 4,000,000 | 256 | yes | 304.1 | 412.9 | 357.0 | 89.4% | 65.9% | 76.2% |
| 4,000,000 | mixed | yes | 160.6 | 210.0 | 216.5 | 80.0% | 61.2% | 59.4% |
| 4,000,000 | mixed | no | 152.7 | 179.3 | 184.4 | 84.2% | 71.7% | 69.7% |

The two repeats of a cell differ by at most 0.6% in every row of this table.

### Cost relative to ShardcoreDB

Memory by RSS in MiB, and how much more the other two servers used than ShardcoreDB in the
same cell:

| keys | value B | TTL | ShardcoreDB MiB | Valkey MiB | Valkey vs ShardcoreDB | Dragonfly MiB | Dragonfly vs ShardcoreDB |
|---|---|---|---:|---:|---:|---:|---:|
| 1,000,000 | 8 | yes | 59.9 | 87.8 | +46.7% | 95.3 | +59.1% |
| 1,000,000 | 32 | yes | 83.3 | 118.0 | +41.6% | 125.9 | +51.1% |
| 1,000,000 | 32 | no | 75.2 | 79.6 | +5.7% | 95.4 | +26.7% |
| 1,000,000 | 64 | yes | 113.6 | 148.5 | +30.8% | 156.6 | +37.9% |
| 1,000,000 | 128 | yes | 174.8 | 240.5 | +37.6% | 217.9 | +24.7% |
| 1,000,000 | 256 | yes | 297.4 | 393.8 | +32.4% | 340.9 | +14.6% |
| 1,000,000 | 1024 | yes | 1,032.2 | 1,312.6 | +27.2% | 1,073.7 | +4.0% |
| 1,000,000 | mixed | yes | 160.6 | 200.3 | +24.8% | 207.2 | +29.0% |
| 1,000,000 | mixed | no | 152.9 | 171.9 | +12.4% | 176.5 | +15.4% |
| 4,000,000 | 8 | yes | 212.9 | 350.3 | +64.5% | 379.5 | +78.2% |
| 4,000,000 | 32 | yes | 305.3 | 472.5 | +54.8% | 502.0 | +64.4% |
| 4,000,000 | 32 | no | 273.8 | 315.7 | +15.3% | 379.4 | +38.6% |
| 4,000,000 | 64 | yes | 426.6 | 594.8 | +39.4% | 624.7 | +46.4% |
| 4,000,000 | 128 | yes | 671.1 | 962.9 | +43.5% | 869.5 | +29.6% |
| 4,000,000 | 256 | yes | 1,160.1 | 1,575.2 | +35.8% | 1,361.8 | +17.4% |
| 4,000,000 | mixed | yes | 612.6 | 800.9 | +30.7% | 825.9 | +34.8% |
| 4,000,000 | mixed | no | 582.4 | 683.8 | +17.4% | 703.4 | +20.8% |

The gap is widest for small values with a TTL and narrowest in two cells: 1,000,000 keys of
1024 bytes, where Dragonfly used 4.0% more than ShardcoreDB, and 1,000,000 keys of 32 bytes
without a TTL, where Valkey used 5.7% more.

### Churn: memory after deleting 90% of the keys

At 1,000,000 keys, on the 32-byte and the mixed cell, both with a TTL, the suite loads the
keys, deletes a random 90% of them, waits until RSS has settled, and then loads 900,000 new
keys with 100-byte values. It also loads the 100,000 surviving keys into a fresh server
("survivors alone"), to show what they cost without a history. Every figure is memory by
RSS in MiB, the median of two repeats. "Memory returned" is the share of the loaded memory
that was given back after the delete; 90% of the payload was deleted.

Valkey and Dragonfly each have a feature that reclaims memory and is **off by default**.
The rows marked **opt-in** are the same server with that feature switched on: for Valkey
`CONFIG SET activedefrag yes` right after start, for Dragonfly one `MEMORY DEFRAGMENT`
command after the delete. ShardcoreDB has no such switch; its cleaner always runs.

32-byte values:

| | loaded MiB | after delete MiB | memory returned (RSS) | memory returned (`used_memory`) | after reload MiB | survivors alone MiB | held / survivors alone |
|---|---:|---:|---:|---:|---:|---:|---:|
| `shardcoredb` | 83.1 | 32.3 | 61.2% | 79.5% | 143.7 | 11.6 | 2.79 |
| `valkey` | 118.0 | 85.8 | 27.3% | 86.8% | 256.3 | 10.4 | 8.21 |
| `valkey` with `activedefrag` (**opt-in**) | 118.1 | 85.5 | 27.6% | 86.8% | 256.2 | 10.4 | 8.23 |
| `dragonfly` | 125.8 | 125.9 | -0.1% | 44.1% | 208.8 | 10.4 | 12.13 |
| `dragonfly` with `MEMORY DEFRAGMENT` (**opt-in**) | 125.9 | 126.5 | -0.5% | 44.1% | 209.2 | 10.3 | 12.27 |

Mixed value sizes:

| | loaded MiB | after delete MiB | memory returned (RSS) | memory returned (`used_memory`) | after reload MiB | survivors alone MiB | held / survivors alone |
|---|---:|---:|---:|---:|---:|---:|---:|
| `shardcoredb` | 160.4 | 44.1 | 72.5% | 83.2% | 153.4 | 19.2 | 2.30 |
| `valkey` | 200.3 | 174.2 | 13.1% | 88.1% | 316.7 | 18.7 | 9.30 |
| `valkey` with `activedefrag` (**opt-in**) | 200.6 | 94.8 | 52.7% | 88.1% | 252.0 | 18.6 | 5.09 |
| `dragonfly` | 207.1 | 207.2 | -0.1% | 62.1% | 290.0 | 18.5 | 11.20 |
| `dragonfly` with `MEMORY DEFRAGMENT` (**opt-in**) | 207.1 | 108.0 | 47.8% | 62.1% | 190.4 | 18.4 | 5.88 |

- **After the delete ShardcoreDB gave back 61.2% and 72.5% of its memory by RSS.** With
  default settings Valkey gave back 27.3% and 13.1%, and Dragonfly's RSS did not go down.
- **The opt-in rows change the mixed cell and not the 32-byte cell.** In the mixed cell
  Valkey with `activedefrag` gave back 52.7% and Dragonfly with `MEMORY DEFRAGMENT` 47.8%.
- **Valkey with `activedefrag` in the mixed cell differed by 7% between its two repeats:**
  91.6 and 98.0 MiB after the delete (54.3% and 51.1% returned), and 248.3 and 255.7 MiB
  after the reload. The table shows the medians, 94.8 and 252.0. In every other row the
  figures after the load, the delete and the reload repeated within 1.2%.
- **By its own accounting Valkey frees more than ShardcoreDB**: its `used_memory` fell by
  86.8% and 88.1%, ShardcoreDB's by 79.5% and 83.2%. What differs is how much of that
  reaches the operating system.
- **After the reload ShardcoreDB held 143.7 and 153.4 MiB**, the other rows between 190.4
  and 316.7 MiB. The nearest is Dragonfly with `MEMORY DEFRAGMENT` in the mixed cell, 24.1%
  above ShardcoreDB.
- **ShardcoreDB did not give everything back.** After the delete it held 2.79 and 2.30 times
  what the survivors cost in a fresh server. Part of the reason is in the
  [notes](#known-and-unexplained) below.

### 100,000 keys

The "survivors alone" column above is the only measurement at 100,000 keys: a fresh server
loaded with the surviving keys over one connection. There **ShardcoreDB used more memory
than both other servers**:

| 100,000 keys | ShardcoreDB MiB | Valkey MiB | Dragonfly MiB |
|---|---:|---:|---:|
| 32-byte values (4.6 MiB of payload) | 11.6 | 10.4 | 10.4 |
| mixed value sizes (12.2 MiB of payload) | 19.2 | 18.7 | 18.5 |

At this size the fixed part of ShardcoreDB's memory is about as large as the data. By its
own accounting the engine holds 9.1 and 15.1 MiB there (whole 1 MiB log segments, not all
of them full, and the index), and the RSS of the process is another 4 to 6 MiB above that
figure. In the tables above, amounts of this kind are spread over ten or forty times as
many keys. The reference server is loaded over one connection and the cells above over 100.
No key count between 100,000 and 1,000,000 was measured, so where the order changes is not
known.

### Value content

Every figure above was taken with random values, and the result holds for such values
only. Dragonfly stores compressible values in less than their size: in an earlier run of
the same suite with values of one repeated byte it needed noticeably less memory for values
of 64 bytes and more than it does here, and in the 1024-byte cell less than ShardcoreDB
needs here, which changes the ranking for large values. The raw data of that run is not in
the repository, so no figure is given for it. ShardcoreDB stores a value as it is and takes
no saving from compressible values; the current engine was not measured with repeated-byte
values. Real payloads lie between the two cases: text and
JSON compress to some degree, compressed or encrypted data does not. To measure the other
end, run the suite with `VALUE_CONTENT=repeat`.

### Pipeline depth of the load

The tables above were loaded at pipeline 1. A server holds larger buffers while a pipelined
load runs, and what stays resident afterwards is counted as if it were the cost of keys.
The same cell (1,000,000 keys, 32-byte values, TTL) loaded at both depths, bytes per key by
RSS, both repeats:

| | pipeline 1 | pipeline 16 |
|---|---:|---:|
| `shardcoredb` | 87.2, 87.8 | 91.4, 93.5 |
| `valkey` | 124.3, 124.4 | 124.4, 124.5 |
| `dragonfly` | 131.9, 132.0 | 132.8, 133.0 |

ShardcoreDB's figure rises by about 5 bytes per key at pipeline 16 (medians 87.5 and 92.4),
and its two repeats there differ by 2.3%; its `used_memory` is 76.1 bytes per key at both
depths.

### Storage engine change

The previous storage engine kept items in a slab allocator with fixed size classes. It was
measured in the same run (`main` at `970aa877`, same suite, same settings), so the two
engines can be compared cell by cell. Bytes per key by RSS:

| keys | value B | TTL | slab B/key | log B/key | log vs slab | slab efficiency | log efficiency |
|---|---|---|---:|---:|---:|---:|---:|
| 1,000,000 | 8 | yes | 62.6 | 62.8 | +0.2% | 38.3% | 38.2% |
| 1,000,000 | 32 | yes | 87.0 | 87.4 | +0.4% | 55.1% | 54.9% |
| 1,000,000 | 32 | no | 78.9 | 78.9 | +0.0% | 60.8% | 60.8% |
| 1,000,000 | 64 | yes | 118.9 | 119.1 | +0.2% | 67.3% | 67.2% |
| 1,000,000 | 128 | yes | 183.1 | 183.2 | +0.1% | 78.6% | 78.6% |
| 1,000,000 | 256 | yes | 343.5 | 311.8 | -9.2% | 79.2% | 87.2% |
| 1,000,000 | 1024 | yes | 1,305.7 | 1,082.3 | -17.1% | 79.7% | 96.1% |
| 1,000,000 | mixed | yes | 181.5 | 168.4 | -7.2% | 70.8% | 76.3% |
| 1,000,000 | mixed | no | 177.1 | 160.3 | -9.5% | 72.6% | 80.2% |
| 4,000,000 | 8 | yes | 55.8 | 55.8 | +0.1% | 43.0% | 43.0% |
| 4,000,000 | 32 | yes | 80.0 | 80.0 | +0.1% | 60.0% | 60.0% |
| 4,000,000 | 32 | no | 71.8 | 71.8 | -0.0% | 66.9% | 66.9% |
| 4,000,000 | 64 | yes | 111.8 | 111.8 | +0.1% | 71.6% | 71.5% |
| 4,000,000 | 128 | yes | 175.9 | 175.9 | +0.0% | 81.9% | 81.9% |
| 4,000,000 | 256 | yes | 336.0 | 304.1 | -9.5% | 80.9% | 89.4% |
| 4,000,000 | mixed | yes | 173.6 | 160.6 | -7.5% | 74.0% | 80.0% |
| 4,000,000 | mixed | no | 169.5 | 152.7 | -9.9% | 75.8% | 84.2% |

- **Where an item filled its size class exactly, the two engines cost the same.** In the
  cells of 8, 32, 64 and 128 bytes the log engine is nominally higher by 0.0 to 0.4%. That
  is inside the spread between repeats (up to 0.4% in these cells) and is not evidence of a
  difference: in the largest case, 1,000,000 keys of 32 bytes, the repeats were 87.29 and
  87.43 for the log engine against 87.03 and 87.03 for the slab engine, 0.3 MiB of RSS.
- **Where the slab rounded an item up to the next class, the log engine needs less:** 9.2
  to 9.5% less at 256 bytes, 17.1% less at 1024 bytes (measured at 1,000,000 keys only),
  and 7.2 to 9.9% less in the mixed cells.

The same comparison for the churn cells, memory by RSS in MiB:

| | loaded MiB | after delete MiB | memory returned (RSS) | after reload MiB | held / survivors alone |
|---|---:|---:|---:|---:|---:|
| slab, 32-byte values | 83.1 | 82.9 | 0.3% | 220.9 | 7.17 |
| log, 32-byte values | 83.1 | 32.3 | 61.2% | 143.7 | 2.79 |
| slab, mixed value sizes | 173.2 | 172.5 | 0.4% | 289.8 | 8.36 |
| log, mixed value sizes | 160.4 | 44.1 | 72.5% | 153.4 | 2.30 |

The slab engine kept the memory of deleted items and could not use it for items of another
size; the log engine returns most of it and uses the rest again. The two engines were run
one after the other within each part of the suite, not interleaved.

### Known and unexplained

- **ShardcoreDB's RSS exceeds its own accounting by about 7 MiB more after the delete than
  before it.** For the whole process, RSS minus `used_memory` was 12.1 to 12.4 MiB after
  the load, 19.0 to 19.3 MiB after the delete and 10.8 to 11.2 MiB after the reload in the
  32-byte cell, and 13.5 to 13.6, 20.8 to 21.0 and 12.7 MiB in the mixed cell. The likely
  reason is index memory that was freed to the allocator and not returned to the operating
  system; this was not measured. If it is the reason, the memory returned by RSS could be
  several points higher than the 61.2% and 72.5% above.
- **Dead bytes at rest were 24 to 25% of the log.** After the delete had settled, the log
  held 12 segments of 1 MiB with 2.9 MiB of dead bytes in the 32-byte cell (23.9%) and 22
  segments with 5.4 MiB in the mixed cell (24.6 to 24.7%). The cleaner starts when the dead
  bytes in closed segments exceed a fifth of the log; `INFO` counts the dead bytes of open
  segments too and does not separate the two, so the figures are consistent with that rule
  but do not prove it.
- **RSS is above `used_memory` after a plain load as well**, by 11 bytes per key at
  1,000,000 keys of 32 bytes (87.4 against 76.2) and by 4.7 at 4,000,000 keys (80.0 against
  75.3). The engine's own figure agrees with the layout computed under
  [Bytes per key](architecture.md#bytes-per-key); what the remainder consists of was not
  broken down.
- **There is no overwrite workload in the memory suite.** Every cell is a load, and in the
  churn part a delete and another load. A first measurement of sustained overwrites with
  values of other sizes, 60 s long, is the `overwrite-random` test under
  [Local results, 2026-12-23](#local-results-2026-12-23), with RSS and `INFO memory` before
  and after; it was not run with the memory suite's key counts and value sizes.
- **The limits of an RSS difference apply:** allocator slack, memory that first becomes
  resident during the load (buffers of 100 connections, per-thread caches), and pages the
  host has swapped out are all inside or outside the figure in ways the suite cannot
  separate. They are listed under
  [Limits of the RSS delta](../bench/README.md#limits-of-the-rss-delta).

### Running it again

From the repository root, with `docker` and `python3`. `memory.sh` builds ShardcoreDB from
the checkout it is run in, so a rerun measures the current code:

```sh
# One invocation per part; HEADROOM_MB=2048 makes the suite skip the 4,000,000 x 1024 B
# cell on a docker host with 7.7 GB.
for part in pipeline static churn; do
  VALUE_CONTENT=random HEADROOM_MB=2048 PARTS=$part RUN_ID=mem-$part \
    TARGETS="shardcoredb valkey dragonfly" ./bench/memory.sh
done

# One report from the three invocations.
python3 bench/report.py bench/results/mem-pipeline bench/results/mem-static bench/results/mem-churn
```

The row of the previous engine was produced by the same commands in a checkout of
`970aa877`. To compute the tables above again from the committed raw files, without a run,
follow
[the README of the baseline directory](../bench/baselines/2026-12-21-memory-docker-desktop-2c/README.md#reproducing-the-published-numbers-from-these-files).
