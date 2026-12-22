# Benchmarks

[`bench/`](../bench/README.md) contains a reproducible benchmark harness for Redis-compatible
servers. One command runs every target with the same payload, connection count and core
pinning, and prints a table with throughput, latency percentiles and memory:

```sh
make baseline
```

Published results, with the raw CSV behind every number, are in
[`bench/baselines/`](../bench/baselines/).

Three sets of results are published. All of them come from a laptop VM, not from real Linux
hardware:

| Results | Storage engine measured | Section |
|---|---|---|
| Throughput and latency | the current, log-structured engine, next to the last build of the previous one | [Preliminary results, 2026-12-22](#preliminary-results-2026-12-22) |
| Throughput and latency, earlier run | the previous, slab-based engine (build `eb651a2`) | [Previous engine: preliminary results, 2026-12-21](#previous-engine-preliminary-results-2026-12-21) |
| Memory | the current, log-structured engine | [Memory](#memory) |

## Preliminary results, 2026-12-22

**What this is:** a preliminary run of the current, log-structured storage engine inside the
Docker Desktop Linux VM on an Apple M1 Pro laptop (Docker Desktop 24.0.6, kernel
6.4.16-linuxkit, 8 vCPUs, 7.7 GB). Each server had 2 cores of the VM; memtier ran in the
same VM on the 6 other cores and talked to the server over loopback. **It is a virtual
machine on a laptop, with 2 server cores: these are preliminary figures, not results on real
Linux hardware, and they will be replaced by such results.**

**The laptop was in use during the run.** The run did not wait for an idle machine. The
1-minute load average of the host at the start of an invocation was between 4.6 and 18.4
(median 7.3), the host had 9.3 to 11.2 GB of swap in use, and a desktop session with
browsers and development tools was running next to the VM. The run-to-run spread is
accordingly large, up to 54% for ops/s in one cell, and it is given next to every figure.
The figures are lower than those of [the run of 2026-12-21](#previous-engine-preliminary-results-2026-12-21),
which waited for a quiet machine before each run: compare rows within this section, not
across the two.

Four rows were measured. The harness has more targets; only these are published here.

| Row | What it is | Threads on its 2 cores |
|---|---|---|
| `overkilldb` | the current engine: `main` at `602316cc` (the `crates/` that `main` has since merge `ef1ab153`), release build | `--threads 2` |
| `overkilldb-previous` | the previous, slab-based engine: `main` at `970aa877`, the last commit before that merge, release build | `--threads 2` |
| `valkey` | 9.2.2 | `io-threads 2` |
| `dragonfly` | v2.2.1 | `--proactor_threads=2` |

### Method of this run

| | |
|---|---|
| Keys | 1,000,000 loaded first, 16 bytes each, every key with a TTL (`SET key value EX 3600`) |
| Values | 32 bytes, except in `overwrite` |
| Client | memtier 2.6.2, 6 threads × 25 connections = 150 connections, on cores 2–7 of the VM |
| Server | cores 0–1 of the VM, persistence off |
| Pipeline 1 | 3 runs of 30 s per test |
| Pipeline 16 | 3 runs of 15 s per test |
| Figures | median of the 3 runs; spread = (max − min) / mean of the 3 runs |

| Test | Command | Keys |
|---|---|---|
| `get` | `GET key` | random keys of the loaded set |
| `set` | `SET key value EX 3600`, the value as long as the one it replaces | random keys of the loaded set |
| `mixed` | `set` and `get`, 1:10 | random keys of the loaded set |
| `incr` | `INCR key` | 1,000 counters |
| `setnx` | `SET key value NX PX 60000` | new keys, out of a range of 10,000,000 |
| `overwrite` | `SET key value EX 3600`, the value 20 to 430 bytes long (mean 112.5) and of another size on every write of a key | the loaded set, each connection walking its own slice |

- **Every test ran in its own invocation of the harness**, on a fresh server with its own
  load and a 5 s warm-up. In the run of 2026-12-21, `get`, `set`, `mixed` and `incr` shared
  one server.
- **The four rows were interleaved.** For each test the order was `overkilldb`,
  `overkilldb-previous`, `valkey`, `dragonfly`, and that again for the second and the third
  run, about one minute per invocation. The two OverkillDB builds were therefore measured
  alternately, so that a slow change of the machine does not look like a difference between
  the engines.
- **Only the server differs between the two OverkillDB rows.** Both were built with the same
  Dockerfile and run by the same harness, compose file and client; how the second build was
  made is in [the README of the baseline directory](../bench/baselines/2026-12-22-docker-desktop-2c/README.md#how-the-two-builds-were-made).
- `overwrite` is new in the harness; what it sends and why is under
  [What is measured](../bench/README.md#what-is-measured).

### Throughput

**Pipeline 1** — ops/s, median of 3 runs of 30 s:

|  | get | set | mixed | incr | setnx | overwrite |
|---|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 338,831 | 316,048 | 338,015 | 347,289 | 293,070 | 315,397 |
| `overkilldb-previous` | 326,757 | 331,266 | 344,351 | 347,849 | 301,330 | 320,870 |
| `valkey` | 145,709 | 140,742 | 148,148 | 151,106 | 144,074 | 141,204 |
| `dragonfly` | 243,369 | 208,501 | 239,187 | 241,823 | 197,495 | 208,955 |
| `overkilldb` / `valkey` | 2.33 | 2.25 | 2.28 | 2.30 | 2.03 | 2.23 |
| `overkilldb` / `dragonfly` | 1.39 | 1.52 | 1.41 | 1.44 | 1.48 | 1.51 |

**Pipeline 16** — ops/s, median of 3 runs of 15 s:

|  | get | set | mixed | incr | setnx | overwrite |
|---|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 2,082,159 | 1,789,393 | 1,915,952 | 2,179,357 | 1,524,650 | 1,617,979 |
| `overkilldb-previous` | 1,790,863 | 1,951,018 | 2,115,467 | 2,217,777 | 1,533,902 | 1,511,076 |
| `valkey` | 1,719,962 | 1,423,955 | 1,711,424 | 1,772,472 | 785,798 | 1,194,318 |
| `dragonfly` | 1,322,327 | 1,083,019 | 1,344,958 | 1,489,084 | 833,317 | 916,126 |
| `overkilldb` / `valkey` | 1.21 | 1.26 | 1.12 | 1.23 | 1.94 | 1.35 |
| `overkilldb` / `dragonfly` | 1.57 | 1.65 | 1.42 | 1.46 | 1.83 | 1.77 |

Whether an order between the three servers can be read from this depends on whether their
runs overlap. Two rows overlap when the ranges from the lowest to the highest of their 3
runs have a value in common:

| pipeline, test | order by median | first and second overlap | second and third overlap |
|---|---:|---:|---:|
| 1, get | `overkilldb` > `dragonfly` > `valkey` | no | no |
| 1, set | `overkilldb` > `dragonfly` > `valkey` | no | no |
| 1, mixed | `overkilldb` > `dragonfly` > `valkey` | no | no |
| 1, incr | `overkilldb` > `dragonfly` > `valkey` | no | no |
| 1, setnx | `overkilldb` > `dragonfly` > `valkey` | no | no |
| 1, overwrite | `overkilldb` > `dragonfly` > `valkey` | no | no |
| 16, get | `overkilldb` > `valkey` > `dragonfly` | yes | no |
| 16, set | `overkilldb` > `valkey` > `dragonfly` | no | no |
| 16, mixed | `overkilldb` > `valkey` > `dragonfly` | no | no |
| 16, incr | `overkilldb` > `valkey` > `dragonfly` | no | no |
| 16, setnx | `overkilldb` > `dragonfly` > `valkey` | no | yes |
| 16, overwrite | `overkilldb` > `valkey` > `dragonfly` | yes | no |

- **`overkilldb` has the highest median in all 12 cells.** In 10 of them its slowest run is
  faster than the fastest run of both other servers.
- **In two cells it cannot be ranked against `valkey`:** `get` and `overwrite` at pipeline
  16, where the runs overlap. Its slowest `get` run there (1,627,269 ops/s) is below the
  median of `valkey` (1,719,962), and its slowest `overwrite` run (960,128) is below every
  run of `valkey`.
- **`valkey` and `dragonfly` cannot be ranked on `setnx` at pipeline 16**, where their runs
  overlap. At pipeline 1 `dragonfly` is ahead of `valkey` in every test, at pipeline 16
  `valkey` is ahead of `dragonfly` in the other five.
- The ratios in the two tables are ratios of medians. Where the spread of a row is 20% or
  more (see the full tables) the ratio is not known to better than that.

### Current engine against previous engine

ops/s of `overkilldb` against `overkilldb-previous`, per test. "runs" is the lowest and the
highest of the 3 runs, with the spread in parentheses:

| pipeline, test | current ops/s | previous ops/s | difference | current, runs (spread) | previous, runs (spread) | runs overlap |
|---|---:|---:|---:|---:|---:|---:|
| 1, get | 338,831 | 326,757 | +3.7% | 282,484 to 354,950 (22.3%) | 296,960 to 347,119 (15.5%) | yes |
| 1, set | 316,048 | 331,266 | -4.6% | 302,256 to 324,849 (7.2%) | 291,264 to 333,925 (13.4%) | yes |
| 1, mixed | 338,015 | 344,351 | -1.8% | 330,298 to 350,046 (5.8%) | 330,414 to 351,927 (6.3%) | yes |
| 1, incr | 347,289 | 347,849 | -0.2% | 344,403 to 353,980 (2.7%) | 340,354 to 348,329 (2.3%) | yes |
| 1, setnx | 293,070 | 301,330 | -2.7% | 287,808 to 313,803 (8.7%) | 297,936 to 311,681 (4.5%) | yes |
| 1, overwrite | 315,397 | 320,870 | -1.7% | 311,420 to 316,295 (1.6%) | 313,648 to 323,410 (3.1%) | yes |
| 16, get | 2,082,159 | 1,790,863 | +16.3% | 1,627,269 to 2,084,034 (23.7%) | 1,596,172 to 1,941,752 (19.5%) | yes |
| 16, set | 1,789,393 | 1,951,018 | -8.3% | 1,674,804 to 1,861,955 (10.5%) | 1,593,419 to 2,000,334 (22.0%) | yes |
| 16, mixed | 1,915,952 | 2,115,467 | -9.4% | 1,757,390 to 2,147,867 (20.1%) | 2,044,530 to 2,124,187 (3.8%) | yes |
| 16, incr | 2,179,357 | 2,217,777 | -1.7% | 2,167,325 to 2,190,913 (1.1%) | 2,214,876 to 2,239,729 (1.1%) | **no** |
| 16, setnx | 1,524,650 | 1,533,902 | -0.6% | 1,494,597 to 1,529,581 (2.3%) | 1,467,558 to 1,553,205 (5.6%) | yes |
| 16, overwrite | 1,617,979 | 1,511,076 | +7.1% | 960,128 to 1,618,117 (47.0%) | 821,663 to 1,520,207 (54.4%) | yes |

- **In 11 of 12 cells the runs of the two engines overlap:** the difference of the medians
  is inside the run-to-run spread, and this run does not show a difference between the
  engines there.
- **`incr` at pipeline 16 is the exception: the current engine is 1.7% slower, and the runs
  do not overlap** (2,167,325 to 2,190,913 against 2,214,876 to 2,239,729 ops/s). It is 3
  runs per engine in the quietest cell of the table. The cause was not looked for.
- **The median of the current engine is lower in 9 of the 12 cells:** at pipeline 1 in
  `set` (−4.6%), `mixed` (−1.8%), `incr` (−0.2%), `setnx` (−2.7%) and `overwrite` (−1.7%),
  at pipeline 16 in `set` (−8.3%), `mixed` (−9.4%), `incr` (−1.7%) and `setnx` (−0.6%). It
  is higher in `get` at both depths (+3.7%, +16.3%) and in `overwrite` at pipeline 16
  (+7.1%). With spreads of up to 54%, most of these cells could not show a difference of
  less than 10 to 20%; nine lower medians out of twelve suggest a small cost of the new
  engine on writes and do not establish one.
- **At pipeline 1 both builds may be held back by the client** (see
  [below](#how-to-read-these-results)), which would hide a difference between them.

The same for p99.9 latency, in ms:

| pipeline, test | current | previous | current, runs | previous, runs | runs overlap |
|---|---:|---:|---:|---:|---:|
| 1, get | 3.807 | 5.183 | 2.879 to 7.775 | 3.183 to 6.143 | yes |
| 1, set | 4.351 | 3.439 | 3.887 to 6.303 | 3.295 to 6.527 | yes |
| 1, mixed | 3.391 | 3.071 | 2.127 to 3.647 | 2.671 to 5.151 | yes |
| 1, incr | 2.511 | 2.671 | 2.287 to 2.735 | 2.559 to 2.847 | yes |
| 1, setnx | 3.967 | 3.007 | 2.351 to 4.479 | 2.559 to 3.711 | yes |
| 1, overwrite | 2.799 | 2.767 | 2.799 to 3.199 | 2.671 to 2.847 | yes |
| 16, get | 6.015 | 12.159 | 5.695 to 9.599 | 7.711 to 19.327 | yes |
| 16, set | 8.127 | 10.879 | 6.751 to 15.999 | 6.111 to 19.967 | yes |
| 16, mixed | 8.383 | 3.663 | 3.551 to 22.783 | 3.503 to 5.087 | yes |
| 16, incr | 5.247 | 6.303 | 4.639 to 6.079 | 3.919 to 6.847 | yes |
| 16, setnx | 6.367 | 6.591 | 5.663 to 7.199 | 6.111 to 6.815 | yes |
| 16, overwrite | 6.879 | 6.687 | 5.727 to 24.319 | 5.279 to 60.415 | yes |

The runs overlap in every cell: no difference in tail latency between the engines can be
read from this run.

### Overwrites with changing value size

`overwrite` is the one test here in which the log-structured engine has to clean. A `SET`
that replaces a value by one of the same length is written over the old entry; in this test
every write of a key has another length, so every write is appended to the log and leaves
the old entry behind as dead bytes, which the cleaner has to reclaim on the same threads
that serve the requests. The slab engine frees the old item and allocates the new one in
another size class.

Throughput is in the tables above: at pipeline 1 the current engine did 315,397 ops/s
against 320,870 for the previous one (−1.7%), at pipeline 16 1,617,979 against 1,511,076
(+7.1%), and the runs overlap at both depths. **This run shows no cost of the cleaner in
throughput or in p99.9 that is larger than the run-to-run spread.**

Memory of the two builds, and for the current engine the counters of the log from
`INFO memory`, before and after each run of the test:

| pipeline | build | run | ops/s | RSS after MB | RSS peak MB | live MB before | dead MB before | segments before | dead / log before | live MB after | dead MB after | segments after | dead / log after |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | `overkilldb` | p1-overwrite-r1-log | 315,397 | 198 | 198 | 64.0 | 0.0 | 62 | 0.0% | 144.5 | 36.9 | 176 | 20.0% |
| 1 | `overkilldb` | p1-overwrite-r2-log | 316,295 | 199 | 199 | 64.0 | 0.0 | 62 | 0.0% | 144.5 | 36.7 | 176 | 19.9% |
| 1 | `overkilldb` | p1-overwrite-r3-log | 311,420 | 199 | 199 | 64.0 | 0.0 | 62 | 0.0% | 144.5 | 36.5 | 176 | 19.8% |
| 1 | `overkilldb-previous` | p1-overwrite-r1-slab | 313,648 | 180 | 184 |  |  |  |  |  |  |  |  |
| 1 | `overkilldb-previous` | p1-overwrite-r2-slab | 323,410 | 179 | 185 |  |  |  |  |  |  |  |  |
| 1 | `overkilldb-previous` | p1-overwrite-r3-slab | 320,870 | 182 | 185 |  |  |  |  |  |  |  |  |
| 16 | `overkilldb` | p16-overwrite-r1-log | 960,128 | 218 | 220 | 64.0 | 0.0 | 62 | 0.0% | 144.5 | 35.9 | 176 | 19.4% |
| 16 | `overkilldb` | p16-overwrite-r2-log | 1,618,117 | 214 | 216 | 64.0 | 0.0 | 62 | 0.0% | 144.5 | 37.2 | 177 | 20.0% |
| 16 | `overkilldb` | p16-overwrite-r3-log | 1,617,979 | 213 | 215 | 64.0 | 0.0 | 62 | 0.0% | 144.5 | 37.2 | 177 | 20.0% |
| 16 | `overkilldb-previous` | p16-overwrite-r1-slab | 821,663 | 198 | 198 |  |  |  |  |  |  |  |  |
| 16 | `overkilldb-previous` | p16-overwrite-r2-slab | 1,520,207 | 194 | 194 |  |  |  |  |  |  |  |  |
| 16 | `overkilldb-previous` | p16-overwrite-r3-slab | 1,511,076 | 199 | 199 |  |  |  |  |  |  |  |  |

`live` and `dead` are `log_live_bytes` and `log_dead_bytes` in 10^6 bytes. The log holds
`log_segments` × 1 MiB. RSS is in MiB.

- **The dead bytes ended at 19.4 to 20.0% of the log in all six runs**, which is the fifth
  at which the cleaner starts. The log did not grow past it: 176 or 177 segments at the end
  of every run, for 144.5 MB of live data.
- **The log reclaimed 7 to 19 times its final size during a run.** By calculation the test
  appended about 1.4 GB at pipeline 1 and 2.1 to 3.5 GB at pipeline 16 (writes × the mean
  entry of 144.5 bytes) to a log that ended at 176 MiB.
- **The current engine held more memory than the previous one in this test:** 198 to 199
  MiB of RSS against 179 to 182 at pipeline 1, and 213 to 218 against 194 to 199 at
  pipeline 16; by the medians 11% and 8% more. The log tolerates dead bytes of up to a
  fifth of its size, 36 to 37 MB here, which is more than that difference.
- No run ended with an error reply, a stall or a server that kept growing.

What this test does not show:

- **How much the cleaner copied is not known.** The server reports no counter for it. A log
  segment in which everything has died is released without any copying, and this test is
  kind to that: each connection rewrites its slice of the keys in the same order again and
  again, so entries die in roughly the order they were written and the dead bytes are
  concentrated in the oldest segments. Overwrites in random order, where a cleaned segment
  is still mostly live, are the expensive case and were **not measured**: with an arbitrary
  command memtier gives every connection the same random key sequence, so such a test would
  write each key 150 times in a row with the same size.
- **The tests are 30 s and 15 s long**, on 1,000,000 keys. Nothing here says what happens
  over hours or with a log of many gigabytes.
- **Run 1 at pipeline 16 was about 40% slower than runs 2 and 3 for both OverkillDB
  builds** (960,128 and 821,663 ops/s against about 1.6 and 1.5 million), in two
  invocations one minute apart, while the `valkey` and `dragonfly` runs that followed were
  not. The current engine was evenly slow over its 15 s; the previous one dropped to 3% of
  its rate for one second. The host's load average rose from 5.5 to 10 during the first of
  the two. The cause was not determined; the medians are those of runs 2 and 3.

### Full tables

Per test: ops/s and latency as the median of 3 runs, the spread of ops/s and of p99.9, the
CPU the server used in cores (of 2), and the CPU memtier used as a share of its 6 cores.

**Pipeline 1, `get`:**

|  | ops/s | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | server CPU (cores) | client CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 338,831 | 22.3% | 0.407 | 1.231 | 3.807 | 102% | 1.91 | 74% |
| `overkilldb-previous` | 326,757 | 15.5% | 0.423 | 1.527 | 5.183 | 61% | 1.88 | 74% |
| `valkey` | 145,709 | 13.4% | 0.983 | 1.951 | 7.231 | 110% | 1.98 | 28% |
| `dragonfly` | 243,369 | 2.2% | 0.607 | 1.191 | 2.239 | 39% | 1.97 | 55% |

**Pipeline 1, `set`:**

|  | ops/s | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | server CPU (cores) | client CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 316,048 | 7.2% | 0.431 | 1.487 | 4.351 | 50% | 1.89 | 73% |
| `overkilldb-previous` | 331,266 | 13.4% | 0.415 | 1.343 | 3.439 | 73% | 1.89 | 73% |
| `valkey` | 140,742 | 4.1% | 1.007 | 2.239 | 8.319 | 14% | 1.98 | 28% |
| `dragonfly` | 208,501 | 6.9% | 0.663 | 1.967 | 7.615 | 10% | 1.91 | 50% |

**Pipeline 1, `mixed`:**

|  | ops/s | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | server CPU (cores) | client CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 338,015 | 5.8% | 0.407 | 1.351 | 3.391 | 50% | 1.90 | 74% |
| `overkilldb-previous` | 344,351 | 6.3% | 0.407 | 1.279 | 3.071 | 68% | 1.92 | 76% |
| `valkey` | 148,148 | 1.9% | 0.991 | 1.495 | 3.599 | 24% | 1.99 | 28% |
| `dragonfly` | 239,187 | 8.3% | 0.599 | 1.471 | 3.647 | 82% | 1.94 | 55% |

**Pipeline 1, `incr`:**

|  | ops/s | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | server CPU (cores) | client CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 347,289 | 2.7% | 0.407 | 1.151 | 2.511 | 18% | 1.92 | 76% |
| `overkilldb-previous` | 347,849 | 2.3% | 0.407 | 1.207 | 2.671 | 11% | 1.93 | 76% |
| `valkey` | 151,106 | 3.5% | 0.967 | 1.495 | 4.191 | 108% | 1.98 | 28% |
| `dragonfly` | 241,823 | 2.5% | 0.591 | 1.303 | 3.231 | 19% | 1.95 | 54% |

**Pipeline 1, `setnx`:**

|  | ops/s | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | server CPU (cores) | client CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 293,070 | 8.7% | 0.471 | 1.415 | 3.967 | 59% | 1.93 | 68% |
| `overkilldb-previous` | 301,330 | 4.5% | 0.471 | 1.263 | 3.007 | 37% | 1.94 | 70% |
| `valkey` | 144,074 | 0.9% | 1.007 | 1.871 | 5.183 | 42% | 1.99 | 27% |
| `dragonfly` | 197,495 | 4.1% | 0.719 | 1.791 | 4.159 | 41% | 1.96 | 47% |

**Pipeline 1, `overwrite`:**

|  | ops/s | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | server CPU (cores) | client CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 315,397 | 1.6% | 0.455 | 1.175 | 2.799 | 14% | 1.94 | 71% |
| `overkilldb-previous` | 320,870 | 3.1% | 0.447 | 1.215 | 2.767 | 6% | 1.93 | 73% |
| `valkey` | 141,204 | 0.8% | 1.039 | 1.695 | 4.351 | 13% | 1.99 | 27% |
| `dragonfly` | 208,955 | 5.5% | 0.695 | 1.487 | 3.503 | 44% | 1.96 | 48% |

**Pipeline 16, `get`:**

|  | ops/s | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | server CPU (cores) | client CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 2,082,159 | 23.7% | 1.087 | 3.007 | 6.015 | 55% | 1.84 | 61% |
| `overkilldb-previous` | 1,790,863 | 19.5% | 1.143 | 5.183 | 12.159 | 89% | 1.76 | 58% |
| `valkey` | 1,719,962 | 16.1% | 1.335 | 3.167 | 6.463 | 66% | 1.97 | 33% |
| `dragonfly` | 1,322,327 | 18.4% | 1.663 | 4.287 | 9.407 | 54% | 1.92 | 30% |

**Pipeline 16, `set`:**

|  | ops/s | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | server CPU (cores) | client CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 1,789,393 | 10.5% | 1.255 | 3.839 | 8.127 | 90% | 1.78 | 60% |
| `overkilldb-previous` | 1,951,018 | 22.0% | 1.151 | 3.375 | 10.879 | 112% | 1.83 | 64% |
| `valkey` | 1,423,955 | 0.6% | 1.607 | 3.295 | 8.383 | 18% | 1.97 | 31% |
| `dragonfly` | 1,083,019 | 2.9% | 2.095 | 4.479 | 9.343 | 51% | 1.95 | 27% |

**Pipeline 16, `mixed`:**

|  | ops/s | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | server CPU (cores) | client CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 1,915,952 | 20.1% | 1.183 | 2.991 | 8.383 | 166% | 1.83 | 57% |
| `overkilldb-previous` | 2,115,467 | 3.8% | 1.103 | 2.255 | 3.663 | 39% | 1.90 | 68% |
| `valkey` | 1,711,424 | 1.7% | 1.383 | 1.903 | 3.855 | 35% | 1.98 | 36% |
| `dragonfly` | 1,344,958 | 3.9% | 1.679 | 3.343 | 6.143 | 47% | 1.96 | 32% |

**Pipeline 16, `incr`:**

|  | ops/s | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | server CPU (cores) | client CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 2,179,357 | 1.1% | 1.063 | 2.223 | 5.247 | 27% | 1.87 | 65% |
| `overkilldb-previous` | 2,217,777 | 1.1% | 1.039 | 2.191 | 6.303 | 51% | 1.89 | 68% |
| `valkey` | 1,772,472 | 2.7% | 1.327 | 1.919 | 4.735 | 81% | 1.98 | 34% |
| `dragonfly` | 1,489,084 | 1.0% | 1.519 | 3.007 | 4.991 | 25% | 1.96 | 32% |

**Pipeline 16, `setnx`:**

|  | ops/s | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | server CPU (cores) | client CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 1,524,650 | 2.3% | 1.527 | 3.199 | 6.367 | 24% | 1.90 | 51% |
| `overkilldb-previous` | 1,533,902 | 5.6% | 1.511 | 3.279 | 6.591 | 11% | 1.90 | 53% |
| `valkey` | 785,798 | 10.4% | 2.495 | 13.183 | 36.863 | 25% | 1.98 | 19% |
| `dragonfly` | 833,317 | 7.8% | 2.575 | 7.807 | 19.199 | 62% | 1.95 | 22% |

**Pipeline 16, `overwrite`:**

|  | ops/s | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | server CPU (cores) | client CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 1,617,979 | 47.0% | 1.439 | 3.023 | 6.879 | 151% | 1.90 | 56% |
| `overkilldb-previous` | 1,511,076 | 54.4% | 1.559 | 3.263 | 6.687 | 229% | 1.87 | 51% |
| `valkey` | 1,194,318 | 3.4% | 1.959 | 3.279 | 8.127 | 37% | 1.98 | 27% |
| `dragonfly` | 916,126 | 1.3% | 2.463 | 5.215 | 11.391 | 40% | 1.95 | 24% |

### Tail latency

p99.9 of the three servers in ms: the median, and in parentheses the lowest and the highest
of the 3 runs. The last column names a server only where its highest run is below the lowest
run of both others:

| pipeline, test | `overkilldb` | `valkey` | `dragonfly` | lowest in every run |
|---|---:|---:|---:|---:|
| 1, get | 3.807 (2.879 to 7.775) | 7.231 (5.855 to 16.895) | 2.239 (2.031 to 2.975) | none |
| 1, set | 4.351 (3.887 to 6.303) | 8.319 (7.871 to 9.087) | 7.615 (7.007 to 7.775) | `overkilldb` |
| 1, mixed | 3.391 (2.127 to 3.647) | 3.599 (3.071 to 3.919) | 3.647 (2.623 to 5.983) | none |
| 1, incr | 2.511 (2.287 to 2.735) | 4.191 (2.927 to 8.575) | 3.231 (3.183 to 3.823) | `overkilldb` |
| 1, setnx | 3.967 (2.351 to 4.479) | 5.183 (4.799 to 7.231) | 4.159 (3.519 to 5.311) | none |
| 1, overwrite | 2.799 (2.799 to 3.199) | 4.351 (3.935 to 4.479) | 3.503 (3.487 to 5.311) | `overkilldb` |
| 16, get | 6.015 (5.695 to 9.599) | 6.463 (6.015 to 11.199) | 9.407 (7.455 to 12.799) | none |
| 16, set | 8.127 (6.751 to 15.999) | 8.383 (8.127 to 9.727) | 9.343 (8.895 to 14.399) | none |
| 16, mixed | 8.383 (3.551 to 22.783) | 3.855 (3.471 to 4.895) | 6.143 (5.119 to 8.191) | none |
| 16, incr | 5.247 (4.639 to 6.079) | 4.735 (2.943 to 6.847) | 4.991 (4.127 to 5.311) | none |
| 16, setnx | 6.367 (5.663 to 7.199) | 36.863 (30.463 to 39.423) | 19.199 (12.095 to 23.423) | `overkilldb` |
| 16, overwrite | 6.879 (5.727 to 24.319) | 8.127 (6.271 to 9.215) | 11.391 (10.303 to 15.231) | none |

**Tail latency cannot be ranked from this run**, as in the run of 2026-12-21. In 8 of the 12
cells the runs of the server with the lowest median overlap with those of another server.
In the other 4 the gap rests on 3 runs of 15 or 30 s on a machine whose p99.9 moved by up to
229% between runs of the same row. Where `overkilldb` does not have the lowest median: `get` at pipeline 1
(`dragonfly` 2.239 ms against 3.807), `mixed` at pipeline 16 (`valkey` 3.855 and `dragonfly`
6.143 against 8.383, with one `overkilldb` run at 22.783 ms) and `incr` at pipeline 16
(`valkey` 4.735 and `dragonfly` 4.991 against 5.247).

### Client CPU

The CPU memtier used, as a share of its 6 cores: the lowest and the highest test of a row
by median, and the highest single run. The figure per test is in the full tables.

|  | pipeline 1, medians | pipeline 1, highest run | pipeline 16, medians | pipeline 16, highest run |
|---|---:|---:|---:|---:|
| `overkilldb` | 68% to 76% | 77% | 51% to 65% | 70% |
| `overkilldb-previous` | 70% to 76% | 77% | 51% to 68% | 68% |
| `valkey` | 27% to 28% | 29% | 19% to 36% | 36% |
| `dragonfly` | 47% to 55% | 55% | 22% to 32% | 33% |

### How to read these results

- **It is a laptop VM under desktop load.** The VM's cores are host threads that macOS
  schedules over 6 performance and 2 efficiency cores, client and server share one kernel
  and the loopback path, and other processes competed for the same cores throughout. The
  load average and the swap in use of every invocation are in `env.txt` of the baseline
  directory.
- **Three runs per cell.** A median of three says little about a distribution; the spread
  columns show how far the three were apart, not a confidence interval.
- **The `overkilldb` and `overkilldb-previous` rows may be limited by the client.** No row
  reached the 85% of client CPU at which the harness warned, when this was measured, that
  the client is the bottleneck (table under [Client CPU](#client-cpu)); the harness has
  since lowered that mark to 70%. The two OverkillDB rows at pipeline 1
  are the closest, at 68 to 76% (highest run 77%), and at pipeline 16 they reach 51 to 68%
  (highest run 70%). If the client was the limit there,
  those rows measure memtier as much as the server, the ratios to the other two servers
  understate the difference, and a difference between the two engines would be hidden. The
  `valkey` and `dragonfly` rows stayed at 19 to 55%.
- **Only 2 server cores were measured.** Nothing here says how any of the three scales.
- **The key pattern is cache-friendly for every server.** memtier gives every connection
  the same random key sequence, so in `get`, `set`, `mixed` and `incr` all 150 connections
  ask for the same keys at nearly the same time. It is the same for each server, and it
  raises the absolute numbers.
- **`setnx` at pipeline 16 is weaker evidence than at pipeline 1.** In 15 s each server
  completed more commands than the 10,000,000 keys the test writes into, so part of the
  commands found a key that already existed: by calculation 55 to 57% for both OverkillDB
  builds, 13 to 21% for `valkey` and 17 to 24% for `dragonfly`. The mix therefore differs
  between the rows. At pipeline 1 no server reached the end of the key range.
- **This is not a like-for-like product comparison.** OverkillDB implements strings, expiry
  and counters only; Valkey and Dragonfly are complete products.
- **Configuration.** Every server ran with persistence off. Thread settings are those in
  [`bench/docker-compose.yml`](../bench/docker-compose.yml) and are explained in
  [`bench/README.md`](../bench/README.md#targets-and-their-thread-configuration). No better
  Valkey setting was found for 2 cores in this VM; see
  [the tuning notes](../bench/README.md#tuning-the-incumbents).
- **memtier's maximum latency is not usable.** In 46 of the 288 rows of the two CSV files
  (load steps included) the maximum is pinned at memtier's histogram ceiling, as described
  in [`bench/README.md`](../bench/README.md#what-is-measured). The percentiles are not
  affected.
- **Checks that passed in every invocation:** `DBSIZE` was 1,000,000 after each load, and
  `get` had no misses.

### Reproducing this run

The commands, the order of the invocations and how the build of the previous engine was
made are in
[the README of the baseline directory](../bench/baselines/2026-12-22-docker-desktop-2c/README.md#how-the-run-was-made).
For one server and one test:

```sh
TARGETS=overkilldb RUNS=1 TESTS=overwrite PIPELINE=16 DURATION=15 ./bench/run.sh
```

`run.sh` builds OverkillDB from the checkout it is run in. Every figure of this section can
be computed again from the committed files, without a run:

```sh
python3 bench/baselines/2026-12-22-docker-desktop-2c/tables.py
```

Data: [`bench/baselines/2026-12-22-docker-desktop-2c/`](../bench/baselines/2026-12-22-docker-desktop-2c/)
(`results.csv`, `summary.md`, `env.txt` and the `INFO memory` replies per pipeline depth).
How the harness measures: [`bench/README.md`](../bench/README.md).

## Previous engine: preliminary results, 2026-12-21

**What this is:** a preliminary run inside the Docker Desktop Linux VM on an Apple M1 Pro
laptop. Each server had 2 cores of the VM; memtier ran in the same VM on 6 other cores and
talked to the server over loopback (Docker Desktop 24.0.6, kernel 6.4.16-linuxkit, 8 vCPUs,
7.7 GB). **It is not a result on real Linux hardware and will be replaced by one.** The harness has more targets than the three shown; only these three are
published here.

**These numbers were measured on the previous storage engine, which kept items in a slab
allocator (build `eb651a2`). The storage engine has since been replaced by a log-structured
one:** nothing in this section says how the current engine performs. Its throughput and
latency are under [Preliminary results, 2026-12-22](#preliminary-results-2026-12-22), where
the previous engine was measured again next to it, and its memory use is under
[Memory](#memory). This section is kept as the record of the earlier run, and its memory
table only as part of that run.

| Server | Version | Threads on its 2 cores |
|---|---|---|
| `overkilldb` | `main` at `eb651a2`, release build | `--threads 2` |
| `valkey` | 9.2.2 | `io-threads 2` |
| `dragonfly` | v2.2.1 | `--proactor_threads=2` |

Workload: 1,000,000 keys loaded first (16-byte keys, 32-byte values, every key with a TTL),
then 150 connections from memtier 2.6.2. `get`, `set` and `mixed` (SET:GET 1:10) use random
keys from the loaded set, `incr` is `INCR` on 1,000 counters, and `setnx` is
`SET key value NX PX 60000` on new keys. Every number is the median over the runs.

**Pipeline 1** — ops/s, 3 runs of 30 s per test:

| | get | set | mixed | incr | setnx |
|---|---|---|---|---|---|
| `overkilldb` | 369,099 | 363,862 | 367,959 | 361,742 | 326,105 |
| `valkey` | 154,834 | 150,421 | 152,190 | 155,750 | 150,803 |
| `dragonfly` | 245,441 | 232,937 | 239,085 | 247,713 | 207,053 |
| `overkilldb` / `valkey` | 2.38 | 2.42 | 2.42 | 2.32 | 2.16 |
| `overkilldb` / `dragonfly` | 1.50 | 1.56 | 1.54 | 1.46 | 1.57 |

**Pipeline 16** — ops/s, 2 runs of 15 s per test:

| | get | set | mixed | incr | setnx |
|---|---|---|---|---|---|
| `overkilldb` | 2,364,989 | 2,205,749 | 2,321,392 | 2,373,025 | 1,640,942 |
| `valkey` | 1,795,818 | 1,470,876 | 1,693,830 | 1,777,146 | 932,201 |
| `dragonfly` | 1,448,329 | 1,145,853 | 1,358,895 | 1,505,686 | 917,696 |
| `overkilldb` / `valkey` | 1.32 | 1.50 | 1.37 | 1.34 | 1.76 |
| `overkilldb` / `dragonfly` | 1.63 | 1.92 | 1.71 | 1.58 | 1.79 |

**Memory of this run** (previous engine; for the current engine see [Memory](#memory)) —
bytes per key: RSS of the server after loading the 1,000,000 keys minus its RSS when empty,
divided by the number of keys:

| | loaded at pipeline 1 | loaded at pipeline 16 |
|---|---|---|
| `overkilldb` | 87 | 91–93 |
| `valkey` | 124 | 125 |
| `dragonfly` | 132 | 133 |

**p99.9 latency of `get`**, in ms, with the run-to-run spread, (max − min) / mean:

| | pipeline 1 | spread | pipeline 16 | spread |
|---|---|---|---|---|
| `overkilldb` | 1.567 | 23% | 3.207 | 16% |
| `valkey` | 1.967 | 139% | 3.343 | 24% |
| `dragonfly` | 1.983 | 11% | 4.655 | 9% |

The spread is too large to rank the servers on tail latency: one of the three Valkey runs at
pipeline 1 had a p99.9 of 6.751 ms, the other two 1.855 and 1.967 ms, and the three
OverkillDB runs range from 1.527 to 1.903 ms.

### How to read this

- **It is a laptop VM.** The VM's cores are host threads that macOS schedules, client and
  server share one kernel and the loopback path, and other processes compete for the same
  cores. Earlier rounds on this machine had run-to-run ranges of up to 19% for ops/s; see
  [How noisy this is](../bench/README.md#how-noisy-this-is).
- **The `overkilldb` rows may be limited by the client.** On those rows memtier used 73–80%
  of its CPU at pipeline 1 and 55–73% at pipeline 16 (medians per test), close to the 85% at
  which the harness warned at the time that the client is the bottleneck, and above the 70%
  at which it marks a row now. On the other two servers it used
  20–55%. If the client was the limit, those rows measure memtier as much as the server, and
  the ratios are not a clean comparison of the servers.
- **Only 2 server cores were measured.** There is no 4-core or larger configuration, so
  nothing here says how any of the three scales.
- **The key pattern is cache-friendly for every server.** memtier gives every connection the
  same random key sequence, so in `get`, `set`, `mixed` and `incr` all 150 connections ask
  for the same keys at nearly the same time. It is the same for each server, and it raises
  the absolute numbers.
- **Memory: 87 B/key measured against 76 computed.** The engine's own data structures come to
  76 B/key at 1,000,000 keys (see "Bytes per key" in [Architecture](architecture.md#bytes-per-key)); the RSS
  figure is 87, and
  91–93 when the same keys are loaded at pipeline 16. The difference is not explained yet.
  This is one key count only, right after a load, with no deletes or expirations; more key
  counts, value sizes and a delete step are under [Memory](#memory).
- **The key count of `overkilldb` after the load was verified only indirectly.** The build
  measured had no `DBSIZE` and no `INFO`, so the harness could not check that all 1,000,000
  keys were there, as it does for the other two; the only evidence is that `get` had zero
  misses in every run.
- **One `overkilldb` run started on a busier machine.** Its first pipeline-1 run started at a
  1-minute load average of 3.40; its other two pipeline-1 runs started at 1.74 and 1.75. All
  three are in the medians, and every run's value is in `env.txt`.
- **`setnx` at pipeline 16 is weaker evidence than at pipeline 1.** In 15 s each server
  completed more commands than the 10,000,000 keys the test writes into, so part of the
  commands hit a key that already existed: by calculation about 59% for `overkilldb`, 28%
  for `valkey` and 27% for `dragonfly`. The mix therefore differs between the rows.
- **Pipeline 16 has two runs of 15 s**, so its spread figures mean little.
- **Configuration.** Every server ran with persistence off. Thread settings are those in
  [`bench/docker-compose.yml`](../bench/docker-compose.yml) and are explained in
  [`bench/README.md`](../bench/README.md#targets-and-their-thread-configuration). No better
  Valkey setting was found for 2 cores in this VM, and why its I/O thread adds so little
  there was not determined; see [the tuning notes](../bench/README.md#tuning-the-incumbents).
- **The build measured is older than `main`.** It has the previous, slab-based storage
  engine, and predates the log-structured one, snapshots, `DBSIZE`, `INFO` and the output
  buffer limits. The throughput and latency of `main` are under
  [Preliminary results, 2026-12-22](#preliminary-results-2026-12-22), its memory under
  [Memory](#memory).

### Reproducing

The harness was invoked once per run and server, waiting for an idle machine before each
run. From the repository root, with `docker` and `python3`:

```sh
servers="overkilldb valkey dragonfly"

# Pipeline 1: 3 runs of 30 s per test.
for run in 1 2 3; do for s in $servers; do
  TARGETS=$s RUNS=1 RUN_ID=p1c2-r$run-$s ./bench/run.sh
done; done

# Pipeline 16: 2 runs of 15 s per test.
for run in 1 2; do for s in $servers; do
  TARGETS=$s RUNS=1 RUN_ID=p16c2-r$run-$s PIPELINE=16 DURATION=15 ./bench/run.sh
done; done

# One table per pipeline depth, from all of its runs.
python3 bench/report.py bench/results/p1c2-r*
python3 bench/report.py bench/results/p16c2-r*
```

`setnx` was recorded in separate invocations with the same settings plus `TESTS=setnx`
(`RUN_ID=p1c2x-…` and `p16c2x-…`), after a correction to that test in the harness; the
`setnx` rows above come from those. `run.sh` builds OverkillDB from the checkout it is run
in, so a rerun measures the current code, not `eb651a2`.

Data behind every number above:
[`bench/baselines/2026-12-21-docker-desktop-2c/`](../bench/baselines/2026-12-21-docker-desktop-2c/)
(`results.csv`, `summary.md` and `env.txt` per pipeline depth). How the harness measures:
[`bench/README.md`](../bench/README.md).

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
- **OverkillDB is not the lowest at 100,000 keys.** In every cell of the tables at 1,000,000
  and 4,000,000 keys it used the least memory of the three, but in the one place where the
  suite loads 100,000 keys it used more than both other servers; the figures are under
  [100,000 keys](#100000-keys).
- **The values are random bytes.** With values of one repeated byte the ranking is not the
  same for large values; see [Value content](#value-content).
- **This is not a like-for-like product comparison.** OverkillDB implements strings, expiry
  and counters only. Valkey and Dragonfly are complete products with more data types and
  more features, and part of what they spend per key serves machinery OverkillDB does not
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
| `overkilldb` | commit `09ef185c`, release build; `main` has the same `crates/` since merge `ef1ab153` | `overkilldb --threads 2 --exact-queue-size` |
| `valkey` | 9.2.2 | `valkey-server --save "" --appendonly no --io-threads 2 --latency-tracking no` |
| `dragonfly` | v2.2.1 | `dragonfly --proactor_threads=2 --dbfilename= --version_check=false` |

Every server ran with persistence off and with its default memory settings. The only
exceptions are the two rows marked "opt-in" in the churn tables. The image digests are in
`env.txt` of the baseline directory.

### Bytes per key and memory efficiency

Bytes per key by RSS, and payload / memory by RSS:

| keys | value B | TTL | OverkillDB B/key | Valkey B/key | Dragonfly B/key | OverkillDB efficiency | Valkey efficiency | Dragonfly efficiency |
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

### Cost relative to OverkillDB

Memory by RSS in MiB, and how much more the other two servers used than OverkillDB in the
same cell:

| keys | value B | TTL | OverkillDB MiB | Valkey MiB | Valkey vs OverkillDB | Dragonfly MiB | Dragonfly vs OverkillDB |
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
1024 bytes, where Dragonfly used 4.0% more than OverkillDB, and 1,000,000 keys of 32 bytes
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
command after the delete. OverkillDB has no such switch; its cleaner always runs.

32-byte values:

| | loaded MiB | after delete MiB | memory returned (RSS) | memory returned (`used_memory`) | after reload MiB | survivors alone MiB | held / survivors alone |
|---|---:|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 83.1 | 32.3 | 61.2% | 79.5% | 143.7 | 11.6 | 2.79 |
| `valkey` | 118.0 | 85.8 | 27.3% | 86.8% | 256.3 | 10.4 | 8.21 |
| `valkey` with `activedefrag` (**opt-in**) | 118.1 | 85.5 | 27.6% | 86.8% | 256.2 | 10.4 | 8.23 |
| `dragonfly` | 125.8 | 125.9 | -0.1% | 44.1% | 208.8 | 10.4 | 12.13 |
| `dragonfly` with `MEMORY DEFRAGMENT` (**opt-in**) | 125.9 | 126.5 | -0.5% | 44.1% | 209.2 | 10.3 | 12.27 |

Mixed value sizes:

| | loaded MiB | after delete MiB | memory returned (RSS) | memory returned (`used_memory`) | after reload MiB | survivors alone MiB | held / survivors alone |
|---|---:|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 160.4 | 44.1 | 72.5% | 83.2% | 153.4 | 19.2 | 2.30 |
| `valkey` | 200.3 | 174.2 | 13.1% | 88.1% | 316.7 | 18.7 | 9.30 |
| `valkey` with `activedefrag` (**opt-in**) | 200.6 | 94.8 | 52.7% | 88.1% | 252.0 | 18.6 | 5.09 |
| `dragonfly` | 207.1 | 207.2 | -0.1% | 62.1% | 290.0 | 18.5 | 11.20 |
| `dragonfly` with `MEMORY DEFRAGMENT` (**opt-in**) | 207.1 | 108.0 | 47.8% | 62.1% | 190.4 | 18.4 | 5.88 |

- **After the delete OverkillDB gave back 61.2% and 72.5% of its memory by RSS.** With
  default settings Valkey gave back 27.3% and 13.1%, and Dragonfly's RSS did not go down.
- **The opt-in rows change the mixed cell and not the 32-byte cell.** In the mixed cell
  Valkey with `activedefrag` gave back 52.7% and Dragonfly with `MEMORY DEFRAGMENT` 47.8%.
- **Valkey with `activedefrag` in the mixed cell differed by 7% between its two repeats:**
  91.6 and 98.0 MiB after the delete (54.3% and 51.1% returned), and 248.3 and 255.7 MiB
  after the reload. The table shows the medians, 94.8 and 252.0. In every other row the
  figures after the load, the delete and the reload repeated within 1.2%.
- **By its own accounting Valkey frees more than OverkillDB**: its `used_memory` fell by
  86.8% and 88.1%, OverkillDB's by 79.5% and 83.2%. What differs is how much of that
  reaches the operating system.
- **After the reload OverkillDB held 143.7 and 153.4 MiB**, the other rows between 190.4
  and 316.7 MiB. The nearest is Dragonfly with `MEMORY DEFRAGMENT` in the mixed cell, 24.1%
  above OverkillDB.
- **OverkillDB did not give everything back.** After the delete it held 2.79 and 2.30 times
  what the survivors cost in a fresh server. Part of the reason is in the
  [notes](#known-and-unexplained) below.

### 100,000 keys

The "survivors alone" column above is the only measurement at 100,000 keys: a fresh server
loaded with the surviving keys over one connection. There **OverkillDB used more memory
than both other servers**:

| 100,000 keys | OverkillDB MiB | Valkey MiB | Dragonfly MiB |
|---|---:|---:|---:|
| 32-byte values (4.6 MiB of payload) | 11.6 | 10.4 | 10.4 |
| mixed value sizes (12.2 MiB of payload) | 19.2 | 18.7 | 18.5 |

At this size the fixed part of OverkillDB's memory is about as large as the data. By its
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
of 64 bytes and more than it does here, and in the 1024-byte cell less than OverkillDB
needs here, which changes the ranking for large values. The raw data of that run is not in
the repository, so no figure is given for it. OverkillDB stores a value as it is and takes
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
| `overkilldb` | 87.2, 87.8 | 91.4, 93.5 |
| `valkey` | 124.3, 124.4 | 124.4, 124.5 |
| `dragonfly` | 131.9, 132.0 | 132.8, 133.0 |

OverkillDB's figure rises by about 5 bytes per key at pipeline 16 (medians 87.5 and 92.4),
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

- **OverkillDB's RSS exceeds its own accounting by about 7 MiB more after the delete than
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
  values of other sizes, 15 and 30 s long, is under
  [Overwrites with changing value size](#overwrites-with-changing-value-size); what the
  cleaner costs when keys are overwritten in random order was not measured.
- **The limits of an RSS difference apply:** allocator slack, memory that first becomes
  resident during the load (buffers of 100 connections, per-thread caches), and pages the
  host has swapped out are all inside or outside the figure in ways the suite cannot
  separate. They are listed under
  [Limits of the RSS delta](../bench/README.md#limits-of-the-rss-delta).

### Running it again

From the repository root, with `docker` and `python3`. `memory.sh` builds OverkillDB from
the checkout it is run in, so a rerun measures the current code:

```sh
# One invocation per part; HEADROOM_MB=2048 makes the suite skip the 4,000,000 x 1024 B
# cell on a docker host with 7.7 GB.
for part in pipeline static churn; do
  VALUE_CONTENT=random HEADROOM_MB=2048 PARTS=$part RUN_ID=mem-$part \
    TARGETS="overkilldb valkey dragonfly" ./bench/memory.sh
done

# One report from the three invocations.
python3 bench/report.py bench/results/mem-pipeline bench/results/mem-static bench/results/mem-churn
```

The row of the previous engine was produced by the same commands in a checkout of
`970aa877`. To compute the tables above again from the committed raw files, without a run,
follow
[the README of the baseline directory](../bench/baselines/2026-12-21-memory-docker-desktop-2c/README.md#reproducing-the-published-numbers-from-these-files).
