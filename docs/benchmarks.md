# Benchmarks

[`bench/`](../bench/README.md) contains a reproducible benchmark harness for Redis-compatible
servers. One command runs every target with the same payload, connection count and core
pinning, and prints a table with throughput, latency percentiles and memory:

```sh
make baseline
```

Published results, with the raw CSV behind every number, are in
[`bench/baselines/`](../bench/baselines/).

Two sets of results are published, and they are not from the same build:

| Results | Storage engine measured | Section |
|---|---|---|
| Throughput and latency | the previous, slab-based engine (build `eb651a2`); **not measured again** on the current engine | [Preliminary results, 2026-12-21](#preliminary-results-2026-12-21) |
| Memory | the current, log-structured engine | [Memory](#memory) |

## Preliminary results, 2026-12-21

**What this is:** a preliminary run inside the Docker Desktop Linux VM on an Apple M1 Pro
laptop. Each server had 2 cores of the VM; memtier ran in the same VM on 6 other cores and
talked to the server over loopback (Docker Desktop 24.0.6, kernel 6.4.16-linuxkit, 8 vCPUs,
7.7 GB). **It is not a result on real Linux hardware and will be replaced by one.** The harness has more targets than the three shown; only these three are
published here.

**These numbers were measured on the previous storage engine, which kept items in a slab
allocator (build `eb651a2`). The storage engine has since been replaced by a log-structured
one, and the throughput and latency measurements have not been repeated on it:** nothing in
this section says how the current engine performs. Its memory use has been measured
separately; those figures are under [Memory](#memory), and the memory table of this section
is kept only as part of this run.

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
  which the harness warns that the client is the bottleneck. On the other two servers it used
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
  buffer limits. The throughput and latency of `main` have not been measured again; its
  memory has, under [Memory](#memory).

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
- **There is no overwrite workload.** Every cell is a load, and in the churn part a delete
  and another load. What the cleaner costs, in memory or in time, under sustained
  overwrites with values of other sizes was not measured.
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
