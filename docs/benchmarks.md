# Benchmarks

[`bench/`](../bench/README.md) contains a reproducible benchmark harness for Redis-compatible
servers. One command runs every target with the same payload, connection count and core
pinning, and prints a table with throughput, latency percentiles and memory:

```sh
make baseline
```

Published results, with the raw CSV behind every number, are in
[`bench/baselines/`](../bench/baselines/).

## Preliminary results, 2026-12-21

**What this is:** a preliminary run inside the Docker Desktop Linux VM on an Apple M1 Pro
laptop. Each server had 2 cores of the VM; memtier ran in the same VM on 6 other cores and
talked to the server over loopback (Docker Desktop 24.0.6, kernel 6.4.16-linuxkit, 8 vCPUs,
7.7 GB). **It is not a result on real Linux hardware and will be replaced by one.** The harness has more targets than the three shown; only these three are
published here.

**These numbers were measured on the previous storage engine, which kept items in a slab
allocator (build `eb651a2`). The storage engine has since been replaced by a log-structured
one, and the measurements have not been repeated on it:** nothing in this section says how
the current engine performs or how much memory it uses.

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

**Memory** — bytes per key: RSS of the server after loading the 1,000,000 keys minus its RSS
when empty, divided by the number of keys:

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
  This is one key count only, right after a load, with no deletes or expirations.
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
  buffer limits; `main` has not been measured again.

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
